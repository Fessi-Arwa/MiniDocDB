"""HTTP API for the filesystem-backed MiniDocDB engine."""

import asyncio
import os
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Response, status
from fastapi.responses import JSONResponse

from app.engine import (
    DocumentNotFoundError,
    DuplicateDocumentError,
    IndexNotFoundError,
    InvalidDocumentError,
    PartitionedCollection,
    ReplicationManager,
)


def _positive_int_from_env(name: str, default: int) -> int:
    """Read a positive integer setting from the environment."""
    try:
        value = int(os.environ.get(name, str(default)))
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer.") from exc
    if value < 1:
        raise RuntimeError(f"{name} must be greater than zero.")
    return value


data_directory = Path(os.environ.get("MINIDOCDB_DATA_DIR", "data"))
partition_count = _positive_int_from_env("MINIDOCDB_PARTITION_COUNT", 4)
collection = PartitionedCollection(data_directory, partition_count=partition_count)
primary_url = os.environ.get("MINIDOCDB_PRIMARY_URL", "").strip() or None
peer_urls = [
    url.strip()
    for url in os.environ.get("MINIDOCDB_PEERS", "").split(",")
    if url.strip()
]
replication = ReplicationManager(collection, primary_url, peer_urls)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Synchronize replica data after startup and retry while primary is offline."""
    sync_task = asyncio.create_task(replication.sync_from_primary_until_ready())
    try:
        yield
    finally:
        sync_task.cancel()
        with suppress(asyncio.CancelledError):
            await sync_task


app = FastAPI(title="MiniDocDB", version="0.1.0", lifespan=lifespan)


@app.exception_handler(DocumentNotFoundError)
async def document_not_found_handler(_request: Any, exc: DocumentNotFoundError):
    return JSONResponse(status_code=404, content={"detail": str(exc)})


@app.exception_handler(DuplicateDocumentError)
async def duplicate_document_handler(_request: Any, exc: DuplicateDocumentError):
    return JSONResponse(status_code=409, content={"detail": str(exc)})


@app.exception_handler(InvalidDocumentError)
async def invalid_document_handler(_request: Any, exc: InvalidDocumentError):
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.exception_handler(IndexNotFoundError)
async def index_not_found_handler(_request: Any, exc: IndexNotFoundError):
    return JSONResponse(status_code=404, content={"detail": str(exc)})


@app.get("/health")
def health() -> dict[str, str | int | bool]:
    """Report that the API initialized its persistent collection."""
    return {
        "status": "ok",
        "partition_count": collection.partition_count,
        "role": "primary" if replication.is_primary else "replica",
        "replication_ready": replication.synchronized,
    }


@app.get("/ready")
def readiness() -> dict[str, str]:
    """Only route traffic to replicas after they have synchronized once."""
    if not replication.synchronized:
        raise HTTPException(
            status_code=503,
            detail="Replica synchronization is pending.",
        )
    return {"status": "ready"}


@app.post("/documents", status_code=status.HTTP_201_CREATED)
def create_document(document: dict[str, Any]) -> dict[str, Any]:
    """Create a document. The caller must supply its unique ``_id``."""
    if not replication.is_primary:
        return replication.forward_write("POST", "/documents", document)
    with replication.write_lock:
        created = collection.create(document)
        replication.replicate_event({"type": "upsert", "document": created})
    return created


@app.get("/documents/{document_id}")
def read_document(document_id: str) -> dict[str, Any]:
    """Read one document by its identifier."""
    return collection.read(document_id)


@app.patch("/documents/{document_id}")
def update_document(document_id: str, changes: dict[str, Any]) -> dict[str, Any]:
    """Merge fields into a document while keeping its identifier unchanged."""
    if not replication.is_primary:
        path = f"/documents/{quote(document_id, safe='')}"
        return replication.forward_write("PATCH", path, changes)
    with replication.write_lock:
        updated = collection.update(document_id, changes)
        replication.replicate_event({"type": "upsert", "document": updated})
    return updated


@app.delete("/documents/{document_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_document(document_id: str) -> Response:
    """Delete one document by its identifier."""
    if not replication.is_primary:
        path = f"/documents/{quote(document_id, safe='')}"
        replication.forward_write("DELETE", path)
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    with replication.write_lock:
        collection.delete(document_id)
        replication.replicate_event(
            {"type": "delete", "document_id": document_id}
        )
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.post("/indexes", status_code=status.HTTP_201_CREATED)
def create_index(request: dict[str, str]) -> dict[str, str]:
    """Create an index for a top-level field in each partition."""
    field_name = request.get("field")
    if not field_name:
        raise HTTPException(status_code=422, detail="A non-empty 'field' is required.")
    if not replication.is_primary:
        return replication.forward_write("POST", "/indexes", request)
    with replication.write_lock:
        collection.create_index(field_name)
        replication.replicate_event(
            {"type": "create_index", "field": field_name}
        )
    return {"status": "created", "field": field_name}


@app.post("/search")
def search_documents(request: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Search documents using a non-empty mapping of field names to values."""
    query = request.get("query")
    if not query:
        raise HTTPException(status_code=422, detail="A non-empty 'query' is required.")
    try:
        return collection.find(query)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@app.get("/internal/replication/snapshot", include_in_schema=False)
def replication_snapshot() -> dict[str, Any]:
    """Expose the primary snapshot for replica recovery on startup."""
    if not replication.is_primary:
        raise HTTPException(
            status_code=409,
            detail="Snapshots must come from primary.",
        )
    return replication.snapshot()


@app.post("/internal/replication/events", include_in_schema=False)
def apply_replication_event(event: dict[str, Any]) -> dict[str, str]:
    """Apply one primary operation without forwarding or replicating it again."""
    if replication.is_primary:
        raise HTTPException(
            status_code=409,
            detail="Primary cannot receive replica events.",
        )

    try:
        result = replication.apply_event(event)
    except (ValueError, InvalidDocumentError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"status": result}


@app.post("/internal/replication/snapshot", include_in_schema=False)
def apply_replication_snapshot(snapshot: dict[str, Any]) -> dict[str, str]:
    """Replace replica state with a complete snapshot from the primary."""
    if replication.is_primary:
        raise HTTPException(
            status_code=409,
            detail="Primary cannot receive a replica snapshot.",
        )
    try:
        replication.apply_snapshot(snapshot)
    except (ValueError, InvalidDocumentError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"status": "synchronized"}
