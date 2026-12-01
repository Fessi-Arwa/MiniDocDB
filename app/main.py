"""HTTP API for the filesystem-backed MiniDocDB engine."""

import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Response, status
from fastapi.responses import JSONResponse

from app.engine import (
    DocumentNotFoundError,
    DuplicateDocumentError,
    IndexNotFoundError,
    InvalidDocumentError,
    PartitionedCollection,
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

app = FastAPI(title="MiniDocDB", version="0.1.0")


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
def health() -> dict[str, str | int]:
    """Report that the API initialized its persistent collection."""
    return {"status": "ok", "partition_count": collection.partition_count}


@app.post("/documents", status_code=status.HTTP_201_CREATED)
def create_document(document: dict[str, Any]) -> dict[str, Any]:
    """Create a document. The caller must supply its unique ``_id``."""
    return collection.create(document)


@app.get("/documents/{document_id}")
def read_document(document_id: str) -> dict[str, Any]:
    """Read one document by its identifier."""
    return collection.read(document_id)


@app.patch("/documents/{document_id}")
def update_document(document_id: str, changes: dict[str, Any]) -> dict[str, Any]:
    """Merge fields into a document while keeping its identifier unchanged."""
    return collection.update(document_id, changes)


@app.delete("/documents/{document_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_document(document_id: str) -> Response:
    """Delete one document by its identifier."""
    collection.delete(document_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.post("/indexes", status_code=status.HTTP_201_CREATED)
def create_index(request: dict[str, str]) -> dict[str, str]:
    """Create an index for a top-level field in each partition."""
    field_name = request.get("field")
    if not field_name:
        raise HTTPException(status_code=422, detail="A non-empty 'field' is required.")
    collection.create_index(field_name)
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
