"""HTTP replication between one primary and its persistent replicas."""

import asyncio
import json
import logging
from threading import RLock
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from fastapi import HTTPException

from app.engine.partition import PartitionedCollection
from app.engine.storage import DocumentNotFoundError, validate_document

logger = logging.getLogger(__name__)


class ReplicationManager:
    """Forward replica writes and copy primary changes to configured peers."""

    def __init__(
        self,
        collection: PartitionedCollection,
        primary_url: str | None = None,
        peer_urls: list[str] | None = None,
    ) -> None:
        self.collection = collection
        self.primary_url = primary_url.rstrip("/") if primary_url else None
        self.peer_urls = sorted(
            {
                url.rstrip("/")
                for url in (peer_urls or [])
                if url.strip() and url.rstrip("/") != self.primary_url
            }
        )
        self.synchronized = self.is_primary
        self.write_lock = RLock()
        self._sync_lock = RLock()
        self._pending_events: list[dict[str, Any]] = []

    @property
    def is_primary(self) -> bool:
        """Whether this node accepts and coordinates writes."""
        return self.primary_url is None

    def forward_write(
        self, method: str, path: str, payload: dict[str, Any] | None = None
    ) -> Any:
        """Forward a client write from a replica to its configured primary."""
        if self.is_primary or self.primary_url is None:
            raise RuntimeError("Only replica nodes can forward writes.")
        try:
            return self._request_json(
                self.primary_url + path,
                method,
                payload,
            )
        except HTTPError as exc:
            detail = self._error_detail(exc)
            raise HTTPException(status_code=exc.code, detail=detail) from exc
        except (URLError, TimeoutError) as exc:
            raise HTTPException(
                status_code=503,
                detail="The primary node is unavailable; the write was not accepted.",
            ) from exc

    def replicate_event(self, event: dict[str, Any]) -> None:
        """Send a committed primary operation to each replica in the peer list."""
        for peer_url in self.peer_urls:
            try:
                self._request_json(
                    peer_url + "/internal/replication/events",
                    "POST",
                    event,
                )
            except (HTTPError, URLError, TimeoutError, ValueError) as exc:
                logger.warning("Could not replicate to %s: %s", peer_url, exc)
                try:
                    self._request_json(
                        peer_url + "/internal/replication/snapshot",
                        "POST",
                        self.snapshot(),
                    )
                except (HTTPError, URLError, TimeoutError, ValueError) as sync_exc:
                    logger.warning("Could not synchronize %s: %s", peer_url, sync_exc)

    def snapshot(self) -> dict[str, Any]:
        """Return all documents and indexed fields for replica recovery."""
        documents = [
            document
            for partition in self.collection.collections
            for document in partition.storage.read_documents()
        ]
        indexed_fields = sorted(
            {
                field_name
                for partition in self.collection.collections
                for field_name in partition.indexes.indexed_fields()
                if field_name != "_id"
            }
        )
        return {"documents": documents, "indexes": indexed_fields}

    def apply_snapshot(self, snapshot: Any) -> None:
        """Replace local state from a primary's complete replica snapshot."""
        if not isinstance(snapshot, dict):
            raise ValueError("A replica snapshot must be a JSON object.")
        documents = snapshot.get("documents")
        indexed_fields = snapshot.get("indexes", [])
        if not isinstance(documents, list) or not isinstance(indexed_fields, list):
            raise ValueError("A replica snapshot has invalid documents or indexes.")
        if any(not isinstance(field, str) or not field for field in indexed_fields):
            raise ValueError("Snapshot index names must be non-empty strings.")

        with self._sync_lock:
            self.synchronized = False
            for field_name in indexed_fields:
                self.collection.create_index(field_name)
            self.collection.replace_all(documents)
            for event in self._pending_events:
                self._apply_event(event)
            self._pending_events.clear()
            self.synchronized = True

    def apply_event(self, event: Any) -> str:
        """Apply a primary event, queueing it until startup sync is complete."""
        if not isinstance(event, dict):
            raise ValueError("A replication event must be a JSON object.")
        normalized_event = self._normalize_event(event)
        with self._sync_lock:
            if not self.synchronized:
                self._pending_events.append(normalized_event)
                return "queued"
            self._apply_event(normalized_event)
            return "applied"

    @staticmethod
    def _normalize_event(event: dict[str, Any]) -> dict[str, Any]:
        event_type = event.get("type")
        if event_type == "upsert":
            return {
                "type": "upsert",
                "document": validate_document(event.get("document")),
            }
        if event_type == "delete":
            document_id = event.get("document_id")
            if not isinstance(document_id, str):
                raise ValueError("A replicated delete needs a string document ID.")
            return {"type": "delete", "document_id": document_id}
        if event_type == "create_index":
            field_name = event.get("field")
            if not isinstance(field_name, str) or not field_name:
                raise ValueError("A replicated index needs a non-empty field name.")
            return {"type": "create_index", "field": field_name}
        raise ValueError("Unknown replication event type.")

    def _apply_event(self, event: dict[str, Any]) -> None:
        event_type = event.get("type")
        if event_type == "upsert":
            document = event["document"]
            document_id = document["_id"]
            try:
                self.collection.read(document_id)
            except DocumentNotFoundError:
                self.collection.create(document)
            else:
                self.collection.update(document_id, document)
        elif event_type == "delete":
            document_id = event["document_id"]
            try:
                self.collection.delete(document_id)
            except DocumentNotFoundError:
                pass
        elif event_type == "create_index":
            self.collection.create_index(event["field"])

    async def sync_from_primary_until_ready(self) -> None:
        """Keep retrying startup synchronization until the primary responds."""
        if self.is_primary:
            return

        while True:
            try:
                snapshot = await asyncio.to_thread(
                    self._request_json,
                    self.primary_url + "/internal/replication/snapshot",
                    "GET",
                    None,
                )
                await asyncio.to_thread(self.apply_snapshot, snapshot)
                self.synchronized = True
                logger.info("Replica synchronized from %s", self.primary_url)
                return
            except (HTTPError, URLError, TimeoutError, ValueError) as exc:
                logger.warning(
                    "Waiting to synchronize from primary %s: %s",
                    self.primary_url,
                    exc,
                )
                await asyncio.sleep(3)

    @staticmethod
    def _request_json(
        url: str, method: str, payload: dict[str, Any] | None
    ) -> Any:
        data = (
            json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
            if payload is not None
            else None
        )
        request = Request(
            url,
            data=data,
            headers={"Content-Type": "application/json"} if data is not None else {},
            method=method,
        )
        with urlopen(request, timeout=2) as response:
            body = response.read()
        return json.loads(body) if body else None

    @staticmethod
    def _error_detail(error: HTTPError) -> str:
        try:
            payload = json.loads(error.read())
        except (json.JSONDecodeError, UnicodeDecodeError):
            return f"The primary returned HTTP {error.code}."
        if isinstance(payload, dict) and isinstance(payload.get("detail"), str):
            return payload["detail"]
        return f"The primary returned HTTP {error.code}."
