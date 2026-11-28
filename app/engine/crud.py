"""CRUD operations built on top of the JSONL storage layer."""

from pathlib import Path
from typing import Any

from app.engine.index import IndexManager
from app.engine.storage import (
    Document,
    DocumentNotFoundError,
    DuplicateDocumentError,
    InvalidDocumentError,
    JsonlStorage,
    validate_document,
)


class JsonlCollection:
    """A document collection persisted as one JSON Lines file."""

    def __init__(
        self,
        storage: JsonlStorage,
        index_directory: Path | None = None,
        index_prefix: str = "",
    ) -> None:
        self.storage = storage
        self.indexes = IndexManager(
            storage,
            index_directory=index_directory,
            index_prefix=index_prefix,
        )

    def create(self, document: Document) -> Document:
        """Insert a document; callers must provide its unique ``_id``."""
        normalized = validate_document(document)
        with self.storage.lock:
            documents = self.storage.read_documents()
            if any(doc["_id"] == normalized["_id"] for doc in documents):
                raise DuplicateDocumentError(
                    f"Document with _id {normalized['_id']!r} already exists."
                )
            self.indexes.mark_dirty()
            self.storage.replace_documents([*documents, normalized])
            self.indexes.refresh_after_write()
        return normalized

    def read(self, document_id: str) -> Document:
        """Return a document by identifier or raise ``DocumentNotFoundError``."""
        document, _ = self.read_with_stats(document_id)
        return document

    def read_with_stats(self, document_id: str) -> tuple[Document, int]:
        """Return a document and the number of records inspected to find it."""
        with self.storage.lock:
            document, documents_read = self._find_unlocked(document_id)
        if document is None:
            raise DocumentNotFoundError(
                f"Document with _id {document_id!r} was not found."
            )
        return document, documents_read

    def update(self, document_id: str, changes: dict[str, Any]) -> Document:
        """Merge fields into an existing document while preserving its ``_id``."""
        if not isinstance(changes, dict):
            raise InvalidDocumentError("Updates must be provided as a JSON object.")
        if "_id" in changes and changes["_id"] != document_id:
            raise InvalidDocumentError("The '_id' field cannot be changed.")

        with self.storage.lock:
            documents = self.storage.read_documents()
            for index, document in enumerate(documents):
                if document["_id"] == document_id:
                    updated = dict(document)
                    updated.update(changes)
                    updated["_id"] = document_id
                    updated = validate_document(updated)
                    documents[index] = updated
                    self.indexes.mark_dirty()
                    self.storage.replace_documents(documents)
                    self.indexes.refresh_after_write()
                    return updated

        raise DocumentNotFoundError(
            f"Document with _id {document_id!r} was not found."
        )

    def delete(self, document_id: str) -> None:
        """Delete a document by identifier or raise ``DocumentNotFoundError``."""
        with self.storage.lock:
            documents = self.storage.read_documents()
            remaining = [doc for doc in documents if doc["_id"] != document_id]
            if len(remaining) == len(documents):
                raise DocumentNotFoundError(
                    f"Document with _id {document_id!r} was not found."
                )
            self.indexes.mark_dirty()
            self.storage.replace_documents(remaining)
            self.indexes.refresh_after_write()

    def create_index(self, field_name: str = "_id") -> None:
        """Create or replace a persistent index for a top-level field."""
        self.indexes.create_index(field_name)

    def find_by(self, field_name: str, value: Any) -> list[Document]:
        """Find documents using a previously created field index."""
        return self.indexes.find(field_name, value)

    def find_by_with_stats(
        self, field_name: str, value: Any
    ) -> tuple[list[Document], int, int]:
        """Find documents and return indexed candidates and JSONL bytes read."""
        return self.indexes.find_with_stats(field_name, value)

    def rebuild_indexes(self, field_name: str | None = None) -> None:
        """Rebuild one registered index or all indexes from JSONL storage."""
        self.indexes.rebuild_indexes(field_name)

    def find_by_scan(self, field_name: str, value: Any) -> list[Document]:
        """Find matching documents by scanning JSONL, without consulting indexes."""
        documents, _, _ = self.find_by_scan_with_stats(field_name, value)
        return documents

    def find_by_scan_with_stats(
        self, field_name: str, value: Any
    ) -> tuple[list[Document], int, int]:
        """Find documents sequentially and report records and bytes examined."""
        return self.storage.scan_documents_with_stats(field_name, value)

    def _find_unlocked(self, document_id: str) -> tuple[Document | None, int]:
        documents_read = 0
        for document in self.storage.iter_documents():
            documents_read += 1
            if document["_id"] == document_id:
                return document, documents_read
        return None, documents_read
