"""CRUD operations built on top of the JSONL storage layer."""

from typing import Any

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

    def __init__(self, storage: JsonlStorage) -> None:
        self.storage = storage

    def create(self, document: Document) -> Document:
        """Insert a document; callers must provide its unique ``_id``."""
        normalized = validate_document(document)
        with self.storage.lock:
            existing, _ = self._find_unlocked(normalized["_id"])
            if existing is not None:
                raise DuplicateDocumentError(
                    f"Document with _id {normalized['_id']!r} already exists."
                )
            self.storage.append_document(normalized)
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
                    self.storage.replace_documents(documents)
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
            self.storage.replace_documents(remaining)

    def _find_unlocked(self, document_id: str) -> tuple[Document | None, int]:
        documents_read = 0
        for document in self.storage.iter_documents():
            documents_read += 1
            if document["_id"] == document_id:
                return document, documents_read
        return None, documents_read
