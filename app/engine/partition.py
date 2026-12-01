"""Deterministic hash partitioning over filesystem-backed JSONL collections."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from app.engine.crud import JsonlCollection
from app.engine.index import FieldIndex
from app.engine.storage import (
    Document,
    DocumentNotFoundError,
    DuplicateDocumentError,
    JsonlStorage,
    validate_document,
)


class PartitionConfigurationError(ValueError):
    """Raised when a collection is reopened with incompatible partition settings."""


class PartitionMetadataError(RuntimeError):
    """Raised when persisted partition metadata or document placement is invalid."""


@dataclass(frozen=True)
class PartitionSearchStats:
    """Work performed by a partitioned search."""

    partitions_examined: int
    documents_examined: int
    bytes_read: int


class PartitionedCollection:
    """A JSONL collection sharded over deterministic SHA-256 hash partitions."""

    partition_key = "_id"
    manifest_version = 1

    def __init__(self, data_directory: Path, partition_count: int = 4) -> None:
        if (
            not isinstance(partition_count, int)
            or isinstance(partition_count, bool)
            or partition_count < 2
        ):
            raise PartitionConfigurationError(
                "partition_count must be an integer of at least 2."
            )

        self.data_directory = Path(data_directory)
        self.partition_count = partition_count
        self.partition_directory = self.data_directory / "partitions"
        self.index_directory = self.data_directory / "indexes"
        self.manifest_path = self.partition_directory / "manifest.json"
        self.partition_directory.mkdir(parents=True, exist_ok=True)
        self.index_directory.mkdir(parents=True, exist_ok=True)
        legacy_index_fields = self._discover_legacy_index_fields()

        self._initialize_or_validate_manifest()
        self.collections: list[JsonlCollection] = []
        for partition_id in range(self.partition_count):
            partition_path = self._partition_path(partition_id)
            storage = JsonlStorage(partition_path)
            self.collections.append(
                JsonlCollection(
                    storage,
                    index_directory=self.index_directory,
                    index_prefix=f"index_{partition_id}",
                )
            )

        self._validate_document_placement()
        for collection in self.collections:
            for field_name in legacy_index_fields:
                if field_name not in collection.indexes.indexed_fields():
                    collection.create_index(field_name)

    def partition_for(self, document_id: str) -> int:
        """Return the stable partition number for an identifier."""
        if not isinstance(document_id, str) or not document_id.strip():
            raise ValueError("The partition key '_id' must be a non-empty string.")
        digest = hashlib.sha256(document_id.encode("utf-8")).digest()
        return int.from_bytes(digest, byteorder="big") % self.partition_count

    def create(self, document: Document) -> Document:
        """Insert a document into the partition selected by its ``_id``."""
        normalized = validate_document(document)
        partition_id = self.partition_for(normalized[self.partition_key])
        return self.collections[partition_id].create(normalized)

    def read(self, document_id: str) -> Document:
        """Read a document from only the partition selected by its ``_id``."""
        documents, _ = self.find_with_stats({self.partition_key: document_id})
        if not documents:
            raise DocumentNotFoundError(
                f"Document with _id {document_id!r} was not found."
            )
        return documents[0]

    def update(self, document_id: str, changes: dict[str, Any]) -> Document:
        """Update a document in its owning partition and refresh that partition's indexes."""
        partition_id = self.partition_for(document_id)
        return self.collections[partition_id].update(document_id, changes)

    def delete(self, document_id: str) -> None:
        """Delete a document from its owning partition and refresh its indexes."""
        partition_id = self.partition_for(document_id)
        self.collections[partition_id].delete(document_id)

    def replace_all(self, documents: list[Document]) -> None:
        """Replace every partition from a complete replica snapshot."""
        normalized = [validate_document(document) for document in documents]
        seen_ids: set[str] = set()
        buckets: list[list[Document]] = [
            [] for _ in range(self.partition_count)
        ]
        for document in normalized:
            document_id = document[self.partition_key]
            if document_id in seen_ids:
                raise DuplicateDocumentError(
                    f"Duplicate _id {document_id!r} in replica snapshot."
                )
            seen_ids.add(document_id)
            buckets[self.partition_for(document_id)].append(document)

        for partition_id, collection in enumerate(self.collections):
            collection.indexes.mark_dirty()
            collection.storage.replace_documents(buckets[partition_id])
            collection.indexes.refresh_after_write()

    def create_index(self, field_name: str) -> None:
        """Create a consistent index for the field in every partition."""
        for collection in self.collections:
            collection.create_index(field_name)

    def rebuild_indexes(self, field_name: str | None = None) -> None:
        """Rebuild one index or all registered indexes in every partition."""
        for collection in self.collections:
            collection.rebuild_indexes(field_name)

    def find_by(self, field_name: str, value: Any) -> list[Document]:
        """Search one partition for ``_id`` or all partitions for another field."""
        documents, _ = self.find_with_stats({field_name: value})
        return documents

    def find(self, query: dict[str, Any]) -> list[Document]:
        """Search by one or more top-level fields, routing by ``_id`` when supplied."""
        documents, _ = self.find_with_stats(query)
        return documents

    def find_with_stats(
        self, query: dict[str, Any]
    ) -> tuple[list[Document], PartitionSearchStats]:
        """Search and report partitions, candidate documents, and JSONL bytes read."""
        if not isinstance(query, dict) or not query:
            raise ValueError("A partitioned search requires a non-empty field query.")
        if any(not isinstance(field, str) for field in query):
            raise ValueError("Query field names must be strings.")

        if self.partition_key in query:
            partition_ids = [self.partition_for(query[self.partition_key])]
        else:
            partition_ids = list(range(self.partition_count))

        first_field, first_value = next(iter(query.items()))
        expected_values = {
            field: FieldIndex.value_key(value) for field, value in query.items()
        }
        results: list[Document] = []
        documents_examined = 0
        bytes_read = 0

        for partition_id in partition_ids:
            collection = self.collections[partition_id]
            if first_field in collection.indexes.indexed_fields():
                candidates, examined, read_bytes = collection.find_by_with_stats(
                    first_field, first_value
                )
            else:
                candidates, examined, read_bytes = collection.find_by_scan_with_stats(
                    first_field, first_value
                )
            documents_examined += examined
            bytes_read += read_bytes
            for document in candidates:
                if all(
                    field in document
                    and FieldIndex.value_key(document[field]) == expected
                    for field, expected in expected_values.items()
                ):
                    results.append(document)

        return results, PartitionSearchStats(
            partitions_examined=len(partition_ids),
            documents_examined=documents_examined,
            bytes_read=bytes_read,
        )

    def find_by_scan(self, field_name: str, value: Any) -> list[Document]:
        """Search by scanning only the required partition(s), without field indexes."""
        documents, _ = self.find_by_scan_with_stats({field_name: value})
        return documents

    def find_by_scan_with_stats(
        self, query: dict[str, Any]
    ) -> tuple[list[Document], PartitionSearchStats]:
        """Sequentially scan routed partition files and report work performed."""
        if not isinstance(query, dict) or not query:
            raise ValueError("A partitioned search requires a non-empty field query.")
        if any(not isinstance(field, str) for field in query):
            raise ValueError("Query field names must be strings.")

        if self.partition_key in query:
            partition_ids = [self.partition_for(query[self.partition_key])]
        else:
            partition_ids = list(range(self.partition_count))

        first_field, first_value = next(iter(query.items()))
        expected_values = {
            field: FieldIndex.value_key(value) for field, value in query.items()
        }
        results: list[Document] = []
        documents_examined = 0
        bytes_read = 0
        for partition_id in partition_ids:
            candidates, examined, read_bytes = self.collections[
                partition_id
            ].find_by_scan_with_stats(first_field, first_value)
            documents_examined += examined
            bytes_read += read_bytes
            results.extend(
                document
                for document in candidates
                if all(
                    field in document
                    and FieldIndex.value_key(document[field]) == expected
                    for field, expected in expected_values.items()
                )
            )

        return results, PartitionSearchStats(
            partitions_examined=len(partition_ids),
            documents_examined=documents_examined,
            bytes_read=bytes_read,
        )

    def partition_counts(self) -> dict[int, int]:
        """Return the current number of documents in each partition."""
        return {
            partition_id: len(collection.storage.read_documents())
            for partition_id, collection in enumerate(self.collections)
        }

    def _initialize_or_validate_manifest(self) -> None:
        if self.manifest_path.exists():
            try:
                manifest = json.loads(self.manifest_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise PartitionMetadataError("Partition manifest is unreadable.") from exc
            if not isinstance(manifest, dict):
                raise PartitionMetadataError("Partition manifest must be a JSON object.")
            expected = {
                "version": self.manifest_version,
                "partition_count": self.partition_count,
                "partition_key": self.partition_key,
                "strategy": "sha256",
            }
            if any(manifest.get(key) != value for key, value in expected.items()):
                raise PartitionConfigurationError(
                    "Existing partition metadata does not match the requested settings."
                )
            missing_files = [
                str(self._partition_path(index))
                for index in range(self.partition_count)
                if not self._partition_path(index).is_file()
            ]
            if missing_files:
                raise PartitionMetadataError(
                    "Partition data file(s) are missing: {}".format(
                        ", ".join(missing_files)
                    )
                )
            return

        legacy_path = self.data_directory / "documents.jsonl"
        if legacy_path.is_file():
            documents = JsonlStorage(legacy_path).read_documents()
        else:
            documents = []
            for partition_id in range(self.partition_count):
                path = self._partition_path(partition_id)
                if path.is_file():
                    documents.extend(JsonlStorage(path).read_documents())

        seen_ids: set[str] = set()
        buckets: list[list[Document]] = [
            [] for _ in range(self.partition_count)
        ]
        for document in documents:
            normalized = validate_document(document)
            document_id = normalized[self.partition_key]
            if document_id in seen_ids:
                raise DuplicateDocumentError(
                    f"Duplicate _id {document_id!r} found while partitioning data."
                )
            seen_ids.add(document_id)
            buckets[self.partition_for(document_id)].append(normalized)

        for partition_id, bucket in enumerate(buckets):
            JsonlStorage(self._partition_path(partition_id)).replace_documents(bucket)
        self._write_manifest()

    def _write_manifest(self) -> None:
        payload = {
            "version": self.manifest_version,
            "partition_count": self.partition_count,
            "partition_key": self.partition_key,
            "strategy": "sha256",
        }
        temporary_path = self.manifest_path.with_name(self.manifest_path.name + ".tmp")
        try:
            with temporary_path.open("w", encoding="utf-8", newline="\n") as file:
                json.dump(payload, file, separators=(",", ":"))
                file.write("\n")
                file.flush()
            temporary_path.replace(self.manifest_path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    def _validate_document_placement(self) -> None:
        for partition_id, collection in enumerate(self.collections):
            for document in collection.storage.read_documents():
                expected_partition = self.partition_for(document[self.partition_key])
                if expected_partition != partition_id:
                    raise PartitionMetadataError(
                        f"Document {document[self.partition_key]!r} is in "
                        f"partition {partition_id}, expected partition "
                        f"{expected_partition}."
                    )

    def _partition_path(self, partition_id: int) -> Path:
        return self.partition_directory / f"partition_{partition_id}.jsonl"

    def _discover_legacy_index_fields(self) -> set[str]:
        """Find non-partitioned field indexes to carry into partition indexes."""
        prefix = "field_"
        suffix = "_index.json"
        fields = set()
        for path in self.index_directory.glob(f"{prefix}*{suffix}"):
            encoded_field = path.name[len(prefix) : -len(suffix)]
            field_name = unquote(encoded_field)
            if field_name:
                fields.add(field_name)
        return fields
