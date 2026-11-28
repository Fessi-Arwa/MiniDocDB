"""Custom persistent field indexes for the JSONL document store."""

import hashlib
import json
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

from app.engine.storage import (
    Document,
    DuplicateDocumentError,
    InvalidDocumentError,
    JsonlStorage,
)


class IndexNotFoundError(LookupError):
    """Raised when a search is requested for a field without an index."""


class IndexCorruptionError(RuntimeError):
    """Raised when an index cannot be rebuilt or safely persisted."""


class FieldIndex:
    """Map a field value to the byte offsets of documents containing it."""

    def __init__(self, field_name: str) -> None:
        self.field_name = field_name
        self.entries: dict[str, set[int]] = {}

    @staticmethod
    def value_key(value: Any) -> str:
        """Create a stable key for any JSON value, including objects and arrays."""
        try:
            return json.dumps(
                value,
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        except (TypeError, ValueError) as exc:
            raise InvalidDocumentError("An indexed value must be a JSON value.") from exc

    def add(self, value: Any, byte_offset: int) -> None:
        """Add one document location to the set for ``value``."""
        key = self._key(value)
        offsets = self.entries.setdefault(key, set())
        if self.field_name == "_id" and offsets:
            raise DuplicateDocumentError(
                f"Duplicate _id {value!r} found while building the index."
            )
        offsets.add(byte_offset)

    def remove(self, value: Any, byte_offset: int) -> None:
        """Remove one document location and discard empty value buckets."""
        key = self._key(value)
        offsets = self.entries.get(key)
        if offsets is None:
            return
        offsets.discard(byte_offset)
        if not offsets:
            del self.entries[key]

    def lookup(self, value: Any) -> list[int]:
        """Return matching byte offsets in their JSONL file order."""
        key = self._key(value)
        return sorted(self.entries.get(key, set()))

    def _key(self, value: Any) -> str:
        if self.field_name == "_id":
            if not isinstance(value, str):
                raise InvalidDocumentError("An _id lookup value must be a string.")
            return value
        return self.value_key(value)

    def to_payload(self, data_digest: str) -> dict[str, Any]:
        """Serialize the index with enough metadata to detect stale data files."""
        if self.field_name == "_id":
            entries: dict[str, Any] = {
                key: next(iter(offsets)) for key, offsets in self.entries.items()
            }
        else:
            entries = {
                key: sorted(offsets) for key, offsets in self.entries.items()
            }
        payload = {
            "version": 1,
            "field": self.field_name,
            "data_sha256": data_digest,
            "entries": entries,
        }
        payload["index_sha256"] = self._payload_digest(payload)
        return payload

    @staticmethod
    def _payload_digest(payload: dict[str, Any]) -> str:
        canonical = json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(canonical).hexdigest()

    @classmethod
    def from_payload(cls, field_name: str, payload: Any) -> "FieldIndex":
        """Load and validate an index mapping previously written to JSON."""
        if not isinstance(payload, dict) or payload.get("field") != field_name:
            raise IndexCorruptionError("Index metadata does not match its field name.")
        if payload.get("version") != 1:
            raise IndexCorruptionError("Unsupported index file version.")
        raw_entries = payload.get("entries")
        if not isinstance(raw_entries, dict):
            raise IndexCorruptionError("Index entries must be a JSON object.")

        index = cls(field_name)
        for key, raw_offsets in raw_entries.items():
            if field_name == "_id":
                offsets = [raw_offsets]
            else:
                offsets = raw_offsets
            if not isinstance(offsets, list):
                raise IndexCorruptionError("An index entry must contain byte offsets.")
            if any(
                not isinstance(offset, int)
                or isinstance(offset, bool)
                or offset < 0
                for offset in offsets
            ):
                raise IndexCorruptionError("Index offsets must be non-negative integers.")
            if field_name == "_id" and not isinstance(key, str):
                raise IndexCorruptionError("Indexed document IDs must be strings.")
            index.entries[key] = set(offsets)
        return index


class IndexManager:
    """Load, create, rebuild, and query persistent field indexes."""

    def __init__(
        self,
        storage: JsonlStorage,
        index_directory: Path | None = None,
        index_prefix: str = "",
    ) -> None:
        self.storage = storage
        self.directory = (
            Path(index_directory)
            if index_directory is not None
            else storage.file_path.parent / "indexes"
        )
        self.index_prefix = index_prefix
        self.directory.mkdir(parents=True, exist_ok=True)
        self._indexes: dict[str, FieldIndex] = {}
        self._dirty = False

        records, data_digest = self.storage.read_documents_with_offsets()
        for path in sorted(self.directory.iterdir()):
            field_name = self._field_name_from_path(path)
            if field_name is None:
                continue
            self._indexes[field_name] = self._load_or_rebuild(
                path, field_name, records, data_digest
            )

        if "_id" not in self._indexes:
            self._indexes["_id"] = self._build_and_save("_id", records, data_digest)
        self._data_signature = self._get_data_signature()

    def create_index(self, field_name: str) -> None:
        """Build and persist an index for a top-level document field."""
        self._validate_field_name(field_name)
        with self.storage.lock:
            self._indexes.setdefault(field_name, FieldIndex(field_name))
            self.rebuild_indexes()

    def rebuild_indexes(self, field_name: str | None = None) -> None:
        """Rebuild indexes from JSONL and refresh their shared data version."""
        with self.storage.lock:
            fields = list(self._indexes)
            if field_name is not None and field_name not in fields:
                fields.append(field_name)
            if not fields:
                fields = ["_id"]
            for name in fields:
                self._validate_field_name(name)

            self._dirty = True
            records, data_digest = self.storage.read_documents_with_offsets()
            rebuilt: dict[str, FieldIndex] = {}
            for name in fields:
                rebuilt[name] = self._build_and_save(name, records, data_digest)
            self._indexes.update(rebuilt)
            self._data_signature = self._get_data_signature()
            self._dirty = False

    def find(self, field_name: str, value: Any) -> list[Document]:
        """Use an index to fetch matching documents directly from JSONL offsets."""
        documents, _, _ = self.find_with_stats(field_name, value)
        return documents

    def find_with_stats(
        self, field_name: str, value: Any
    ) -> tuple[list[Document], int, int]:
        """Search an index and report candidate documents and JSONL bytes read."""
        with self.storage.lock:
            self._ensure_current()
            index = self._indexes.get(field_name)
            if index is None:
                raise IndexNotFoundError(
                    f"No index exists for field {field_name!r}; create it first."
                )

            expected_key = (
                value if field_name == "_id" else FieldIndex.value_key(value)
            )
            documents: list[Document] = []
            offsets = index.lookup(value)
            bytes_read = 0
            for offset in offsets:
                document, record_size = self.storage.read_document_at_offset_with_size(
                    offset
                )
                bytes_read += record_size
                if field_name in document:
                    actual_key = (
                        document[field_name]
                        if field_name == "_id"
                        else FieldIndex.value_key(document[field_name])
                    )
                    if actual_key == expected_key:
                        documents.append(document)
            return documents, len(offsets), bytes_read

    def indexed_fields(self) -> list[str]:
        """Return the field names currently registered for indexed search."""
        return sorted(self._indexes)

    def mark_dirty(self) -> None:
        """Mark indexes stale before a data write so a failed refresh is recoverable."""
        self._dirty = True

    def refresh_after_write(self) -> None:
        """Rebuild all active indexes after a successful atomic data-file write."""
        self.rebuild_indexes()

    def _ensure_current(self) -> None:
        if self._dirty or self._get_data_signature() != self._data_signature:
            self.rebuild_indexes()

    def _build_and_save(
        self,
        field_name: str,
        records: list[tuple[int, Document]],
        data_digest: str,
    ) -> FieldIndex:
        index = FieldIndex(field_name)
        for offset, document in records:
            if field_name in document:
                index.add(document[field_name], offset)
        self._write_index(self._path_for_field(field_name), index.to_payload(data_digest))
        return index

    def _load_or_rebuild(
        self,
        path: Path,
        field_name: str,
        records: list[tuple[int, Document]],
        data_digest: str,
    ) -> FieldIndex:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if payload.get("data_sha256") != data_digest:
                raise IndexCorruptionError("Index was built from different JSONL data.")
            supplied_index_digest = payload.get("index_sha256")
            digest_input = {
                key: value for key, value in payload.items() if key != "index_sha256"
            }
            if supplied_index_digest != FieldIndex._payload_digest(digest_input):
                raise IndexCorruptionError("Index content checksum does not match.")
            return FieldIndex.from_payload(field_name, payload)
        except (OSError, json.JSONDecodeError, AttributeError, IndexCorruptionError):
            return self._build_and_save(field_name, records, data_digest)

    def _write_index(self, path: Path, payload: dict[str, Any]) -> None:
        temporary_path = path.with_name(path.name + ".tmp")
        try:
            with temporary_path.open("w", encoding="utf-8", newline="\n") as file:
                json.dump(payload, file, ensure_ascii=False, separators=(",", ":"))
                file.write("\n")
                file.flush()
            temporary_path.replace(path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    def _path_for_field(self, field_name: str) -> Path:
        if field_name == "_id":
            filename = (
                f"{self.index_prefix}.json"
                if self.index_prefix
                else "id_index.json"
            )
        else:
            encoded_field = quote(field_name, safe="")
            filename = (
                f"{self.index_prefix}_field_{encoded_field}_index.json"
                if self.index_prefix
                else f"field_{encoded_field}_index.json"
            )
        return self.directory / filename

    def _field_name_from_path(self, path: Path) -> str | None:
        if self.index_prefix:
            if path.name == f"{self.index_prefix}.json":
                return "_id"
            prefix = f"{self.index_prefix}_field_"
            suffix = "_index.json"
            if path.name.startswith(prefix) and path.name.endswith(suffix):
                return unquote(path.name[len(prefix) : -len(suffix)])
            return None
        if path.name == "id_index.json":
            return "_id"
        prefix = "field_"
        suffix = "_index.json"
        if path.name.startswith(prefix) and path.name.endswith(suffix):
            return unquote(path.name[len(prefix) : -len(suffix)])
        return None

    def _get_data_signature(self) -> tuple[int, int]:
        stat = self.storage.file_path.stat()
        return stat.st_size, stat.st_mtime_ns

    @staticmethod
    def _validate_field_name(field_name: str) -> None:
        if not isinstance(field_name, str) or not field_name:
            raise ValueError("An indexed field name must be a non-empty string.")
