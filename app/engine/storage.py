"""Low-level JSON Lines persistence using only the Python standard library."""

import hashlib
import json
import threading
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

Document = dict[str, Any]


class InvalidDocumentError(ValueError):
    """Raised when a document cannot be stored as a valid MiniDocDB document."""


class DuplicateDocumentError(ValueError):
    """Raised when a document identifier is already present in a collection."""


class DocumentNotFoundError(LookupError):
    """Raised when the requested document does not exist."""


class CorruptStorageError(RuntimeError):
    """Raised when a JSONL file contains a malformed record."""


def validate_document(document: Any) -> Document:
    """Return a JSON-safe copy of a document with a non-empty string ``_id``."""
    if not isinstance(document, dict):
        raise InvalidDocumentError("A document must be a JSON object.")

    def validate_value(value: Any) -> None:
        if isinstance(value, dict):
            if any(not isinstance(key, str) for key in value):
                raise InvalidDocumentError("JSON object keys must be strings.")
            for nested_value in value.values():
                validate_value(nested_value)
        elif isinstance(value, list):
            for nested_value in value:
                validate_value(nested_value)
        elif value is None or isinstance(value, (str, bool, int, float)):
            return
        else:
            raise InvalidDocumentError("A document must contain only valid JSON values.")

    validate_value(document)

    document_id = document.get("_id")

    if not isinstance(document_id, str) or not document_id.strip():
        raise InvalidDocumentError("A document must have a non-empty string '_id'.")

    try:
        serialized = json.dumps(
            document,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
        normalized = json.loads(serialized)
    except (TypeError, ValueError) as exc:
        raise InvalidDocumentError("A document must contain only valid JSON values.") from exc

    return normalized


class JsonlStorage:
    """Read, append, and replace JSON documents in a single JSONL file."""

    def __init__(self, file_path: Path) -> None:
        self.file_path = Path(file_path)
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.file_path.touch(exist_ok=True)

    def read_documents(self) -> list[Document]:
        """Load all documents, reporting malformed lines with their line number."""
        return list(self.iter_documents())

    def iter_documents(self) -> Iterator[Document]:
        """Yield documents and report malformed lines with their line number."""
        with self.lock, self.file_path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue
                try:
                    document = json.loads(line)
                    yield validate_document(document)
                except (json.JSONDecodeError, InvalidDocumentError) as exc:
                    raise CorruptStorageError(
                        f"Invalid JSONL record at line {line_number}: {exc}"
                    ) from exc

    def read_documents_with_offsets(
        self,
    ) -> tuple[list[tuple[int, Document]], str]:
        """Read documents with binary byte offsets and a digest of the file."""
        records: list[tuple[int, Document]] = []
        digest = hashlib.sha256()
        with self.lock, self.file_path.open("rb") as file:
            line_number = 0
            while True:
                offset = file.tell()
                raw_line = file.readline()
                if not raw_line:
                    break
                line_number += 1
                digest.update(raw_line)
                if not raw_line.strip():
                    continue
                try:
                    line = raw_line.decode("utf-8")
                    document = validate_document(json.loads(line))
                    records.append((offset, document))
                except (UnicodeDecodeError, json.JSONDecodeError, InvalidDocumentError) as exc:
                    raise CorruptStorageError(
                        f"Invalid JSONL record at line {line_number}: {exc}"
                    ) from exc
        return records, digest.hexdigest()

    def read_document_at_offset(self, offset: int) -> Document:
        """Read one JSONL record at a byte offset returned by the binary scanner."""
        document, _ = self.read_document_at_offset_with_size(offset)
        return document

    def read_document_at_offset_with_size(self, offset: int) -> tuple[Document, int]:
        """Read a document at a byte offset and return the JSONL record size."""
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ValueError("A document offset must be a non-negative integer.")

        with self.lock, self.file_path.open("rb") as file:
            file.seek(offset)
            raw_line = file.readline()
        if not raw_line:
            raise CorruptStorageError(f"No document exists at byte offset {offset}.")
        try:
            document = validate_document(json.loads(raw_line.decode("utf-8")))
            return document, len(raw_line)
        except (UnicodeDecodeError, json.JSONDecodeError, InvalidDocumentError) as exc:
            raise CorruptStorageError(
                f"Invalid JSONL record at byte offset {offset}: {exc}"
            ) from exc

    def scan_documents_with_stats(
        self, field_name: str, value: Any
    ) -> tuple[list[Document], int, int]:
        """Scan JSONL and report matching documents, records, and bytes read."""
        matches: list[Document] = []
        documents_examined = 0
        bytes_read = 0
        with self.lock, self.file_path.open("rb") as file:
            line_number = 0
            while True:
                raw_line = file.readline()
                if not raw_line:
                    break
                line_number += 1
                bytes_read += len(raw_line)
                if not raw_line.strip():
                    continue
                try:
                    document = validate_document(json.loads(raw_line.decode("utf-8")))
                except (UnicodeDecodeError, json.JSONDecodeError, InvalidDocumentError) as exc:
                    raise CorruptStorageError(
                        f"Invalid JSONL record at line {line_number}: {exc}"
                    ) from exc

                documents_examined += 1
                if document.get(field_name) == value:
                    matches.append(document)
                    if field_name == "_id":
                        break
        return matches, documents_examined, bytes_read

    def append_document(self, document: Document) -> None:
        """Append one valid document and a newline to the JSONL file."""
        normalized = validate_document(document)
        line = json.dumps(
            normalized,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
        with self.lock, self.file_path.open("a", encoding="utf-8", newline="\n") as file:
            file.write(line + "\n")
            file.flush()

    def replace_documents(self, documents: Iterable[Document]) -> None:
        """Replace the file contents after validating every document."""
        normalized = [validate_document(document) for document in documents]
        contents = "".join(
            json.dumps(
                document,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            )
            + "\n"
            for document in normalized
        )
        temporary_path = self.file_path.with_name(self.file_path.name + ".tmp")
        with self.lock:
            try:
                with temporary_path.open("w", encoding="utf-8", newline="\n") as file:
                    file.write(contents)
                    file.flush()
                temporary_path.replace(self.file_path)
            finally:
                if temporary_path.exists():
                    temporary_path.unlink()
