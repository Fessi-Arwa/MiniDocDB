# MiniDocDB

MiniDocDB is an academic document database implemented directly on the filesystem.
The current implementation covers Phase 1: JSON Lines storage and basic CRUD.

## Phase 1 rules

- Each collection is stored in a UTF-8 `.jsonl` file, with one JSON object per line.
- Every document must provide a unique, non-empty string `_id`.
- IDs are not generated automatically. Duplicate IDs are rejected.
- Updates merge supplied fields into the existing document and preserve `_id`.
- Reads, updates, and deletes of unknown IDs raise `DocumentNotFoundError`.
- Invalid JSON values are rejected. Corrupt records in an existing file raise
  `CorruptStorageError` and report the line number.
- No database engine, ORM, or external storage library is used.

## Use the engine

```python
from pathlib import Path

from app.engine import JsonlCollection, JsonlStorage

collection = JsonlCollection(JsonlStorage(Path("data/documents.jsonl")))
collection.create({"_id": "user-001", "name": "Arwa", "age": 22})
user = collection.read("user-001")
collection.update("user-001", {"age": 23})
collection.delete("user-001")
```

The engine uses sequential scans to find documents. To measure the linear-scan
baseline, `read_with_stats` returns the document and the number of records
inspected:

```python
user, documents_read = collection.read_with_stats("user-001")
print(f"Records inspected: {documents_read}")
```

Updates and deletes rewrite the JSONL file through a temporary file and atomic
replacement. Indexes, partitioning, networking, replication, containers, and
Kubernetes are not part of this phase.

## Verify

Activate the project virtual environment, then run:

```powershell
python -m pytest -v
ruff check app tests
```
