# MiniDocDB

MiniDocDB is an academic document database implemented directly on the filesystem.
The current implementation covers Phase 1 (JSON Lines storage and CRUD) and
Phase 2 (custom persistent indexes with byte offsets).

## Phase 1 rules

- Each collection is stored in a UTF-8 `.jsonl` file, with one JSON object per line.
- Every document must provide a unique, non-empty string `_id`.
- IDs are not generated automatically. Duplicate IDs are rejected.
- Updates merge supplied fields into the existing document and preserve `_id`.
- Reads, updates, and deletes of unknown IDs raise `DocumentNotFoundError`.
- Invalid JSON values are rejected. Corrupt records in an existing file raise
  `CorruptStorageError` and report the line number.
- No database engine, ORM, or external storage library is used.

## Custom indexes

An `_id` index is created automatically. Create additional top-level field indexes
before searching them:

```python
collection.create_index("city")
matches = collection.find_by("city", "Rennes")
collection.rebuild_indexes()  # Rebuild all registered indexes from JSONL.
```

Indexes are stored beside the data file in an `indexes/` directory. For example,
`data/documents.jsonl` uses `data/indexes/id_index.json` and
`data/indexes/field_city_index.json`. The `_id` index maps each ID to one byte
offset; other field indexes map a JSON-encoded value to a list of offsets, so
multiple documents can share a value. Offsets are collected using binary file
operations and therefore refer to UTF-8 byte positions rather than character
counts.

Each index records a SHA-256 digest of the JSONL file and a checksum of its own
contents. On startup, corrupt or stale index files are rebuilt from the data file.
The `_id` index is created automatically if missing; if a custom index file is
deleted, create that field's index again. CRUD writes replace the JSONL file
atomically and refresh every active index. If a process stops after the data
replacement but before index replacement, the old digest causes a rebuild when
the collection is reopened.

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

`read_with_stats` returns the document and number of records inspected by a
sequential `_id` lookup. `find_by_scan` provides a sequential baseline for
searches on other fields. Indexed searches seek directly to matching JSONL byte
offsets. Creating or updating a document currently rebuilds active indexes,
favoring simple consistency over write throughput. Indexes are limited to
top-level fields.

```python
user, documents_read = collection.read_with_stats("user-001")
print(f"Records inspected: {documents_read}")
```

## Verify

From the repository root, create and activate the virtual environment, install
dependencies, then run:

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pytest -v
ruff check app tests
python -m benchmarks.benchmark_index
```

The benchmark uses the same data and target (`city == "Rennes"`) for both
strategies, with five search repetitions per size. On the development Windows
environment with Python 3.10.5, the measured query averages were:

| Documents | Sequential scan | Indexed lookup | Scan records read | Indexed records read | JSONL bytes: scan / indexed |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 12.615 ms | 0.489 ms | 1,000 | 1 | 61,778 / 60 |
| 10,000 | 143.359 ms | 1.103 ms | 10,000 | 1 | 637,778 / 62 |
| 100,000 | 1,265.648 ms | 0.776 ms | 100,000 | 1 | 6,577,778 / 64 |

These are measurements from one local run, not guarantees. They measure searches
after the index has been loaded into memory; index construction and startup
verification are excluded. The indexed byte count covers the matching JSONL line,
not the already loaded index structure in memory.
