# MiniDocDB

MiniDocDB is an academic document database implemented directly on the filesystem.
The current implementation covers Phase 1 (JSON Lines storage and CRUD),
Phase 2 (custom persistent indexes with byte offsets), and Phase 3 (hash-based
partitioning over multiple JSONL files).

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

## Hash partitioning

`PartitionedCollection` stores a collection in multiple JSONL files and uses the
document `_id` as its partition key. The partition is selected with
`SHA-256(_id) % partition_count`; the standard library's randomized `hash()` is
not used, so an ID routes to the same partition after a restart. The default is
four partitions, and the count must be at least two.

```python
from pathlib import Path

from app.engine import PartitionedCollection

collection = PartitionedCollection(Path("data"), partition_count=4)
collection.create({"_id": "user-006", "name": "Nora", "city": "Rennes"})
user = collection.read("user-006")
collection.update("user-006", {"city": "Lyon"})
rennes_users = collection.find_by("city", "Rennes")
collection.delete("user-006")
```

Partition files are named `data/partitions/partition_0.jsonl` through
`partition_3.jsonl`. `data/partitions/manifest.json` records the count, key,
algorithm, and metadata version. The count cannot be changed after initial
creation because doing so would route existing IDs differently. On first
startup, if `data/documents.jsonl` exists, its documents are copied into the
selected partition files. The original file is retained as a migration backup;
subsequent partitioned CRUD writes update only partition files.

Per-partition indexes share `data/indexes/`: for example, `index_0.json` stores
the ID index for partition 0 and `index_0_field_city_index.json` stores its
city index. `create_index("city")` creates the field index in each partition.
When migrating from the single-file collection, any existing top-level field
indexes are detected and rebuilt separately for each partition.
CRUD writes refresh indexes for the affected partition. A query containing
`_id` can be routed to one partition. A query on another field must search all
partitions (fanout); a field index can reduce the work inside each partition,
but it cannot identify which hash partition contains a given city.

The three common partitioning strategies are range partitioning (values fall
into ordered ranges), list/value partitioning (chosen values map to specific
partitions), and hash partitioning (a hash function distributes keys). This
phase implements hash partitioning only. Hash partitioning spreads IDs but is
not suitable for range queries and does not avoid fanout for searches that do
not contain `_id`.

## Import the supplied Users.xml sample

The Stack Exchange XML export is sample input; MiniDocDB itself stores JSONL.
From the repository root, convert the `Users.xml` table and import it into its
own partitioned collection:

```powershell
python -m app.tools.import_users
```

The script streams the XML rows, uses each row's `Id` as `_id`, writes one JSON
document per line, then opens the collection with four partitions and creates
an index on `DisplayName`. The imported collection is written under
`data/imported/users/` and is ignored by Git. The original XML file is not
modified. Start with this one table; the other XML tables can be imported
separately if needed.

To inspect an imported user through the HTTP API, point the local server at
that collection and start it on port `8010`:

```powershell
$env:MINIDOCDB_DATA_DIR = "data/imported/users"
python -m uvicorn app.main:app --port 8010
```

In another PowerShell window, fetch the sample Community user:

```powershell
Invoke-RestMethod http://localhost:8010/documents/-1
```

`partition_counts()` reports each partition's document count. For diagnostic
searches, `find_with_stats(query)` reports partitions examined, candidate
documents examined, and bytes read from JSONL. `find_by_scan_with_stats` offers
the same routing without secondary indexes. Results from a multi-partition
query are grouped by partition; no global insertion order is promised.

```python
user, documents_read = collection.read_with_stats("user-001")
print(f"Records inspected: {documents_read}")
```

## HTTP API and Docker

The FastAPI application exposes the partitioned collection over HTTP. Its data
directory defaults to `data/` when run locally. In Docker it is `/data`; mount
a Docker volume there so JSONL files, indexes, and the partition manifest live
outside the disposable container layer.

From the repository root, build and start the service with Docker Compose:

```powershell
docker compose up --build -d
```

Compose publishes the API on <http://localhost:8000> and mounts the named
`minidocdb-data` volume at `/data`. The interactive API documentation is at
<http://localhost:8000/docs>.

Available endpoints:

- `GET /health` checks that the application started.
- `POST /documents` creates a document. The JSON body is the document itself.
- `GET /documents/{id}` reads a document.
- `PATCH /documents/{id}` merges the JSON fields in the request body.
- `DELETE /documents/{id}` deletes a document.
- `POST /indexes` creates an index, with a body such as `{"field":"city"}`.
- `POST /search` searches, with a body such as `{"query":{"city":"Rennes"}}`.

For example, in PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8000/documents `
  -ContentType "application/json" `
  -Body '{"_id":"user-001","name":"Arwa","city":"Rennes"}'
Invoke-RestMethod -Method Get -Uri http://localhost:8000/documents/user-001
```

To check persistence, stop and remove the container, then start it again:

```powershell
docker compose down
docker compose up -d
Invoke-RestMethod -Method Get -Uri http://localhost:8000/documents/user-001
```

The named volume remains when `docker compose down` removes the container. Do
not use `docker compose down --volumes` when you want to keep the data; that
command deletes the named volume as well. The partition count defaults to four
and is set when the collection is first initialized. Keep it unchanged when
restarting with the same volume.

## Continuous integration

The GitHub Actions workflow in `.github/workflows/ci.yml` runs the Python test
suite on every push and pull request. When the tests pass, it builds the Docker
image on a GitHub-hosted runner. The image is loaded into that runner for the
job and is not pushed to a container registry.

## Replication between two instances

`compose.replication.yaml` starts two independent MiniDocDB instances with
separate persistent volumes. Node A is the write primary; Node B forwards writes
to A and keeps a replica. A write sent to either HTTP port is applied by A and
then sent to B. If B is offline, A keeps the committed data; B copies a complete
snapshot from A when it starts and becomes ready. `GET /health` reports each
node's role and whether its initial synchronization has completed.

Start the pair with:

```powershell
docker compose -f compose.replication.yaml up --build -d
```

Node A is available on port `8000`; Node B is available on port `8001`. For
example, write through Node B and read the same document from both nodes:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8001/documents `
  -ContentType "application/json" `
  -Body '{"_id":"replica-check","value":1}'
Invoke-RestMethod http://localhost:8000/documents/replica-check
Invoke-RestMethod http://localhost:8001/documents/replica-check
```

To check recovery, stop Node B, write a document through Node A, then start Node
B again. Wait until `/health` reports `replication_ready: true`, then read the
document from B:

```powershell
docker compose -f compose.replication.yaml stop node-b
Invoke-RestMethod -Method Post -Uri http://localhost:8000/documents `
  -ContentType "application/json" `
  -Body '{"_id":"recovery-check","value":2}'
docker compose -f compose.replication.yaml start node-b
do {
  Start-Sleep -Seconds 1
  try {
    $replicaHealth = Invoke-RestMethod http://localhost:8001/health
  } catch {
    $replicaHealth = $null
  }
} until ($replicaHealth -and $replicaHealth.replication_ready)
Invoke-RestMethod http://localhost:8001/documents/recovery-check
```

The nodes keep their data in separate named volumes. `docker compose down`
preserves those volumes; `docker compose down --volumes` deletes them. This
academic setup uses one primary, so reads remain available from the replica
when A is stopped, while writes require A to be available. The instances do not
elect a new primary automatically.

## Kubernetes deployment

`k8s/minidocdb.yaml` deploys the primary and replica into the `minidocdb`
namespace. Separate persistent volume claims hold each node's data, and pod
anti-affinity places the two instances on different Kubernetes nodes. The
manifests use the `standard` storage class available in the local `kind-cours`
cluster. The replica's readiness probe stays closed until it has synchronized
from the primary.

Build the image and load it into every node of the Kind cluster:

```powershell
docker build -t minidocdb:local .
kind load docker-image minidocdb:local --name cours
```

Deploy and wait for both pods and persistent volume claims:

```powershell
kubectl --context kind-cours apply -f k8s/minidocdb.yaml
kubectl --context kind-cours -n minidocdb get pods -o wide -w
```

The `-o wide` output shows which worker runs each pod. In separate PowerShell
windows, forward the services to localhost:

If the Compose replication pair is still running, stop its containers first to
release host ports `8000` and `8001` (the named data volumes are preserved):

```powershell
docker compose -f compose.replication.yaml down
```

```powershell
kubectl --context kind-cours -n minidocdb port-forward service/minidocdb-primary 8000:8000
```

```powershell
kubectl --context kind-cours -n minidocdb port-forward service/minidocdb-replica 8001:8000
```

The same HTTP checks from the Docker Compose replication section can then be
used against ports `8000` and `8001`.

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
python -m benchmarks.benchmark_partition
```

The benchmark uses the same data and target (`city == "Rennes"`) for both
strategies, with five search repetitions per size. On the development Windows
environment with Python 3.10.5, the measured median query times were:

| Documents | Sequential scan | Indexed lookup | Scan records read | Indexed records read | JSONL bytes: scan / indexed | City index bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 6.997 ms | 0.254 ms | 1,000 | 1 | 61,778 / 60 | 6,051 |
| 10,000 | 65.864 ms | 0.286 ms | 10,000 | 1 | 637,778 / 62 | 68,453 |
| 100,000 | 663.656 ms | 0.470 ms | 100,000 | 1 | 6,577,778 / 64 | 782,964 |

These are measurements from one local run, not guarantees. They measure searches
after the index has been loaded into memory; index construction and startup
verification are excluded. The indexed byte count covers the matching JSONL line,
not the already loaded index structure in memory.

The partition benchmark generates identical JSONL datasets for a single-file
baseline and the partitioned collection, with 1,000, 10,000, and 100,000
documents. It reports the median of five runs, files/partitions examined,
matching documents, records examined, JSONL bytes read, and elapsed time. A
search for `city == "Rennes"` visits every partition (fanout); a search for the
last `_id` visits only its routed partition. Timings vary by machine and file
cache state, so record and byte counts show the work more reliably than one
timing. Partition creation and migration are excluded from query timings.

One local run on Python 3.10.5 produced these scan measurements:

| Documents | City scan ms: flat / partitioned | ID scan ms: flat / partitioned | ID records examined: flat / partitioned |
| ---: | ---: | ---: | ---: |
| 1,000 | 7.491 / 8.051 | 7.087 / 1.006 | 1,000 / 126 |
| 10,000 | 70.868 / 70.062 | 69.533 / 8.643 | 10,000 / 1,245 |
| 100,000 | 693.962 / 700.094 | 696.306 / 88.892 | 100,000 / 12,418 |

These figures show the expected trade-off: a non-key city search still reads
every document across all partitions, while an ID lookup reads only its shard.
They are illustrative single-machine measurements, not performance guarantees.

Partitioning is a local, single-process academic engine. Its in-memory locks do
not coordinate separate processes, filesystem failures can interrupt a
multi-file migration, and each CRUD write currently rewrites its entire
partition and rebuilds that partition's indexes. The manifest detects missing
files or documents in the wrong partition, but it is not a transaction log or
backup system.
