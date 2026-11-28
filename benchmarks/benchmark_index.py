"""Compare full JSONL scans with persistent offset-index searches."""

import json
import statistics
import tempfile
from pathlib import Path
from time import perf_counter

from app.engine import JsonlCollection, JsonlStorage

DATASET_SIZES = (1_000, 10_000, 100_000)
REPETITIONS = 5
TARGET_CITY = "Rennes"


def benchmark_size(document_count: int) -> dict[str, float | int]:
    """Build one data set and measure both searches against the same target."""
    with tempfile.TemporaryDirectory(prefix="minidocdb-benchmark-") as directory:
        data_path = Path(directory) / "documents.jsonl"
        storage = JsonlStorage(data_path)
        documents = [
            {
                "_id": f"user-{index}",
                "name": f"Utilisateur {index}",
                "city": TARGET_CITY if index == document_count - 1 else "Bordeaux",
            }
            for index in range(document_count)
        ]
        storage.replace_documents(documents)
        collection = JsonlCollection(storage)
        collection.create_index("city")

        scan_times: list[float] = []
        indexed_times: list[float] = []
        for _ in range(REPETITIONS):
            started = perf_counter()
            scan_results = collection.find_by_scan("city", TARGET_CITY)
            scan_times.append(perf_counter() - started)

            started = perf_counter()
            indexed_results = collection.find_by("city", TARGET_CITY)
            indexed_times.append(perf_counter() - started)

        if scan_results != indexed_results or len(indexed_results) != 1:
            raise AssertionError("Indexed and sequential search results differ.")

        target_line = (
            json.dumps(
                documents[-1], ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
            + b"\n"
        )
        index_path = data_path.parent / "indexes" / "field_city_index.json"
        return {
            "documents": document_count,
            "scan_ms": statistics.mean(scan_times) * 1000,
            "indexed_ms": statistics.mean(indexed_times) * 1000,
            "scan_docs": document_count,
            "indexed_docs": len(indexed_results),
            "scan_bytes": data_path.stat().st_size,
            "indexed_bytes": len(target_line),
            "index_bytes": index_path.stat().st_size,
        }


def main() -> None:
    """Run all configured sizes and print a reproducible results table."""
    print(f"Target: city == {TARGET_CITY!r}; repetitions: {REPETITIONS}")
    print(
        "documents | scan ms | indexed ms | scan docs | indexed docs | "
        "scan JSONL bytes | indexed JSONL bytes | city index bytes"
    )
    for size in DATASET_SIZES:
        result = benchmark_size(size)
        print(
            "{documents:9d} | {scan_ms:7.3f} | {indexed_ms:10.3f} | "
            "{scan_docs:9d} | {indexed_docs:12d} | {scan_bytes:15d} | "
            "{indexed_bytes:18d} | {index_bytes:16d}".format(**result)
        )


if __name__ == "__main__":
    main()
