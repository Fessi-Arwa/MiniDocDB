"""Compare sequential JSONL scans with deterministic hash partition scans.

Run from the repository root with ``python -m benchmarks.benchmark_partition``.
The benchmark writes its generated files to a temporary directory and removes
them automatically when it exits.
"""

from collections.abc import Callable
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from app.engine import JsonlStorage, PartitionedCollection

SIZES = (1_000, 10_000, 100_000)
PARTITION_COUNT = 8
REPETITIONS = 5


def build_documents(count: int) -> list[dict[str, object]]:
    """Create deterministic documents with a rare city search value."""
    return [
        {
            "_id": f"user-{number:06d}",
            "name": f"User {number}",
            "city": "Rennes" if number % 100 == 0 else "Bordeaux",
            "age": 18 + number % 60,
        }
        for number in range(count)
    ]


def measure(
    search: Callable[[], tuple[list[dict[str, object]], int, int]],
) -> tuple[float, int, int, int]:
    """Return median milliseconds, match count, records, and bytes read."""
    elapsed: list[float] = []
    match_count = records_read = bytes_read = 0
    for _ in range(REPETITIONS):
        started = perf_counter()
        matches, records, byte_count = search()
        elapsed.append((perf_counter() - started) * 1000)
        match_count, records_read, bytes_read = len(matches), records, byte_count
    return median(elapsed), match_count, records_read, bytes_read


def main() -> None:
    """Benchmark full scans and partition-key routed scans at three sizes."""
    print(
        "size,query,strategy,files_examined,matches,records_read,bytes_read,"
        "median_ms"
    )
    with TemporaryDirectory(prefix="minidocdb-partition-benchmark-") as temporary:
        root = Path(temporary)
        for count in SIZES:
            documents = build_documents(count)
            data_directory = root / str(count)
            data_directory.mkdir()
            baseline = JsonlStorage(data_directory / "documents.jsonl")
            baseline.replace_documents(documents)
            partitioned = PartitionedCollection(
                data_directory, partition_count=PARTITION_COUNT
            )

            city_query = lambda baseline=baseline: baseline.scan_documents_with_stats(
                "city", "Rennes"
            )
            city_ms, matches, records, byte_count = measure(city_query)
            print(
                f"{count},city=Rennes,sequential,1,{matches},{records},"
                f"{byte_count},{city_ms:.3f}"
            )
            def partition_city_scan(partitioned=partitioned):
                results, stats = partitioned.find_by_scan_with_stats(
                    {"city": "Rennes"}
                )
                return results, stats.documents_examined, stats.bytes_read

            city_ms, matches, records, byte_count = measure(partition_city_scan)
            print(
                f"{count},city=Rennes,partition-fanout,{PARTITION_COUNT},"
                f"{matches},{records},{byte_count},{city_ms:.3f}"
            )

            target_id = documents[-1]["_id"]
            id_query = lambda baseline=baseline, target_id=target_id: baseline.scan_documents_with_stats(
                "_id", target_id
            )
            id_ms, matches, records, byte_count = measure(id_query)
            print(
                f"{count},_id=last,sequential,1,{matches},{records},"
                f"{byte_count},{id_ms:.3f}"
            )
            def partition_id_scan(partitioned=partitioned, target_id=target_id):
                results, stats = partitioned.find_by_scan_with_stats(
                    {"_id": target_id}
                )
                return results, stats.documents_examined, stats.bytes_read

            id_ms, matches, records, byte_count = measure(partition_id_scan)
            print(
                f"{count},_id=last,partition-routed,1,{matches},"
                f"{records},{byte_count},{id_ms:.3f}"
            )


if __name__ == "__main__":
    main()
