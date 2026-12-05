"""Convert the supplied Stack Exchange Users.xml table into MiniDocDB."""

import json
from pathlib import Path
import xml.etree.ElementTree as ET

from app.engine import PartitionedCollection

SOURCE_FILE = Path("data/data/movies-stackexchange/Users.xml")
OUTPUT_DIRECTORY = Path("data/imported/users")
PARTITION_COUNT = 4


def main() -> None:
    """Stream Users.xml to JSONL, then let MiniDocDB partition and index it."""
    if not SOURCE_FILE.is_file():
        raise SystemExit(f"Could not find the input file: {SOURCE_FILE}")

    output_directory = OUTPUT_DIRECTORY
    jsonl_path = output_directory / "documents.jsonl"
    manifest_path = output_directory / "partitions" / "manifest.json"
    if jsonl_path.exists() or manifest_path.exists():
        raise SystemExit(
            f"The output collection already exists: {output_directory}. "
            "Choose a new output directory before importing again."
        )

    output_directory.mkdir(parents=True, exist_ok=True)
    temporary_path = output_directory / "documents.jsonl.tmp"
    imported_count = 0

    try:
        with SOURCE_FILE.open("rb") as source, temporary_path.open(
            "w", encoding="utf-8", newline="\n"
        ) as destination:
            events = ET.iterparse(source, events=("start", "end"))
            _, root = next(events)
            for event, element in events:
                if event != "end" or element.tag != "row":
                    continue

                attributes = dict(element.attrib)
                document_id = attributes.pop("Id", None)
                if not document_id:
                    raise ValueError("A Users.xml row is missing its Id attribute.")

                document = {"_id": document_id, **attributes}
                destination.write(
                    json.dumps(
                        document,
                        ensure_ascii=False,
                        allow_nan=False,
                        separators=(",", ":"),
                    )
                    + "\n"
                )
                imported_count += 1
                element.clear()
                root.clear()

        temporary_path.replace(jsonl_path)
    except Exception:
        if temporary_path.exists():
            temporary_path.unlink()
        raise

    collection = PartitionedCollection(
        output_directory,
        partition_count=PARTITION_COUNT,
    )
    collection.create_index("DisplayName")
    print(f"Imported {imported_count} users into {output_directory}.")
    print(f"Partition counts: {collection.partition_counts()}")
    print("The DisplayName index is ready for searching.")


if __name__ == "__main__":
    main()
