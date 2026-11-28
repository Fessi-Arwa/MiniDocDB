import hashlib
import json

import pytest

from app.engine import (
    DocumentNotFoundError,
    JsonlCollection,
    JsonlStorage,
    PartitionConfigurationError,
    PartitionedCollection,
    PartitionMetadataError,
)


def make_documents(count):
    return [
        {
            "_id": f"doc-{index}",
            "name": f"User {index}",
            "city": "Rennes" if index % 3 == 0 else "Bordeaux",
            "age": 20 + index % 5,
        }
        for index in range(count)
    ]


def make_collection(tmp_path, count=12, partition_count=4):
    JsonlStorage(tmp_path / "documents.jsonl").replace_documents(
        make_documents(count)
    )
    return PartitionedCollection(tmp_path, partition_count=partition_count)


def sort_documents(documents):
    return sorted(documents, key=lambda document: document["_id"])


def test_hash_partition_assignment_is_stable_and_matches_sha256(tmp_path):
    collection = make_collection(tmp_path)
    document_id = "doc-7"
    digest = hashlib.sha256(document_id.encode("utf-8")).digest()
    expected = int.from_bytes(digest, byteorder="big") % 4

    assert collection.partition_for(document_id) == expected
    assert PartitionedCollection(tmp_path, partition_count=4).partition_for(
        document_id
    ) == expected


def test_legacy_jsonl_documents_are_distributed_without_deleting_source(tmp_path):
    documents = make_documents(20)
    legacy_path = tmp_path / "documents.jsonl"
    JsonlStorage(legacy_path).replace_documents(documents)

    collection = PartitionedCollection(tmp_path, partition_count=4)

    partitioned_documents = [
        document
        for partition in range(4)
        for document in collection.collections[partition].storage.read_documents()
    ]
    nonempty_files = sum(
        count > 0 for count in collection.partition_counts().values()
    )
    assert sorted(doc["_id"] for doc in partitioned_documents) == sorted(
        doc["_id"] for doc in documents
    )
    assert nonempty_files > 1
    assert JsonlStorage(legacy_path).read_documents() == documents
    assert (tmp_path / "partitions" / "manifest.json").exists()


def test_partition_files_and_id_indexes_are_created(tmp_path):
    make_collection(tmp_path)

    for partition_id in range(4):
        assert (
            tmp_path / "partitions" / f"partition_{partition_id}.jsonl"
        ).exists()
        assert (tmp_path / "indexes" / f"index_{partition_id}.json").exists()


def test_id_query_reads_only_its_own_partition(tmp_path):
    collection = make_collection(tmp_path)
    document_id = "doc-8"

    results, stats = collection.find_with_stats({"_id": document_id})

    assert results == [make_documents(12)[8]]
    assert stats.partitions_examined == 1
    assert stats.documents_examined == 1
    assert stats.bytes_read > 0


def test_query_without_partition_key_searches_all_partitions(tmp_path):
    collection = make_collection(tmp_path)
    expected = [doc for doc in make_documents(12) if doc["city"] == "Rennes"]

    results, stats = collection.find_by_scan_with_stats({"city": "Rennes"})

    assert sort_documents(results) == sort_documents(expected)
    assert stats.partitions_examined == 4
    assert stats.documents_examined == 12


def test_secondary_index_is_created_and_kept_consistent_per_partition(tmp_path):
    collection = make_collection(tmp_path)
    collection.create_index("city")

    assert sort_documents(collection.find_by("city", "Rennes")) == sort_documents([
        doc for doc in make_documents(12) if doc["city"] == "Rennes"
    ])
    for partition_id in range(4):
        assert (
            tmp_path
            / "indexes"
            / f"index_{partition_id}_field_city_index.json"
        ).exists()


def test_existing_flat_field_indexes_are_rebuilt_for_each_partition(tmp_path):
    JsonlStorage(tmp_path / "documents.jsonl").replace_documents(make_documents(12))
    legacy_collection = JsonlCollection(
        JsonlStorage(tmp_path / "documents.jsonl")
    )
    legacy_collection.create_index("city")
    legacy_collection.create_index("age")

    collection = PartitionedCollection(tmp_path, partition_count=4)

    assert sort_documents(collection.find_by("city", "Rennes")) == sort_documents(
        [doc for doc in make_documents(12) if doc["city"] == "Rennes"]
    )
    for partition_id in range(4):
        assert (
            tmp_path
            / "indexes"
            / f"index_{partition_id}_field_city_index.json"
        ).exists()
        assert (
            tmp_path
            / "indexes"
            / f"index_{partition_id}_field_age_index.json"
        ).exists()


def test_crud_routes_and_updates_correct_partition_indexes(tmp_path):
    collection = make_collection(tmp_path)
    collection.create_index("city")
    document = {"_id": "new-user", "name": "Mina", "city": "Lyon", "age": 30}
    partition_id = collection.partition_for(document["_id"])

    collection.create(document)
    assert collection.read("new-user") == document
    assert collection.partition_counts()[partition_id] > 0

    collection.update("new-user", {"city": "Rennes", "age": 31})
    assert collection.find_by("city", "Lyon") == []
    assert sort_documents(collection.find_by("city", "Rennes")) == sort_documents(
        [
            doc
            for doc in [
                *make_documents(12),
                {**document, "city": "Rennes", "age": 31},
            ]
            if doc["city"] == "Rennes"
        ]
    )

    collection.delete("new-user")
    with pytest.raises(DocumentNotFoundError):
        collection.read("new-user")


def test_multi_field_query_uses_partition_key_to_route_once(tmp_path):
    collection = make_collection(tmp_path)
    document = make_documents(12)[6]

    results, stats = collection.find_with_stats(
        {"city": document["city"], "_id": document["_id"]}
    )

    assert results == [document]
    assert stats.partitions_examined == 1


def test_custom_partition_indexes_survive_restart(tmp_path):
    collection = make_collection(tmp_path)
    collection.create_index("city")

    restarted = PartitionedCollection(tmp_path, partition_count=4)

    assert sort_documents(restarted.find_by("city", "Rennes")) == sort_documents([
        doc for doc in make_documents(12) if doc["city"] == "Rennes"
    ])


def test_partition_count_cannot_change_after_initialization(tmp_path):
    make_collection(tmp_path, partition_count=4)

    with pytest.raises(PartitionConfigurationError, match="does not match"):
        PartitionedCollection(tmp_path, partition_count=3)


def test_missing_partition_file_is_reported(tmp_path):
    make_collection(tmp_path)
    (tmp_path / "partitions" / "partition_2.jsonl").unlink()

    with pytest.raises(PartitionMetadataError, match="missing"):
        PartitionedCollection(tmp_path, partition_count=4)


def test_manifest_records_hash_strategy_and_key(tmp_path):
    make_collection(tmp_path)
    manifest = json.loads(
        (tmp_path / "partitions" / "manifest.json").read_text(encoding="utf-8")
    )

    assert manifest == {
        "version": 1,
        "partition_count": 4,
        "partition_key": "_id",
        "strategy": "sha256",
    }


def test_non_object_manifest_is_reported_as_metadata_error(tmp_path):
    make_collection(tmp_path)
    (tmp_path / "partitions" / "manifest.json").write_text("[]", encoding="utf-8")

    with pytest.raises(PartitionMetadataError, match="JSON object"):
        PartitionedCollection(tmp_path, partition_count=4)
