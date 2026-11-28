import json

import pytest

from app.engine import IndexNotFoundError, JsonlCollection, JsonlStorage


def make_collection(tmp_path, documents=()):
    storage = JsonlStorage(tmp_path / "documents.jsonl")
    if documents:
        storage.replace_documents(documents)
    return JsonlCollection(storage)


def test_index_is_built_for_existing_documents(tmp_path):
    collection = make_collection(
        tmp_path,
        [
            {"_id": "user-1", "city": "Rennes"},
            {"_id": "user-2", "city": "Bordeaux"},
        ],
    )

    collection.create_index("city")

    index_file = tmp_path / "indexes" / "field_city_index.json"
    payload = json.loads(index_file.read_text(encoding="utf-8"))
    assert payload["field"] == "city"
    assert collection.find_by("city", "Rennes") == [
        {"_id": "user-1", "city": "Rennes"}
    ]


def test_id_index_is_created_by_default(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "name": "Arwa"}])

    assert (tmp_path / "indexes" / "id_index.json").exists()
    assert collection.find_by("_id", "user-1") == [
        {"_id": "user-1", "name": "Arwa"}
    ]


def test_search_for_nonexistent_value_returns_empty_list(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")

    assert collection.find_by("city", "Lyon") == []


def test_search_requires_an_index_for_the_field(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])

    with pytest.raises(IndexNotFoundError):
        collection.find_by("city", "Rennes")


def test_multiple_documents_can_share_an_indexed_value(tmp_path):
    collection = make_collection(
        tmp_path,
        [
            {"_id": "user-1", "city": "Rennes"},
            {"_id": "user-2", "city": "Rennes"},
            {"_id": "user-3", "city": "Bordeaux"},
        ],
    )
    collection.create_index("city")

    assert [doc["_id"] for doc in collection.find_by("city", "Rennes")] == [
        "user-1",
        "user-2",
    ]


def test_create_after_index_creation_updates_index(tmp_path):
    collection = make_collection(tmp_path)
    collection.create_index("city")

    collection.create({"_id": "user-1", "city": "Rennes"})

    assert collection.find_by("city", "Rennes") == [
        {"_id": "user-1", "city": "Rennes"}
    ]
    assert collection.find_by("_id", "user-1") == [
        {"_id": "user-1", "city": "Rennes"}
    ]


def test_update_moves_document_between_index_values(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")

    collection.update("user-1", {"city": "Bordeaux"})

    assert collection.find_by("city", "Rennes") == []
    assert collection.find_by("city", "Bordeaux") == [
        {"_id": "user-1", "city": "Bordeaux"}
    ]
    assert collection.find_by("_id", "user-1") == [
        {"_id": "user-1", "city": "Bordeaux"}
    ]


def test_delete_removes_index_entry_and_preserves_other_documents(tmp_path):
    collection = make_collection(
        tmp_path,
        [
            {"_id": "user-1", "city": "Rennes"},
            {"_id": "user-2", "city": "Rennes"},
        ],
    )
    collection.create_index("city")

    collection.delete("user-1")

    assert collection.find_by("city", "Rennes") == [
        {"_id": "user-2", "city": "Rennes"}
    ]
    assert collection.storage.read_documents() == [
        {"_id": "user-2", "city": "Rennes"}
    ]
    assert collection.find_by("_id", "user-1") == []


def test_stale_index_is_rebuilt_when_collection_restarts(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")
    old_digest = json.loads(
        (tmp_path / "indexes" / "field_city_index.json").read_text(encoding="utf-8")
    )["data_sha256"]
    collection.storage.replace_documents(
        [
            {"_id": "user-1", "city": "Bordeaux"},
            {"_id": "user-2", "city": "Rennes"},
        ]
    )

    restarted = JsonlCollection(JsonlStorage(tmp_path / "documents.jsonl"))

    payload = json.loads(
        (tmp_path / "indexes" / "field_city_index.json").read_text(encoding="utf-8")
    )
    assert payload["data_sha256"] != old_digest
    assert restarted.find_by("city", "Rennes") == [
        {"_id": "user-2", "city": "Rennes"}
    ]


def test_valid_persistent_index_is_loaded_after_restart(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")
    index_path = tmp_path / "indexes" / "field_city_index.json"
    original_index = index_path.read_bytes()

    restarted = JsonlCollection(JsonlStorage(tmp_path / "documents.jsonl"))

    assert restarted.find_by("city", "Rennes") == [
        {"_id": "user-1", "city": "Rennes"}
    ]
    assert index_path.read_bytes() == original_index


def test_manual_rebuild_includes_documents_written_to_storage(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")
    collection.storage.append_document({"_id": "user-2", "city": "Lyon"})

    collection.rebuild_indexes("city")

    assert collection.find_by("city", "Lyon") == [
        {"_id": "user-2", "city": "Lyon"}
    ]


def test_search_detects_external_data_change_and_refreshes_indexes(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")
    collection.storage.append_document({"_id": "user-2", "city": "Lyon"})

    assert collection.find_by("city", "Lyon") == [
        {"_id": "user-2", "city": "Lyon"}
    ]


def test_utf8_byte_offsets_point_to_the_correct_documents(tmp_path):
    documents = [
        {"_id": "user-é", "name": "東京", "city": "Rennes"},
        {"_id": "user-2", "name": "Zoë", "city": "Rennes"},
    ]
    collection = make_collection(tmp_path, documents)
    collection.create_index("_id")
    collection.create_index("city")
    index_payload = json.loads(
        (tmp_path / "indexes" / "id_index.json").read_text(encoding="utf-8")
    )
    first_line = json.dumps(
        documents[0], ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8") + b"\n"
    expected_second_offset = len(first_line)

    assert index_payload["entries"]["user-2"] == expected_second_offset
    assert collection.find_by("_id", "user-2") == [documents[1]]
    assert collection.find_by("city", "Rennes") == documents


def test_indexed_results_match_sequential_scan(tmp_path):
    documents = [
        {"_id": "user-1", "city": "Rennes"},
        {"_id": "user-2", "city": "Bordeaux"},
        {"_id": "user-3", "city": "Rennes"},
    ]
    collection = make_collection(tmp_path, documents)
    collection.create_index("city")

    assert collection.find_by("city", "Rennes") == collection.find_by_scan(
        "city", "Rennes"
    )


def test_corrupted_index_file_is_rebuilt_from_jsonl(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")
    index_path = tmp_path / "indexes" / "field_city_index.json"
    index_path.write_text("not-json", encoding="utf-8")

    restarted = JsonlCollection(JsonlStorage(tmp_path / "documents.jsonl"))

    assert restarted.find_by("city", "Rennes") == [
        {"_id": "user-1", "city": "Rennes"}
    ]


def test_index_with_invalid_content_checksum_is_rebuilt(tmp_path):
    collection = make_collection(tmp_path, [{"_id": "user-1", "city": "Rennes"}])
    collection.create_index("city")
    index_path = tmp_path / "indexes" / "field_city_index.json"
    payload = json.loads(index_path.read_text(encoding="utf-8"))
    payload["entries"] = {}
    index_path.write_text(json.dumps(payload), encoding="utf-8")

    restarted = JsonlCollection(JsonlStorage(tmp_path / "documents.jsonl"))

    assert restarted.find_by("city", "Rennes") == [
        {"_id": "user-1", "city": "Rennes"}
    ]
