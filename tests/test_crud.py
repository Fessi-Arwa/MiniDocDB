import pytest

from app.engine.crud import JsonlCollection
from app.engine.storage import (
    DocumentNotFoundError,
    DuplicateDocumentError,
    InvalidDocumentError,
    JsonlStorage,
)


@pytest.fixture
def collection(tmp_path):
    return JsonlCollection(JsonlStorage(tmp_path / "documents.jsonl"))


def test_create_and_read_document(collection):
    inserted = collection.create({"_id": "user-1", "name": "Arwa"})

    assert inserted == {"_id": "user-1", "name": "Arwa"}
    assert collection.read("user-1") == inserted


def test_read_with_stats_counts_documents_examined(collection):
    documents = [
        {"_id": "first", "value": 1},
        {"_id": "middle", "value": 2},
        {"_id": "last", "value": 3},
    ]
    for document in documents:
        collection.create(document)

    assert collection.read_with_stats("first") == (documents[0], 1)
    assert collection.read_with_stats("middle") == (documents[1], 2)
    assert collection.read_with_stats("last") == (documents[2], 3)


def test_read_with_stats_missing_document_raises_not_found(collection):
    with pytest.raises(DocumentNotFoundError):
        collection.read_with_stats("missing")


def test_duplicate_identifier_is_rejected(collection):
    collection.create({"_id": "user-1", "name": "Arwa"})

    with pytest.raises(DuplicateDocumentError):
        collection.create({"_id": "user-1", "name": "Sara"})


def test_update_merges_fields_and_preserves_identifier(collection):
    collection.create({"_id": "user-1", "name": "Arwa", "age": 22})

    updated = collection.update("user-1", {"age": 23, "city": "Bordeaux"})

    assert updated == {
        "_id": "user-1",
        "name": "Arwa",
        "age": 23,
        "city": "Bordeaux",
    }
    assert collection.read("user-1") == updated


def test_update_rejects_identifier_change(collection):
    collection.create({"_id": "user-1", "name": "Arwa"})

    with pytest.raises(InvalidDocumentError, match="cannot be changed"):
        collection.update("user-1", {"_id": "user-2"})


def test_update_rejects_invalid_json_values(collection):
    collection.create({"_id": "user-1", "name": "Arwa"})

    with pytest.raises(InvalidDocumentError):
        collection.update("user-1", {"score": float("inf")})


def test_delete_removes_document(collection):
    collection.create({"_id": "user-1", "name": "Arwa"})

    collection.delete("user-1")

    with pytest.raises(DocumentNotFoundError):
        collection.read("user-1")


def test_missing_documents_are_reported(collection):
    with pytest.raises(DocumentNotFoundError):
        collection.read("missing")

    with pytest.raises(DocumentNotFoundError):
        collection.update("missing", {"name": "Nobody"})

    with pytest.raises(DocumentNotFoundError):
        collection.delete("missing")


def test_documents_survive_collection_reinitialization(tmp_path):
    file_path = tmp_path / "documents.jsonl"
    first_collection = JsonlCollection(JsonlStorage(file_path))
    first_collection.create({"_id": "persistent", "name": "Arwa"})

    restarted_collection = JsonlCollection(JsonlStorage(file_path))

    assert restarted_collection.read("persistent") == {
        "_id": "persistent",
        "name": "Arwa",
    }


def test_delete_from_empty_collection_reports_missing(collection):
    assert collection.storage.read_documents() == []
    with pytest.raises(DocumentNotFoundError):
        collection.delete("missing")
