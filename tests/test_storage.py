2import json

import pytest

from app.engine.storage import (
    CorruptStorageError,
    InvalidDocumentError,
    JsonlStorage,
)


def test_append_and_read_document(tmp_path):
    storage = JsonlStorage(tmp_path / "nested" / "documents.jsonl")
    document = {"_id": "user-1", "name": "Arwa", "city": "Bordeaux"}

    storage.append_document(document)

    assert storage.read_documents() == [document]
    assert (tmp_path / "nested" / "documents.jsonl").read_text(encoding="utf-8") == (
        json.dumps(document, ensure_ascii=False, separators=(",", ":")) + "\n"
    )


def test_documents_survive_storage_reinitialization(tmp_path):
    file_path = tmp_path / "documents.jsonl"
    JsonlStorage(file_path).append_document({"_id": "persisted", "value": 42})

    restarted_storage = JsonlStorage(file_path)

    assert restarted_storage.read_documents() == [{"_id": "persisted", "value": 42}]


def test_empty_file_returns_no_documents(tmp_path):
    storage = JsonlStorage(tmp_path / "documents.jsonl")

    assert storage.read_documents() == []


@pytest.mark.parametrize(
    "document",
    [
        [],
        {"name": "missing id"},
        {"_id": "  ", "name": "blank id"},
        {"_id": "bad-number", "value": float("nan")},
        {"_id": "not-json", "value": object()},
        {"_id": "bad-key", 1: "keys must be strings"},
        {"_id": "bad-tuple", "value": (1, 2)},
    ],
)
def test_invalid_documents_are_rejected(tmp_path, document):
    storage = JsonlStorage(tmp_path / "documents.jsonl")

    with pytest.raises(InvalidDocumentError):
        storage.append_document(document)


def test_malformed_jsonl_record_reports_line_number(tmp_path):
    file_path = tmp_path / "documents.jsonl"
    file_path.write_text('{"_id":"ok"}\nnot-json\n', encoding="utf-8")

    with pytest.raises(CorruptStorageError, match="line 2"):
        JsonlStorage(file_path).read_documents()
