"""Filesystem-backed MiniDocDB engine."""

from app.engine.crud import JsonlCollection
from app.engine.index import (
    FieldIndex,
    IndexCorruptionError,
    IndexManager,
    IndexNotFoundError,
)
from app.engine.partition import (
    PartitionConfigurationError,
    PartitionedCollection,
    PartitionMetadataError,
    PartitionSearchStats,
)
from app.engine.replication import ReplicationManager
from app.engine.storage import (
    CorruptStorageError,
    DocumentNotFoundError,
    DuplicateDocumentError,
    InvalidDocumentError,
    JsonlStorage,
)

__all__ = [
    "CorruptStorageError",
    "DocumentNotFoundError",
    "DuplicateDocumentError",
    "FieldIndex",
    "IndexCorruptionError",
    "IndexManager",
    "IndexNotFoundError",
    "InvalidDocumentError",
    "JsonlCollection",
    "JsonlStorage",
    "PartitionConfigurationError",
    "PartitionMetadataError",
    "PartitionSearchStats",
    "ReplicationManager",
    "PartitionedCollection",
]
