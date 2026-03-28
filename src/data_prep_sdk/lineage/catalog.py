"""Centralized, versioned dataset store with a JSON catalog index.

All datasets written during a :class:`~data_prep_sdk.lineage.session.LineageSession`
are stored under a single ``store_path`` directory and indexed in
``_catalog.json``.  This makes every dataset immediately discoverable and
re-loadable by the
:class:`~data_prep_sdk.lineage.reproducer.LineageReproducer`.

Directory layout::

    {store_path}/
      _catalog.json          ← flat JSON array of CatalogEntry dicts
      txn_raw/
        v-20260327-abc123/
          data.parquet
      txn_agg/
        v-20260327-def456/
          data.parquet

Usage::

    from data_prep_sdk.lineage.catalog import DatasetCatalog
    from data_prep_sdk.contracts.enums import BackendType

    catalog = DatasetCatalog("output/datasets/")
    uri = catalog.register("txn_raw", df, run_id="run-001")
    df2 = catalog.load("txn_raw")
    print(catalog.latest_uri("txn_raw"))
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import structlog

from data_prep_sdk.backends.base import AnyDataFrame
from data_prep_sdk.contracts.enums import BackendType, StorageFormat

logger = structlog.get_logger(__name__)

_CATALOG_FILE = "_catalog.json"


class CatalogEntry:
    """Lightweight record for a single dataset version stored in the catalog.

    Attributes:
        dataset_id: Logical identifier for the dataset.
        version_id: Unique version string for this write.
        uri: Physical path to the stored file.
        run_id: Run that produced this version.
        row_count: Number of rows in this version.
        schema_signature: SHA-256 of (column_name, dtype) pairs, if computed.
        timestamp: ISO-8601 UTC timestamp of the write.
    """

    __slots__ = (
        "dataset_id", "version_id", "uri", "run_id",
        "row_count", "schema_signature", "timestamp",
    )

    def __init__(
        self,
        dataset_id: str,
        version_id: str,
        uri: str,
        run_id: str | None = None,
        row_count: int | None = None,
        schema_signature: str | None = None,
        timestamp: str | None = None,
    ) -> None:
        self.dataset_id = dataset_id
        self.version_id = version_id
        self.uri = uri
        self.run_id = run_id
        self.row_count = row_count
        self.schema_signature = schema_signature
        self.timestamp = timestamp or datetime.now(timezone.utc).isoformat()

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a plain dict for JSON persistence."""
        return {
            "dataset_id": self.dataset_id,
            "version_id": self.version_id,
            "uri": self.uri,
            "run_id": self.run_id,
            "row_count": self.row_count,
            "schema_signature": self.schema_signature,
            "timestamp": self.timestamp,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CatalogEntry":
        """Deserialize from a plain dict."""
        return cls(
            dataset_id=data["dataset_id"],
            version_id=data["version_id"],
            uri=data["uri"],
            run_id=data.get("run_id"),
            row_count=data.get("row_count"),
            schema_signature=data.get("schema_signature"),
            timestamp=data.get("timestamp"),
        )


class DatasetCatalog:
    """Centralized write-through dataset store with a ``_catalog.json`` index.

    Each :meth:`register` call writes the DataFrame to
    ``{store_path}/{dataset_id}/{version_id}/data.parquet`` and appends
    an entry to the catalog index.  The catalog supports multi-version
    history per dataset and thread-safe concurrent writes.

    Args:
        store_path: Root directory for all stored datasets.

    Example::

        catalog = DatasetCatalog("output/datasets/")
        uri = catalog.register("transactions", df, run_id="run-001")
        df_loaded = catalog.load("transactions")
        print(catalog.latest_uri("transactions"))  # output/datasets/transactions/v-.../data.parquet
    """

    def __init__(self, store_path: str | Path) -> None:
        self.store_path = Path(store_path)
        self.store_path.mkdir(parents=True, exist_ok=True)
        self._catalog_file = self.store_path / _CATALOG_FILE
        self._lock = threading.Lock()
        self._entries: list[CatalogEntry] = self._load_catalog()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def register(
        self,
        dataset_id: str,
        df: AnyDataFrame,
        *,
        run_id: str | None = None,
        version_id: str | None = None,
        backend: BackendType = BackendType.PANDAS,
        schema_signature: str | None = None,
    ) -> str:
        """Write ``df`` to the catalog and return its physical URI.

        The DataFrame is persisted as
        ``{store_path}/{dataset_id}/{version_id}/data.parquet``.
        An entry is appended to ``_catalog.json``.

        Args:
            dataset_id: Stable logical name for the dataset (e.g. ``"txn_raw"``).
            df: DataFrame to store.
            run_id: Run that produced this dataset.
            version_id: Explicit version identifier; auto-generated if omitted.
            backend: Execution backend of ``df``.
            schema_signature: Pre-computed SHA-256 schema hash; computed here
                if omitted.

        Returns:
            The physical URI of the written file.

        Raises:
            OSError: If the store path is not writable.

        Example:
            >>> uri = catalog.register("txn_raw", df, run_id="run-001")
        """
        from data_prep_sdk.ingest.writers import write_dataset

        vid = version_id or _new_version_id()
        dest_dir = self.store_path / dataset_id / vid
        dest_dir.mkdir(parents=True, exist_ok=True)
        uri = str(dest_dir / "data.parquet")

        # Compute row count
        row_count = _row_count(df, backend)

        # Compute schema signature if not supplied
        if schema_signature is None:
            schema_signature = _compute_schema_signature(df, backend)

        # Persist dataset
        write_dataset(df, uri, backend=backend, format=StorageFormat.PARQUET)

        entry = CatalogEntry(
            dataset_id=dataset_id,
            version_id=vid,
            uri=uri,
            run_id=run_id,
            row_count=row_count,
            schema_signature=schema_signature,
        )
        with self._lock:
            self._entries.append(entry)
            self._save_catalog()

        logger.info(
            "catalog_register",
            dataset_id=dataset_id,
            version_id=vid,
            uri=uri,
            row_count=row_count,
            run_id=run_id,
        )
        return uri

    def latest_uri(self, dataset_id: str) -> str | None:
        """Return the URI of the most recently registered version.

        Args:
            dataset_id: Logical dataset name.

        Returns:
            Physical URI string, or ``None`` if no version exists.

        Example:
            >>> uri = catalog.latest_uri("txn_raw")
        """
        versions = [e for e in self._entries if e.dataset_id == dataset_id]
        return versions[-1].uri if versions else None

    def latest_entry(self, dataset_id: str) -> CatalogEntry | None:
        """Return the most recent CatalogEntry for a dataset.

        Args:
            dataset_id: Logical dataset name.

        Returns:
            :class:`CatalogEntry` or ``None``.
        """
        versions = [e for e in self._entries if e.dataset_id == dataset_id]
        return versions[-1] if versions else None

    def load(
        self,
        dataset_id: str,
        version_id: str | None = None,
        backend: BackendType = BackendType.PANDAS,
    ) -> AnyDataFrame:
        """Load a dataset from the catalog.

        Args:
            dataset_id: Logical dataset name.
            version_id: Specific version to load; loads the latest if omitted.
            backend: Target backend for the loaded DataFrame.

        Returns:
            pandas.DataFrame or pyspark.sql.DataFrame.

        Raises:
            KeyError: If ``dataset_id`` (or the specified ``version_id``)
                does not exist in the catalog.

        Example:
            >>> df = catalog.load("txn_raw")
            >>> df_v1 = catalog.load("txn_raw", version_id="v-20260327-001")
        """
        from data_prep_sdk.ingest.readers import read_dataset

        if version_id is not None:
            matched = [
                e for e in self._entries
                if e.dataset_id == dataset_id and e.version_id == version_id
            ]
            if not matched:
                raise KeyError(
                    f"Dataset '{dataset_id}' version '{version_id}' not found in catalog."
                )
            uri = matched[-1].uri
        else:
            uri = self.latest_uri(dataset_id)
            if uri is None:
                raise KeyError(
                    f"Dataset '{dataset_id}' not found in catalog at '{self.store_path}'."
                )

        return read_dataset(uri, backend=backend)

    def list_datasets(self) -> list[str]:
        """Return a sorted list of all dataset IDs in the catalog.

        Returns:
            Sorted list of dataset ID strings.
        """
        return sorted({e.dataset_id for e in self._entries})

    def list_versions(self, dataset_id: str) -> list[CatalogEntry]:
        """Return all catalog entries for a dataset, oldest first.

        Args:
            dataset_id: Logical dataset name.

        Returns:
            List of :class:`CatalogEntry` in insertion order.
        """
        return [e for e in self._entries if e.dataset_id == dataset_id]

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def _load_catalog(self) -> list[CatalogEntry]:
        """Load entries from _catalog.json; return empty list if file absent."""
        if not self._catalog_file.exists():
            return []
        try:
            raw: list[dict[str, Any]] = json.loads(
                self._catalog_file.read_text(encoding="utf-8")
            )
            return [CatalogEntry.from_dict(r) for r in raw]
        except Exception as exc:
            logger.warning(
                "catalog_load_failed",
                path=str(self._catalog_file),
                error=str(exc),
            )
            return []

    def _save_catalog(self) -> None:
        """Persist all entries to _catalog.json (must hold _lock)."""
        data = [e.to_dict() for e in self._entries]
        self._catalog_file.write_text(
            json.dumps(data, indent=2, default=str),
            encoding="utf-8",
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _new_version_id() -> str:
    date_str = datetime.now(timezone.utc).strftime("%Y%m%d")
    return f"v-{date_str}-{uuid4().hex[:8]}"


def _row_count(df: AnyDataFrame, backend: BackendType) -> int:
    if backend == BackendType.PANDAS:
        return len(df)
    return int(df.count())


def _compute_schema_signature(df: AnyDataFrame, backend: BackendType) -> str:
    """SHA-256 of sorted (column_name, dtype_str) pairs."""
    import hashlib

    if backend == BackendType.PANDAS:
        pairs = sorted((str(c), str(df[c].dtype)) for c in df.columns)
    else:
        pairs = sorted((f.name, str(f.dataType)) for f in df.schema.fields)
    payload = json.dumps(pairs, sort_keys=True).encode()
    return hashlib.sha256(payload).hexdigest()
