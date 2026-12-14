"""Replay ``solar.pvdaq.dataset.available.v1`` events from bronze (ING-2).

Re-emits the dataset-available event for CSVs already in bronze, without
touching bronze (read-only: list + get_blob_properties + get_entity). It is how
processing gets fed when the Service Bus emulator has not retained messages
(Constitution VI: a reconciliation sweep must be able to emit events for bronze
objects whose event was never emitted).

Source-of-truth rule
--------------------
* **Enumeration** is the bronze CSV blobs themselves
  (``source=pvdaq/dataset={site}_{category}/ingestion_date=…/{dataset}_v{n}.csv``);
  site and version come from the blob path.
* **Identity** is the blob's ``s3_key`` metadata (written by ``AdlsStore``).
* **Content/provenance** comes from the *completed* tracking-table entity for
  ``(site, s3_key, version)``: ``FileHash``, ``Category``, ``IngestionId``,
  ``SourceUrl``, ``IngestionTime``. ``file_size`` is the blob's own size.
* The ``metadata.json`` sidecar is **only a cross-check**: it is one per dataset
  per ingestion date, so a same-day rerun overwrites it and it cannot describe
  both ``_v1`` and ``_v2``. A mismatch is reported as a note, never an error.

An object is *unresolved* (an error, non-zero exit) when the blob has no
``s3_key`` metadata, the tracking entity is missing/not completed/incomplete,
the entity's ``S3Key`` disagrees with the blob, or the envelope fails the
vendored contract.

Event identity: ``id`` is ``_deterministic_event_id(s3_key, version)`` (via
``build_dataset_envelope``), identical to the original worker's event, so a
consumer deduplicating on ``id`` treats a replay as a no-op. Each replay run
uses a **new** ``correlation_id``. ``time``/``ingestion_timestamp`` reuse the
original ``IngestionTime``.

Duplicate versions: per ``s3_key``, only the earliest version of each distinct
``file_hash`` is emitted; later versions with the same hash are reported as
``skipped_duplicate_version``.

``traceparent``: taken from the live OpenTelemetry span when one is valid;
otherwise (no OTel SDK is wired in this service yet) a fresh root trace is
started for the replay run and shared by every event of that run.
"""

from __future__ import annotations

import os
import re
import uuid
from dataclasses import dataclass, field
from typing import Any, Protocol

from azure.core.exceptions import ResourceNotFoundError

from src.adls_store import AdlsStore
from src.cloudevents_envelope import EnvelopeValidationError, build_dataset_envelope
from src.config import HistoricalConfig
from src.file_tracking_store import FileTrackingStore
from src.service_bus_emitter import ServiceBusEmitter

BRONZE_PREFIX = "source=pvdaq/"
_BLOB_RE = re.compile(
    r"^source=pvdaq/dataset=(?P<site>\d+)_[^/]+/ingestion_date=[^/]+/"
    r"[^/]+_v(?P<version>\d+)\.csv$"
)
_ENTITY_REQUIRED = (
    "S3Key",
    "FileHash",
    "Category",
    "IngestionId",
    "SourceUrl",
    "IngestionTime",
)


@dataclass(frozen=True)
class BronzeObject:
    """One bronze CSV, as seen in storage (no tracking data yet)."""

    path: str
    site_id: int
    version: int
    size: int
    s3_key: str  # "" when the blob carries no s3_key metadata
    url: str
    metadata_path: str = ""


class BronzeSource(Protocol):
    async def list_objects(self, site_ids: list[int] | None) -> list[BronzeObject]: ...


class TrackingSource(Protocol):
    async def get_completed(
        self, site_id: int, s3_key: str, version: int
    ) -> dict[str, Any] | None: ...

    async def read_sidecar(self, path: str) -> dict[str, Any] | None: ...


class Emitter(Protocol):
    async def emit_cloudevent(self, topic_name: str, envelope: dict) -> None: ...


@dataclass
class SiteReport:
    bronze_objects: int = 0
    would_emit: int = 0
    emitted: int = 0
    skipped_duplicate_version: int = 0
    errors: list[dict[str, str]] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    skipped: list[dict[str, Any]] = field(default_factory=list)
    notes: list[dict[str, str]] = field(default_factory=list)


@dataclass
class ReplayReport:
    correlation_id: str
    mode: str
    sites: dict[int, SiteReport] = field(default_factory=dict)

    @property
    def failed(self) -> bool:
        return any(s.errors for s in self.sites.values())

    def to_dict(self) -> dict[str, Any]:
        sites = {
            str(k): {
                "bronze_objects": v.bronze_objects,
                "would_emit": v.would_emit,
                "emitted": v.emitted,
                "skipped_duplicate_version": v.skipped_duplicate_version,
                "errors": v.errors,
                "events": v.events,
                "skipped": v.skipped,
                "notes": v.notes,
            }
            for k, v in sorted(self.sites.items())
        }
        return {
            "correlation_id": self.correlation_id,
            "mode": self.mode,
            "failed": self.failed,
            "sites": sites,
        }

    def summary(self) -> str:
        lines = [f"replay mode={self.mode} correlation_id={self.correlation_id}"]
        for site_id, s in sorted(self.sites.items()):
            lines.append(
                f"site {site_id}: bronze={s.bronze_objects} "
                f"would_emit={s.would_emit} emitted={s.emitted} "
                f"skipped_duplicate_version={s.skipped_duplicate_version} "
                f"errors={len(s.errors)}"
            )
            lines.extend(f"  ERROR {e['file']}: {e['reason']}" for e in s.errors)
        return "\n".join(lines)


def current_traceparent() -> str:
    """W3C traceparent from the live OTel span, else a fresh root trace."""
    try:
        from opentelemetry import trace  # type: ignore[import-not-found]

        ctx = trace.get_current_span().get_span_context()
        if ctx.is_valid:
            return (
                f"00-{ctx.trace_id:032x}-{ctx.span_id:016x}-{int(ctx.trace_flags):02x}"
            )
    except ImportError:
        pass
    return f"00-{uuid.uuid4().hex}-{uuid.uuid4().hex[:16]}-01"


def parse_bronze_path(path: str) -> tuple[int, int] | None:
    """Return ``(site_id, version)`` for a bronze CSV path, else ``None``."""
    m = _BLOB_RE.match(path)
    return (int(m["site"]), int(m["version"])) if m else None


def _file_name(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def _error(report: SiteReport, obj: BronzeObject, reason: str) -> None:
    report.errors.append({"file": _file_name(obj.path), "reason": reason})


async def _resolve(
    obj: BronzeObject, tracking: TrackingSource, site: SiteReport
) -> dict[str, Any] | None:
    """Tracking entity for *obj*, or ``None`` after recording an error."""
    if not obj.s3_key:
        _error(site, obj, "blob has no s3_key metadata")
        return None
    entity = await tracking.get_completed(obj.site_id, obj.s3_key, obj.version)
    if entity is None:
        _error(site, obj, "no completed tracking entity for this version")
        return None
    missing = [f for f in _ENTITY_REQUIRED if not entity.get(f)]
    if missing:
        _error(site, obj, f"tracking entity lacks {', '.join(missing)}")
        return None
    if entity["S3Key"] != obj.s3_key:
        _error(site, obj, "tracking entity S3Key differs from blob s3_key metadata")
        return None
    return entity


async def _sidecar_note(
    obj: BronzeObject,
    entity: dict[str, Any],
    tracking: TrackingSource,
    site: SiteReport,
) -> None:
    if not obj.metadata_path:
        return
    sidecar = await tracking.read_sidecar(obj.metadata_path)
    if sidecar is None:
        site.notes.append(
            {"file": _file_name(obj.path), "note": "sidecar metadata.json not found"}
        )
        return
    ing = sidecar.get("ingestion", {})
    ds = sidecar.get("dataset", {})
    if ds.get("version") != obj.version or ing.get("checksum") != entity["FileHash"]:
        site.notes.append(
            {
                "file": _file_name(obj.path),
                "note": "sidecar does not match this version (expected after a "
                "same-day rerun; blob + tracking entity are authoritative)",
            }
        )


async def run_replay(
    *,
    bronze: BronzeSource,
    tracking: TrackingSource,
    emitter: Emitter | None,
    config: HistoricalConfig,
    site_ids: list[int] | None,
    dry_run: bool = True,
    limit: int | None = None,
    correlation_id: str | None = None,
    traceparent: str | None = None,
) -> ReplayReport:
    """Replay events for bronze objects of *site_ids* (``None`` = all sites)."""
    correlation_id = correlation_id or str(uuid.uuid4())
    traceparent = traceparent or current_traceparent()
    report = ReplayReport(
        correlation_id=correlation_id, mode="dry-run" if dry_run else "emit"
    )
    if not dry_run and emitter is None:
        raise ValueError("an emitter is required unless dry_run is True")

    objects = await bronze.list_objects(site_ids)
    for site_id in site_ids or []:
        report.sites.setdefault(site_id, SiteReport())

    # Resolve everything first, so duplicate-version detection sees all versions.
    resolved: list[tuple[BronzeObject, dict[str, Any]]] = []
    for obj in sorted(objects, key=lambda o: (o.site_id, o.s3_key, o.version, o.path)):
        site = report.sites.setdefault(obj.site_id, SiteReport())
        site.bronze_objects += 1
        entity = await _resolve(obj, tracking, site)
        if entity is not None:
            resolved.append((obj, entity))

    seen_hashes: dict[tuple[str, str], int] = {}
    budget = limit
    for obj, entity in resolved:
        site = report.sites[obj.site_id]
        name = _file_name(obj.path)
        h = (obj.s3_key, entity["FileHash"])
        if h in seen_hashes:
            site.skipped_duplicate_version += 1
            site.skipped.append(
                {
                    "file": name,
                    "version": obj.version,
                    "reason": "skipped_duplicate_version",
                    "same_content_as_version": seen_hashes[h],
                }
            )
            continue
        seen_hashes[h] = obj.version
        if budget is not None and budget <= 0:
            continue

        try:
            envelope = build_dataset_envelope(
                data={
                    "site_id": obj.site_id,
                    "category": entity["Category"],
                    "file_format": "csv",
                    "storage_path": obj.url,
                    "version": obj.version,
                    "ingestion_id": entity["IngestionId"],
                    "source_url": entity["SourceUrl"],
                    "file_size": obj.size,
                    "file_hash": entity["FileHash"],
                },
                config=config,
                correlation_id=correlation_id,
                traceparent=traceparent,
                ingestion_timestamp=entity["IngestionTime"],
                s3_key=obj.s3_key,
            )
        except EnvelopeValidationError as exc:
            _error(site, obj, f"envelope failed contract validation: {exc}"[:300])
            continue

        await _sidecar_note(obj, entity, tracking, site)
        event = {"file": name, "version": obj.version, "id": envelope["id"]}
        if budget is not None:
            budget -= 1
        if dry_run:
            site.would_emit += 1
            site.events.append(event)
            continue
        try:
            assert emitter is not None
            await emitter.emit_cloudevent(
                topic_name=config.service_bus_queue_name, envelope=envelope
            )
        except Exception as exc:
            _error(site, obj, f"emit failed: {exc}"[:300])
            continue
        site.emitted += 1
        site.events.append(event)
    return report


# ---------------------------------------------------------------------------
# I/O adapters (read-only against bronze and the tracking table)
# ---------------------------------------------------------------------------


class AdlsBronzeSource:
    """Lists bronze CSVs via the Blob API. Never writes."""

    def __init__(self, adls: AdlsStore, container: str) -> None:
        self._adls = adls
        self._container = container

    async def list_objects(self, site_ids: list[int] | None) -> list[BronzeObject]:
        svc = await self._adls._get_client()
        container = svc.get_container_client(self._container)
        out: list[BronzeObject] = []
        try:
            async for blob in container.list_blobs(
                name_starts_with=BRONZE_PREFIX, include=["metadata"]
            ):
                parsed = parse_bronze_path(blob.name)
                if parsed is None:
                    continue
                site_id, version = parsed
                if site_ids is not None and site_id not in site_ids:
                    continue
                folder = blob.name.rsplit("/", 1)[0]
                out.append(
                    BronzeObject(
                        path=blob.name,
                        site_id=site_id,
                        version=version,
                        size=int(blob.size),
                        s3_key=(blob.metadata or {}).get("s3_key", ""),
                        url=await self._adls.blob_url(blob.name),
                        metadata_path=f"{folder}/metadata.json",
                    )
                )
        except ResourceNotFoundError:
            return []
        return out

    async def read_json(self, path: str) -> dict[str, Any] | None:
        import json

        svc = await self._adls._get_client()
        blob = svc.get_blob_client(container=self._container, blob=path)
        try:
            stream = await blob.download_blob()
            return json.loads(await stream.readall())
        except ResourceNotFoundError:
            return None


class TableTrackingSource:
    """Reads completed versions from the tracking table. Never writes."""

    def __init__(self, tracker: FileTrackingStore, bronze: AdlsBronzeSource) -> None:
        self._tracker = tracker
        self._bronze = bronze

    async def get_completed(
        self, site_id: int, s3_key: str, version: int
    ) -> dict[str, Any] | None:
        client = await self._tracker._get_client()
        try:
            entity = await client.get_entity(
                partition_key=FileTrackingStore._partition_key(site_id),
                row_key=FileTrackingStore._versioned_row_key(s3_key, version),
            )
        except ResourceNotFoundError:
            return None
        return dict(entity) if entity.get("Status") == "completed" else None

    async def read_sidecar(self, path: str) -> dict[str, Any] | None:
        return await self._bronze.read_json(path)


def storage_connection_string() -> str | None:
    """Same selection rule as the worker: ``DATA_STORAGE_CONNECTION`` or None."""
    return os.environ.get("DATA_STORAGE_CONNECTION", "").strip() or None


def make_emitter(config: HistoricalConfig) -> ServiceBusEmitter:
    """Same local/cloud switching as ``function_app._make_emitter``."""
    conn = os.environ.get("ServiceBusConnection", "").strip()
    if conn:
        return ServiceBusEmitter(connection_string=conn)
    return ServiceBusEmitter(
        fully_qualified_namespace=config.service_bus_fully_qualified_namespace
    )
