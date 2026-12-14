"""ING-1 duplicate guard: dispatcher in-flight state + worker size/ETag guard.

The incident (docs/runs/2026-12-pvdaq-full-ingest.md, ``_v2`` section): a
second dispatcher run re-enqueued files still ``queued``/``processing`` and the
worker wrote a byte-identical ``_v2``. These tests exercise the real
``FileTrackingStore`` against an in-memory table client, with the network and
Service Bus mocked.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError

from src.adls_store import (
    AdlsDuplicateContentError,
    AdlsStore,
    SourceFingerprint,
    normalize_etag,
)
from src.config import HistoricalConfig
from src.file_tracking_store import FileTrackingStore

PREFIX = "pvdaq/2023-solar-data-prize"
SITE = 9068
KEY = f"{PREFIX}/{SITE}_OEDI/data/{SITE}_ac_power_data.csv"
FILE_INFO = {"key": KEY, "size": 1000, "last_modified": "2024-01-15T12:00:00Z"}
CORR = "550e8400-e29b-41d4-a716-446655440000"


class FakeTable:
    """Just enough of ``TableClient`` for FileTrackingStore."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict] = {}

    async def create_entity(self, entity: dict) -> None:
        k = (entity["PartitionKey"], entity["RowKey"])
        if k in self.rows:
            raise ResourceExistsError("exists")
        self.rows[k] = dict(entity)

    async def update_entity(self, entity: dict, mode: str = "merge") -> None:
        self.rows[(entity["PartitionKey"], entity["RowKey"])] = dict(entity)

    async def upsert_entity(self, entity: dict, mode: str = "merge") -> None:
        k = (entity["PartitionKey"], entity["RowKey"])
        if mode == "merge":
            self.rows.setdefault(k, {}).update(entity)
        else:
            self.rows[k] = dict(entity)

    async def get_entity(self, partition_key: str, row_key: str) -> dict:
        try:
            return dict(self.rows[(partition_key, row_key)])
        except KeyError:
            raise ResourceNotFoundError("nf") from None

    async def query_entities(self, query_filter: str):
        # Only the get_versions filter shape is used: S3Key eq '<key>'.
        key = query_filter.split("S3Key eq '", 1)[1].rstrip("'").replace("''", "'")
        for row in list(self.rows.values()):
            if row.get("S3Key") == key:
                yield dict(row)


def _store(table: FakeTable) -> FileTrackingStore:
    return FileTrackingStore("t", "https://x", table_client=table)


def _config() -> HistoricalConfig:
    return HistoricalConfig(
        oedi_bucket_url="https://oedi-data-lake.s3.amazonaws.com",
        oedi_historical_prefix=PREFIX,
        pvdaq_historical_site_ids=[SITE],
        pvdaq_historical_cron_schedule="0 0 */6 * * *",
        pvdaq_historical_queue_name="pvdaq-historical-work",
        service_bus_queue_name="raw-energy-events",
        dead_letter_queue_name="pvdaq-dead-letter",
        service_bus_fully_qualified_namespace="sb.servicebus.windows.net",
        file_tracking_table_name="PvdaqFileTracking",
        table_storage_uri="https://t.table.core.windows.net",
        data_storage_account_url="https://a.blob.core.windows.net",
        bronze_container="bronze",
        tenant_id="default",
        mapping_version_pvdaq="unknown",
        schema_version_pvdaq="v1",
    )


def _ctx(obj: AsyncMock) -> AsyncMock:
    obj.__aenter__ = AsyncMock(return_value=obj)
    obj.__aexit__ = AsyncMock(return_value=False)
    return obj


# --------------------------------------------------------------------------
# Dispatcher in-flight state
# --------------------------------------------------------------------------


async def _run_dispatcher(table: FakeTable, files: list[dict], config=None):
    oedi = _ctx(AsyncMock())
    oedi.list_csv_files = AsyncMock(return_value=files)
    emitter = _ctx(AsyncMock())
    emitter.send_queue_message = AsyncMock()
    with (
        patch("function_app.load_historical_config", return_value=config or _config()),
        patch("function_app.OediHistoricalClient", return_value=oedi),
        patch("function_app.FileTrackingStore", return_value=_store(table)),
        patch("function_app._make_emitter", return_value=emitter),
        patch("function_app.create_logger", return_value=MagicMock()),
    ):
        from function_app import historical_dispatcher

        await historical_dispatcher(MagicMock())
    return emitter.send_queue_message


class TestDispatcherInFlight:
    @pytest.mark.asyncio
    async def test_two_back_to_back_runs_enqueue_each_file_once(self) -> None:
        table = FakeTable()
        files = [FILE_INFO, {**FILE_INFO, "key": KEY.replace("ac_power", "irr")}]
        first = await _run_dispatcher(table, files)
        second = await _run_dispatcher(table, files)
        assert first.call_count == 2
        second.assert_not_called()

    @pytest.mark.asyncio
    async def test_file_in_processing_is_not_reenqueued(self) -> None:
        table = FakeTable()
        await _run_dispatcher(table, [FILE_INFO])
        await _store(table).mark_processing(SITE, KEY, 1)
        again = await _run_dispatcher(table, [FILE_INFO])
        again.assert_not_called()

    @pytest.mark.parametrize("status", ["queued", "processing"])
    @pytest.mark.parametrize(
        ("age_minutes", "expect_enqueue"), [(61, True), (59, False)]
    )
    @pytest.mark.asyncio
    async def test_stale_limit(
        self, status: str, age_minutes: int, expect_enqueue: bool
    ) -> None:
        table = FakeTable()
        store = _store(table)
        await store.mark_queued(SITE, KEY, 1000, FILE_INFO["last_modified"], CORR)
        row = table.rows[(str(SITE), FileTrackingStore._row_key(KEY))]
        row["Status"] = status
        row["UpdatedAt"] = (
            datetime.now(timezone.utc) - timedelta(minutes=age_minutes)
        ).isoformat()
        send = await _run_dispatcher(table, [FILE_INFO])
        assert (send.call_count == 1) is expect_enqueue

    @pytest.mark.asyncio
    async def test_stale_reenqueue_logs_file_status_and_age(self) -> None:
        table = FakeTable()
        store = _store(table)
        await store.mark_queued(SITE, KEY, 1000, FILE_INFO["last_modified"], CORR)
        row = table.rows[(str(SITE), FileTrackingStore._row_key(KEY))]
        row["UpdatedAt"] = (
            datetime.now(timezone.utc) - timedelta(minutes=90)
        ).isoformat()
        log = MagicMock()
        out = await store.get_unprocessed_files(
            SITE, [FILE_INFO], stale_after=timedelta(minutes=60), log=log
        )
        assert out == [FILE_INFO]
        args = log.warning.call_args.args
        assert KEY in args and "queued" in args
        assert 89 < args[-1] < 91

    @pytest.mark.asyncio
    async def test_custom_stale_setting_is_used(self) -> None:
        table = FakeTable()
        await _store(table).mark_queued(
            SITE, KEY, 1000, FILE_INFO["last_modified"], CORR
        )
        table.rows[(str(SITE), FileTrackingStore._row_key(KEY))]["UpdatedAt"] = (
            datetime.now(timezone.utc) - timedelta(minutes=10)
        ).isoformat()
        cfg = replace(_config(), pvdaq_historical_stale_after_minutes=5)
        send = await _run_dispatcher(table, [FILE_INFO], cfg)
        assert send.call_count == 1


# --------------------------------------------------------------------------
# Worker guard
# --------------------------------------------------------------------------

BODY = b"a,b\n1,2\n"
BODY_SHA = hashlib.sha256(BODY).hexdigest()


def _work_item() -> dict:
    return {
        "site_id": SITE,
        "s3_key": KEY,
        "file_name": f"{SITE}_ac_power_data.csv",
        "category": "ac_power",
        "correlation_id": CORR,
        "enqueued_at": "2024-01-15T12:00:00Z",
        "last_modified": "2024-01-15T12:00:00Z",
    }


async def _seed_completed(table: FakeTable, **extra) -> None:
    store = _store(table)
    await store.mark_queued(SITE, KEY, 1000, "2024-01-15T12:00:00Z", CORR)
    await store.mark_completed(
        site_id=SITE,
        s3_key=KEY,
        version=1,
        category="ac_power",
        storage_path="p_v1.csv",
        file_hash=extra.pop("file_hash", BODY_SHA),
        ingestion_id="i",
        source_url="u",
        ingestion_time="2024-01-15T12:00:00Z",
        row_count=2,
        metadata_path="m.json",
        **extra,
    )


async def _run_worker(table: FakeTable, fingerprint, upload=None):
    adls = _ctx(AsyncMock())
    adls.head_source = AsyncMock(return_value=fingerprint)
    adls.stream_upload = upload or AsyncMock(return_value=(1000, "b" * 64, 10))
    adls.write_json = AsyncMock()
    adls.blob_url = AsyncMock(return_value="http://azurite/bronze/x.csv")
    emitter = _ctx(AsyncMock())
    emitter.emit_cloudevent = AsyncMock()
    emitter.emit_dead_letter = AsyncMock()
    msg = MagicMock()
    msg.get_body.return_value = json.dumps(_work_item()).encode()
    log = MagicMock()
    with (
        patch("function_app.load_historical_config", return_value=_config()),
        patch("function_app.AdlsStore", return_value=adls),
        patch("function_app.FileTrackingStore", return_value=_store(table)),
        patch("function_app._make_emitter", return_value=emitter),
        patch("function_app.create_logger", return_value=log),
    ):
        from function_app import historical_worker

        await historical_worker(msg)
    return adls, emitter, log


class TestWorkerGuard:
    @pytest.mark.asyncio
    async def test_matching_size_and_etag_skips_everything(self) -> None:
        table = FakeTable()
        await _seed_completed(table, source_etag="abc", file_size=1000)
        adls, emitter, log = await _run_worker(table, SourceFingerprint(1000, "abc"))

        adls.stream_upload.assert_not_called()
        adls.write_json.assert_not_called()
        emitter.emit_cloudevent.assert_not_called()
        base = table.rows[(str(SITE), FileTrackingStore._row_key(KEY))]
        assert base["Status"] == "completed"
        assert base["DuplicateOfVersion"] == 1
        # No new versioned row.
        assert (str(SITE), FileTrackingStore._versioned_row_key(KEY, 2)) not in (
            table.rows
        )
        msg = log.info.call_args_list[-1]
        assert "duplicate_skipped" in msg.args[0]
        assert KEY in msg.args and CORR in msg.args and 1 in msg.args

    @pytest.mark.asyncio
    async def test_changed_etag_writes_a_new_version(self) -> None:
        table = FakeTable()
        await _seed_completed(table, source_etag="abc", file_size=1000)
        adls, emitter, _ = await _run_worker(table, SourceFingerprint(1000, "new"))

        adls.stream_upload.assert_called_once()
        kwargs = adls.stream_upload.call_args.kwargs
        assert kwargs["file_path"].endswith("_v2.csv")
        assert kwargs["source_etag"] == "new"
        assert "skip_commit_if_sha256" not in kwargs
        emitter.emit_cloudevent.assert_called_once()
        v2 = table.rows[(str(SITE), FileTrackingStore._versioned_row_key(KEY, 2))]
        assert v2["Status"] == "completed"
        assert v2["SourceEtag"] == "new"
        assert v2["FileSize"] == 1000

    @pytest.mark.asyncio
    async def test_changed_size_writes_a_new_version(self) -> None:
        table = FakeTable()
        await _seed_completed(table, source_etag="abc", file_size=1000)
        adls, emitter, _ = await _run_worker(table, SourceFingerprint(2000, "abc"))
        adls.stream_upload.assert_called_once()
        emitter.emit_cloudevent.assert_called_once()

    @pytest.mark.asyncio
    async def test_first_ingestion_records_etag(self) -> None:
        table = FakeTable()
        adls, emitter, _ = await _run_worker(table, SourceFingerprint(1000, "abc"))
        assert adls.stream_upload.call_args.kwargs["source_etag"] == "abc"
        v1 = table.rows[(str(SITE), FileTrackingStore._versioned_row_key(KEY, 1))]
        assert v1["SourceEtag"] == "abc"
        emitter.emit_cloudevent.assert_called_once()

    @pytest.mark.asyncio
    async def test_legacy_version_identical_bytes_is_duplicate_after_download(
        self,
    ) -> None:
        table = FakeTable()
        await _seed_completed(table)  # legacy: no SourceEtag / FileSize
        upload = AsyncMock(
            side_effect=AdlsDuplicateContentError("dup", len(BODY), BODY_SHA)
        )
        adls, emitter, log = await _run_worker(
            table, SourceFingerprint(1000, "abc"), upload
        )

        assert upload.call_args.kwargs["skip_commit_if_sha256"] == BODY_SHA
        emitter.emit_cloudevent.assert_not_called()
        adls.write_json.assert_not_called()
        emitter.emit_dead_letter.assert_not_called()
        assert "duplicate_after_download" in log.warning.call_args.args[0]
        base = table.rows[(str(SITE), FileTrackingStore._row_key(KEY))]
        assert base["Status"] == "completed"
        v2 = table.rows[(str(SITE), FileTrackingStore._versioned_row_key(KEY, 2))]
        assert v2["Status"] == "duplicate"
        assert await _store(table).get_versions(SITE, KEY) == [1]

    @pytest.mark.asyncio
    async def test_legacy_version_changed_bytes_writes_new_version(self) -> None:
        table = FakeTable()
        await _seed_completed(table)
        adls, emitter, _ = await _run_worker(table, None)  # HEAD failed too
        adls.stream_upload.assert_called_once()
        emitter.emit_cloudevent.assert_called_once()

    @pytest.mark.asyncio
    async def test_head_unavailable_falls_back_to_download(self) -> None:
        table = FakeTable()
        await _seed_completed(table, source_etag="abc", file_size=1000)
        adls, emitter, _ = await _run_worker(table, None)
        adls.stream_upload.assert_called_once()
        assert "source_etag" not in adls.stream_upload.call_args.kwargs


# --------------------------------------------------------------------------
# AdlsStore: HEAD, ETag metadata, skip-commit
# --------------------------------------------------------------------------


def _store_with_blob():
    blob = AsyncMock()
    blob.get_blob_properties = AsyncMock(side_effect=ResourceNotFoundError("nf"))
    svc = MagicMock()
    svc.get_container_client = MagicMock(return_value=AsyncMock())
    svc.get_blob_client = MagicMock(return_value=blob)
    svc.close = AsyncMock()
    return AdlsStore("u", "bronze", service_client=svc), blob


def _http(body: bytes, **headers) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body, headers=headers)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


class TestAdlsStoreGuardSupport:
    def test_normalize_etag(self) -> None:
        assert normalize_etag('"abc"') == "abc"
        assert normalize_etag('W/"abc"') == "abc"
        assert normalize_etag(None) == ""

    @pytest.mark.asyncio
    async def test_head_source_returns_size_and_etag(self) -> None:
        store, _ = _store_with_blob()
        client = _http(b"x", etag='"e1"', **{"content-length": "42"})
        fp = await store.head_source("https://s/x.csv", http_client=client)
        assert fp == SourceFingerprint(size=42, etag="e1")

    @pytest.mark.asyncio
    async def test_head_source_none_on_failure(self) -> None:
        store, _ = _store_with_blob()

        def boom(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("down")

        client = httpx.AsyncClient(transport=httpx.MockTransport(boom))
        assert await store.head_source("https://s/x", http_client=client) is None

    @pytest.mark.asyncio
    async def test_etag_recorded_in_blob_metadata(self) -> None:
        store, blob = _store_with_blob()
        await store.stream_upload(
            "https://s/x", "p.csv", KEY, http_client=_http(BODY), source_etag="e1"
        )
        assert blob.commit_block_list.call_args.kwargs["metadata"] == {
            "s3_key": KEY,
            "source_etag": "e1",
        }

    @pytest.mark.asyncio
    async def test_skip_commit_on_identical_hash(self) -> None:
        store, blob = _store_with_blob()
        with pytest.raises(AdlsDuplicateContentError) as exc:
            await store.stream_upload(
                "https://s/x",
                "p.csv",
                KEY,
                http_client=_http(BODY),
                skip_commit_if_sha256=BODY_SHA,
            )
        assert exc.value.sha256 == BODY_SHA
        blob.commit_block_list.assert_not_called()

    @pytest.mark.asyncio
    async def test_commit_when_hash_differs(self) -> None:
        store, blob = _store_with_blob()
        await store.stream_upload(
            "https://s/x",
            "p.csv",
            KEY,
            http_client=_http(BODY),
            skip_commit_if_sha256="0" * 64,
        )
        blob.commit_block_list.assert_called_once()
