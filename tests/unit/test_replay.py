"""Unit tests for src.replay — no I/O (in-memory bronze/tracking/emitter)."""

from __future__ import annotations

import re
import uuid
from typing import Any

import pytest

from src.cloudevents_envelope import _deterministic_event_id
from src.config import HistoricalConfig
from src.replay import (
    BronzeObject,
    parse_bronze_path,
    run_replay,
)

PREFIX = "pvdaq/2023-solar-data-prize"
H1, H2 = "a" * 64, "b" * 64
TIME = "2026-12-10T23:06:13+00:00"


def _config() -> HistoricalConfig:
    return HistoricalConfig(
        oedi_bucket_url="https://oedi-data-lake.s3.amazonaws.com",
        oedi_historical_prefix=PREFIX,
        pvdaq_historical_site_ids=[9068],
        pvdaq_historical_cron_schedule="0 0 */6 * * *",
        pvdaq_historical_queue_name="q",
        service_bus_queue_name="raw-energy-events",
        dead_letter_queue_name="dl",
        service_bus_fully_qualified_namespace="sb",
        file_tracking_table_name="t",
        table_storage_uri="https://t",
        data_storage_account_url="https://a",
        bronze_container="bronze",
        tenant_id="default",
        mapping_version_pvdaq="unknown",
        schema_version_pvdaq="v1",
    )


def s3_key(site: int, name: str = "ac_power") -> str:
    return f"{PREFIX}/{site}_OEDI/data/{site}_{name}.csv"


def obj(site: int, version: int, name: str = "ac_power", **kw: Any) -> BronzeObject:
    ds = f"{site}_{name}"
    path = f"source=pvdaq/dataset={ds}/ingestion_date=2026-12-10/{ds}_v{version}.csv"
    base = dict(
        path=path,
        site_id=site,
        version=version,
        size=100,
        s3_key=s3_key(site, name),
        url=f"http://azurite/bronze/{path.replace(' ', '%20')}",
        metadata_path=path.rsplit("/", 1)[0] + "/metadata.json",
    )
    base.update(kw)
    return BronzeObject(**base)


def entity(o: BronzeObject, file_hash: str = H1) -> dict:
    return {
        "S3Key": o.s3_key,
        "Version": o.version,
        "Status": "completed",
        "Category": o.path.split("dataset=")[1].split("/")[0].split("_", 1)[1],
        "FileHash": file_hash,
        "IngestionId": str(uuid.uuid4()),
        "SourceUrl": f"https://oedi-data-lake.s3.amazonaws.com/{o.s3_key}",
        "IngestionTime": TIME,
    }


class FakeBronze:
    def __init__(self, objects: list[BronzeObject]) -> None:
        self.objects = objects

    async def list_objects(self, site_ids):
        return [o for o in self.objects if site_ids is None or o.site_id in site_ids]


class FakeTracking:
    def __init__(self, entities: dict[tuple[str, int], dict]) -> None:
        self.entities = entities

    async def get_completed(self, site_id, s3_key, version):
        return self.entities.get((s3_key, version))

    async def read_sidecar(self, path):
        return None


class FakeEmitter:
    def __init__(self, fail_on: int | None = None) -> None:
        self.sent: list[dict] = []
        self.fail_on = fail_on
        self.calls = 0

    async def emit_cloudevent(self, topic_name: str, envelope: dict) -> None:
        self.calls += 1
        if self.fail_on is not None and self.calls - 1 == self.fail_on:
            raise RuntimeError("broker down")
        self.sent.append(envelope)


def _tracking(objs, hashes=None) -> FakeTracking:
    hashes = hashes or {}
    return FakeTracking(
        {(o.s3_key, o.version): entity(o, hashes.get(o.version, H1)) for o in objs}
    )


async def _run(objs, *, hashes=None, dry_run=True, emitter=None, **kw):
    return await run_replay(
        bronze=FakeBronze(objs),
        tracking=_tracking(objs, hashes),
        emitter=emitter,
        config=_config(),
        site_ids=kw.pop("site_ids", None),
        dry_run=dry_run,
        **kw,
    )


def test_parse_bronze_path() -> None:
    o = obj(9068, 2, "tracker_data_20240101_20250430")
    assert parse_bronze_path(o.path) == (9068, 2)
    assert (
        parse_bronze_path("source=pvdaq/dataset=9068_x/ingestion_date=d/metadata.json")
        is None
    )


@pytest.mark.asyncio
async def test_dry_run_emits_nothing_and_needs_no_emitter() -> None:
    objs = [obj(9068, 1)]
    emitter = FakeEmitter()
    report = await _run(objs, emitter=emitter)
    assert emitter.sent == []
    assert report.sites[9068].would_emit == 1
    assert report.sites[9068].emitted == 0
    assert report.mode == "dry-run" and not report.failed


@pytest.mark.asyncio
async def test_equal_hash_v2_is_skipped() -> None:
    objs = [obj(9068, 1), obj(9068, 2)]
    emitter = FakeEmitter()
    report = await _run(objs, hashes={1: H1, 2: H1}, dry_run=False, emitter=emitter)
    assert [e["data"]["version"] for e in emitter.sent] == [1]
    site = report.sites[9068]
    assert site.skipped_duplicate_version == 1
    assert site.skipped[0]["version"] == 2
    assert site.skipped[0]["reason"] == "skipped_duplicate_version"
    assert not report.failed


@pytest.mark.asyncio
async def test_differing_hash_emits_both() -> None:
    objs = [obj(9068, 1), obj(9068, 2)]
    emitter = FakeEmitter()
    report = await _run(objs, hashes={1: H1, 2: H2}, dry_run=False, emitter=emitter)
    assert sorted(e["data"]["version"] for e in emitter.sent) == [1, 2]
    assert report.sites[9068].skipped_duplicate_version == 0


@pytest.mark.asyncio
async def test_envelope_valid_and_id_matches_worker_id() -> None:
    o = obj(9068, 3, "irradiance_data_20240101_20250430")
    emitter = FakeEmitter()
    await _run([o], hashes={3: H1}, dry_run=False, emitter=emitter, correlation_id=None)
    env = emitter.sent[0]
    # Built by build_dataset_envelope => already contract-validated; also assert
    # the original worker's id for the same (s3_key, version).
    assert env["id"] == _deterministic_event_id(o.s3_key, 3)
    assert env["type"] == "solar.pvdaq.dataset.available.v1"
    assert env["data"]["storage_path"] == o.url
    assert env["data"]["file_size"] == 100
    assert env["time"] == env["ingestion_timestamp"] == TIME
    assert re.fullmatch(r"00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}", env["traceparent"])


@pytest.mark.asyncio
async def test_new_correlation_id_per_run_but_same_event_id() -> None:
    objs = [obj(9068, 1)]
    e1, e2 = FakeEmitter(), FakeEmitter()
    r1 = await _run(objs, dry_run=False, emitter=e1)
    r2 = await _run(objs, dry_run=False, emitter=e2)
    assert r1.correlation_id != r2.correlation_id
    assert e1.sent[0]["correlation_id"] == r1.correlation_id
    assert e1.sent[0]["id"] == e2.sent[0]["id"]


@pytest.mark.asyncio
async def test_site_filter() -> None:
    objs = [obj(9068, 1), obj(2105, 1)]
    emitter = FakeEmitter()
    report = await _run(objs, dry_run=False, emitter=emitter, site_ids=[2105])
    assert [e["data"]["site_id"] for e in emitter.sent] == [2105]
    assert list(report.sites) == [2105]


@pytest.mark.asyncio
async def test_limit() -> None:
    objs = [obj(9068, 1, "a"), obj(9068, 1, "b"), obj(9068, 1, "c")]
    emitter = FakeEmitter()
    await _run(objs, dry_run=False, emitter=emitter, limit=2)
    assert len(emitter.sent) == 2


@pytest.mark.asyncio
async def test_emit_failure_is_reported_and_marks_failed() -> None:
    objs = [obj(9068, 1, "a"), obj(9068, 1, "b")]
    emitter = FakeEmitter(fail_on=0)
    report = await _run(objs, dry_run=False, emitter=emitter)
    site = report.sites[9068]
    assert report.failed
    assert site.emitted == 1
    assert site.errors[0]["file"].endswith("_v1.csv")
    assert "emit failed" in site.errors[0]["reason"]
    assert report.to_dict()["failed"] is True


@pytest.mark.asyncio
async def test_unresolved_objects_are_errors() -> None:
    no_meta = obj(9068, 1, "a", s3_key="")
    no_entity = obj(9068, 1, "b")
    bronze = FakeBronze([no_meta, no_entity])
    report = await run_replay(
        bronze=bronze,
        tracking=FakeTracking({}),
        emitter=None,
        config=_config(),
        site_ids=None,
    )
    reasons = [e["reason"] for e in report.sites[9068].errors]
    assert len(reasons) == 2 and report.failed
    assert report.sites[9068].would_emit == 0
