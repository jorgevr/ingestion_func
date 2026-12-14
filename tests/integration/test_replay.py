"""CLI-level test of scripts/replay_from_bronze.py with mocked storage/broker."""

from __future__ import annotations

import json
from unittest.mock import patch

import pytest

from scripts import replay_from_bronze as cli
from tests.unit.test_replay import (
    FakeBronze,
    FakeEmitter,
    FakeTracking,
    _config,
    _tracking,
    obj,
)


class _Ctx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


def _patched(objs, tracking, emitter):
    stack = [
        patch.object(cli, "load_historical_config", return_value=_config()),
        patch.object(cli, "AdlsStore", return_value=_Ctx()),
        patch.object(cli, "FileTrackingStore", return_value=_Ctx()),
        patch.object(cli, "AdlsBronzeSource", return_value=FakeBronze(objs)),
        patch.object(cli, "TableTrackingSource", return_value=tracking),
        patch.object(cli, "make_emitter", return_value=_emitter_ctx(emitter)),
    ]
    return stack


def _emitter_ctx(emitter):
    class E(_Ctx):
        async def __aenter__(self):
            return emitter

    return E()


def _run(argv, objs, tracking, emitter):
    from contextlib import ExitStack

    with ExitStack() as st:
        for p in _patched(objs, tracking, emitter):
            st.enter_context(p)
        return cli.main(argv)


def test_default_is_dry_run_and_writes_report(tmp_path, capsys) -> None:
    objs = [obj(9068, 1), obj(9068, 2)]
    emitter = FakeEmitter()
    out = tmp_path / "r.json"
    rc = _run(["--site", "9068", "--output", str(out)], objs, _tracking(objs), emitter)
    assert rc == 0 and emitter.sent == []
    report = json.loads(out.read_text())
    assert report["mode"] == "dry-run"
    assert report["sites"]["9068"]["would_emit"] == 1
    assert report["sites"]["9068"]["skipped_duplicate_version"] == 1
    assert "site 9068" in capsys.readouterr().out


def test_emit_flag_sends_and_failure_exits_nonzero() -> None:
    objs = [obj(9068, 1)]
    ok = FakeEmitter()
    assert _run(["--all", "--emit"], objs, _tracking(objs), ok) == 0
    assert len(ok.sent) == 1
    bad = FakeEmitter(fail_on=0)
    assert _run(["--all", "--emit"], objs, _tracking(objs), bad) == 1


def test_unresolved_object_exits_nonzero() -> None:
    objs = [obj(9068, 1)]
    assert _run(["--all"], objs, FakeTracking({}), FakeEmitter()) == 1


def test_requires_site_or_all() -> None:
    with pytest.raises(SystemExit):
        cli.main([])
    with pytest.raises(SystemExit):
        cli.main(["--all", "--site", "1"])
