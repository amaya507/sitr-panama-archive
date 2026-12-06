"""chain-guard: the data-driven health check, the guard loop, and the release
listing that broke `daily` from 2026-11-12 to 2026-12-06."""
from __future__ import annotations

import io
import urllib.error
from datetime import datetime, timedelta, timezone

import pytest

from sitr import chain, github

NOW = datetime(2026, 12, 6, 19, 30, tzinfo=timezone.utc)


def snap(t: datetime, kind: str = "snap", ok: str = "ok6of6") -> dict:
    return {"name": f"sitr_{t:%Y%m%dT%H%M%SZ}_{kind}_{ok}.tar.gz"}


def http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://api.github.com/x", code, "err", {}, io.BytesIO(b""))


class FakeGitHub:
    """Stands in for github.request: releases by tag, their assets, workflow runs."""

    def __init__(self, releases=None, runs=None, fail_assets=False):
        self.releases = releases or {}      # tag -> [asset dicts]
        self.runs = runs or {}              # workflow file -> [run dicts]
        self.fail_assets = fail_assets
        self.calls: list[tuple[str, str, dict | None]] = []

    def dispatched(self, workflow: str) -> list[dict]:
        return [d for m, p, d in self.calls if m == "POST" and p.endswith(f"/workflows/{workflow}/dispatches")]

    def __call__(self, method, path, data=None, **kw):
        self.calls.append((method, path, data))
        if method == "POST":
            return None
        if "/releases/tags/" in path:
            tag = path.rsplit("/", 1)[1]
            if tag not in self.releases:
                raise http_error(404)
            return {"id": tag, "tag_name": tag}
        if "/assets" in path:
            if self.fail_assets:
                raise http_error(502)
            tag = path.split("/releases/")[1].split("/")[0]
            return self.releases[tag] if "page=1" in path else []
        if "/runs" in path:
            wf = path.split("/workflows/")[1].split("/")[0]
            return {"workflow_runs": self.runs.get(wf, [])}
        raise AssertionError(f"unexpected call {method} {path}")


@pytest.fixture
def alerts(monkeypatch):
    log = {"raised": [], "resolved": []}
    monkeypatch.setattr(github, "raise_alert", lambda key, *a, **k: log["raised"].append(key))
    monkeypatch.setattr(github, "resolve_alert", lambda key, *a, **k: log["resolved"].append(key))
    return log


def install(monkeypatch, fake):
    monkeypatch.setattr(github, "request", fake)
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    return fake


RUNNING = {"id": 9, "status": "in_progress", "created_at": "2026-12-06T19:25:00Z"}


def test_fresh_data_raises_nothing_and_closes_the_alert(monkeypatch, alerts):
    gh = install(monkeypatch, FakeGitHub(
        {"raw-2026-12-06": [snap(NOW - timedelta(minutes=m)) for m in (4, 9, 14)]}, {"snapshot.yml": [RUNNING]}))
    out = chain.guard(NOW)
    assert alerts == {"raised": [], "resolved": [chain.DATA_ALERT]}
    assert gh.dispatched("snapshot.yml") == []
    assert "data fresh" in out[-1]


def test_stale_data_alerts_and_dispatches_even_when_runs_look_alive(monkeypatch, alerts):
    """The 2026-11-22 outage: the run list said 'alive', the data said otherwise."""
    gh = install(monkeypatch, FakeGitHub(
        {"raw-2026-12-06": [snap(NOW - timedelta(minutes=21)), snap(NOW - timedelta(minutes=1), "trend", "ok1of1")]},
        {"snapshot.yml": [RUNNING]}))
    out = chain.guard(NOW)
    assert out[0].startswith("chain alive")
    assert alerts["raised"] == [chain.DATA_ALERT] and alerts["resolved"] == []
    assert gh.dispatched("snapshot.yml") == [{"ref": "main"}]


def test_exactly_at_threshold_is_still_fresh(monkeypatch, alerts):
    install(monkeypatch, FakeGitHub({"raw-2026-12-06": [snap(NOW - timedelta(minutes=20))]}, {"snapshot.yml": [RUNNING]}))
    chain.guard(NOW)
    assert alerts["raised"] == []


def test_idle_chain_with_stale_data_dispatches_once(monkeypatch, alerts):
    gh = install(monkeypatch, FakeGitHub({"raw-2026-12-06": [snap(NOW - timedelta(hours=3))]}, {"snapshot.yml": []}))
    chain.guard(NOW)
    assert alerts["raised"] == [chain.DATA_ALERT]
    assert len(gh.dispatched("snapshot.yml")) == 1


def test_just_after_midnight_falls_back_to_yesterdays_release(monkeypatch, alerts):
    now = datetime(2026, 12, 7, 0, 3, tzinfo=timezone.utc)
    gh = install(monkeypatch, FakeGitHub(
        {"raw-2026-12-06": [snap(datetime(2026, 12, 6, 23, 58, tzinfo=timezone.utc))]}, {"snapshot.yml": [RUNNING]}))
    chain.guard(now)
    assert alerts["raised"] == [] and gh.dispatched("snapshot.yml") == []


def test_no_snapshot_in_two_days_is_stale(monkeypatch, alerts):
    """A day with only the backstop chunk (2026-11-23..12-05) must not pass as healthy."""
    gh = install(monkeypatch, FakeGitHub(
        {"raw-2026-12-06": [snap(NOW - timedelta(hours=1), "trend", "ok1of1")]}, {"snapshot.yml": [RUNNING]}))
    chain.guard(NOW)
    assert alerts["raised"] == [chain.DATA_ALERT]
    assert len(gh.dispatched("snapshot.yml")) == 1
    assert gh.dispatched("daily.yml") == []   # sin.json was captured an hour ago


def test_unreadable_listing_is_unknown_not_stale(monkeypatch, alerts):
    gh = install(monkeypatch, FakeGitHub({"raw-2026-12-06": []}, {"snapshot.yml": [RUNNING]}, fail_assets=True))
    out = chain.guard(NOW)
    assert alerts == {"raised": [], "resolved": []}
    assert gh.dispatched("snapshot.yml") == []
    assert "data check skipped" in out[-1]


def test_sin_not_captured_for_12h_starts_daily_unless_already_active(monkeypatch, alerts):
    old = [snap(NOW - timedelta(hours=13), "trend", "ok1of1")]
    gh = install(monkeypatch, FakeGitHub({"raw-2026-12-06": old}, {"snapshot.yml": [RUNNING], "daily.yml": []}))
    chain.guard(NOW)
    assert len(gh.dispatched("daily.yml")) == 1
    gh = install(monkeypatch, FakeGitHub({"raw-2026-12-06": old}, {"snapshot.yml": [RUNNING], "daily.yml": [RUNNING]}))
    chain.guard(NOW)
    assert gh.dispatched("daily.yml") == []


def test_snapshot_without_sin_does_not_count_as_backstop(monkeypatch, alerts):
    assets = [snap(NOW - timedelta(minutes=3), ok="ok5of6-xsin"), snap(NOW - timedelta(hours=13))]
    gh = install(monkeypatch, FakeGitHub({"raw-2026-12-06": assets}, {"snapshot.yml": [RUNNING], "daily.yml": []}))
    chain.guard(NOW)
    assert alerts["raised"] == []                  # chunks are arriving
    assert len(gh.dispatched("daily.yml")) == 1    # but none of them holds sin.json


# ---------------------------------------------------------------- guard loop
def run(id_, status, age_min):
    return {"id": id_, "status": status, "created_at": (NOW - timedelta(minutes=age_min)).isoformat()}


def test_other_guard_rules():
    f = lambda runs, me=50, prev=None: chain.other_guard(runs, me, prev, max_min=360, now=NOW)  # noqa: E731
    assert f([run(40, "in_progress", 100)]) == 40
    assert f([run(40, "in_progress", 100)], prev=40) is None     # the loop handing over to us
    assert f([run(40, "completed", 100)]) is None
    assert f([run(40, "queued", 45)]) is None                    # stuck in the queue: dead
    assert f([run(40, "queued", 5)]) == 40
    assert f([run(40, "in_progress", 500)]) is None              # longer than any loop lasts
    assert f([run(60, "in_progress", 1)]) is None                # newer than us: it yields, we don't
    assert f([run(50, "in_progress", 1)]) is None                # ourselves


def test_loop_checks_repeatedly_then_hands_over(monkeypatch, alerts):
    gh = install(monkeypatch, FakeGitHub(
        {f"raw-{datetime.now(timezone.utc):%Y-%m-%d}": [snap(datetime.now(timezone.utc))]},
        {"snapshot.yml": [RUNNING], "chain-guard.yml": []}))
    monkeypatch.setenv("GITHUB_RUN_ID", "77")
    t = [0.0]
    msg = chain.guard_loop(30, 600, sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])
    assert msg.startswith("4 pass(es)")          # t = 0, 10, 20, 30 min; a 5th would overrun
    assert gh.dispatched("chain-guard.yml") == [{"ref": "main", "inputs": {"handover_from": "77"}}]
    assert alerts["raised"] == []


def test_loop_exits_when_an_older_loop_is_alive(monkeypatch, alerts):
    live = {"id": 70, "status": "in_progress", "created_at": datetime.now(timezone.utc).isoformat()}
    gh = install(monkeypatch, FakeGitHub({}, {"chain-guard.yml": [live]}))
    monkeypatch.setenv("GITHUB_RUN_ID", "77")
    assert "already running (run 70)" in chain.guard_loop(30, 600, sleep=lambda s: None)
    assert gh.dispatched("chain-guard.yml") == [] and len(gh.calls) == 1


def test_loop_survives_a_failing_pass(monkeypatch):
    gh = install(monkeypatch, FakeGitHub({}, {"chain-guard.yml": []}))
    monkeypatch.setattr(chain, "guard", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    t = [0.0]
    msg = chain.guard_loop(15, 600, sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])
    assert msg.startswith("2 pass(es)") and len(gh.dispatched("chain-guard.yml")) == 1


# ------------------------------------------------- release listing and retries
class Resp:
    def __init__(self, body: bytes):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return self.body


def test_get_is_retried_on_5xx_and_truncated_bodies(monkeypatch):
    import http.client
    outcomes = [http_error(502), http.client.IncompleteRead(b""), Resp(b'{"ok": 1}')]
    seen = []

    def urlopen(req, timeout):
        seen.append(req.get_method())
        o = outcomes.pop(0)
        if isinstance(o, Exception):
            raise o
        return o

    monkeypatch.setattr(github.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(github, "_sleep", lambda s: None)
    assert github.request("GET", "/x") == {"ok": 1}
    assert seen == ["GET"] * 3


def test_404_and_posts_are_not_retried(monkeypatch):
    n = [0]

    def urlopen(req, timeout):
        n[0] += 1
        raise http_error(404 if req.get_method() == "GET" else 502)

    monkeypatch.setattr(github.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(github, "_sleep", lambda s: None)
    assert github.release_by_tag("raw-2026-12-01") is None and n[0] == 1
    with pytest.raises(urllib.error.HTTPError):
        github.request("POST", "/dispatches", {"ref": "main"})   # retrying could dispatch twice
    assert n[0] == 2


def test_raw_releases_are_fetched_per_day_and_missing_days_skipped(monkeypatch):
    """raw-2026-12-01 does not exist (no upload that day): not an error. And the
    25 MB `GET /releases` listing must never be requested again."""
    gh = install(monkeypatch, FakeGitHub({"raw-2026-11-30": [], "raw-2026-12-02": []}))
    day = lambda d: datetime(2026, 12, d, tzinfo=timezone.utc)  # noqa: E731
    rels = github.raw_releases(datetime(2026, 11, 30, 15, tzinfo=timezone.utc), day(2))
    assert [r["tag_name"] for r in rels] == ["raw-2026-11-30", "raw-2026-12-02"]
    assert all("/releases/tags/raw-" in p for _, p, _ in gh.calls) and len(gh.calls) == 3


def test_lookback_reaches_back_to_the_last_ingested_day():
    from sitr.releases import MAX_LOOKBACK_DAYS, lookback_start
    now = datetime(2026, 12, 6, 15, 43, tzinfo=timezone.utc)
    day = lambda m, d: datetime(2026, m, d, tzinfo=timezone.utc)  # noqa: E731
    # Ledger stopped on 13 Nov; a fixed 14-day window would start 22 Nov and drop 14-21 Nov.
    assert lookback_start(["sitr_20261113T235622Z_snap_ok6of6.tar.gz", "sitr_20260929T102401Z_manual_ok6of6.tar.gz"],
                          now, 14) == day(11, 13)
    assert lookback_start(["sitr_20261205T235622Z_snap_ok6of6.tar.gz"], now, 14) == day(11, 22)
    assert lookback_start([], now, 14) == day(11, 22)
    assert lookback_start(["sitr_20260101T000000Z_snap_ok6of6.tar.gz"], now, 14) == now.replace(
        hour=0, minute=0) - timedelta(days=MAX_LOOKBACK_DAYS)
