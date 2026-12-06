"""Keep the snapshot chain alive: queue exactly one successor run.

Stdlib only (the snapshot job installs nothing).

History (why this is Python, not inline shell):
* 2026-10-01..05: the shell version counted pending runs without excluding the
  run doing the counting. Right after a run starts, GitHub's run list can still
  report it as "pending", so it concluded a successor already existed, queued
  nothing, and the chain died until a (very late) cron restart: 2-6 h gaps.
* A failed listing made the shell compare "" to "0" and also queue nothing.
Now: own run excluded, and if the listing fails we dispatch anyway. Duplicates
are harmless: the concurrency group keeps one pending run, and pace.py keeps
>= 285 s between fetches no matter how many runs exist.
* 2026-11-22..12-06: a dispatched run stayed "queued" for two weeks without
  ever getting a runner (it could not even be cancelled from the UI). Both the
  chain and the guard counted it as a live successor, so nothing was
  dispatched and 5-minute capture stopped for 14 days while every run reported
  success. Now a run that has not started within STALE_MIN minutes is treated
  as dead: we try to force-cancel it and ignore it when counting.
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone

from . import github

NOT_STARTED = {"queued", "waiting", "pending", "requested"}
# A healthy successor waits for the current run (~10 min) plus the pacer
# environment timer (4 min). Anything not started after this is a zombie.
STALE_MIN = 30


def _age_min(run: dict, now: datetime | None = None) -> float:
    ts = run.get("created_at") or run.get("run_started_at")
    if not ts:
        return 0.0
    t = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return ((now or datetime.now(timezone.utc)) - t).total_seconds() / 60


def is_stale(run: dict, now: datetime | None = None) -> bool:
    return run.get("status") in NOT_STARTED and _age_min(run, now) > STALE_MIN


def pending_successors(runs: list[dict], me: int | None, now: datetime | None = None) -> int:
    return sum(
        1 for r in runs
        if r.get("id") != me and r.get("status") in NOT_STARTED and not is_stale(r, now)
    )


def clear_stale(runs: list[dict]) -> list[int]:
    """Force-cancel runs stuck before starting; never raises."""
    cleared = []
    for r in runs:
        if is_stale(r):
            try:
                github.request("POST", f"/repos/{github.repo()}/actions/runs/{r['id']}/force-cancel")
                cleared.append(r["id"])
            except Exception as e:  # noqa: BLE001 - ignored in counts either way
                print(f"[chain] could not force-cancel stale run {r.get('id')}: {e}", flush=True)
    return cleared


def queue_next(workflow: str = "snapshot.yml", ref: str = "main", sleep=time.sleep) -> str:
    me = int(os.environ["GITHUB_RUN_ID"]) if os.environ.get("GITHUB_RUN_ID") else None
    try:
        runs = github.request("GET", f"/repos/{github.repo()}/actions/workflows/{workflow}/runs?per_page=20")
        wr = runs.get("workflow_runs", [])
        stale = clear_stale(wr)
        if stale:
            print(f"[chain] force-cancelled stale queued run(s): {stale}", flush=True)
        n = pending_successors(wr, me)
        if n:
            return f"already queued ({n} pending run(s) other than this one); not dispatching"
    except Exception as e:  # noqa: BLE001 - can't tell: dispatch anyway (safe, see docstring)
        print(f"[chain] could not list runs ({e}); dispatching anyway", flush=True)
    last = None
    for attempt in range(1, 6):
        try:
            github.request("POST", f"/repos/{github.repo()}/actions/workflows/{workflow}/dispatches", {"ref": ref})
            return "dispatched next run"
        except Exception as e:  # noqa: BLE001
            last = e
            sleep(5 * attempt)
    raise RuntimeError(f"could not dispatch next run after 5 attempts: {last}")


def restart_if_idle(workflow: str = "snapshot.yml", ref: str = "main") -> str:
    """Guard: if no run of the workflow is queued or running, start one.
    Covers runs that never start (2026-10-05 19:19: 'job was not acquired by
    Runner'), which therefore never queue their own successor."""
    runs = github.request("GET", f"/repos/{github.repo()}/actions/workflows/{workflow}/runs?per_page=20")
    wr = runs.get("workflow_runs", [])
    stale = clear_stale(wr)
    active = [r for r in wr if r.get("status") != "completed" and not is_stale(r)]
    if active:
        return f"chain alive ({len(active)} run(s) queued or running)"
    github.request("POST", f"/repos/{github.repo()}/actions/workflows/{workflow}/dispatches", {"ref": ref})
    note = f" (ignored stale queued run(s) {stale})" if stale else ""
    return "chain was idle: started a snapshot run" + note
