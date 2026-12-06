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
* Same outage, second lesson: every check above trusts what GitHub says about
  RUNS. guard() therefore also looks at the DATA: if the newest *_snap_* asset
  in the day's release is older than FRESH_MIN minutes, capture is down no
  matter what the run list claims, so it alerts and dispatches.
* chain-guard's own cron ("every 10 min") fired about 3 times a day, so it
  could not have noticed quickly anyway. guard_loop() keeps one guard job
  alive for hours, checking every 10 minutes, and starts its own successor.
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import config, github
from .chunks import ChunkInfo, chunk_info

NOT_STARTED = {"queued", "waiting", "pending", "requested"}
# A healthy successor waits for the current run (~10 min) plus the pacer
# environment timer (4 min). Anything not started after this is a zombie.
STALE_MIN = 30
# Data check: snapshots land every ~5 min, so 20 min = four missed in a row.
FRESH_MIN = 20
# sin.json holds 24 h of trend. Snapshots capture it every 5 min; when they are
# down only `daily` does, and its cron has drifted to 31 h apart (2026-11-30 ->
# 12-02: no run at all on 12-01, 288 trend minutes lost). Past this age the
# guard starts `daily` itself.
SIN_BACKSTOP_H = 12
DATA_ALERT = "snapshot-data-stale"
GUARD_WORKFLOW = "chain-guard.yml"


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


def _dispatch(workflow: str, ref: str = "main", inputs: dict | None = None) -> None:
    body: dict = {"ref": ref}
    if inputs:
        body["inputs"] = inputs
    github.request("POST", f"/repos/{github.repo()}/actions/workflows/{workflow}/dispatches", body)


def start_if_idle(workflow: str, ref: str = "main") -> tuple[bool, int, list[int]]:
    """Dispatch `workflow` unless a run of it is queued or running (stale queued
    runs are force-cancelled and ignored). Returns (started, n_active, stale_ids)."""
    runs = github.request("GET", f"/repos/{github.repo()}/actions/workflows/{workflow}/runs?per_page=20")
    wr = runs.get("workflow_runs", [])
    stale = clear_stale(wr)
    active = [r for r in wr if r.get("status") != "completed" and not is_stale(r)]
    if active:
        return False, len(active), stale
    _dispatch(workflow, ref)
    return True, 0, stale


def restart_if_idle(workflow: str = "snapshot.yml", ref: str = "main") -> str:
    """Guard: if no run of the workflow is queued or running, start one.
    Covers runs that never start (2026-10-05 19:19: 'job was not acquired by
    Runner'), which therefore never queue their own successor."""
    started, n_active, stale = start_if_idle(workflow, ref)
    if not started:
        return f"chain alive ({n_active} run(s) queued or running)"
    note = f" (ignored stale queued run(s) {stale})" if stale else ""
    return "chain was idle: started a snapshot run" + note


# --------------------------------------------------------------------------
# Data-driven health check
# --------------------------------------------------------------------------
def recent_chunks(now: datetime) -> list[ChunkInfo]:
    """Chunks in today's raw release (UTC); yesterday's too when today has no
    snapshot yet (just after midnight, or a day with no capture). Raises if
    GitHub cannot be read: 'unknown' must not be mistaken for 'no data'."""
    infos: list[ChunkInfo] = []
    for day in (now, now - timedelta(days=1)):
        rel = github.release_by_tag(f"{config.RELEASE_PREFIX}{day:%Y-%m-%d}")
        if rel is not None:
            infos += [i for i in (chunk_info(Path(a["name"])) for a in github.release_assets(rel)) if i]
        if any(i.kind == "snap" for i in infos):
            break
    return infos


def newest(infos: list[ChunkInfo], keep) -> datetime | None:
    return max((i.started_utc for i in infos if keep(i)), default=None)


def guard(now: datetime | None = None) -> list[str]:
    """One guard pass: run-status check, then the data check. Returns log lines."""
    now = now or datetime.now(timezone.utc)
    out: list[str] = []
    dispatched = False
    try:
        msg = restart_if_idle()
        dispatched = msg.startswith("chain was idle")
        out.append(msg)
    except Exception as e:  # noqa: BLE001 - the data check below still runs
        out.append(f"run-status check failed ({e})")

    try:
        infos = recent_chunks(now)
    except Exception as e:  # noqa: BLE001 - unknown is not stale: no alert, no dispatch
        out.append(f"data check skipped: could not list release assets ({e})")
        return out

    last_snap = newest(infos, lambda i: i.kind == "snap")
    age = None if last_snap is None else (now - last_snap).total_seconds() / 60
    if age is None or age > FRESH_MIN:
        seen = "none today or yesterday (UTC)" if last_snap is None else f"{last_snap:%Y-%m-%d %H:%M}Z ({age:.0f} min ago)"
        github.raise_alert(
            DATA_ALERT, "No new snapshot chunk in the last 20 minutes",
            f"Newest `*_snap_*` asset in the raw releases: {seen}; checked {now:%Y-%m-%d %H:%M}Z.\n\n"
            "This check reads the data, not the run list, so it also fires when GitHub reports the "
            "`snapshot` chain as alive (2026-11-22..12-06: a run sat queued for 14 days). A snapshot run "
            "was dispatched. If this issue is still open in 30 minutes: Actions -> snapshot -> cancel "
            "anything queued or running, then Run workflow. It closes by itself when chunks arrive again.",
            repeat_after_h=6)
        if not dispatched:
            try:
                _dispatch("snapshot.yml")
                out.append(f"DATA STALE (newest snapshot: {seen}): alert raised, snapshot run dispatched")
            except Exception as e:  # noqa: BLE001
                out.append(f"DATA STALE (newest snapshot: {seen}): alert raised, dispatch FAILED ({e})")
        else:
            out.append(f"DATA STALE (newest snapshot: {seen}): alert raised")
    else:
        github.resolve_alert(DATA_ALERT, f"newest snapshot chunk {last_snap:%Y-%m-%d %H:%M}Z")
        out.append(f"data fresh: newest snapshot chunk is {age:.0f} min old")

    last_sin = newest(infos, lambda i: i.n_ok > 0 and "sin" not in i.failed)
    if last_sin is None or now - last_sin > timedelta(hours=SIN_BACKSTOP_H):
        try:
            started, n_active, _ = start_if_idle("daily.yml")
            out.append("sin.json not captured for over 12 h: " +
                       ("started `daily` (backstop fetch)" if started else f"`daily` already active ({n_active})"))
        except Exception as e:  # noqa: BLE001
            out.append(f"sin.json not captured for over 12 h; could not start `daily` ({e})")
    return out


# --------------------------------------------------------------------------
# Long-running guard
# --------------------------------------------------------------------------
def other_guard(runs: list[dict], me: int | None, handover_from: int | None, max_min: float,
                now: datetime | None = None) -> int | None:
    """Id of an older guard run that is (plausibly) still looping, else None.
    Not counted: this run, the run that handed over to it (it is just exiting),
    runs queued longer than STALE_MIN, and runs 'in progress' for longer than a
    loop can last. The oldest live run wins, so two started together don't both quit."""
    for r in sorted(runs, key=lambda r: int(r.get("id", 0))):
        rid = int(r.get("id", 0))
        if rid == handover_from or (me is not None and rid >= me):
            continue
        if r.get("status") == "completed" or is_stale(r, now):
            continue
        if r.get("status") == "in_progress" and _age_min(r, now) > max_min:
            continue
        return rid
    return None


def guard_loop(minutes: float, every_s: float = 600, *, handover_from: str = "",
               sleep=time.sleep, clock=time.monotonic) -> str:
    """Run guard() every `every_s` seconds for `minutes`, then dispatch a successor."""
    me = int(os.environ["GITHUB_RUN_ID"]) if os.environ.get("GITHUB_RUN_ID") else None
    prev = int(handover_from) if str(handover_from).strip().isdigit() else None
    try:
        runs = github.request("GET", f"/repos/{github.repo()}/actions/workflows/{GUARD_WORKFLOW}/runs?per_page=20")
        other = other_guard(runs.get("workflow_runs", []), me, prev, minutes + 30)
        if other:
            return f"guard loop already running (run {other}); nothing to do"
    except Exception as e:  # noqa: BLE001 - two loops are harmless, no loop is not
        print(f"[chain-guard] could not list guard runs ({e}); looping anyway", flush=True)
    end = clock() + minutes * 60
    passes = 0
    while True:
        try:
            for line in guard():
                print(f"[chain-guard] {line}", flush=True)
        except Exception as e:  # noqa: BLE001 - never let one bad pass end the loop
            print(f"[chain-guard] pass failed ({type(e).__name__}: {e})", flush=True)
        passes += 1
        if clock() + every_s > end:
            break
        sleep(every_s)
    last = None
    for attempt in range(1, 6):
        try:
            _dispatch(GUARD_WORKFLOW, inputs={"handover_from": str(me or "")})
            return f"{passes} pass(es) done; dispatched the next guard loop"
        except Exception as e:  # noqa: BLE001
            last = e
            sleep(5 * attempt)
    raise RuntimeError(f"could not dispatch the next guard loop: {last}")
