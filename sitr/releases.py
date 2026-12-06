"""Raw chunk storage in GitHub Releases: one release per UTC day (raw-YYYY-MM-DD),
one asset per fetch. Uploads happen in the workflow (gh CLI); this module
lists and downloads."""
from __future__ import annotations

import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import config, github
from .chunks import chunk_info
from .consolidate import read_ledger


MAX_LOOKBACK_DAYS = 90


def raw_releases(since: datetime, until: datetime | None = None) -> list[dict]:
    """Raw releases for UTC days in [since, until) (until defaults to now, inclusive of today)."""
    last = until - timedelta(days=1) if until else None
    return github.raw_releases(since, last, config.RELEASE_PREFIX)


def lookback_start(ledger_chunks, now: datetime, days: int) -> datetime:
    """First UTC day to scan for chunks to ingest.

    Normally `days` back. But if consolidation has been failing for longer than
    that (2026-11-12..12-06: 23 days), a fixed window would silently skip the
    days that fell out of it, although their raw chunks are safe in Releases.
    So reach back to the day of the newest ingested chunk when that is older,
    capped at MAX_LOOKBACK_DAYS."""
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    start = today - timedelta(days=days)
    newest = None
    for name in ledger_chunks:
        info = chunk_info(Path(str(name)))
        if info and (newest is None or info.started_utc > newest):
            newest = info.started_utc
    if newest is not None:
        start = min(start, newest.replace(hour=0, minute=0, second=0, microsecond=0))
    return max(start, today - timedelta(days=MAX_LOOKBACK_DAYS))


def download_asset(asset: dict, dest: Path, attempts: int = 4) -> Path:
    dest.mkdir(parents=True, exist_ok=True)
    target = dest / asset["name"]
    if target.exists() and target.stat().st_size == asset.get("size", -1):
        return target
    headers = {"Accept": "application/octet-stream", "User-Agent": "sitr-panama-archive"}
    if github.token():
        headers["Authorization"] = f"Bearer {github.token()}"
    for i in range(1, attempts + 1):
        try:
            req = urllib.request.Request(asset["url"], headers=headers)
            with urllib.request.urlopen(req, timeout=120) as resp:
                data = resp.read()
            if asset.get("size") and len(data) != asset["size"]:
                raise IOError(f"size mismatch {len(data)} != {asset['size']}")
            tmp = target.with_suffix(".part")
            tmp.write_bytes(data)
            tmp.replace(target)
            return target
        except Exception:  # noqa: BLE001
            if i == attempts:
                raise
            time.sleep(2 ** i)
    return target


def download_recent(dest: Path, *, days: int = 14, data_dir: Path = config.DATA_DIR) -> list[Path]:
    done = set(read_ledger(data_dir)["chunk"])
    since = lookback_start(done, datetime.now(timezone.utc), days)
    print(f"[download] scanning releases from {since:%Y-%m-%d}", flush=True)
    got = []
    for rel in raw_releases(since=since):
        for asset in github.release_assets(rel):
            if asset["name"].startswith("sitr_") and asset["name"] not in done:
                got.append(download_asset(asset, dest))
    print(f"[download] {len(got)} chunks to ingest", flush=True)
    return got


def download_month(month: str, dest: Path) -> list[Path]:
    """All chunks for a calendar month (UTC), e.g. '2026-09'."""
    start = datetime.strptime(month + "-01", "%Y-%m-%d").replace(tzinfo=timezone.utc)
    end = (start + timedelta(days=32)).replace(day=1)
    got = []
    for rel in raw_releases(since=start, until=end):
        for asset in github.release_assets(rel):
            if asset["name"].startswith("sitr_"):
                got.append(download_asset(asset, dest))
    return got
