"""Backfill historical darts match odds from odds-api.io (free-plan historical endpoints).

Runs only inside the overnight GitHub Actions workflow (nightly.yml, job `historical_backfill`), with the
ODDS_API_IO_KEY secret. The key is never printed: request logs show the path and the other parameters only.

Flow
1. /v3/historical/events, one month at a time from START to today (sport=darts), paged with limit/skip.
   Saved to OUT/events/YYYY-MM.json.
2. /v3/historical/odds per finished event (eventId, bookmakers). Saved to OUT/odds/<eventId>.json.

Raw odds go into OUT (a workflow artifact, not committed: the repository is public and the data comes from a
paid-for provider). Only the list of event ids already fetched is committed, in PROGRESS, so the next run
carries on where this one stopped.

Budget: at most HOURLY requests in any rolling hour (the nightly odds refresh uses up to 20 of the plan's 100),
at most MAX_REQUESTS per run, and at most MAX_MINUTES of wall time.

python scripts/backfill_historical_odds.py [--probe]
  --probe  one events call and one odds call, to check parameters and response shapes
"""
from __future__ import annotations

import argparse
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

BASE = "https://api.odds-api.io/v3"
KEY = os.getenv("ODDS_API_IO_KEY", "")
START = os.getenv("BACKFILL_START", "2025-12-01")
BOOKMAKERS = os.getenv("BACKFILL_BOOKMAKERS", "Bet365,DraftKings")
HOURLY = int(os.getenv("BACKFILL_HOURLY", "75"))
MAX_REQUESTS = int(os.getenv("BACKFILL_MAX_REQUESTS", "400"))
MAX_MINUTES = int(os.getenv("BACKFILL_MAX_MINUTES", "320"))
OUT = Path(os.getenv("BACKFILL_OUT", "historical_odds_out"))
PROGRESS = Path("data_files/historical_backfill_progress.json")
LOG = OUT / "requests.log"

_times: list[float] = []
_used = 0
_t0 = time.monotonic()


class Budget(Exception):
    pass


def log(msg: str) -> None:
    msg = msg.replace(KEY, "***") if KEY else msg
    print(msg, flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    with LOG.open("a", encoding="utf-8") as fh:
        fh.write(msg + "\n")


def get(path: str, params: dict):
    """GET with the rolling-hour limiter; returns (status, parsed JSON or text)."""
    global _used
    if _used >= MAX_REQUESTS or (time.monotonic() - _t0) / 60 > MAX_MINUTES:
        raise Budget()
    while True:
        now = time.monotonic()
        _times[:] = [t for t in _times if now - t < 3600]
        if len(_times) < HOURLY:
            break
        wait = 3600 - (now - _times[0]) + 5
        if (now - _t0 + wait) / 60 > MAX_MINUTES:
            raise Budget()
        log(f"hourly budget {HOURLY} reached; waiting {wait / 60:.0f} min")
        time.sleep(wait)
    _times.append(time.monotonic()); _used += 1
    shown = "&".join(f"{k}={v}" for k, v in params.items())
    try:
        r = requests.get(f"{BASE}/{path}", params={"apiKey": KEY, **params}, timeout=60)
    except requests.RequestException as exc:
        log(f"#{_used} {path}?{shown} -> network error {type(exc).__name__}")
        return None, None
    try:
        body = r.json()
    except ValueError:
        body = r.text
    size = len(body) if isinstance(body, list) else (len(r.text))
    log(f"#{_used} {path}?{shown} -> HTTP {r.status_code} ({'list of ' if isinstance(body, list) else ''}{size})"
        + ("" if r.status_code == 200 else f" {r.text[:300]}"))
    return r.status_code, body


def load_progress() -> dict:
    if PROGRESS.exists():
        return json.loads(PROGRESS.read_text())
    return {"months_done": [], "events": {}, "odds_done": [], "odds_failed": {}}


def save_progress(p: dict) -> None:
    PROGRESS.parent.mkdir(parents=True, exist_ok=True)
    PROGRESS.write_text(json.dumps(p, indent=0, sort_keys=True))


def months(start: str):
    d = date.fromisoformat(start).replace(day=1)
    today = datetime.now(timezone.utc).date()
    while d <= today:
        nxt = (d.replace(day=28) + timedelta(days=4)).replace(day=1)
        yield d, min(nxt, today + timedelta(days=1)), d.strftime("%Y-%m")
        d = nxt


def fetch_events(p: dict, probe: bool) -> None:
    for a, b, tag in months(START):
        current = tag == datetime.now(timezone.utc).strftime("%Y-%m")
        if tag in p["months_done"] and not current:
            continue
        got, skip, limit = [], 0, 100
        while True:
            st, body = get("historical/events", {"sport": "darts", "from": f"{a}T00:00:00Z", "to": f"{b}T00:00:00Z",
                                                 "limit": limit, "skip": skip})
            if st != 200 or not isinstance(body, list):
                if isinstance(body, dict):
                    (OUT / "events").mkdir(parents=True, exist_ok=True)
                    (OUT / "events" / f"{tag}_response.json").write_text(json.dumps(body))
                return                                  # unknown shape or error: stop and look at the log
            got += body
            if probe or len(body) < limit:
                break
            skip += limit
        (OUT / "events").mkdir(parents=True, exist_ok=True)
        (OUT / "events" / f"{tag}.json").write_text(json.dumps(got))
        for e in got:
            eid = str(e.get("id"))
            p["events"][eid] = {"date": e.get("date"), "status": e.get("status"),
                                "league": (e.get("league") or {}).get("name") if isinstance(e.get("league"), dict) else e.get("league")}
        if not current:
            p["months_done"].append(tag)
        save_progress(p)
        log(f"{tag}: {len(got)} events")
        if probe:
            return


def fetch_odds(p: dict, probe: bool) -> None:
    done = set(p["odds_done"]) | set(p["odds_failed"])
    now = datetime.now(timezone.utc).isoformat()
    todo = [eid for eid, e in sorted(p["events"].items(), key=lambda x: x[1].get("date") or "")
            if eid not in done and (e.get("date") or "9") < now]
    log(f"{len(todo)} finished events without odds yet")
    (OUT / "odds").mkdir(parents=True, exist_ok=True)
    errors = 0
    for eid in todo[:1] if probe else todo:
        st, body = get("historical/odds", {"eventId": eid, "bookmakers": BOOKMAKERS})
        if st == 200:
            (OUT / "odds" / f"{eid}.json").write_text(json.dumps(body))
            p["odds_done"].append(eid); errors = 0
        elif st in (400, 404):
            p["odds_failed"][eid] = st
            errors += 1
        else:
            errors += 1
        if errors >= 5:
            log("5 failures in a row: stopping"); break
        if len(p["odds_done"]) % 20 == 0:
            save_progress(p)
    save_progress(p)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--probe", action="store_true")
    a = ap.parse_args()
    if os.getenv("GITHUB_ACTIONS") != "true" or not KEY:
        raise SystemExit("runs only in the overnight GitHub Actions job with ODDS_API_IO_KEY")
    p = load_progress()
    try:
        fetch_events(p, a.probe)
        fetch_odds(p, a.probe)
    except Budget:
        log("run budget reached")
    save_progress(p)
    log(f"done: {_used} requests; {len(p['events'])} events known, {len(p['odds_done'])} with odds, "
        f"{len(p['odds_failed'])} failed")


if __name__ == "__main__":
    main()
