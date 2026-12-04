"""Backfill historical darts match odds from odds-api.io (free-plan historical endpoints).

Runs only inside the overnight GitHub Actions workflow (nightly.yml, job `historical_backfill`), with the
ODDS_API_IO_KEY secret. The key is never printed: request logs show the path and the other parameters only.

Flow
0. /v3/leagues?sport=darts once; PDC-tour leagues only (SKIP_LEAGUE drops Modus, WDF, women's, youth, ...).
1. /v3/historical/events per league and calendar month (the endpoint takes one league and at most 31 days) from
   START (odds exist from December 2025) to today. Saved to OUT/events/<league>_YYYY-MM.json.
2. /v3/historical/odds per settled event (eventId, bookmakers, markets=ML). Saved to OUT/odds/<eventId>.json.
Docs: https://docs.odds-api.io/guides/historical.md (free plans: historical/events and historical/odds).

Raw odds go into OUT; the workflow commits them only encrypted (the repository is public), with the request log
(no key in it) and PROGRESS, the list of event ids already fetched, so the next run carries on where this one
stopped.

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


# Leagues outside the PDC tour (thousands of small events a year would eat the request budget).
SKIP_LEAGUE = ("modus", "wdf", "women", "ladies", "youth", "junior", "development", "challenge", "lakeside", "bdo",
               "senior", "nine-dart", "exhibition", "virtual")


def darts_leagues(p: dict, probe: bool) -> list[str]:
    """League slugs for darts (/v3/leagues), PDC tour only; cached in the progress file."""
    if p.get("leagues"):
        return p["leagues"]
    st, body = get("leagues", {"sport": "darts"})
    (OUT / "events").mkdir(parents=True, exist_ok=True)
    (OUT / "events" / "leagues.json").write_text(json.dumps(body))
    if st != 200 or not isinstance(body, list):
        return []
    keep = [lg.get("slug") for lg in body if isinstance(lg, dict) and lg.get("slug")
            and not any(w in (lg.get("slug", "") + " " + lg.get("name", "")).lower() for w in SKIP_LEAGUE)]
    log(f"{len(body)} darts leagues, {len(keep)} kept: {', '.join(keep)}")
    p["leagues"] = keep
    save_progress(p)
    return keep


def fetch_events(p: dict, probe: bool) -> None:
    """/v3/historical/events per league and calendar month (one league per call, at most 31 days per call)."""
    leagues = darts_leagues(p, probe)
    done = set(p["months_done"])
    for a, b, tag in months(START):
        current = tag == datetime.now(timezone.utc).strftime("%Y-%m")
        for lg in leagues[:1] if probe else leagues:
            key = f"{lg}|{tag}"
            if key in done and not current:
                continue
            to = datetime.combine(b, datetime.min.time()) - timedelta(seconds=1)
            st, body = get("historical/events", {"sport": "darts", "league": lg, "from": f"{a}T00:00:00Z",
                                                 "to": to.strftime("%Y-%m-%dT%H:%M:%SZ")})
            if st != 200 or not isinstance(body, list):
                (OUT / "events").mkdir(parents=True, exist_ok=True)
                (OUT / "events" / f"{lg}_{tag}_response.json").write_text(json.dumps(body))
                return                                  # error: stop and look at the log
            (OUT / "events").mkdir(parents=True, exist_ok=True)
            (OUT / "events" / f"{lg}_{tag}.json").write_text(json.dumps(body))
            for e in body:
                p["events"][str(e.get("id"))] = {"date": e.get("date"), "status": e.get("status"), "league": lg}
            if not current:
                p["months_done"].append(key); done.add(key)
            save_progress(p)
            log(f"{lg} {tag}: {len(body)} events")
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
        st, body = get("historical/odds", {"eventId": eid, "bookmakers": BOOKMAKERS, "markets": "ML"})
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
