#!/usr/bin/env python3
"""What PikPak charges for, per file: runs on the NAS beside the rclone mount.

Every --interval seconds it asks the mount's RC for core/stats and
core/transferred. The VFS cache accounts each download from PikPak as a
transfer named by the file's path (srcFs "pikpak:"), so the growth of those
transfers between two polls is what PikPak counted, by file. Reads served
from the cache never show up, which is the point: this is the quota's view.

Tables (SQLite, --db):
  downloads(ts, name, bytes)   bytes downloaded for one file since the last poll
  totals(ts, rc_bytes, dl_bytes, errors)
                               once a minute: the RC's own running byte counter
                               (uploads included; it restarts with rclone), the
                               downloads this script counted in that minute, and
                               the RC's error count

    nas_meter.py [--db meter.db] run [--interval 5]
    nas_meter.py [--db meter.db] export --since <unix ts>   # JSON lines, for report.py

The RC address and login come from --env (RCLONE_RC_USER / RCLONE_RC_PASS,
the rclone-pikpak unit's EnvironmentFile) and --url. Python stdlib only.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sqlite3
import sys
import time
import urllib.request

SCHEMA = """
CREATE TABLE IF NOT EXISTS downloads (ts REAL NOT NULL, name TEXT NOT NULL, bytes INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS downloads_ts ON downloads (ts);
CREATE TABLE IF NOT EXISTS totals (ts REAL NOT NULL, rc_bytes INTEGER, dl_bytes INTEGER, errors INTEGER);
CREATE INDEX IF NOT EXISTS totals_ts ON totals (ts);
"""


def read_env(path: str) -> dict[str, str]:
    """KEY=VALUE lines (optionally `export`ed and quoted), as systemd reads them."""
    out = {}
    try:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.removeprefix("export ").split("=", 1)
                out[k.strip()] = v.strip().strip("'\"")
    except FileNotFoundError:
        pass
    return out


class RC:
    def __init__(self, url: str, user: str | None, password: str | None, timeout: float = 20):
        self.url = url.rstrip("/") + "/"
        self.timeout = timeout
        self.auth = None
        if user:
            self.auth = "Basic " + base64.b64encode(f"{user}:{password or ''}".encode()).decode()

    def call(self, method: str, params: dict | None = None) -> dict:
        req = urllib.request.Request(self.url + method, data=json.dumps(params or {}).encode(),
                                     headers={"Content-Type": "application/json"})
        if self.auth:
            req.add_header("Authorization", self.auth)
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            return json.load(r)


def is_download(t: dict, remote: str) -> bool:
    """A VFS cache download names the remote as srcFs; uploads name it as dstFs."""
    if "srcFs" in t:
        return str(t["srcFs"]).startswith(remote)
    return "dstFs" not in t            # no direction given at all: treat as a read


class Tracker:
    """Bytes downloaded per file between two polls.

    In-flight transfers have no id, and one file can have several downloaders
    at once (different ranges), so it works on per-name sums: growth =
    (in flight now) + (finished since the last poll) - (in flight last poll).
    A transfer that starts and ends between two polls is counted whole; one
    that ends and falls off the RC's finished list unseen is undercounted,
    which the totals table shows up."""

    def __init__(self, remote: str = "pikpak:", keep: int = 5000):
        self.remote = remote
        self.keep = keep
        self.prev: dict[str, int] = {}
        self.seen: dict[tuple, None] = {}       # finished transfers already counted (ordered, bounded)
        self.primed = False

    def step(self, transferring: list[dict], transferred: list[dict]) -> dict[str, int]:
        cur: dict[str, int] = {}
        for t in transferring or []:
            if is_download(t, self.remote):
                cur[t["name"]] = cur.get(t["name"], 0) + int(t.get("bytes") or 0)
        done: dict[str, int] = {}
        for t in transferred or []:
            if not is_download(t, self.remote):
                continue
            k = (t.get("name"), t.get("started_at"), t.get("completed_at"))
            if k in self.seen:
                continue
            self.seen[k] = None
            done[t["name"]] = done.get(t["name"], 0) + int(t.get("bytes") or 0)
        while len(self.seen) > self.keep:
            self.seen.pop(next(iter(self.seen)))
        if not self.primed:                     # the first poll's finished list is history
            self.primed = True
            self.prev = cur
            return {}
        out = {}
        for n in set(cur) | set(done) | set(self.prev):
            d = cur.get(n, 0) + done.get(n, 0) - self.prev.get(n, 0)
            if d > 0:
                out[n] = d
        self.prev = cur
        return out


def open_db(path: str) -> sqlite3.Connection:
    db = sqlite3.connect(path, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


def run(args) -> None:
    env = {**read_env(os.path.expanduser(args.env)), **os.environ}
    rc = RC(args.url, env.get("RCLONE_RC_USER"), env.get("RCLONE_RC_PASS"))
    db = open_db(os.path.expanduser(args.db))
    tr = Tracker(args.remote)
    minute_dl = 0
    next_total = 0.0
    failing = False
    while True:
        t0 = time.time()
        try:
            stats = rc.call("core/stats")
            done = rc.call("core/transferred").get("transferred") or []
            deltas = tr.step(stats.get("transferring") or [], done)
            if deltas:
                db.executemany("INSERT INTO downloads VALUES (?,?,?)", [(t0, n, b) for n, b in deltas.items()])
            minute_dl += sum(deltas.values())
            if t0 >= next_total:
                db.execute("INSERT INTO totals VALUES (?,?,?,?)",
                           (t0, int(stats.get("bytes") or 0), minute_dl, int(stats.get("errors") or 0)))
                minute_dl = 0
                next_total = t0 + 60
            db.commit()
            if failing:
                print(time.strftime("%F %T"), "RC answers again", flush=True)
                failing = False
        except Exception as e:                  # the mount restarting, the NAS busy: keep going
            if not failing:
                print(time.strftime("%F %T"), "poll failed:", repr(e)[:300], flush=True)
                failing = True
            tr.primed = False                   # a restarted rclone has fresh counters
        time.sleep(max(0.5, args.interval - (time.time() - t0)))


def export(args) -> None:
    db = open_db(os.path.expanduser(args.db))
    w = sys.stdout.write
    for ts, name, b in db.execute("SELECT ts, name, bytes FROM downloads WHERE ts >= ? ORDER BY ts", (args.since,)):
        w(json.dumps({"k": "dl", "ts": ts, "name": name, "bytes": b}, ensure_ascii=False) + "\n")
    for ts, rcb, dlb, err in db.execute("SELECT ts, rc_bytes, dl_bytes, errors FROM totals WHERE ts >= ? ORDER BY ts",
                                        (args.since,)):
        w(json.dumps({"k": "total", "ts": ts, "rc_bytes": rcb, "dl_bytes": dlb, "errors": err}) + "\n")


def main(argv=None) -> None:
    here = os.path.dirname(os.path.abspath(__file__))
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--db", default=os.path.join(here, "meter.db"))
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--url", default="http://192.168.11.102:5572/")
    r.add_argument("--env", default="~/.config/rclone/rc.env")
    r.add_argument("--remote", default="pikpak:")
    r.add_argument("--interval", type=float, default=5)
    e = sub.add_parser("export")
    e.add_argument("--since", type=float, default=0)
    args = p.parse_args(argv)
    run(args) if args.cmd == "run" else export(args)


if __name__ == "__main__":
    main()
