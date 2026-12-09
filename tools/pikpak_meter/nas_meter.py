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

    nas_meter.py [--db meter.db] run [--interval 5] [--serve 0.0.0.0:8794]
    nas_meter.py [--db meter.db] export --since <unix ts>   # JSON lines, for report.py

With --serve, the same process answers jav-scout's Usage tab over HTTP
(every call needs "Authorization: Bearer <token>", the token read from
--token-file):
  GET /downloads?since=&until=   {rows: [[minute, name, bytes]]}, summed per minute
  GET /totals?since=&until=      {rows: [[ts, rc_bytes, dl_bytes, errors]]}
  GET /health                    {ok, rows}

The RC address and login come from --env (RCLONE_RC_USER / RCLONE_RC_PASS,
the rclone-pikpak unit's EnvironmentFile) and --url. Python stdlib only.
"""
from __future__ import annotations

import argparse
import base64
import hmac
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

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
    """A VFS cache download names the remote as srcFs; uploads name it as dstFs.
    One that names it as both is a server-side move or copy (an RC movefile:
    jav-scout's accepts, jasna-batch's cloud archive). PikPak does that itself
    and it costs no download quota, but rclone still lists it with its full
    size, so it doesn't count here."""
    if "srcFs" in t:
        return str(t["srcFs"]).startswith(remote) and not str(t.get("dstFs", "")).startswith(remote)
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


def query(db: sqlite3.Connection, path: str) -> dict | None:
    """The answer to one GET, or None for an unknown path."""
    u = urllib.parse.urlsplit(path)
    q = urllib.parse.parse_qs(u.query)
    since = float((q.get("since") or ["0"])[0])
    until = float((q.get("until") or ["1e12"])[0])
    if u.path == "/downloads":
        rows = db.execute("SELECT CAST(ts / 60 AS INTEGER) * 60 AS m, name, SUM(bytes) FROM downloads"
                          " WHERE ts >= ? AND ts < ? GROUP BY m, name ORDER BY m", (since, until)).fetchall()
        return {"rows": [list(r) for r in rows]}
    if u.path == "/totals":
        rows = db.execute("SELECT ts, rc_bytes, dl_bytes, errors FROM totals WHERE ts >= ? AND ts < ? ORDER BY ts",
                          (since, until)).fetchall()
        return {"rows": [list(r) for r in rows]}
    if u.path == "/health":
        return {"ok": True, "rows": db.execute("SELECT COUNT(*) FROM downloads").fetchone()[0]}
    return None


def serve(addr: str, db_path: str, token: str) -> ThreadingHTTPServer:
    """Answer GETs from jav-scout in a thread, read-only, behind the token."""
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            got = self.headers.get("Authorization", "")
            if not token or not hmac.compare_digest(got.encode(), f"Bearer {token}".encode()):
                return self._send(401, {"error": "unauthorized"})
            db = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
            try:
                body = query(db, self.path)
            except ValueError as e:
                return self._send(400, {"error": str(e)})
            finally:
                db.close()
            self._send(200, body) if body is not None else self._send(404, {"error": "not found"})

        def _send(self, code, body):
            data = json.dumps(body, ensure_ascii=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    host, port = addr.rsplit(":", 1)
    srv = ThreadingHTTPServer((host, int(port)), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def read_token(path: str) -> str:
    try:
        with open(os.path.expanduser(path)) as f:
            return f.read().strip()
    except FileNotFoundError:
        return ""


def run(args) -> None:
    env = {**read_env(os.path.expanduser(args.env)), **os.environ}
    rc = RC(args.url, env.get("RCLONE_RC_USER"), env.get("RCLONE_RC_PASS"))
    db = open_db(os.path.expanduser(args.db))
    if args.serve:
        token = read_token(args.token_file)
        if not token:
            sys.exit(f"--serve needs a token in {args.token_file}")
        serve(args.serve, os.path.expanduser(args.db), token)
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
    r.add_argument("--serve", help="HOST:PORT to answer jav-scout on, e.g. 0.0.0.0:8794")
    r.add_argument("--token-file", default="~/.config/pikpak-meter/token")
    e = sub.add_parser("export")
    e.add_argument("--since", type=float, default=0)
    args = p.parse_args(argv)
    run(args) if args.cmd == "run" else export(args)


if __name__ == "__main__":
    main()
