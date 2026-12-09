#!/usr/bin/env python3
"""Who reads PikPak on this box: which processes have files under the mount open.

Every --interval seconds it walks /proc/*/fd for links under --root (the CIFS
mount of the NAS's PikPak share). Each (process, file) pair becomes one session
row: when it was first and last seen open, how far into the file the process
got (fdinfo pos), how much the process read in all while it held the file
(/proc/<pid>/io rchar), and whose it is. Ownership comes from the process's
ancestors: the topmost known service (Stash, the Jasna bridge, the WhisperJAV
agent, an interactive shell) is the owner; the nearest Stash plugin folder and
the process's own name are the detail (subtitle-sync:ffmpeg, jasna-batch:jasna).
report.py joins these with the NAS meter's per-file downloads.

A read that costs PikPak traffic is slow (it waits on the network), so a 1 s
sampling interval catches it; something that opens and closes a file inside
one interval and is never seen again only misses its attribution, not its
bytes (the NAS meter still counts those).

    client_sampler.py [--db ~/.local/state/pikpak-meter/sampler.db] [--interval 1] [--serve 0.0.0.0:8793]

With --serve it also answers jav-scout's Usage tab over HTTP (every call
needs "Authorization: Bearer <token>", read from --token-file):
  GET /sessions?since=&until=   {rows: [[path, start, last, owner, detail, cmd]]},
                                the sessions open at any time in that window
  GET /health                   {ok, open}

The Jasna bridge (0.7.0) copies a PikPak source whole to the NAS before its
job, through the mount's RC: no process here holds that file. While a copy
runs, the bridge names it in its staging.json (--staging-file), and that is
recorded as a session of the bridge's ("jasna-bridge", detail "staged copy").

Runs as the user who owns the readers (it can only see its own processes'
fds). Python stdlib only.
"""
from __future__ import annotations

import argparse
import hmac
import json
import os
import re
import signal
import sqlite3
import stat
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SCHEMA = """
CREATE TABLE IF NOT EXISTS sessions (
    id INTEGER PRIMARY KEY,
    pid INTEGER NOT NULL,
    path TEXT NOT NULL,          -- relative to the mount root, as the NAS meter names files
    start REAL NOT NULL,
    last REAL NOT NULL,
    owner TEXT NOT NULL,
    detail TEXT,
    cmd TEXT,                    -- the process's command line, cut to 500 chars
    pos_max INTEGER,             -- furthest fd offset seen
    rchar_start INTEGER,         -- the process's read counter when first seen
    rchar_last INTEGER
);
CREATE INDEX IF NOT EXISTS sessions_path ON sessions (path);
CREATE INDEX IF NOT EXISTS sessions_last ON sessions (last);
"""

PLUGIN_RE = re.compile(r"/stash-plugins/plugins/([^/\s]+)/")


def service_of(comm: str, cmd: str) -> str | None:
    """The service a process stands for, if it is one of the known ones. Only the
    program and its first arguments count (the script, -m module): a later
    argument that merely mentions a name (a path, --add-dir=...) says nothing."""
    toks = cmd.lower().split()
    keep = toks[:1]
    if len(toks) > 2 and toks[1] == "-m":
        keep.append(toks[2])
    elif len(toks) > 1 and not toks[1].startswith("-"):
        keep.append(toks[1])
    low = " ".join(keep)
    if "stash-linux" in low:
        return "stash"
    if "jasna_bridge" in low or "stash-jasna-bridge" in low:
        return "jasna-bridge"
    if "whisperjav" in low:
        return "whisperjav"
    if "native-binary/claude" in low or comm == "claude":
        return "manual (claude)"
    if comm in ("sshd", "sshd-session"):
        return "manual (ssh)"
    if comm in ("code", "gnome-terminal-", "konsole", "tmux: server", "tmux"):
        return "manual"
    return None


def classify(chain: list[tuple[str, str]]) -> tuple[str, str]:
    """(owner, detail) for a process, given (comm, cmdline) from it up to init."""
    owner = None
    manual = None
    plugin = None
    for comm, cmd in chain:
        s = service_of(comm, cmd)
        if s and s.startswith("manual"):
            manual = manual or s                 # the nearest interactive marker
        elif s:
            owner = s                            # keep climbing: the topmost real service wins
        if plugin is None:
            m = PLUGIN_RE.search(cmd)
            if m:
                plugin = m.group(1)
    owner = owner or manual                      # a service started from a terminal is still the service
    if owner is None:                            # nothing known: name it by its topmost real ancestor
        tops = [c for c, _ in chain if c not in ("systemd", "init", "(sd-pam)")]
        owner = "other:" + (tops[-1] if tops else chain[0][0])
    comm = chain[0][0] if chain else "?"
    return owner, f"{plugin}:{comm}" if plugin else comm


def _read(path: str) -> str | None:
    try:
        with open(path, "rb") as f:
            return f.read().decode("utf-8", "replace")
    except OSError:
        return None


def proc_info(pid: int) -> tuple[str, str, int] | None:
    """(comm, cmdline, ppid) of a process."""
    stat = _read(f"/proc/{pid}/stat")
    if stat is None:
        return None
    r = stat.rfind(")")
    comm = stat[stat.find("(") + 1:r]
    ppid = int(stat[r + 2:].split()[1])
    cmd = (_read(f"/proc/{pid}/cmdline") or "").replace("\0", " ").strip()
    return comm, cmd, ppid


def ancestry(pid: int, cache: dict) -> list[tuple[str, str]]:
    chain = []
    seen = set()
    while pid > 0 and pid not in seen:
        seen.add(pid)
        info = cache.get(pid) or proc_info(pid)
        if info is None:
            break
        cache[pid] = info
        chain.append((info[0], info[1]))
        pid = info[2]
    return chain


def rchar(pid: int) -> int | None:
    io = _read(f"/proc/{pid}/io")
    if io:
        for line in io.splitlines():
            if line.startswith("rchar:"):
                return int(line.split()[1])
    return None


def args_under(pid: int, root: str) -> list[str]:
    """Files under root named in a process's arguments (--input PATH, --input=PATH, PATH)."""
    raw = _read(f"/proc/{pid}/cmdline") or ""
    out = []
    for a in raw.split("\0"):
        if "=" in a and not a.startswith(root):
            a = a.split("=", 1)[1]
        if a.startswith(root) and len(a) > len(root):
            out.append(a[len(root):])
    return out


def scan(root: str) -> dict[tuple[int, str], int]:
    """{(pid, path relative to root): furthest fd offset} for files open under root.

    A process that made itself non-dumpable (Jasna's binary does) hides its
    fds and io even from its own user; for one of those, a file under root
    named in its arguments counts as open, with no offset."""
    out: dict[tuple[int, str], int] = {}
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        pid = int(d)
        try:
            fds = os.listdir(f"/proc/{pid}/fd")
        except PermissionError:
            for path in args_under(pid, root):
                out.setdefault((pid, path), 0)
            continue
        except OSError:
            continue
        for fd in fds:
            try:
                target = os.readlink(f"/proc/{pid}/fd/{fd}")
            except OSError:
                continue
            if not target.startswith(root):
                continue
            try:
                if stat.S_ISDIR(os.stat(f"/proc/{pid}/fd/{fd}").st_mode):   # a file manager's open folder
                    continue
            except OSError:
                continue
            pos = 0
            info = _read(f"/proc/{pid}/fdinfo/{fd}")
            if info:
                for line in info.splitlines():
                    if line.startswith("pos:"):
                        pos = int(line.split()[1])
                        break
            key = (pid, target[len(root):])
            out[key] = max(out.get(key, 0), pos)
    return out


STAGED = ("jasna-bridge", "staged copy")


def staged(path: str | None) -> dict[tuple[int, str], int]:
    """{(0, path relative to root): 0} for the copies the Jasna bridge is
    making on the NAS (its staging.json); pid 0 marks them as no process's."""
    if not path:
        return {}
    try:
        with open(path) as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return {}
    return {(0, c["path"]): 0 for c in data.get("copying") or [] if isinstance(c, dict) and c.get("path")}


class Sampler:
    def __init__(self, db: sqlite3.Connection, root: str, flush_every: float = 30):
        self.db = db
        self.root = root.rstrip("/") + "/"
        self.flush_every = flush_every
        self.open: dict[tuple[int, str], dict] = {}
        self.next_flush = 0.0

    def tick(self, now: float, seen: dict[tuple[int, str], int]) -> None:
        cache: dict = {}
        for key, pos in seen.items():
            s = self.open.get(key)
            if s is None:
                pid, path = key
                if pid == 0:                     # a copy the Jasna bridge makes on the NAS (staged())
                    (owner, detail), cmd, rc = STAGED, "rclone copyfile (Jasna bridge staging)", None
                else:
                    chain = ancestry(pid, cache)
                    if not chain:
                        continue
                    owner, detail = classify(chain)
                    cmd, rc = chain[0][1][:500], rchar(pid)
                cur = self.db.execute(
                    "INSERT INTO sessions (pid, path, start, last, owner, detail, cmd, pos_max, rchar_start, rchar_last)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?)", (pid, path, now, now, owner, detail, cmd, pos, rc, rc))
                self.open[key] = {"id": cur.lastrowid, "last": now, "pos": pos, "rchar": rc}
            else:
                s["last"] = now
                s["pos"] = max(s["pos"], pos)
                s["rchar"] = (rchar(key[0]) if key[0] else None) or s["rchar"]
        for key in [k for k in self.open if k not in seen]:
            self._save(self.open.pop(key))
        if now >= self.next_flush:
            for s in self.open.values():
                self._save(s)
            self.next_flush = now + self.flush_every
        self.db.commit()

    def _save(self, s: dict) -> None:
        self.db.execute("UPDATE sessions SET last=?, pos_max=?, rchar_last=? WHERE id=?",
                        (s["last"], s["pos"], s["rchar"], s["id"]))

    def close(self) -> None:
        for s in self.open.values():
            self._save(s)
        self.db.commit()


def query(db: sqlite3.Connection, path: str) -> dict | None:
    u = urllib.parse.urlsplit(path)
    q = urllib.parse.parse_qs(u.query)
    if u.path == "/sessions":
        since = float((q.get("since") or ["0"])[0])
        until = float((q.get("until") or ["1e12"])[0])
        rows = db.execute("SELECT path, start, last, owner, detail, cmd FROM sessions WHERE last >= ? AND start < ?"
                          " ORDER BY start", (since, until)).fetchall()
        return {"rows": [list(r) for r in rows]}
    if u.path == "/health":
        return {"ok": True, "open": db.execute("SELECT COUNT(*) FROM sessions WHERE last >= ?",
                                               (time.time() - 60,)).fetchone()[0]}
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


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--db", default="~/.local/state/pikpak-meter/sampler.db")
    p.add_argument("--root", default="/mnt/pikpak/")
    p.add_argument("--interval", type=float, default=1.0)
    p.add_argument("--serve", help="HOST:PORT to answer jav-scout on, e.g. 0.0.0.0:8793")
    p.add_argument("--token-file", default="~/.config/pikpak-meter/token")
    p.add_argument("--staging-file", default="~/.cache/stash-jasna-bridge/batch/staging.json",
                   help="the Jasna bridge's list of copies in progress; blank to ignore")
    args = p.parse_args(argv)
    staging_file = os.path.expanduser(args.staging_file) if args.staging_file else None
    path = os.path.expanduser(args.db)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    sampler = Sampler(db, args.root)
    if args.serve:
        try:
            with open(os.path.expanduser(args.token_file)) as f:
                token = f.read().strip()
        except FileNotFoundError:
            token = ""
        if not token:
            raise SystemExit(f"--serve needs a token in {args.token_file}")
        serve(args.serve, path, token)
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    while not stop:
        t0 = time.time()
        sampler.tick(t0, {**scan(sampler.root), **staged(staging_file)})
        time.sleep(max(0.1, args.interval - (time.time() - t0)))
    sampler.close()


if __name__ == "__main__":
    main()
