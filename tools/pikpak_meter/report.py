#!/usr/bin/env python3
"""Where the PikPak download quota goes: the NAS meter's per-file downloads,
each credited to whoever had that file open on this box at the time.

    report.py [--since 7d | --since 2026-12-01] [--top 15]

Reads the NAS meter's rows over ssh (nas_meter.py export) and the local
sampler's sessions. A download is credited to every (owner, detail) with a
session on the same file that was open within --slack seconds of it, split
evenly. One under _review/ that nobody here had open came through the NAS's
http view, which only jav-scout uses. The rest is "unattributed": something
on the NAS itself (javinizer, the disc worker), or a read too short for the
sampler to see.

The "RC counter" line is rclone's own byte total over the same time (it also
counts uploads); when it is much bigger than "measured downloads", transfers
were missed.
"""
from __future__ import annotations

import argparse
import bisect
import collections
import datetime
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

GB = 1e9


def parse_since(s: str) -> float:
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([dh])", s)
    if m:
        return time.time() - float(m[1]) * (86400 if m[2] == "d" else 3600)
    return datetime.datetime.fromisoformat(s).timestamp()


VALUE_FLAGS = ("-vf", "-f", "-c:v", "-vcodec", "-filter_complex", "-frames:v", "-vframes")


def ffmpeg_shape(cmd: str) -> str:
    """A Stash ffmpeg run's flags, with paths and numbers dropped, so that one
    kind of job (preview segment, sprite, phash, stream) groups together."""
    toks = cmd.split()
    keep = []
    for i, t in enumerate(toks[1:], 1):
        if t.startswith("-") and not re.fullmatch(r"-\d+(\.\d+)?", t):
            keep.append(t)
            if t in VALUE_FLAGS and i + 1 < len(toks):
                keep.append(re.sub(r"\d+(\.\d+)?", "N", toks[i + 1])[:40])
    return " ".join(keep)[:120]


class Sessions:
    def __init__(self, rows):
        self.by_path: dict[str, list] = collections.defaultdict(list)
        for path, start, last, owner, detail, cmd in rows:
            if owner == "stash" and detail == "ffmpeg" and cmd:
                detail = f"ffmpeg [{ffmpeg_shape(cmd)}]"
            self.by_path[path].append((start, last, owner, detail))
        self.starts = {}
        for p, lst in self.by_path.items():
            lst.sort()
            self.starts[p] = [s for s, *_ in lst]

    def who(self, path: str, ts: float, slack: float) -> list[tuple[str, str]]:
        lst = self.by_path.get(path)
        if not lst:
            return []
        hi = bisect.bisect_right(self.starts[path], ts + slack)
        return sorted({(o, d) for s, l, o, d in lst[:hi] if l + slack >= ts})


def attribute(downloads, sessions: Sessions, slack: float = 15):
    """[(ts, name, bytes, [(owner, detail), ...])]"""
    out = []
    for d in downloads:
        who = sessions.who(d["name"], d["ts"], slack)
        if not who:
            who = [("jav-scout", "http view")] if d["name"].startswith("_review/") else [("unattributed", "")]
        out.append((d["ts"], d["name"], d["bytes"], who))
    return out


def counter_growth(totals) -> int:
    """Growth of rclone's running byte counter; a restart starts it from 0."""
    grow, prev = 0, None
    for t in totals:
        b = t["rc_bytes"]
        if prev is not None:
            grow += b - prev if b >= prev else b
        prev = b
    return grow


def load_nas(host: str, meter: str, since: float) -> tuple[list, list]:
    cmd = ["ssh", "-o", "BatchMode=yes", host, f"python3 {meter} export --since {since:.0f}"]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    if out.returncode:
        sys.exit(f"NAS export failed: {out.stderr.strip()[-500:]}")
    dls, tots = [], []
    for line in out.stdout.splitlines():
        r = json.loads(line)
        (dls if r["k"] == "dl" else tots).append(r)
    return dls, tots


def load_sessions(path: str, since: float) -> Sessions:
    db = sqlite3.connect(f"file:{os.path.expanduser(path)}?mode=ro", uri=True, timeout=30)
    rows = db.execute("SELECT path, start, last, owner, detail, cmd FROM sessions WHERE last >= ?", (since - 3600,))
    return Sessions(rows.fetchall())


def render(attr, totals, since: float, top: int) -> str:
    lines = []
    measured = sum(b for _, _, b, _ in attr)
    lines.append(f"since {datetime.datetime.fromtimestamp(since):%Y-%m-%d %H:%M}: "
                 f"measured downloads {measured / GB:.1f} GB, RC counter {counter_growth(totals) / GB:.1f} GB")
    by_owner: dict[tuple, float] = collections.Counter()
    by_day: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    by_file: dict[str, list] = {}
    for ts, name, b, who in attr:
        share = b / len(who)
        day = f"{datetime.datetime.fromtimestamp(ts):%Y-%m-%d}"
        for o, d in who:
            by_owner[(o, d)] += share
            by_day[day][o] += share
        f = by_file.setdefault(name, [0, set()])
        f[0] += b
        f[1].update(o if not d else f"{o} {d}" for o, d in who)
    lines.append("\nby owner and detail:")
    for (o, d), b in sorted(by_owner.items(), key=lambda x: -x[1]):
        lines.append(f"  {b / GB:9.2f} GB  {o:<16} {d}")
    lines.append("\nby day:")
    for day in sorted(by_day):
        c = by_day[day]
        parts = ", ".join(f"{o} {b / GB:.1f}" for o, b in c.most_common())
        lines.append(f"  {day}  {sum(c.values()) / GB:7.1f} GB  ({parts})")
    lines.append(f"\ntop {top} files:")
    for name, (b, who) in sorted(by_file.items(), key=lambda x: -x[1][0])[:top]:
        lines.append(f"  {b / GB:7.2f} GB  {name[:90]}  [{'; '.join(sorted(who))}]")
    return "\n".join(lines)


def main(argv=None) -> None:
    here = os.path.dirname(os.path.abspath(__file__))
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--since", default="7d", help="7d, 12h or an ISO date/time")
    p.add_argument("--host", default="192.168.11.102")
    p.add_argument("--meter", default="~/pikpak-meter/nas_meter.py --db ~/pikpak-meter/meter.db")
    p.add_argument("--db", default="~/.local/state/pikpak-meter/sampler.db")
    p.add_argument("--slack", type=float, default=15)
    p.add_argument("--top", type=int, default=15)
    args = p.parse_args(argv)
    since = parse_since(args.since)
    dls, tots = load_nas(args.host, args.meter, since)
    print(render(attribute(dls, load_sessions(args.db, since), args.slack), tots, since, args.top))


if __name__ == "__main__":
    main()
