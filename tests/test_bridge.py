"""End-to-end tests: real bridge HTTP server against fake Stash and fake Jasna.
Run: python3 -m unittest -v tests.test_bridge"""
from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from jasna_bridge import config  # noqa: E402
from jasna_bridge.cache import SegmentCache  # noqa: E402
from jasna_bridge.gpu import GpuSampler  # noqa: E402
from jasna_bridge.jasna import JasnaClient, ProcessManager  # noqa: E402
from jasna_bridge.jobs import JobQueue  # noqa: E402
from jasna_bridge.mpegts import (JASNA_MUX_DELAY_S, looks_partial, partial_size, pcr_values, restamp,  # noqa: E402
                                 segment_span, track_spans, trim_leading_audio)
from jasna_bridge.playlist import retime  # noqa: E402
from jasna_bridge.server import serve  # noqa: E402
from jasna_bridge.sessions import SessionManager  # noqa: E402
from jasna_bridge.stash import StashClient  # noqa: E402
from jasna_bridge import staging  # noqa: E402
from tests import fake_jasna, fake_stash  # noqa: E402

FAKE_JASNA_BIN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fake_jasna.py")


def free_port() -> int:
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def video_packets(path, ffprobe) -> int:
    out = subprocess.run([ffprobe, "-v", "error", "-select_streams", "v:0", "-count_packets", "-show_entries",
                          "stream=nb_read_packets", "-of", "csv=p=0", path], capture_output=True, text=True)
    return int((out.stdout or "0").strip().splitlines()[0] or 0)


def _mp4_boxes(data: bytes, start: int, end: int):
    """(type, header_size, box_start, box_end) for each box in data[start:end]."""
    pos = start
    while pos + 8 <= end:
        size = int.from_bytes(data[pos:pos + 4], "big")
        kind = data[pos + 4:pos + 8]
        header = 8
        if size == 1:
            size = int.from_bytes(data[pos + 8:pos + 16], "big"); header = 16
        elif size == 0:
            size = end - pos
        if size < header:
            break
        yield kind, header, pos, pos + size
        pos += size


def patch_video_elst(path: str, offset_fraction: float) -> bool:
    """Break the video track's edit list like Jasna 0.11.3 does: set the
    first entry's media_time to offset_fraction of a second, which must be
    below the first keyframe's PTS (the B-frame delay) so ffprobe warns
    "Missing key frame while searching for timestamp". False if the file
    has no video elst to patch."""
    data = bytearray(open(path, "rb").read())
    for kind, h, a, b in _mp4_boxes(data, 0, len(data)):
        if kind != b"moov":
            continue
        for kind, h2, c, d in _mp4_boxes(data, a + h, b):
            if kind != b"trak":
                continue
            timescale, is_video, elst = None, False, None
            for kind, h3, e, f in _mp4_boxes(data, c + h2, d):
                if kind == b"mdia":
                    for kind, h4, g, i in _mp4_boxes(data, e + h3, f):
                        if kind == b"mdhd":
                            v = data[g + h4]
                            timescale = int.from_bytes(data[g + h4 + (20 if v == 1 else 12):][:4], "big")
                        if kind == b"hdlr":
                            is_video = data[g + h4 + 8:g + h4 + 12] == b"vide"
                if kind == b"edts":
                    for kind, h4, g, i in _mp4_boxes(data, e + h3, f):
                        if kind == b"elst":
                            elst = (g, h4)
            if is_video and elst and timescale:
                g, h4 = elst
                version = data[g + h4]
                count = int.from_bytes(data[g + h4 + 4:g + h4 + 8], "big")
                if not count:
                    return False
                entry = g + h4 + 8
                media_time = int(timescale * offset_fraction)
                if version == 1:
                    data[entry + 8:entry + 16] = media_time.to_bytes(8, "big", signed=True)
                else:
                    data[entry + 4:entry + 8] = media_time.to_bytes(4, "big", signed=True)
                open(path, "wb").write(data)
                return True
    return False


class BridgeHarness:
    def __init__(self, overrides: dict | None = None, require_cookie: str | None = None, managed=False):
        self.stash_srv, self.stash_seen = fake_stash.start(require_cookie)
        if managed:
            self.jasna_srv, self.jasna = None, None
            jasna_port = free_port()
        else:
            self.jasna_srv, self.jasna = fake_jasna.start()
            jasna_port = self.jasna_srv.server_address[1]
        data = {
            "server": {"host": "127.0.0.1", "port": 0, "path_prefix": "/jasna", "cors_origins": ["http://stash.test"]},
            "stash": {"url": f"http://127.0.0.1:{self.stash_srv.server_address[1]}"},
            "jasna": {"url": f"http://127.0.0.1:{jasna_port}", "stream_port": jasna_port,
                      "open_timeout_s": 5, "start_timeout_s": 10, "default_preset": "a",
                      "manage_process": managed, "binary": FAKE_JASNA_BIN if managed else ""},
            "presets": {"a": {"flags": ["--x", "1"]}, "b": {"flags": ["--x", "2"]}},
            "session": {"heartbeat_idle_s": 0.6, "stream_linger_s": 0.6, "reaper_interval_s": 0.1,
                        "seek_spacing_s": 0},
            "cache": {"enabled": True, "dir": tempfile.mkdtemp(prefix="bridge-cache-"), "max_gb": 1.0},
        }
        for section, values in (overrides or {}).items():
            data.setdefault(section, {}).update(values)
        self.cfg = config.from_dict(data)
        self.cache_dir = self.cfg.cache_dir
        client = JasnaClient(self.cfg.jasna_url, timeout=3)
        self.procs = ProcessManager(self.cfg, client)
        self.cache = SegmentCache(self.cfg) if self.cfg.cache_enabled else None
        self.sessions = SessionManager(self.cfg, client, self.procs, self.cache)
        self.sessions.start()
        stash = StashClient(self.cfg.stash_url)
        self.jobs = None
        if self.cfg.batch_enabled:
            self.jobs = JobQueue(self.cfg, self.sessions, stash, lambda p: config.map_path(self.cfg, p))
            self.jobs.POLL_S = 0.2
            self.gpu_ok = True   # what the stand-in for the CUDA probe answers
            self.jobs.gpu_probe = lambda timeout_s: (True, "ok") if self.gpu_ok else (False, "CUDA probe failed (exit 2): cuCtxCreate_v2 failed: CUDA_ERROR_LAUNCH_TIMEOUT")
            self.jobs.start()
        self.gpu = GpuSampler(self.cfg)
        self.gpu.start()
        self.server = serve(self.cfg, self.sessions, stash, self.jobs, self.gpu)
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self):
        self.server.shutdown(); self.server.server_close()
        self.gpu.stop()
        if self.jobs:
            self.jobs.shutdown()
        self.sessions.shutdown()
        self.stash_srv.shutdown(); self.stash_srv.server_close()
        if self.jasna_srv:
            self.jasna_srv.shutdown(); self.jasna_srv.server_close()
        shutil.rmtree(self.cache_dir, ignore_errors=True)

    def call(self, method, path, body=None, headers=None, prefix="/jasna"):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + prefix + path, data=data, method=method,
                                     headers={"Content-Type": "application/json", **(headers or {})})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if resp.headers.get_content_type() == "application/json" else raw), resp.headers
        except urllib.error.HTTPError as err:
            with err:
                raw = err.read()
            try:
                return err.code, json.loads(raw), err.headers
            except ValueError:
                return err.code, raw, err.headers


class SessionFlow(unittest.TestCase):
    def setUp(self):
        self.h = BridgeHarness()

    def tearDown(self):
        self.h.close()

    def test_create_stream_heartbeat_end_linger(self):
        h = self.h
        st, body, _ = h.call("POST", "/session", {"scene_id": "1", "time": 12.5})
        self.assertEqual(st, 200, body)
        self.assertFalse(body["reused"]); self.assertFalse(body["cold"])
        self.assertEqual(h.jasna.opens, ["/media/a/one.mp4"])
        token = body["token"]
        st, pl, hdr = h.call("GET", body["playlist_path"])
        self.assertEqual(st, 200)
        self.assertIn(b"seg_00000.ts", pl)
        self.assertEqual(hdr["Content-Type"], "application/vnd.apple.mpegurl")
        st, seg, hdr = h.call("GET", f"/hls/{token}/seg_00003.ts")
        self.assertEqual(st, 200)
        self.assertIn(b"seg_00003.ts:", seg)
        self.assertEqual(hdr["Content-Type"], "video/mp2t")
        st, hb, _ = h.call("POST", f"/session/{token}/heartbeat", {"time": 20, "paused": False})
        self.assertEqual(st, 200); self.assertEqual(hb["segments"], 1)
        st, snap, _ = h.call("GET", "/session")
        self.assertTrue(snap["active"]); self.assertEqual(snap["session"]["time"], 20)
        st, _, _ = h.call("DELETE", f"/session/{token}")
        self.assertEqual(st, 200)
        st, _, _ = h.call("GET", f"/hls/{token}/stream.m3u8")
        self.assertEqual(st, 410)
        st, snap, _ = h.call("GET", "/session")
        self.assertFalse(snap["active"]); self.assertEqual(snap["stream"]["path"], "/media/a/one.mp4")
        # same file within the linger window: reused, no second /open
        st, body2, _ = h.call("POST", "/session", {"scene_id": "1"})
        self.assertEqual(st, 200); self.assertTrue(body2["reused"])
        self.assertEqual(len(h.jasna.opens), 1)
        h.call("POST", f"/session/{body2['token']}/end")
        time.sleep(1.2)
        self.assertEqual(h.jasna.stops, 1)
        st, snap, _ = h.call("GET", "/session")
        self.assertIsNone(snap["stream"]["path"])

    def test_takeover_when_owner_idle(self):
        self.h.close()
        self.h = BridgeHarness({"session": {"heartbeat_idle_s": 5, "takeover_idle_s": 0.4, "stream_linger_s": 0.6, "reaper_interval_s": 0.1}})
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        # fresh owner: not takeover-able yet
        st, busy, _ = h.call("POST", "/session", {"scene_id": "2"})
        self.assertEqual(st, 409); self.assertFalse(busy["takeover_available"])
        st, denied, _ = h.call("POST", "/session", {"scene_id": "2", "force": True})
        self.assertEqual(st, 409, denied)  # force too early is still refused
        time.sleep(0.6)  # owner now idle past takeover_idle_s but below heartbeat_idle_s
        st, busy2, _ = h.call("POST", "/session", {"scene_id": "2"})
        self.assertEqual(st, 409); self.assertTrue(busy2["takeover_available"])
        st, b, _ = h.call("POST", "/session", {"scene_id": "2", "force": True})
        self.assertEqual(st, 200, b)
        self.assertEqual(h.jasna.opens, ["/media/a/one.mp4", "/media/b/two.mp4"])
        st, _, _ = h.call("POST", f"/session/{a['token']}/heartbeat", {})
        self.assertEqual(st, 410)  # old owner was released

    def test_takeover_of_paused_owner_despite_heartbeats(self):
        # A paused tab keeps heartbeating (so it is not idle-released) but must
        # still become takeover-able; an unpaused heartbeat resets that clock.
        self.h.close()
        self.h = BridgeHarness({"session": {"heartbeat_idle_s": 5, "takeover_idle_s": 0.4, "stream_linger_s": 0.6, "reaper_interval_s": 0.1}})
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        for _ in range(3):
            time.sleep(0.2)
            st, _, _ = h.call("POST", f"/session/{a['token']}/heartbeat", {"time": 1, "paused": True})
            self.assertEqual(st, 200)
        st, busy, _ = h.call("POST", "/session", {"scene_id": "2"})
        self.assertEqual(st, 409)
        self.assertTrue(busy["takeover_available"], busy)  # paused 0.6s > takeover_idle_s, heartbeats notwithstanding
        self.assertTrue(busy["paused"]); self.assertLess(busy["idle_seconds"], 0.4)
        # an unpaused heartbeat means the owner is watching again: no takeover
        st, _, _ = h.call("POST", f"/session/{a['token']}/heartbeat", {"time": 2, "paused": False})
        st, busy2, _ = h.call("POST", "/session", {"scene_id": "2"})
        self.assertEqual(st, 409); self.assertFalse(busy2["takeover_available"], busy2)
        st, denied, _ = h.call("POST", "/session", {"scene_id": "2", "force": True})
        self.assertEqual(st, 409, denied)
        # pause again, wait, and the takeover goes through
        h.call("POST", f"/session/{a['token']}/heartbeat", {"time": 2, "paused": True})
        time.sleep(0.5)
        st, b, _ = h.call("POST", "/session", {"scene_id": "2", "force": True})
        self.assertEqual(st, 200, b)
        st, _, _ = h.call("POST", f"/session/{a['token']}/heartbeat", {})
        self.assertEqual(st, 410)

    def test_presets_reports_warmth(self):
        st, p, _ = self.h.call("GET", "/presets")
        self.assertEqual(st, 200); self.assertFalse(p["warm"])
        _, a, _ = self.h.call("POST", "/session", {"scene_id": "1"})
        st, p, _ = self.h.call("GET", "/presets")
        self.assertTrue(p["warm"]); self.assertIn("a", [x["name"] for x in p["presets"]])

    def test_busy_then_idle_preempt(self):
        h = self.h
        st, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        self.assertEqual(st, 200)
        st, busy, _ = h.call("POST", "/session", {"scene_id": "2"})
        self.assertEqual(st, 409); self.assertEqual(busy["scene_id"], "1"); self.assertEqual(busy["reason"], "active")
        h.call("POST", f"/session/{a['token']}/heartbeat", {})
        time.sleep(0.9)  # no heartbeat -> idle -> released by reaper
        st, hb, _ = h.call("POST", f"/session/{a['token']}/heartbeat", {})
        self.assertEqual(st, 410)
        st, b, _ = h.call("POST", "/session", {"scene_id": "2"})
        self.assertEqual(st, 200); self.assertFalse(b["reused"])
        self.assertEqual(h.jasna.opens, ["/media/a/one.mp4", "/media/b/two.mp4"])
        st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00000.ts")
        self.assertEqual(st, 410)  # stale token cannot pull the new owner's segments

    def test_segment_fetch_counts_as_activity(self):
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        for _ in range(4):
            time.sleep(0.3)
            st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00001.ts")
            self.assertEqual(st, 200)
        st, _, _ = h.call("POST", f"/session/{a['token']}/heartbeat", {})
        self.assertEqual(st, 200)

    def test_unknown_scene_and_bad_input(self):
        st, body, _ = self.h.call("POST", "/session", {"scene_id": "999"})
        self.assertEqual(st, 404)
        st, body, _ = self.h.call("POST", "/session", {"scene_id": "abc"})
        self.assertEqual(st, 400)
        st, body, _ = self.h.call("POST", "/session", {"scene_id": "1", "preset": "zzz"})
        self.assertEqual(st, 400)
        st, _, _ = self.h.call("GET", "/nope")
        self.assertEqual(st, 404)
        st, _, _ = self.h.call("DELETE", "/session")
        self.assertEqual(st, 405)

    def test_unread_body_closes_the_connection(self):
        # A POST answered without reading its body (404 here) must not leave
        # the body to be parsed as the next request on a keep-alive connection.
        import http.client
        conn = http.client.HTTPConnection("127.0.0.1", self.h.server.server_address[1], timeout=5)
        conn.request("POST", "/graphql", body=b'{"query": "{ x }"}', headers={"Content-Type": "application/json"})
        resp = conn.getresponse(); resp.read()
        self.assertEqual(resp.status, 404); self.assertEqual(resp.getheader("Connection"), "close")
        conn.request("GET", "/jasna/health")   # http.client reconnects after a close
        resp = conn.getresponse(); resp.read()
        self.assertEqual(resp.status, 200)
        conn.close()

    def test_prefix_optional_and_cors(self):
        st, body, _ = self.h.call("GET", "/health", prefix="")
        self.assertEqual(st, 200); self.assertTrue(body["jasna"]["reachable"])
        st, body, hdr = self.h.call("GET", "/health", headers={"Origin": "http://stash.test"})
        self.assertEqual(hdr["Access-Control-Allow-Origin"], "http://stash.test")
        self.assertEqual(hdr["Access-Control-Allow-Credentials"], "true")
        st, body, hdr = self.h.call("GET", "/health", headers={"Origin": "http://evil.test"})
        self.assertIsNone(hdr.get("Access-Control-Allow-Origin"))
        req = urllib.request.Request(self.h.base + "/jasna/session", method="OPTIONS", headers={"Origin": "http://stash.test"})
        with urllib.request.urlopen(req) as resp:
            self.assertEqual(resp.status, 204)
            self.assertIn("DELETE", resp.headers["Access-Control-Allow-Methods"])

    def test_path_map(self):
        self.h.close()
        self.h = BridgeHarness({"paths": {"map": [{"stash": "/media", "jasna": "/mnt/pool"}]}})
        st, body, _ = self.h.call("POST", "/session", {"scene_id": "2"})
        self.assertEqual(st, 200)
        self.assertEqual(self.h.jasna.opens, ["/mnt/pool/b/two.mp4"])


class Jasna011Dialect(unittest.TestCase):
    """Jasna 0.11 changed three things the bridge touches (verified live 2026-10-16):
    playlist entries read seg_NNNNN.ts?epoch=N, POST /stop is gone in favour of
    DELETE /open, and /status omits "path" while idle."""

    def setUp(self):
        self.h = BridgeHarness()
        self.h.jasna.epoch_urls = True
        self.h.jasna.delete_only = True

    def tearDown(self):
        self.h.close()

    def test_epoch_playlist_is_counted_retimed_and_served(self):
        h = self.h
        st, body, _ = h.call("POST", "/session", {"scene_id": "1", "time": 0})
        self.assertEqual(st, 200, body)
        token = body["token"]
        st, pl, _ = h.call("GET", body["playlist_path"])
        self.assertEqual(st, 200)
        self.assertIn(b"seg_00000.ts?epoch=1", pl)
        # The cache counted the entries despite the query (a 0 count would never mark a stream complete).
        key = h.sessions.get(token).cache_key
        self.assertGreater(h.cache.metas[key]["segments"], 0)
        # hls.js asks for the entry as written; the bridge serves it by name.
        st, seg, hdr = h.call("GET", f"/hls/{token}/seg_00000.ts?epoch=1")
        self.assertEqual(st, 200)
        self.assertIn(b"seg_00000.ts:", seg)
        self.assertEqual(hdr["X-Bridge-Cache"], "miss")
        # Re-timing still finds the entries: the playlist is re-served with the
        # fetched segment's real start and the header that says so.
        st, pl2, hdr2 = h.call("GET", body["playlist_path"])
        self.assertEqual(st, 200)
        self.assertIn(b"seg_00000.ts?epoch=1", pl2)
        self.assertEqual(retime(pl2.decode(), {0: 1.4 + 0.25}, 1.4)[1], 1)

    def test_segment_fetches_carry_the_current_epoch(self):
        # The fake 404s any segment request without ?epoch=<current>, as 0.11
        # does for segments not yet rendered (and it never seeks for them).
        h = self.h
        st, body, _ = h.call("POST", "/session", {"scene_id": "1", "time": 30})
        self.assertEqual(st, 200, body)
        token = body["token"]
        self.assertEqual(h.sessions.jasna.epoch, "1")
        st, seg, _ = h.call("GET", f"/hls/{token}/seg_00007.ts?epoch=1")
        self.assertEqual(st, 200, seg)
        self.assertIn(b"seg_00007.ts:", seg)
        # A second /open (another file) bumps the epoch and the client follows.
        h.call("POST", f"/session/{token}/end")
        st, body2, _ = h.call("POST", "/session", {"scene_id": "2", "time": 0})
        self.assertEqual(st, 200, body2)
        self.assertEqual(h.sessions.jasna.epoch, "2")
        st, seg, _ = h.call("GET", f"/hls/{body2['token']}/seg_00001.ts?epoch=2")
        self.assertEqual(st, 200, seg)

    def test_stream_closed_with_delete_open(self):
        h = self.h
        st, body, _ = h.call("POST", "/session", {"scene_id": "1", "time": 0})
        self.assertEqual(st, 200, body)
        h.call("POST", f"/session/{body['token']}/end")
        time.sleep(1.2)
        self.assertEqual(h.jasna.stops, 1)  # closed via DELETE /open; POST /stop 404s on this dialect
        st, snap, _ = h.call("GET", "/session")
        self.assertIsNone(snap["stream"]["path"])

    def test_stop_falls_back_to_post_stop_on_0_10(self):
        # A 0.10 server knows no DELETE /open (404); the client must then POST /stop.
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        seen = []

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _reply(self, code):
                self.send_response(code); self.send_header("Content-Length", "2"); self.end_headers(); self.wfile.write(b"{}")

            def do_DELETE(self):
                seen.append(("DELETE", self.path)); self._reply(404)

            def do_POST(self):
                seen.append(("POST", self.path)); self._reply(200)

        srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        import threading
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            self.assertTrue(JasnaClient(f"http://127.0.0.1:{srv.server_address[1]}").stop())
        finally:
            srv.shutdown()
        self.assertEqual(seen, [("DELETE", "/open"), ("POST", "/stop")])


class Auth(unittest.TestCase):
    def test_token(self):
        h = BridgeHarness({"auth": {"mode": "token", "token": "s3cret"}})
        try:
            st, _, _ = h.call("POST", "/session", {"scene_id": "1"})
            self.assertEqual(st, 401)
            st, body, _ = h.call("POST", "/session", {"scene_id": "1"}, headers={"Authorization": "Bearer s3cret"})
            self.assertEqual(st, 200)
            # token-in-path routes need no header (sendBeacon cannot set one)
            st, _, _ = h.call("POST", f"/session/{body['token']}/heartbeat", {})
            self.assertEqual(st, 200)
            st, _, _ = h.call("GET", "/health")
            self.assertEqual(st, 200)
        finally:
            h.close()

    def test_stash_cookie(self):
        h = BridgeHarness({"auth": {"mode": "stash_cookie", "cache_s": 60}}, require_cookie="session=good")
        try:
            st, _, _ = h.call("GET", "/session")
            self.assertEqual(st, 401)
            st, _, _ = h.call("GET", "/session", headers={"Cookie": "session=bad"})
            self.assertEqual(st, 401)
            st, _, _ = h.call("GET", "/session", headers={"Cookie": "session=good"})
            self.assertEqual(st, 200)
            n = len(h.stash_seen)
            h.call("GET", "/session", headers={"Cookie": "session=good"})
            self.assertEqual(len(h.stash_seen), n)  # cached, no second GraphQL call
        finally:
            h.close()


class License(unittest.TestCase):
    """The bridge reads the Jasna license from its store so bridge.toml need not hold it."""

    def _pm(self, overrides=None):
        cfg = config.from_dict({"jasna": {"binary": "/bin/true", "manage_process": True,
                                          "stream_port": 8765, "default_preset": "a", **(overrides or {})},
                                "presets": {"a": {"flags": ["--x", "1"]}}})
        from jasna_bridge.jasna import ProcessManager, JasnaClient
        return ProcessManager(cfg, JasnaClient(cfg.jasna_url))

    def test_license_flags_appended_from_file(self):
        import tempfile
        d = tempfile.mkdtemp()
        lic = os.path.join(d, "license.json")
        with open(lic, "w") as fh:
            json.dump({"email": "a@b.c", "key": "SECRET"}, fh)
        pm = self._pm({"license_file": lic})
        cmd = pm.command("a")
        self.assertEqual(cmd[cmd.index("--license-email") + 1], "a@b.c")
        self.assertEqual(cmd[cmd.index("--license-key") + 1], "SECRET")

    def test_license_not_appended_when_in_common_flags(self):
        import tempfile
        d = tempfile.mkdtemp()
        lic = os.path.join(d, "license.json")
        with open(lic, "w") as fh:
            json.dump({"email": "a@b.c", "key": "SECRET"}, fh)
        pm = self._pm({"license_file": lic, "common_flags": ["--license-email", "manual@x.y", "--license-key", "MANUAL"]})
        cmd = pm.command("a")
        self.assertEqual(cmd.count("--license-email"), 1)
        self.assertEqual(cmd[cmd.index("--license-email") + 1], "manual@x.y")

    def test_missing_license_file_is_harmless(self):
        pm = self._pm({"license_file": "/no/such/license.json"})
        cmd = pm.command("a")
        self.assertNotIn("--license-email", cmd)

    def _binary(self, dirname: str, help_text: str) -> str:
        """An executable in a directory named `dirname` that prints `help_text` for --help."""
        d = os.path.join(tempfile.mkdtemp(prefix="bridge-lic-"), dirname)
        os.makedirs(d)
        bin_path = os.path.join(d, "jasna")
        with open(bin_path, "w") as fh:
            fh.write("#!/bin/sh\nprintf '%s\\n' \"" + help_text + "\"\n")
        os.chmod(bin_path, 0o755)
        return bin_path

    def _license_file(self) -> str:
        d = tempfile.mkdtemp(prefix="bridge-lic-")
        lic = os.path.join(d, "license.json")
        with open(lic, "w") as fh:
            json.dump({"email": "a@b.c", "key": "SECRET"}, fh)
        return lic

    def test_license_flags_skipped_for_jasna_0_11_by_path(self):
        # 0.11 rejects --license-email/--license-key outright (argparse exit 2);
        # the version in the install folder's name settles it without a probe.
        bin_path = self._binary("jasna-linux-nvidia-0.11.1", "usage: never probed")
        pm = self._pm({"license_file": self._license_file(), "binary": bin_path})
        cmd = pm.command("a")
        self.assertNotIn("--license-email", cmd)
        self.assertNotIn("--license-key", cmd)
        self.assertFalse(pm.license_flags_supported())

    def test_license_flags_kept_for_jasna_0_10_by_path(self):
        bin_path = self._binary("jasna-linux-nvidia-0.10.0", "usage: never probed")
        pm = self._pm({"license_file": self._license_file(), "binary": bin_path})
        cmd = pm.command("a")
        self.assertEqual(cmd[cmd.index("--license-key") + 1], "SECRET")

    def test_license_flags_decided_by_help_probe_without_path_version(self):
        from jasna_bridge import jasna as jm
        new = self._binary("jasna", "usage: jasna [--machine-key] [--activation-key KEY]")
        old = self._binary("jasna", "usage: jasna [--license-email EMAIL] [--license-key KEY]")
        self.assertIs(jm.jasna_accepts_license_flags(new), False)
        self.assertIs(jm.jasna_accepts_license_flags(old), True)
        self.assertIsNone(jm.jasna_accepts_license_flags("/bin/true"))  # says neither
        lic = self._license_file()
        self.assertNotIn("--license-key", self._pm({"license_file": lic, "binary": new}).command("a"))
        self.assertIn("--license-key", self._pm({"license_file": lic, "binary": old}).command("a"))
        # Inconclusive: keep the pre-0.11 behaviour.
        self.assertIn("--license-key", self._pm({"license_file": lic, "binary": "/bin/true"}).command("a"))

    def test_manual_license_flags_not_duplicated_but_warned_on_0_11(self):
        bin_path = self._binary("jasna-linux-nvidia-0.11.1", "usage: never probed")
        pm = self._pm({"license_file": self._license_file(), "binary": bin_path,
                       "common_flags": ["--license-email", "m@x.y", "--license-key", "MANUAL"]})
        with self.assertLogs("bridge.jasna", level="WARNING") as logs:
            cmd = pm.command("a")
        self.assertEqual(cmd.count("--license-key"), 1)  # the user's own flag is passed through as before
        self.assertTrue(any("rejects" in line for line in logs.output))

    def test_license_candidates_are_platform_appropriate(self):
        import importlib, jasna_bridge.jasna as jm
        orig = sys.platform
        try:
            sys.platform = "win32"
            os.environ["LOCALAPPDATA"] = r"C:\Users\bob\AppData\Local"
            os.environ["APPDATA"] = r"C:\Users\bob\AppData\Roaming"
            importlib.reload(jm)
            cands = jm.jasna_license_candidates()
            self.assertTrue(all(c.endswith("license.json") for c in cands))
            self.assertTrue(any("Local" in c and "jasna" in c for c in cands))
            self.assertGreaterEqual(len(cands), 2)
            sys.platform = "darwin"
            importlib.reload(jm)
            self.assertTrue(any("Application Support" in c for c in jm.jasna_license_candidates()))
        finally:
            sys.platform = orig
            importlib.reload(jm)


class Cache(unittest.TestCase):
    """Phase C: segments are cached on disk; a complete stream replays with no Jasna."""

    SEG_BYTES = fake_jasna.SEG_BYTES

    def setUp(self):
        self.h = BridgeHarness()

    def tearDown(self):
        self.h.close()

    def fetch_all(self, h, token, n):
        for i in range(n):
            st, _, hdr = h.call("GET", f"/hls/{token}/seg_{i:05d}.ts")
            self.assertEqual(st, 200, i)
        return hdr

    def test_segment_served_from_cache_on_second_request(self):
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        self.assertFalse(a["cached"])
        st, body1, hdr1 = h.call("GET", f"/hls/{a['token']}/seg_00002.ts")
        st, body2, hdr2 = h.call("GET", f"/hls/{a['token']}/seg_00002.ts")
        self.assertEqual(body1, body2)
        self.assertEqual((hdr1["X-Bridge-Cache"], hdr2["X-Bridge-Cache"]), ("miss", "hit"))
        self.assertEqual(h.jasna.segments, ["seg_00002.ts"])  # Jasna asked once
        snap = h.cache.snapshot()
        self.assertEqual((snap["segments"], snap["hits"], snap["stored"]), (1, 1, 1))
        key = h.sessions.current.cache_key
        self.assertTrue(os.path.exists(h.cache.file_path(key, "seg_00002.ts")))

    def test_complete_stream_replays_without_jasna(self):
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        st, pl, _ = h.call("GET", a["playlist_path"])
        n = pl.count(b"seg_")
        self.assertEqual(n, 11)  # fake_jasna: 40s / 4s + 1
        self.fetch_all(h, a["token"], n)
        key = h.sessions.current.cache_key
        self.assertTrue(h.cache.is_complete(key))
        h.call("DELETE", f"/session/{a['token']}")
        time.sleep(1.0)  # linger expires, stream closed
        self.assertEqual(h.jasna.stops, 1)
        segs_before = list(h.jasna.segments)
        # rewatch: no /open, playlist and every segment from disk
        st, b, _ = h.call("POST", "/session", {"scene_id": "1"})
        self.assertEqual(st, 200, b); self.assertTrue(b["cached"])
        self.assertEqual(len(h.jasna.opens), 1)
        st, pl2, hdr = h.call("GET", b["playlist_path"])
        self.assertEqual(st, 200)
        names = lambda p: [l for l in p.decode().splitlines() if l.endswith(".ts")]
        self.assertEqual(names(pl2), names(pl))   # same segments; durations are re-timed to the cached video
        self.assertIn("X-Bridge-Retimed", hdr)
        hdr = self.fetch_all(h, b["token"], n)
        self.assertEqual(hdr["X-Bridge-Cache"], "hit")
        self.assertEqual(h.jasna.segments, segs_before)
        st, snap, _ = h.call("GET", "/session")
        self.assertTrue(snap["session"]["from_cache"]); self.assertEqual(snap["stats"]["cached_sessions"], 1)
        self.assertIsNone(snap["stream"]["path"])  # Jasna never opened for this session

    def test_cache_hole_opens_jasna_lazily(self):
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        h.call("GET", a["playlist_path"])
        self.fetch_all(h, a["token"], 11)
        key = h.sessions.current.cache_key
        h.call("DELETE", f"/session/{a['token']}")
        time.sleep(1.0)
        os.unlink(h.cache.file_path(key, "seg_00005.ts"))  # a hole the index does not know about
        _, b, _ = h.call("POST", "/session", {"scene_id": "1"})
        self.assertTrue(b["cached"]); self.assertEqual(len(h.jasna.opens), 1)
        st, _, hdr = h.call("GET", f"/hls/{b['token']}/seg_00004.ts")
        self.assertEqual(hdr["X-Bridge-Cache"], "hit")
        st, body, hdr = h.call("GET", f"/hls/{b['token']}/seg_00005.ts")
        self.assertEqual(st, 200); self.assertEqual(hdr["X-Bridge-Cache"], "miss")
        self.assertIn(b"seg_00005.ts:", body)
        self.assertEqual(len(h.jasna.opens), 2)  # opened on demand, for the same file
        self.assertEqual(h.jasna.opens[-1], "/media/a/one.mp4")
        st, snap, _ = h.call("GET", "/session")
        self.assertFalse(snap["session"]["from_cache"]); self.assertEqual(snap["stream"]["path"], "/media/a/one.mp4")
        self.assertTrue(h.cache.is_complete(key))  # hole filled


    # --- seams: Jasna's passes disagree about where segment N starts ---
    # (measured 2026-09-30: first-of-pass segments start seconds early and run
    # long; later ones drift). fake_jasna copies that, so cached segments from
    # two passes do not line up and hls.js would strobe/stall at the join.

    def seg(self, h, token, i):
        st, body, hdr = h.call("GET", f"/hls/{token}/seg_{i:05d}.ts")
        self.assertEqual(st, 200, body)
        return hdr["X-Bridge-Cache"], segment_span(body)

    def test_segment_span_parser(self):
        self.assertIsNone(segment_span(b"not a transport stream" * 20))
        self.assertIsNone(segment_span(b""))
        start, end = segment_span(fake_jasna.ts_segment(10.0, 14.0))
        self.assertAlmostEqual(start, 10.0, places=3); self.assertAlmostEqual(end, 14.0, places=3)
        self.assertEqual(segment_span(fake_jasna.ts_segment(10.0, 14.0) + b"\x47trailing junk"), (start, end))

    def test_restamp_and_trim(self):
        seg = fake_jasna.ts_segment(18.0, 25.4, b"x", audio_start_s=17.0)
        self.assertEqual(track_spans(seg), {"video": (18.0, 25.4), "audio": (17.0, 25.4)})
        self.assertEqual(pcr_values(seg), [18.0])
        shifted = restamp(seg, 3.416)
        self.assertEqual(len(shifted), len(seg))
        sp = track_spans(shifted)
        self.assertAlmostEqual(sp["video"][0], 21.416, places=3); self.assertAlmostEqual(sp["audio"][0], 20.416, places=3)
        self.assertAlmostEqual(pcr_values(shifted)[0], 21.416, places=3)
        self.assertAlmostEqual(track_spans(restamp(seg, -2.0))["video"][0], 16.0, places=3)
        self.assertIs(restamp(seg, 0.0), seg)
        trimmed = trim_leading_audio(seg, 18.0)
        self.assertLess(len(trimmed), len(seg))
        self.assertEqual(track_spans(trimmed)["video"], (18.0, 25.4))
        self.assertGreaterEqual(track_spans(trimmed)["audio"][0], 18.0)
        self.assertEqual(trim_leading_audio(seg, 16.0), seg)  # nothing before the cutoff

    def test_seam_is_spliced_into_a_continuous_timeline(self):
        """Cached 0-4 from a pass at 0, then 5 has to come from a new Jasna
        pass: its first segment starts 3.4s before 4 ends and carries 1s of
        lead-in audio. The player must see one continuous timeline."""
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = a["token"]
        for i in range(5):
            self.seg(h, t, i)
        self.seg(h, t, 8)                                # park Jasna's pass elsewhere
        h.call("DELETE", f"/session/{t}")
        _, b, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = b["token"]
        st, body4, hdr4 = h.call("GET", f"/hls/{t}/seg_00004.ts")
        st, body5, hdr5 = h.call("GET", f"/hls/{t}/seg_00005.ts")
        st, body6, hdr6 = h.call("GET", f"/hls/{t}/seg_00006.ts")
        self.assertEqual((hdr4["X-Bridge-Cache"], hdr5["X-Bridge-Cache"], hdr6["X-Bridge-Cache"]), ("hit", "miss", "miss"))
        self.assertNotIn("X-Bridge-Offset", hdr4)
        self.assertAlmostEqual(float(hdr5["X-Bridge-Offset"]), 3.416, places=2)
        self.assertEqual(hdr6["X-Bridge-Offset"], hdr5["X-Bridge-Offset"])  # the run keeps the offset
        s4, s5, s6 = track_spans(body4), track_spans(body5), track_spans(body6)
        self.assertLess(abs(s5["video"][0] - s4["video"][1]), 0.01)   # 4 -> 5 meets exactly
        self.assertLess(abs(s6["video"][0] - s5["video"][1]), 0.01)   # 5 -> 6 too
        self.assertGreaterEqual(s5["audio"][0], s5["video"][0] - 0.01)  # lead-in audio trimmed
        self.assertAlmostEqual(pcr_values(body5)[0], s5["video"][0], places=3)
        raw5 = h.cache.span(h.sessions.current.cache_key, "seg_00005.ts")
        self.assertAlmostEqual(raw5[0], 18.0, places=3)                 # the cache keeps Jasna's bytes
        st, snap, _ = h.call("GET", "/session")
        self.assertEqual(snap["stats"]["seams_restamped"], 1)
        self.assertNotIn("seam_rejects", h.cache.snapshot())
        # A seek is non-contiguous for hls.js: served as-is, offset dropped.
        st, body2, hdr2 = h.call("GET", f"/hls/{t}/seg_00002.ts")
        self.assertNotIn("X-Bridge-Offset", hdr2)
        self.assertAlmostEqual(track_spans(body2)["video"][0], 9.408, places=3)
        st, body3, hdr3 = h.call("GET", f"/hls/{t}/seg_00003.ts")
        self.assertNotIn("X-Bridge-Offset", hdr3)              # same pass as 2: nothing to splice
        self.assertEqual(h.jasna.passes, [0, 8, 5])

    def test_cached_segments_from_two_passes_are_spliced_not_rerendered(self):
        """The cache holds 0-4 from a pass at 0 and 5-6 from a pass at 5 (5 is
        first-of-pass: early and long). Replaying 4 -> 5 -> 6 comes entirely
        from the cache, spliced into one continuous timeline, with no new
        Jasna pass (re-rendering would cancel Jasna's pass and make a seam)."""
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = a["token"]
        self.seg(h, t, 5); self.seg(h, t, 6)
        for i in range(5):
            self.seg(h, t, i)
        h.call("DELETE", f"/session/{t}")
        _, b, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = b["token"]
        got = {}
        for i in (4, 5, 6):
            st, body, hdr = h.call("GET", f"/hls/{t}/seg_{i:05d}.ts")
            self.assertEqual((st, hdr["X-Bridge-Cache"]), (200, "hit"), i)
            got[i] = (track_spans(body), hdr.get("X-Bridge-Offset"))
        self.assertIsNone(got[4][1])
        self.assertIsNotNone(got[5][1])
        self.assertEqual(got[6][1], got[5][1])
        self.assertLess(abs(got[5][0]["video"][0] - got[4][0]["video"][1]), 0.01)
        self.assertLess(abs(got[6][0]["video"][0] - got[5][0]["video"][1]), 0.01)
        self.assertEqual(h.jasna.passes, [5, 0])  # nothing re-rendered

    def test_stale_request_does_not_overwrite_seek_state(self):
        """An abandoned request finishing after a newer one (the viewer
        seeked while Jasna was rendering) must not record its segment."""
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = a["token"]
        sm = h.sessions
        self.seg(h, t, 0)
        s, old = sm.touch_segment(t)            # request for 1 starts...
        s, new = sm.touch_segment(t)            # ...then a seek to 7 starts
        sm.segment_served(t, 7, 33.0, ts_offset=0.0, seq=new["seq"])
        sm.segment_served(t, 1, 9.4, ts_offset=2.0, seq=old["seq"])   # the stale one lands last
        self.assertEqual((s.last_seg, s.last_seg_end, s.ts_offset), (7, 33.0, 0.0))

    def test_repeat_of_last_segment_keeps_the_offset(self):
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = a["token"]
        for i in range(5):
            self.seg(h, t, i)
        self.seg(h, t, 8)
        h.call("DELETE", f"/session/{t}")
        _, b, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = b["token"]
        self.seg(h, t, 4)
        st, body5, hdr5 = h.call("GET", f"/hls/{t}/seg_00005.ts")     # spliced: offset
        st, again, hdr5b = h.call("GET", f"/hls/{t}/seg_00005.ts")    # hls.js retry
        self.assertIn("X-Bridge-Offset", hdr5)
        self.assertEqual(hdr5b.get("X-Bridge-Offset"), hdr5["X-Bridge-Offset"])
        self.assertEqual(track_spans(again)["video"], track_spans(body5)["video"])
        st, body6, hdr6 = h.call("GET", f"/hls/{t}/seg_00006.ts")     # and the run continues
        self.assertLess(abs(track_spans(body6)["video"][0] - track_spans(body5)["video"][1]), 0.01)

    def test_changed_source_file_drops_its_cache(self):
        h = self.h
        src = tempfile.NamedTemporaryFile(delete=False, suffix=".mp4")
        src.write(b"v1"); src.close()
        self.addCleanup(os.unlink, src.name)
        key = h.cache.key(src.name, "a", ["--x", "1"])
        h.cache.put(key, "seg_00000.ts", fake_jasna.ts_segment(0, 4))
        h.cache.store_manifest(key, src.name, "a", ["--x", "1"], b"#EXTM3U\nseg_00000.ts\n")
        self.assertTrue(h.cache.is_complete(key))
        h.cache.check_source(key, src.name)                 # unchanged: kept
        self.assertTrue(h.cache.is_complete(key))
        with open(src.name, "wb") as fh:
            fh.write(b"v2 is longer")
        h.cache.check_source(key, src.name)
        self.assertFalse(h.cache.is_complete(key))
        self.assertIsNone(h.cache.hit(key, "seg_00000.ts"))
        self.assertEqual(h.cache.snapshot()["source_changed"], 1)

    def test_concurrent_puts_of_one_segment(self):
        # A scrub can fetch the same segment twice at once (from two passes, so
        # different bytes). Seen 2026-10-06: a shared tmp name made the second
        # rename fail with ENOENT and left size/span describing the wrong bytes.
        import threading
        h = self.h
        key = h.cache.key("/x.mp4", "a", [])
        bodies = [fake_jasna.ts_segment(0, 4 + i / 10) for i in range(8)]
        barrier = threading.Barrier(len(bodies))

        def put(body):
            barrier.wait()
            h.cache.put(key, "seg_00000.ts", body)

        threads = [threading.Thread(target=put, args=(b,)) for b in bodies]
        with self.assertNoLogs("bridge.cache", level="WARNING"):
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        fn = h.cache.hit(key, "seg_00000.ts")
        with open(fn, "rb") as fh:
            on_disk = fh.read()
        self.assertIn(on_disk, bodies)
        self.assertEqual(h.cache.entries[(key, "seg_00000.ts")][0], len(on_disk))
        self.assertEqual(h.cache.span(key, "seg_00000.ts"), segment_span(on_disk))
        self.assertEqual(h.cache.snapshot()["bytes"], len(on_disk))
        self.assertEqual([n for n in os.listdir(os.path.dirname(fn)) if n.endswith(".tmp")], [])

    def test_scrub_burst_reaches_jasna_as_one_seek(self):
        # Every seek starts a Jasna pass and a pass start can deadlock Jasna,
        # so positions the viewer scrubbed past are never forwarded.
        import threading
        self.h.close()
        self.h = h = BridgeHarness({"session": {"seek_spacing_s": 0.5}})
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        tok = a["token"]
        st, _, _ = h.call("GET", f"/hls/{tok}/seg_00000.ts")  # a seek: Jasna was never asked anything
        self.assertEqual(st, 200)
        results = {}

        def get(i):
            results[i] = h.call("GET", f"/hls/{tok}/seg_{i:05d}.ts")[0]

        threads = []
        for i in (5, 7, 9):  # scrubbing within the spacing window
            t = threading.Thread(target=get, args=(i,)); t.start(); threads.append(t)
            time.sleep(0.05)
        for t in threads:
            t.join()
        self.assertEqual(results, {5: 503, 7: 503, 9: 200})
        self.assertEqual(h.jasna.segments, ["seg_00000.ts", "seg_00009.ts"])
        # sequential playback is never held back
        t0 = time.monotonic()
        self.assertEqual(h.call("GET", f"/hls/{tok}/seg_00010.ts")[0], 200)
        self.assertLess(time.monotonic() - t0, 0.3)
        # a lone seek after a quiet spell goes straight through
        time.sleep(0.6)
        t0 = time.monotonic()
        self.assertEqual(h.call("GET", f"/hls/{tok}/seg_00003.ts")[0], 200)
        self.assertLess(time.monotonic() - t0, 0.3)
        snap = h.call("GET", "/session")[1]["stats"]
        self.assertEqual((snap["seeks_forwarded"], snap["seeks_coalesced"]), (3, 2))

    def test_playlist_retime(self):
        pl = ("#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:4\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-MEDIA-SEQUENCE:0\n"
              + "".join(f"#EXTINF:4.000,\nseg_{i:05d}.ts\n" for i in range(5)) + "#EXT-X-ENDLIST\n")
        # segments 1 and 2 are cached: their video really starts at 2.8s and 5.4s
        out, moved = retime(pl, {1: 2.8 + 1.4, 2: 5.4 + 1.4}, 1.4)
        durs = [float(l.split(":")[1].rstrip(",")) for l in out.splitlines() if l.startswith("#EXTINF")]
        self.assertEqual(moved, 2)
        self.assertEqual(durs, [2.8, 2.6, 6.6, 4.0, 4.0])      # 0->2.8, 2.8->5.4, 5.4->12 (nominal), 12->16, last kept
        self.assertIn("#EXT-X-TARGETDURATION:7", out)
        self.assertEqual(out.count("seg_0000"), 5)
        # nothing known, or everything already on its slot: untouched
        self.assertEqual(retime(pl, {}, 1.4), (pl, 0))
        self.assertEqual(retime(pl, {3: 12.0 + 1.4}, 1.4), (pl, 0))
        # a segment that starts after the next nominal slot never yields a negative duration
        out, _ = retime(pl, {1: 9.0 + 1.4}, 1.4)
        self.assertTrue(all(d > 0 for d in [float(l.split(":")[1].rstrip(",")) for l in out.splitlines() if l.startswith("#EXTINF")]))

    def test_playlist_positions_match_cached_segments(self):
        # hls.js pins its first fragment to the playlist position, so the
        # playlist must put every cached segment where its video really starts.
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        tok = a["token"]
        st, pl0, hdr = h.call("GET", f"/hls/{tok}/stream.m3u8")
        self.assertEqual(st, 200); self.assertNotIn("X-Bridge-Retimed", hdr)
        real = {}
        for seg in (3, 4, 5):  # a pass from 3: its first segment starts PASS_LEAD_S early
            st, body, _ = h.call("GET", f"/hls/{tok}/seg_{seg:05d}.ts")
            self.assertEqual(st, 200)
            real[seg] = track_spans(body)["video"][0] - JASNA_MUX_DELAY_S
        self.assertAlmostEqual(real[3], 12.0 - fake_jasna.PASS_LEAD_S - JASNA_MUX_DELAY_S, places=2)  # fake's first segment has no mux delay
        st, pl, hdr = h.call("GET", f"/hls/{tok}/stream.m3u8")
        self.assertEqual(st, 200)
        self.assertIn("X-Bridge-Retimed", hdr)
        durs = [float(l.split(":")[1].rstrip(",")) for l in pl.decode().splitlines() if l.startswith("#EXTINF")]
        pos = [0.0]
        for d in durs:
            pos.append(pos[-1] + d)
        for seg in (3, 4, 5):
            self.assertAlmostEqual(pos[seg], real[seg], places=2, msg=f"seg {seg}")
        self.assertAlmostEqual(pos[2], 8.0, places=3)     # untouched before the cached run
        self.assertAlmostEqual(pos[6], 24.0, places=2)    # back on the nominal grid after it
        # the timing survives a bridge restart without re-reading the segments
        key = h.sessions.current.cache_key
        fresh = SegmentCache(h.cfg)
        self.assertEqual(fresh.video_starts(key), h.cache.video_starts(key))
        self.assertEqual(sorted(fresh.video_starts(key)), [3, 4, 5])

    def test_lead_in_audio_is_dropped_from_every_pass_start(self):
        # A pass's first segment has audio from before its first frame (the fake
        # mimics Jasna's 1s; real passes carry 1.4-8s). hls.js anchors the
        # session clock to the earliest sample, so left in, the picture and all
        # subtitle cues sit that far apart for the whole session.
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        tok = a["token"]
        for seg, note in ((3, "first request = pass start"), (4, "sequential, same pass"), (8, "a seek = new pass")):
            st, body, hdr = h.call("GET", f"/hls/{tok}/seg_{seg:05d}.ts")
            self.assertEqual(st, 200, note)
            tr = track_spans(body)
            self.assertGreaterEqual(tr["audio"][0], tr["video"][0] - 0.05, f"{note}: audio must not start before video")
            if seg in (3, 8):
                self.assertAlmostEqual(float(hdr["X-Bridge-Audio-Trimmed"]), fake_jasna.AUDIO_LEAD_S, delta=0.1, msg=note)
            else:
                self.assertNotIn("X-Bridge-Audio-Trimmed", hdr, note)
        self.assertEqual(h.call("GET", "/health")[1]["stats"]["audio_leads_trimmed"], 2)
        # the cache keeps Jasna's bytes; a hit is trimmed again on the way out
        st, body, hdr = h.call("GET", f"/hls/{tok}/seg_00008.ts")
        self.assertEqual((st, hdr["X-Bridge-Cache"]), (200, "hit"))
        tr = track_spans(body)
        self.assertGreaterEqual(tr["audio"][0], tr["video"][0] - 0.05)

    def test_partial_segment_is_reread_until_complete(self):
        # Jasna serves a segment file as soon as it exists; at the live edge the
        # first read is of a file ffmpeg is still writing (seen 2026-10-11:
        # seg_01811 cached at 182 x 32 KiB, 87 of 120 frames). The bridge must
        # re-read until it is whole and never cache the short one.
        h = self.h
        h.jasna.partial_first = True
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        tok = a["token"]
        st, body, hdr = h.call("GET", f"/hls/{tok}/seg_00000.ts")
        self.assertEqual(st, 200)
        self.assertEqual(len(body) % 188, 0)
        self.assertFalse(looks_partial(body))
        self.assertEqual(h.jasna.segments, ["seg_00000.ts", "seg_00000.ts"], "one re-read")
        self.assertEqual(hdr["X-Bridge-Cache"], "miss")
        key = h.sessions.current.cache_key
        fn = h.cache.hit(key, "seg_00000.ts")
        self.assertIsNotNone(fn)
        self.assertEqual(os.path.getsize(fn), len(body))
        self.assertEqual(h.call("GET", "/health")[1]["stats"]["partial_reads"], 1)
        # a hit afterwards is the complete file, no Jasna
        st, body2, hdr = h.call("GET", f"/hls/{tok}/seg_00000.ts")
        self.assertEqual((st, hdr["X-Bridge-Cache"], len(h.jasna.segments)), (200, "hit", 2))

    def test_partial_size_signature(self):
        # ffmpeg writes through a 32 KiB buffer: an unfinished file is a whole
        # number of blocks; a finished one is a whole number of 188-byte packets
        # and (almost) never a block multiple.
        self.assertTrue(partial_size(0))
        self.assertTrue(partial_size(187))
        self.assertTrue(partial_size(5963776))          # 182 x 32768, the real one
        self.assertTrue(partial_size(32768 * 47))        # also 188-aligned, still a block multiple
        self.assertFalse(partial_size(188 * 100))
        self.assertFalse(partial_size(188 * 31730))           # 5965240: packet-aligned, not a block multiple
        self.assertTrue(looks_partial(b""))
        self.assertFalse(looks_partial(fake_jasna.ts_segment(0, 4)))

    def test_scan_drops_cached_partials(self):
        h = self.h
        key = h.cache.key("/p.mp4", "a", [])
        kd = os.path.join(h.cache.dir, key)
        os.makedirs(kd)
        with open(os.path.join(kd, "seg_00000.ts"), "wb") as fh:
            fh.write(fake_jasna.ts_segment(0, 4))
        with open(os.path.join(kd, "seg_00001.ts"), "wb") as fh:
            fh.write(b"\x47" * 32768)                   # a file ffmpeg never closed
        with open(os.path.join(kd, "seg_00002.ts"), "wb") as fh:
            fh.write(b"\x47" * (188 * 10 + 40))         # cut mid-packet
        fresh = SegmentCache(h.cfg)
        self.assertEqual(sorted(fresh.segs[key]), ["seg_00000.ts"])
        self.assertEqual(fresh.stats["partials_dropped"], 2)
        self.assertEqual(sorted(os.listdir(kd)), ["seg_00000.ts"])
        # and put() refuses one outright
        self.assertIsNone(fresh.hit(key, "seg_00001.ts"))
        fresh.put(key, "seg_00003.ts", b"\x47" * 32768)
        self.assertIsNone(fresh.hit(key, "seg_00003.ts"))

    def test_seek_lands_on_cache_even_after_live_pass(self):
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        t = a["token"]
        for i in range(4):
            self.seg(h, t, i)
        self.assertEqual(self.seg(h, t, 8)[0], "miss")   # new pass at 8 (live)
        self.assertEqual(self.seg(h, t, 9)[0], "miss")   # sequential on the live pass
        self.assertEqual(self.seg(h, t, 1)[0], "hit")    # a seek back is served from cache
        self.assertEqual(self.seg(h, t, 2)[0], "hit")    # and continues on cache while continuous
        self.assertEqual(h.jasna.passes, [0, 8])

    def test_lru_eviction_by_size(self):
        self.h.close()
        self.h = BridgeHarness({"cache": {"max_gb": (2 * self.SEG_BYTES + 10) / 1e9}})
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        h.call("GET", a["playlist_path"])
        key = h.sessions.current.cache_key
        for i in (0, 1):
            h.call("GET", f"/hls/{a['token']}/seg_{i:05d}.ts")
        h.call("GET", f"/hls/{a['token']}/seg_00000.ts")  # seg 0 is now the most recently used
        h.call("GET", f"/hls/{a['token']}/seg_00002.ts")  # third does not fit: evict LRU = seg 1
        snap = h.cache.snapshot()
        self.assertEqual((snap["segments"], snap["evictions"]), (2, 1))
        self.assertFalse(os.path.exists(h.cache.file_path(key, "seg_00001.ts")))
        self.assertTrue(os.path.exists(h.cache.file_path(key, "seg_00000.ts")))
        self.assertFalse(h.cache.is_complete(key))

    def test_key_depends_on_preset_flags_and_version(self):
        c = self.h.cache
        k1 = c.key("/m/a.mp4", "a", ["--x", "1"])
        self.assertEqual(k1, c.key("/m/a.mp4", "a", ["--x", "1"]))
        self.assertNotEqual(k1, c.key("/m/a.mp4", "a", ["--x", "2"]))
        self.assertNotEqual(k1, c.key("/m/b.mp4", "a", ["--x", "1"]))
        c.version = "0.11.0"
        self.assertNotEqual(k1, c.key("/m/a.mp4", "a", ["--x", "1"]))

    def test_cache_survives_restart_of_bridge(self):
        h = self.h
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        h.call("GET", a["playlist_path"])
        self.fetch_all(h, a["token"], 11)
        key = h.sessions.current.cache_key
        fresh = SegmentCache(h.cfg)  # rescans the same directory
        self.assertTrue(fresh.is_complete(key))
        self.assertEqual(fresh.snapshot()["segments"], 11)
        self.assertIsNotNone(fresh.manifest(key))

    def test_cache_disabled(self):
        self.h.close()
        self.h = BridgeHarness({"cache": {"enabled": False}})
        h = self.h
        self.assertIsNone(h.cache)
        _, a, _ = h.call("POST", "/session", {"scene_id": "1"})
        st, _, hdr = h.call("GET", f"/hls/{a['token']}/seg_00001.ts")
        self.assertEqual(st, 200); self.assertNotIn("X-Bridge-Cache", hdr)
        h.call("GET", f"/hls/{a['token']}/seg_00001.ts")
        self.assertEqual(h.jasna.segments, ["seg_00001.ts", "seg_00001.ts"])


class Managed(unittest.TestCase):
    def test_wedged_jasna_is_restarted(self):
        import tempfile
        hang = os.path.join(tempfile.mkdtemp(), "hang")
        h = BridgeHarness({"jasna": {"common_flags": ["--hang-file", hang], "process_idle_minutes": 60},
                           "session": {"heartbeat_idle_s": 5, "stream_linger_s": 0.3, "reaper_interval_s": 0.2}},
                          managed=True)
        try:
            st, a, _ = h.call("POST", "/session", {"scene_id": "1"})
            self.assertEqual(st, 200, a)
            pid1 = h.procs.pid(); self.assertIsNotNone(pid1)
            h.call("DELETE", f"/session/{a['token']}")
            time.sleep(0.6)  # linger expires -> /stop -> process idle (still alive)
            # wedge the running process: every request now blocks forever
            with open(hang, "w") as fh:
                fh.write(str(pid1))
            # on-demand path: ensure() probes, sees no answer, restarts
            t0 = time.time()
            st, b, _ = h.call("POST", "/session", {"scene_id": "2"})
            self.assertEqual(st, 200, b); self.assertTrue(b["cold"])
            self.assertNotEqual(h.procs.pid(), pid1)
            self.assertLess(time.time() - t0, 20, "recovery should not wait on the wedged process")
            st, _, _ = h.call("GET", f"/hls/{b['token']}/seg_00000.ts")
            self.assertEqual(st, 200)
            h.call("DELETE", f"/session/{b['token']}")
            time.sleep(0.6)
            # idle path: wedge the new process while nobody is watching; the reaper stops it
            pid2 = h.procs.pid()
            with open(hang, "w") as fh:
                fh.write(str(pid2))
            deadline = time.time() + 15
            while time.time() < deadline and h.procs.alive():
                time.sleep(0.3)
            self.assertFalse(h.procs.alive(), "reaper should stop a wedged idle Jasna")
            st, h2, _ = h.call("GET", "/health")
            self.assertFalse(h2["jasna"]["running"])
        finally:
            h.close()

    def test_wedged_jasna_mid_session_is_reopened(self):
        import tempfile
        hang = os.path.join(tempfile.mkdtemp(), "hang")
        h = BridgeHarness({"jasna": {"common_flags": ["--hang-file", hang], "process_idle_minutes": 60},
                           "session": {"heartbeat_idle_s": 60, "stream_linger_s": 5, "reaper_interval_s": 0.2}},
                          managed=True)
        try:
            st, a, _ = h.call("POST", "/session", {"scene_id": "1"})
            self.assertEqual(st, 200, a)
            pid1 = h.procs.pid()
            st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00001.ts")
            self.assertEqual(st, 200)
            with open(hang, "w") as fh:  # wedge Jasna while the viewer is watching
                fh.write(str(pid1))
            deadline = time.time() + 25
            while time.time() < deadline and (h.procs.pid() in (None, pid1) or not h.sessions.stream_path):
                time.sleep(0.3)
            self.assertNotEqual(h.procs.pid(), pid1, "reaper should restart the wedged process")
            self.assertEqual(h.sessions.stream_path, "/media/a/one.mp4", "stream re-opened")
            # same token keeps working: heartbeat and segments
            st, hb, _ = h.call("POST", f"/session/{a['token']}/heartbeat", {"time": 9, "paused": False})
            self.assertEqual(st, 200, hb)
            st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00002.ts")
            self.assertEqual(st, 200)
            st, snap, _ = h.call("GET", "/session")
            self.assertTrue(snap["active"]); self.assertEqual(snap["stats"]["opens"], 2)
        finally:
            h.close()

    def test_wedge_during_segment_fetch_restarts_on_first_failed_probe(self):
        import tempfile
        import threading
        hang = os.path.join(tempfile.mkdtemp(), "hang")
        h = BridgeHarness({"jasna": {"common_flags": ["--hang-file", hang], "process_idle_minutes": 60},
                           "session": {"heartbeat_idle_s": 60, "stream_linger_s": 5, "reaper_interval_s": 0.2}},
                          managed=True)
        try:
            st, a, _ = h.call("POST", "/session", {"scene_id": "1"})
            self.assertEqual(st, 200, a)
            pid1 = h.procs.pid()
            with open(hang, "w") as fh:
                fh.write(str(pid1))
            fetch = threading.Thread(target=h.call, args=("GET", f"/hls/{a['token']}/seg_00001.ts"), daemon=True)
            t0 = time.time()
            fetch.start()  # a viewer now waits on the hung Jasna
            while time.time() - t0 < 15 and h.procs.pid() in (None, pid1):
                time.sleep(0.1)
            self.assertNotEqual(h.procs.pid(), pid1)
            # one 3s probe, not two: the viewer is not left waiting the extra round
            self.assertLess(time.time() - t0, 5.5)
            fetch.join(10)
            deadline = time.time() + 10
            while time.time() < deadline and not h.sessions.stream_path:
                time.sleep(0.1)
            self.assertEqual(h.sessions.stream_path, "/media/a/one.mp4", "stream re-opened")
            st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00002.ts")
            self.assertEqual(st, 200)
        finally:
            h.close()

    def test_pipeline_stall_is_recovered_while_status_ok(self):
        # Jasna's /status keeps answering, but the render pass stops producing
        # segments (the 2026-09-09 stall). The responsive-probe recovery never
        # fires here; pipeline-stall detection must.
        import tempfile
        stall = os.path.join(tempfile.mkdtemp(), "stall")
        h = BridgeHarness({"jasna": {"common_flags": ["--stall-file", stall], "process_idle_minutes": 60},
                           "session": {"heartbeat_idle_s": 60, "stream_linger_s": 5,
                                       "reaper_interval_s": 0.1, "pipeline_stall_s": 0.6}},
                          managed=True)
        try:
            st, a, _ = h.call("POST", "/session", {"scene_id": "1"})
            self.assertEqual(st, 200, a)
            pid1 = h.procs.pid()
            st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00001.ts")
            self.assertEqual(st, 200)
            self.assertTrue(h.procs.responsive(), "status still answers")
            with open(stall, "w") as fh:  # pass goes quiet; /status stays healthy
                fh.write(str(pid1))
            # keep asking for a segment we never get, as a playing hls.js would
            deadline = time.time() + 20
            while time.time() < deadline and (h.procs.pid() in (None, pid1) or not h.sessions.stream_path):
                h.call("GET", f"/hls/{a['token']}/seg_00002.ts")  # 502 fast while stalled
                time.sleep(0.1)
            self.assertNotEqual(h.procs.pid(), pid1, "reaper should restart the stalled pass")
            self.assertEqual(h.sessions.stream_path, "/media/a/one.mp4", "stream re-opened")
            # the restarted process has a new pid, so it no longer stalls
            st, _, hdr = h.call("GET", f"/hls/{a['token']}/seg_00002.ts")
            self.assertEqual(st, 200)
            st, snap, _ = h.call("GET", "/session")
            self.assertTrue(snap["active"]); self.assertEqual(snap["stats"]["opens"], 2)
        finally:
            h.close()

    def test_no_stall_recovery_when_paused(self):
        # A paused tab stops pulling segments; that is not a stall.
        import tempfile
        stall = os.path.join(tempfile.mkdtemp(), "stall")
        h = BridgeHarness({"jasna": {"common_flags": ["--stall-file", stall], "process_idle_minutes": 60},
                           "session": {"heartbeat_idle_s": 60, "stream_linger_s": 5,
                                       "reaper_interval_s": 0.1, "pipeline_stall_s": 0.4}},
                          managed=True)
        try:
            st, a, _ = h.call("POST", "/session", {"scene_id": "1"})
            pid1 = h.procs.pid()
            h.call("GET", f"/hls/{a['token']}/seg_00001.ts")
            with open(stall, "w") as fh:
                fh.write(str(pid1))
            # request once, then pause and stop pulling
            h.call("GET", f"/hls/{a['token']}/seg_00002.ts")
            h.call("POST", f"/session/{a['token']}/heartbeat", {"time": 4, "paused": True})
            time.sleep(1.2)  # well past pipeline_stall_s
            self.assertEqual(h.procs.pid(), pid1, "paused session must not trigger a restart")
            self.assertEqual(h.sessions.stats["opens"], 1)
        finally:
            h.close()

    def test_spawn_preset_switch_idle_stop(self):
        h = BridgeHarness({"jasna": {"process_idle_minutes": 1 / 60}}, managed=True)
        try:
            st, health, _ = h.call("GET", "/health")
            self.assertFalse(health["jasna"]["running"]); self.assertTrue(health["jasna"]["managed"])
            st, a, _ = h.call("POST", "/session", {"scene_id": "1"})
            self.assertEqual(st, 200, a); self.assertTrue(a["cold"])
            pid1 = h.procs.pid(); self.assertIsNotNone(pid1)
            self.assertEqual(h.procs.running_preset, "a")
            st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00000.ts")
            self.assertEqual(st, 200)
            h.call("DELETE", f"/session/{a['token']}")
            # preset switch while the stream lingers restarts the process
            st, b, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "b"})
            self.assertEqual(st, 200, b); self.assertTrue(b["cold"]); self.assertFalse(b["reused"])
            self.assertNotEqual(h.procs.pid(), pid1); self.assertEqual(h.procs.running_preset, "b")
            st, presets, _ = h.call("GET", "/presets")
            self.assertEqual(presets["running"], "b")
            h.call("DELETE", f"/session/{b['token']}")
            deadline = time.time() + 6
            while time.time() < deadline and h.procs.alive():
                time.sleep(0.2)
            self.assertFalse(h.procs.alive(), "process should stop after linger + idle")
            st, c, _ = h.call("POST", "/session", {"scene_id": "2"})
            self.assertEqual(st, 200, c); self.assertTrue(c["cold"])
        finally:
            h.close()


class CustomPresets(unittest.TestCase):
    """POST /session {preset, flags}: ad-hoc presets from the plugin's setting."""

    def test_custom_presets_are_pruned_oldest_first_but_never_in_use(self):
        h = BridgeHarness()
        try:
            sm = h.sessions
            sm.MAX_CUSTOM_PRESETS = 3
            with sm.lock:
                sm.stream_preset = "c0"           # pretend c0 is what Jasna is streaming
                for i in range(6):
                    sm._register_custom(config.Preset(f"c{i}", ["--x", str(i)], "custom"))
            self.assertEqual(list(h.cfg.custom), ["c0", "c4", "c5"])
        finally:
            h.close()

    def test_validation(self):
        from jasna_bridge.config import validate_custom_preset
        p = validate_custom_preset("my hq", ["--detection-model", "rfdetr-v6-large", "--cq", "30"])
        self.assertEqual((p.name, p.flags, p.description), ("my hq", ["--detection-model", "rfdetr-v6-large", "--cq", "30"], "custom"))
        for name, flags in [
            ("", ["--cq", "30"]), ("x" * 41, ["--cq", "30"]), ("bad/name", ["--cq", "30"]),
            ("ok", []), ("ok", "--cq 30"), ("ok", ["cq", "30"]), ("ok", [""]), ("ok", ["--cq", 30]),
            ("ok", ["--stream-port", "1"]), ("ok", ["--license-key=abc"]), ("ok", ["--output", "/tmp/x"]),
            ("ok", ["--cq", "3\n0"]), ("ok", ["--cq"] * 65),
        ]:
            with self.assertRaises(ValueError, msg=f"{name!r} {flags!r}"):
                validate_custom_preset(name, flags)

    def test_rejected_unless_enabled_and_managed(self):
        h = BridgeHarness()  # unmanaged, custom off
        try:
            st, p, _ = h.call("GET", "/presets")
            self.assertFalse(p["custom_allowed"])
            st, body, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine", "flags": ["--cq", "30"]})
            self.assertEqual(st, 400); self.assertIn("manage_process", body["error"])
        finally:
            h.close()
        h = BridgeHarness(managed=True)  # managed, custom off
        try:
            st, p, _ = h.call("GET", "/presets")
            self.assertFalse(p["custom_allowed"])
            st, body, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine", "flags": ["--cq", "30"]})
            self.assertEqual(st, 400); self.assertIn("disabled", body["error"])
            self.assertFalse(h.procs.alive())
        finally:
            h.close()

    def test_custom_preset_runs_and_restarts_on_flag_change(self):
        def cq(cmd):  # the license flags may follow the preset's, so look --cq up by name
            return cmd[cmd.index("--cq") + 1]
        h = BridgeHarness({"jasna": {"custom_presets": True}}, managed=True)
        try:
            st, p, _ = h.call("GET", "/presets")
            self.assertTrue(p["custom_allowed"])
            self.assertEqual([x["name"] for x in p["presets"]], ["a", "b"])  # customs are never listed
            # bad requests never touch the process
            st, body, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "a", "flags": ["--cq", "30"]})
            self.assertEqual(st, 400); self.assertIn("collides", body["error"])
            st, body, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine", "flags": ["--stream-port", "9"]})
            self.assertEqual(st, 400); self.assertIn("not allowed", body["error"])
            self.assertFalse(h.procs.alive())

            st, a, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine", "flags": ["--cq", "30"]})
            self.assertEqual(st, 200, a); self.assertTrue(a["cold"]); self.assertEqual(a["preset"], "mine")
            pid1 = h.procs.pid()
            self.assertEqual(h.procs.running_preset, "mine")
            self.assertEqual(cq(h.procs.command("mine")), "30")
            st, _, _ = h.call("GET", f"/hls/{a['token']}/seg_00000.ts"); self.assertEqual(st, 200)
            st, p, _ = h.call("GET", "/presets"); self.assertEqual(p["running"], "mine")
            h.call("DELETE", f"/session/{a['token']}")

            # same name, same flags: the lingering stream is reused, no restart
            st, b, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine", "flags": ["--cq", "30"]})
            self.assertEqual(st, 200, b); self.assertFalse(b["cold"]); self.assertTrue(b["reused"])
            self.assertEqual(h.procs.pid(), pid1)
            h.call("DELETE", f"/session/{b['token']}")

            # same name, edited flags: Jasna restarts on the new flags and the cache key differs
            st, c, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine", "flags": ["--cq", "20"]})
            self.assertEqual(st, 200, c); self.assertTrue(c["cold"]); self.assertFalse(c["reused"])
            self.assertNotEqual(h.procs.pid(), pid1)
            self.assertEqual(cq(h.procs.command("mine")), "20")
            self.assertEqual(h.sessions.current.cache_key, h.cache.key("/media/a/one.mp4", "mine", ["--cq", "20"]))
            self.assertNotEqual(h.sessions.current.cache_key, h.cache.key("/media/a/one.mp4", "mine", ["--cq", "30"]))
            # a second viewer sending other flags under the same name is turned
            # away as busy and must not have re-pointed the running preset
            st, busy, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine", "flags": ["--cq", "99"]})
            self.assertEqual(st, 409, busy)
            self.assertEqual(h.cfg.preset("mine").flags, ["--cq", "20"])
            self.assertTrue(h.procs.matches("mine"))
            h.call("DELETE", f"/session/{c['token']}")

            # a configured preset still works alongside, and a bare custom name
            # (no flags) resolves to what was last registered under it
            st, d, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "b"})
            self.assertEqual(st, 200, d); self.assertEqual(h.procs.running_preset, "b")
            h.call("DELETE", f"/session/{d['token']}")
            st, e, _ = h.call("POST", "/session", {"scene_id": "1", "preset": "mine"})
            self.assertEqual(st, 200, e); self.assertEqual(cq(h.procs.command("mine")), "20")
        finally:
            h.close()


if __name__ == "__main__":
    unittest.main()


class Batch(unittest.TestCase):
    """Offline jobs: the queue runs the fake Jasna in --input/--output mode."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="bridge-batch-")
        self.src_dir = os.path.join(self.tmp, "lib", "CODE-1 Name - Title (2020)")
        self.out_root = os.path.join(self.tmp, "out")
        os.makedirs(self.src_dir); os.makedirs(self.out_root)
        self.src = os.path.join(self.src_dir, "CODE-1.mkv")
        with open(self.src, "wb") as fh:
            fh.write(b"mosaic")
        fake_stash.SCENES["9"] = [self.src, os.path.join(self.src_dir, "CODE-1-pt2.mkv")]
        self.h = BridgeHarness(managed=True, overrides={
            "batch": {"enabled": True, "scratch_dir": os.path.join(self.tmp, "scratch"), "grace_s": 0,
                      "min_free_gb": 0, "output_roots": [self.out_root]},
            "session": {"heartbeat_idle_s": 5, "stream_linger_s": 0.3, "reaper_interval_s": 0.1},
        })
        self.out = os.path.join(self.out_root, "CODE-1 Name - [LTX] Title (2020)", "CODE-1_LTX_jasna.mp4")

    def tearDown(self):
        self.h.close()
        fake_stash.SCENES.pop("9", None)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def submit(self, flags=("--fake-delay", "0.2"), preset="LTX", **over):
        body = {"scene_id": "9", "file_path": self.src, "output_path": self.out, "preset": preset,
                "flags": list(flags)}
        body.update(over)
        return self.h.call("POST", "/jobs", body)

    def wait_state(self, job_id, states, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            st, body, _ = self.h.call("GET", f"/jobs/{job_id}")
            self.assertEqual(st, 200, body)
            if body["job"]["state"] in states:
                return body["job"]
            time.sleep(0.1)
        self.fail(f"job {job_id} did not reach {states}: {body['job']['state']} ({body['job']['error']})")

    def tasks_seen(self):
        return [s["task"] for s in self.h.stash_seen if "task" in s]

    def test_job_runs_moves_output_and_notifies_stash(self):
        st, body, _ = self.submit()
        self.assertEqual(st, 201, body)
        job = body["job"]
        self.assertEqual(job["state"], "queued"); self.assertEqual(body["position"], 1)
        job = self.wait_state(job["id"], {"done", "failed"})
        self.assertEqual(job["state"], "done", job["error"])
        with open(self.out, "rb") as fh:
            self.assertEqual(fh.read(), b"restored:mosaic")
        self.assertEqual(job["output_bytes"], len(b"restored:mosaic"))
        self.assertEqual(job["source_bytes"], 6)
        self.assertGreater(job["duration_s"], 0)
        self.assertEqual(job["exit_code"], 0)
        self.assertEqual(job["jasna_version"], "0.10.0")  # probed from the fake's --version
        self.assertIn("--input", job["command"]); self.assertNotIn("--no-progress", job["command"])
        self.assertEqual(job["command"][job["command"].index("--input") + 1], self.src)
        self.assertFalse(job["ingested"])
        st, text, hdr = self.h.call("GET", f"/jobs/{job['id']}/log")
        self.assertEqual(st, 200); self.assertIn(b"fake jasna: done", text)
        self.assertIn("text/plain", hdr["Content-Type"])
        # the "done" task is sent just after the state flips, so allow it a moment
        deadline = time.time() + 3
        while time.time() < deadline:
            events = [t["args"]["event"] for t in self.tasks_seen() if t["args"].get("job_id") == job["id"]]
            if "done" in events:
                break
            time.sleep(0.05)
        self.assertEqual(events, ["started", "done"])
        self.assertEqual(self.tasks_seen()[0]["plugin_id"], "jasna-batch")
        self.assertEqual(self.tasks_seen()[0]["task_name"], "Sync jobs")
        # scratch is clean afterwards
        self.assertEqual([f for f in os.listdir(self.h.jobs.scratch_dir) if f.endswith(".mp4")], [])
        # unacknowledged until the plugin acks; then listed as ingested
        st, body, _ = self.h.call("GET", "/jobs?state=done&unacknowledged=1")
        self.assertEqual([j["id"] for j in body["jobs"]], [job["id"]])
        st, body, _ = self.h.call("POST", f"/jobs/{job['id']}/ack")
        self.assertEqual(st, 200); self.assertTrue(body["job"]["ingested"])
        self.assertIsNone(body["job"]["result_scene_id"])
        st, body, _ = self.h.call("GET", "/jobs?unacknowledged=1")
        self.assertEqual(body["count"], 0)
        # acking again with the new scene's id is allowed and records it
        st, body, _ = self.h.call("POST", f"/jobs/{job['id']}/ack", {"scene_id": "77"})
        self.assertEqual(st, 200); self.assertEqual(body["job"]["result_scene_id"], "77")
        st, body, _ = self.h.call("GET", "/health")
        self.assertEqual(body["batch"]["stats"]["completed"], 1)
        self.assertIsNone(body["batch"]["running"]); self.assertIsNone(body["batch_job"])

    def test_session_refused_while_job_runs(self):
        st, body, _ = self.submit(flags=["--fake-delay", "2"])
        job = self.wait_state(body["job"]["id"], {"running"})
        st, busy, _ = self.h.call("POST", "/session", {"scene_id": "1"})
        self.assertEqual(st, 409, busy)
        self.assertEqual(busy["reason"], "batch"); self.assertEqual(busy["job"]["id"], job["id"])
        self.assertFalse(busy["takeover_available"])
        st, health, _ = self.h.call("GET", "/health")
        self.assertEqual(health["batch"]["running"]["id"], job["id"])
        self.assertEqual(health["batch_job"]["scene_id"], "9")
        self.wait_state(job["id"], {"done"})
        st, body, _ = self.h.call("POST", "/session", {"scene_id": "1"})
        self.assertEqual(st, 200, body)

    def test_job_waits_for_the_live_session_to_end(self):
        st, body, _ = self.h.call("POST", "/session", {"scene_id": "1"})
        self.assertEqual(st, 200, body)
        token = body["token"]
        st, body, _ = self.submit()
        job_id = body["job"]["id"]
        time.sleep(1.0)
        st, body, _ = self.h.call("GET", f"/jobs/{job_id}")
        self.assertEqual(body["job"]["state"], "queued")
        self.h.call("DELETE", f"/session/{token}")
        job = self.wait_state(job_id, {"done"})
        self.assertTrue(os.path.exists(self.out))
        # the stream process was stopped for the job and is not restarted by it
        self.assertFalse(self.h.procs.alive())

    def test_duplicate_cancel_queued_and_cancel_running(self):
        st, a, _ = self.submit(flags=["--fake-delay", "3"])
        st, dup, _ = self.submit(flags=["--fake-delay", "3"])
        self.assertEqual(st, 409, dup); self.assertEqual(dup["job"]["id"], a["job"]["id"])
        st, b, _ = self.submit(preset="other", output_path=self.out.replace("LTX", "other"))
        self.assertEqual(st, 201, b)
        st, body, _ = self.h.call("DELETE", f"/jobs/{b['job']['id']}")
        self.assertEqual(st, 200); self.assertEqual(body["job"]["state"], "cancelled")
        self.wait_state(a["job"]["id"], {"running"})
        st, body, _ = self.h.call("DELETE", f"/jobs/{a['job']['id']}")
        self.assertEqual(st, 200); self.assertTrue(body["cancelling"])
        job = self.wait_state(a["job"]["id"], {"cancelled", "failed", "done"}, timeout=20)
        self.assertEqual(job["state"], "cancelled", job["error"])
        self.assertFalse(os.path.exists(self.out))
        st, body, _ = self.h.call("DELETE", f"/jobs/{a['job']['id']}")
        self.assertEqual(st, 409)

    def test_pause_finishes_running_then_holds_until_resume(self):
        st, a, _ = self.submit(flags=["--fake-delay", "0.6"])
        st, b, _ = self.submit(preset="other", output_path=self.out.replace("LTX", "other"))
        self.wait_state(a["job"]["id"], {"running"})
        st, body, _ = self.h.call("POST", "/batch/pause", {})
        self.assertEqual(st, 200); self.assertTrue(body["batch"]["paused"]); self.assertIsNone(body["batch"]["stopping"])
        self.wait_state(a["job"]["id"], {"done"})
        time.sleep(1.0)
        st, body, _ = self.h.call("GET", f"/jobs/{b['job']['id']}")
        self.assertEqual(body["job"]["state"], "queued")          # not started while paused
        st, body, _ = self.h.call("GET", "/health")
        self.assertTrue(body["batch"]["paused"]); self.assertIsNotNone(body["batch"]["paused_since"])
        # the pause is in the state file, so a restarted bridge stays paused
        reloaded = JobQueue(self.h.cfg, self.h.sessions, self.h.jobs.stash, self.h.jobs.map_path)
        reloaded._load()
        self.assertTrue(reloaded.paused); self.assertEqual(reloaded.paused_since, body["batch"]["paused_since"])
        st, body, _ = self.h.call("POST", "/batch/resume")
        self.assertEqual(st, 200); self.assertFalse(body["batch"]["paused"])
        self.wait_state(b["job"]["id"], {"done"})

    def test_gpu_fault_pauses_the_queue_and_keeps_the_job_first(self):
        self.h.gpu_ok = False
        st, a, _ = self.submit()
        deadline = time.time() + 5
        while time.time() < deadline and not self.h.call("GET", "/health")[1]["batch"]["paused"]:
            time.sleep(0.1)
        st, body, _ = self.h.call("GET", "/health")
        fault = body["batch"]["gpu_fault"]
        self.assertTrue(body["batch"]["paused"]); self.assertEqual(fault["job"], a["job"]["id"])
        self.assertIn("CUDA_ERROR_LAUNCH_TIMEOUT", fault["detail"])
        st, body, _ = self.h.call("GET", f"/jobs/{a['job']['id']}")
        self.assertEqual(body["job"]["state"], "queued"); self.assertEqual(body["job"]["attempts"], 0)
        self.assertIsNone(self.h.call("GET", "/health")[1]["batch_job"])   # the GPU was given back
        # the reason survives a bridge restart, with the pause
        reloaded = JobQueue(self.h.cfg, self.h.sessions, self.h.jobs.stash, self.h.jobs.map_path)
        reloaded._load()
        self.assertTrue(reloaded.paused); self.assertEqual(reloaded.gpu_fault, fault)
        self.h.gpu_ok = True
        st, body, _ = self.h.call("POST", "/batch/resume")
        self.assertIsNone(body["batch"]["gpu_fault"])
        self.assertEqual(self.wait_state(a["job"]["id"], {"done", "failed"})["state"], "done")

    def test_a_quiet_job_is_killed_and_a_busy_one_is_not(self):
        self.h.cfg.batch_stall_min = 0.03   # 1.8 s
        # writes its bar every 0.25 s: never quiet for long, so it runs to the end
        st, busy, _ = self.submit(flags=["--fake-delay", "2"])
        job = self.wait_state(busy["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "done", job["error"])
        # first bar after 3.75 s: killed as stalled; the GPU still passes, so the queue goes on
        st, quiet, _ = self.submit(preset="quiet", output_path=self.out.replace("LTX", "quiet"),
                                   flags=["--fake-delay", "30"])
        st, after, _ = self.submit(preset="after", output_path=self.out.replace("LTX", "after"))
        running = self.wait_state(quiet["job"]["id"], {"running"})
        job = self.wait_state(quiet["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "failed"); self.assertIn("stalled: no output", job["error"])
        self.assertNotIn("paused", job["error"])
        self.assertIsNone(job["quiet_s"])   # only reported while running
        self.assertEqual(self.wait_state(after["job"]["id"], {"done", "failed"})["state"], "done")
        self.assertFalse(self.h.call("GET", "/health")[1]["batch"]["paused"])
        self.assertIsNotNone(running["quiet_s"])

    def test_a_stall_on_a_dead_gpu_pauses_the_queue(self):
        self.h.cfg.batch_stall_min = 0.03
        st, a, _ = self.submit(flags=["--fake-delay", "30"])
        st, b, _ = self.submit(preset="next", output_path=self.out.replace("LTX", "next"))
        self.wait_state(a["job"]["id"], {"running"})
        self.h.gpu_ok = False   # wedged while the job ran: the probe after the kill fails
        job = self.wait_state(a["job"]["id"], {"done", "failed"})
        self.assertIn("stalled", job["error"]); self.assertIn("queue paused", job["error"])
        st, body, _ = self.h.call("GET", "/health")
        self.assertTrue(body["batch"]["paused"])
        self.assertIn("stalled", body["batch"]["gpu_fault"]["detail"])
        self.assertIn("CUDA_ERROR_LAUNCH_TIMEOUT", body["batch"]["gpu_fault"]["detail"])
        self.assertEqual(self.h.call("GET", f"/jobs/{b['job']['id']}")[1]["job"]["state"], "queued")

    def test_a_stalled_jasna_that_will_not_die_pauses_the_queue(self):
        self.h.cfg.batch_stall_min = 0.03
        kept = []
        self.h.jobs._kill = kept.append   # stands in for a process stuck in the driver
        st, a, _ = self.submit(flags=["--fake-delay", "30"])
        try:
            job = self.wait_state(a["job"]["id"], {"done", "failed"})
            self.assertIn("would not die", job["error"])
            self.assertTrue(self.h.call("GET", "/health")[1]["batch"]["paused"])
        finally:
            for proc in kept:
                proc.kill(); proc.wait()

    def test_check_reports_the_cuda_probe(self):
        st, body, _ = self.h.call("GET", "/batch/check")
        probe = next(c for c in body["checks"] if c["label"] == "GPU runs CUDA work")
        self.assertTrue(probe["ok"]); self.assertIn("1 MiB memset", probe["detail"])
        self.h.gpu_ok = False
        st, body, _ = self.h.call("GET", "/batch/check")
        probe = next(c for c in body["checks"] if c["label"] == "GPU runs CUDA work")
        self.assertFalse(probe["ok"]); self.assertIn("cuCtxCreate_v2", probe["detail"])

    def test_pause_now_stops_the_running_job_and_requeues_it_first(self):
        st, older, _ = self.submit(preset="other", output_path=self.out.replace("LTX", "other"),
                                   flags=["--fake-delay", "5"])
        st, a, _ = self.submit(flags=["--fake-delay", "5"])
        self.wait_state(older["job"]["id"], {"running"})
        st, body, _ = self.h.call("DELETE", f"/jobs/{older['job']['id']}")   # a is now first
        self.wait_state(a["job"]["id"], {"running"})
        st, body, _ = self.h.call("POST", "/batch/pause", {"stop_running": True})
        self.assertEqual(st, 200); self.assertEqual(body["batch"]["stopping"], a["job"]["id"])
        job = self.wait_state(a["job"]["id"], {"queued", "cancelled", "failed"})
        self.assertEqual(job["state"], "queued", job["error"])
        self.assertTrue(job["head"]); self.assertEqual(job["attempts"], 0); self.assertIsNone(job["started"])
        self.assertIn("stopped for a pause", job["notes"][-1])
        self.assertIn("requeued", [t["args"].get("event") for t in self.tasks_seen() if "args" in t])
        st, body, _ = self.h.call("GET", "/health")
        self.assertIsNone(body["batch"]["running"]); self.assertIsNone(body["batch_job"])
        self.assertEqual([f for f in os.listdir(self.h.jobs.scratch_dir) if f.endswith(".mp4")], [])
        # a job submitted meanwhile waits behind the stopped one
        st, c, _ = self.submit(preset="third", output_path=self.out.replace("LTX", "third"), flags=["--fake-delay", "0.2"])
        st, body, _ = self.h.call("GET", "/jobs?state=queued")
        self.assertEqual([j["id"] for j in body["jobs"]], [a["job"]["id"], c["job"]["id"]])
        self.h.call("POST", "/batch/resume")
        self.wait_state(a["job"]["id"], {"running"})
        st, body, _ = self.h.call("GET", f"/jobs/{c['job']['id']}")
        self.assertEqual(body["job"]["state"], "queued")
        job = self.wait_state(a["job"]["id"], {"done", "failed"}, timeout=20)
        self.assertEqual(job["state"], "done"); self.assertFalse(job["head"]); self.assertEqual(job["attempts"], 1)
        self.wait_state(c["job"]["id"], {"done"})

    def test_move_reorders_the_queue(self):
        self.h.call("POST", "/batch/pause", {})
        ids = []
        for name in ("a", "b", "c", "d"):
            st, body, _ = self.submit(preset=name, output_path=self.out.replace("LTX", name))
            self.assertEqual(st, 201, body)
            ids.append(body["job"]["id"])
        a, b, c, d = ids
        queued = lambda: [j["id"] for j in self.h.call("GET", "/jobs?state=queued")[1]["jobs"]]
        st, body, _ = self.h.call("POST", f"/jobs/{c}/move", {"before": a})
        self.assertEqual(st, 200, body); self.assertEqual(body["queued"], [c, a, b, d])
        st, body, _ = self.h.call("POST", f"/jobs/{c}/move", {"after": d})
        self.assertEqual(body["queued"], [a, b, d, c]); self.assertEqual(queued(), [a, b, d, c])
        # a job submitted after moves still goes to the end
        st, e, _ = self.submit(preset="e", output_path=self.out.replace("LTX", "e"))
        self.assertEqual(queued(), [a, b, d, c, e["job"]["id"]])
        self.h.call("DELETE", f"/jobs/{e['job']['id']}")
        for bad, code in (({}, 400), ({"before": a, "after": b}, 400), ({"before": "0" * 12}, 404)):
            st, body, _ = self.h.call("POST", f"/jobs/{a}/move", bad)
            self.assertEqual(st, code, (bad, body))
        st, body, _ = self.h.call("POST", f"/jobs/{a}/move", {"before": e["job"]["id"]})   # cancelled anchor
        self.assertEqual(st, 409, body)
        # the order is in the state file
        reloaded = JobQueue(self.h.cfg, self.h.sessions, None, lambda p: p)
        reloaded._load()
        self.assertEqual([j.id for j in reloaded.queued()], [a, b, d, c])
        # and the worker follows it
        self.h.call("POST", f"/jobs/{d}/move", {"before": a})
        self.h.call("POST", "/batch/resume")
        started = {}
        for j in (d, a, b, c):
            started[j] = self.wait_state(j, {"done"})["started"]
        self.assertEqual(sorted(started, key=started.get), [d, a, b, c])
        st, body, _ = self.h.call("POST", f"/jobs/{d}/move", {"before": a})
        self.assertEqual(st, 409, body)   # finished jobs are not movable

    def test_retry_requeues_a_failed_job(self):
        st, a, _ = self.submit(flags=["--fake-fail", "3"])
        a = a["job"]["id"]
        job = self.wait_state(a, {"failed", "done"})
        self.assertEqual(job["state"], "failed")
        self.h.call("POST", f"/jobs/{a}/ack")
        self.h.call("POST", "/batch/pause", {})
        st, b, _ = self.submit(preset="other", output_path=self.out.replace("LTX", "other"))
        st, body, _ = self.h.call("POST", f"/jobs/{a}/retry")
        self.assertEqual(st, 200, body)
        job = body["job"]
        self.assertEqual(job["state"], "queued"); self.assertEqual(body["position"], 2)   # behind b
        self.assertFalse(job["ingested"]); self.assertEqual(job["attempts"], 0); self.assertEqual(job["error"], "")
        self.assertIsNone(job["finished"]); self.assertIn("retried after", job["notes"][-1])
        self.assertIn("retried", [t["args"].get("event") for t in self.tasks_seen() if "args" in t])
        st, body, _ = self.h.call("POST", f"/jobs/{a}/retry")
        self.assertEqual(st, 409, body)                        # queued now, not failed
        st, body, _ = self.h.call("POST", f"/jobs/{b['job']['id']}/retry")
        self.assertEqual(st, 409, body)
        st, body, _ = self.h.call("POST", f"/jobs/{'0' * 12}/retry")
        self.assertEqual(st, 404, body)
        self.h.call("POST", "/batch/resume")
        job = self.wait_state(a, {"failed", "done"}, timeout=20)
        self.assertEqual(job["state"], "failed"); self.assertEqual(job["attempts"], 1)   # ran again
        # not while an identical job is active
        st, c, _ = self.submit(flags=["--fake-delay", "3"])
        st, body, _ = self.h.call("POST", f"/jobs/{a}/retry")
        self.assertEqual(st, 409, body); self.assertEqual(body["job"]["id"], c["job"]["id"])
        self.h.call("DELETE", f"/jobs/{c['job']['id']}")
        # nor once its output exists (another job made it)
        self.wait_state(c["job"]["id"], {"cancelled"})
        os.makedirs(os.path.dirname(self.out), exist_ok=True)
        open(self.out, "w").close()
        st, body, _ = self.h.call("POST", f"/jobs/{a}/retry")
        self.assertEqual(st, 409, body); self.assertIn("output already exists", body["error"])

    def test_requeue_a_cancelled_job(self):
        self.h.call("POST", "/batch/pause", {})
        st, a, _ = self.submit()
        a = a["job"]["id"]
        st, body, _ = self.h.call("DELETE", f"/jobs/{a}")
        self.assertEqual(st, 200, body)
        self.assertEqual(body["job"]["state"], "cancelled")
        self.h.call("POST", f"/jobs/{a}/ack")
        st, body, _ = self.h.call("POST", f"/jobs/{a}/retry")
        self.assertEqual(st, 200, body)
        job = body["job"]
        self.assertEqual(job["state"], "queued"); self.assertFalse(job["ingested"])
        self.assertIsNone(job["finished"]); self.assertIn("re-queued after", job["notes"][-1])
        self.assertIn("retried", [t["args"].get("event") for t in self.tasks_seen() if "args" in t])
        self.h.call("POST", "/batch/resume")
        self.assertEqual(self.wait_state(a, {"done", "failed"}, timeout=20)["state"], "done")

    def test_queue_order_from_an_older_state_file(self):
        # Before ranks: a job put back by a pause (head) first, then by submission.
        self.h.jobs.shutdown()
        jobs = [{"id": f"{n:012x}", "scene_id": "9", "stash_source": self.src, "source": self.src,
                 "stash_output": self.out, "output": self.out, "preset": f"p{n}", "state": "queued",
                 "created": 1000.0 + n, "head": n == 3} for n in (1, 2, 3)]
        with open(self.h.jobs.state_file, "w") as fh:
            json.dump({"jobs": jobs}, fh)
        reloaded = JobQueue(self.h.cfg, self.h.sessions, None, lambda p: p)
        reloaded._load()
        self.assertEqual([j.id for j in reloaded.queued()], [f"{n:012x}" for n in (3, 1, 2)])
        self.h.jobs = None

    def test_failures_are_reported(self):
        st, body, _ = self.submit(flags=["--fake-fail", "3"])
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "failed"); self.assertIn("code 3", job["error"])
        self.assertEqual(job["exit_code"], 3)
        st, body, _ = self.submit(flags=["--fake-no-output"], preset="noout", output_path=self.out.replace("LTX", "noout"))
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "failed"); self.assertIn("no output", job["error"])
        # an output that appeared during the run is never overwritten
        st, body, _ = self.submit(preset="again", output_path=self.out, flags=["--fake-delay", "1"])
        self.wait_state(body["job"]["id"], {"running"})
        for _ in range(50):   # "running" comes before the checks; a pid after them
            if self.h.call("GET", f"/jobs/{body['job']['id']}")[1]["job"]["pid"]:
                break
            time.sleep(0.05)
        os.makedirs(os.path.dirname(self.out), exist_ok=True)
        with open(self.out, "wb") as fh:
            fh.write(b"someone else's")
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "failed"); self.assertIn("result left at", job["error"])
        with open(self.out, "rb") as fh:
            self.assertEqual(fh.read(), b"someone else's")
        # and a job whose output exists before it starts is not run at all
        st, body, _ = self.submit(preset="third", output_path=self.out)
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "failed"); self.assertIn("not run", job["error"])
        self.assertFalse(os.path.exists(job["log_file"]))   # Jasna never started
        events = [t["args"]["event"] for t in self.tasks_seen()]
        self.assertEqual(events.count("failed"), 4)

    def test_submit_validation(self):
        st, body, _ = self.submit(flags=["--output", "/x"])
        self.assertEqual(st, 400); self.assertIn("--output", body["error"])
        st, body, _ = self.submit(file_path="/nope.mkv")
        self.assertEqual(st, 404, body)
        st, body, _ = self.submit(output_path="/elsewhere/x.mp4")
        self.assertEqual(st, 403, body)
        st, body, _ = self.submit(output_path=self.out + ".mkv")
        self.assertEqual(st, 400, body)
        st, body, _ = self.submit(scene_id="404")
        self.assertEqual(st, 404, body)
        st, body, _ = self.submit(flags=[])
        self.assertEqual(st, 400, body)
        st, body, _ = self.h.call("GET", "/jobs?state=bogus")
        self.assertEqual(st, 400)
        st, body, _ = self.h.call("GET", "/jobs/0123456789ab")
        self.assertEqual(st, 404)

    def test_progress_is_parsed_from_the_log(self):
        from jasna_bridge.jobs import parse_progress
        self.assertIsNone(parse_progress("Jasna: checking the installation\n11:17:20 jasna.vr180 INFO: VR mode"))
        p = parse_progress("x\rProcessing Files: |###       |  30%  00:12<00:28, 2.5frames/s\rProcessing Files: |#####     |  50%  01:02:03<02:00:30, 8.3frames/s")
        self.assertEqual(p["percent"], 50)
        self.assertEqual(p["eta_s"], 2 * 3600 + 30)
        self.assertEqual(p["rate"], "8.3frames/s")
        self.assertEqual((p["label"], p["pass"], p["passes"], p["stage"], p["run_left_s"]),
                         ("Processing Files", None, None, None, None))
        # Jasna 0.11.3 LTX: one bar per pass, whole-run estimate in the postfix
        p = parse_progress("LTX 3/4 denoise: 100%|██████████| 3812/3812 [40:01<00:00,  1.59step/s, run 1:00:42 left]\r"
                           "LTX 4/4 compose:  33%|███▎      | 71448/213709 [19:52<1:05:17, 36.32frame/s, run 39:27 left]")
        self.assertEqual((p["percent"], p["eta_s"], p["rate"]), (33, 3600 + 5 * 60 + 17, "36.32frame/s"))
        self.assertEqual((p["label"], p["pass"], p["passes"], p["stage"]), ("LTX 4/4 compose", 4, 4, "compose"))
        self.assertEqual(p["run_left_s"], 39 * 60 + 27)
        self.assertEqual(parse_progress("LTX 3/4 denoise: 100%|█| 3812/3812 [40:01<00:00, 1.59step/s, run 1:00:42 left]")["run_left_s"], 3642)
        # a job run with the progress bar on reports percent while running
        st, body, _ = self.submit(flags=["--fake-delay", "3"])
        job_id = body["job"]["id"]
        seen = None
        deadline = time.time() + 15
        while time.time() < deadline:
            st, body, _ = self.h.call("GET", f"/jobs/{job_id}")
            if body["job"]["progress"] and body["job"]["progress"]["percent"] is not None:
                seen = body["job"]["progress"]
            if body["job"]["state"] != "running" and seen:
                break
            time.sleep(0.3)
        self.assertIsNotNone(seen, "no progress reported")
        self.assertIn("frame/s", seen["rate"])
        self.assertEqual(seen["passes"], 4)
        self.assertIn(seen["stage"], ("scan", "encode", "denoise", "compose"))
        job = self.wait_state(job_id, {"done"})
        self.assertEqual((job["progress"]["percent"], job["progress"]["pass"], job["progress"]["stage"]), (100, 4, "compose"))
        self.assertNotIn("--no-progress", job["command"])

    def test_running_job_survives_a_bridge_restart(self):
        st, body, _ = self.submit(flags=["--fake-delay", "4"])
        job_id = body["job"]["id"]
        pid = None
        deadline = time.time() + 15
        while time.time() < deadline and not pid:
            st, body, _ = self.h.call("GET", f"/jobs/{job_id}")
            pid = body["job"]["pid"]
            time.sleep(0.1)
        self.assertTrue(pid)
        self.h.jobs.shutdown()           # keep_running_on_restart (default): Jasna is left alone
        self.assertTrue(os.path.exists(f"/proc/{pid}"))
        self.h.sessions.batch_release()  # the old bridge is gone; its GPU claim with it
        reloaded = JobQueue(self.h.cfg, self.h.sessions, StashClient(self.h.cfg.stash_url),
                            lambda p: config.map_path(self.h.cfg, p))
        reloaded.POLL_S = 0.2
        reloaded.start()
        try:
            self.assertEqual(reloaded.jobs[job_id].state, "running")
            self.assertIn("adopted", reloaded.jobs[job_id].notes[0])
            st, busy, _ = self.h.call("POST", "/session", {"scene_id": "1"})
            self.assertEqual(st, 409); self.assertEqual(busy["reason"], "batch")  # still holds the GPU
            deadline = time.time() + 15
            while time.time() < deadline and reloaded.jobs[job_id].state == "running":
                time.sleep(0.2)
            job = reloaded.jobs[job_id]
            self.assertEqual(job.state, "done", job.error)
            self.assertTrue(os.path.exists(self.out))
            self.assertTrue(any("exit code unknown" in n for n in job.notes), job.notes)
            self.assertEqual(job.progress["percent"], 100)
            self.assertIsNone(self.h.sessions.batch_job)
        finally:
            reloaded.shutdown()
            self.h.jobs = None

    def test_queue_page(self):
        st, body, hdr = self.h.call("GET", "/queue")
        self.assertEqual(st, 200)
        self.assertIn("text/html", hdr["Content-Type"])
        self.assertIn(b"Jasna queue", body)
        self.assertIn(b'fetch("/graphql"', body)       # scene titles from Stash on the same origin
        self.assertIn(b'findScene(id:', body)           # one alias per scene: a deleted scene must not blank the rest
        self.assertIn(b'"Pass"} ${cur} of ${total}', body)  # the running job says which pass it is in
        self.assertIn(b'Upscale before Jasna', body)     # and that an upscale runs first, reading the source
        self.assertIn(b'"reading the source file"', body)
        self.assertIn(b'j.result_scene_id', body)        # a done job links to the scene made from its output
        self.assertIn(b'api(node, "jobs")', body)       # relative, so the path prefix does not matter
        self.assertIn(b'`jobs/${id}/move`', body)       # queued jobs are dragged into a new order
        self.assertIn(b'__toTop(', body)                 # or sent to the top with one button
        self.assertIn(b'`jobs/${id}/retry`', body)      # a failed job is queued again with one button
        plain = BridgeHarness()
        try:
            st, body, _ = plain.call("GET", "/queue")
            self.assertEqual(st, 404)
        finally:
            plain.close()

    def test_health_reports_gpu_load_from_nvidia_smi(self):
        fake = os.path.join(self.tmp, "nvidia-smi")
        with open(fake, "w") as fh:
            fh.write("#!/bin/sh\necho '87, 11009, 24564, NVIDIA Fake RTX'\n")
        os.chmod(fake, 0o755)
        h = BridgeHarness(overrides={"gpu": {"nvidia_smi_bin": fake, "sample_seconds": 0.05, "history": 3}})
        try:
            deadline = time.time() + 5
            while time.time() < deadline:
                st, body, _ = h.call("GET", "/health")
                self.assertEqual(st, 200)
                if body.get("gpu") and len(body["gpu"]["history"]) >= 3:
                    break
                time.sleep(0.05)
            g = body["gpu"]
            self.assertEqual((g["util"], g["mem_used"], g["mem_total"], g["name"]), (87, 11009, 24564, "NVIDIA Fake RTX"))
            self.assertEqual(g["history"], [87, 87, 87])      # capped at gpu.history samples
            self.assertLess(g["sampled_ago"], 2)
        finally:
            h.close()
        off = BridgeHarness(overrides={"gpu": {"sample": False}})
        try:
            st, body, _ = off.call("GET", "/health")
            self.assertIsNone(body["gpu"])                    # no graphic rather than a dead gauge
        finally:
            off.close()

    def test_non_aac_audio_is_converted_after_jasna(self):
        from jasna_bridge import audio
        ffmpeg, ffprobe = audio.find_tools()
        if not (ffmpeg and ffprobe):
            self.skipTest("ffmpeg not installed")
        # a one-second MP4 with AC3 audio stands in for a Jasna output made from an AC3 source
        made = subprocess.run([ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=10",
                               "-f", "lavfi", "-i", "sine=frequency=440", "-t", "1", "-c:v", "mpeg4", "-c:a", "ac3",
                               "-shortest", self.src], capture_output=True, text=True)
        self.assertEqual(made.returncode, 0, made.stderr)
        self.assertEqual([a["codec"] for a in audio.probe_audio(self.src, ffprobe)], ["ac3"])
        st, body, _ = self.submit(flags=["--fake-delay", "0.2", "--fake-passthrough"], audio="aac")
        self.assertEqual(st, 201, body)
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "done", job["error"])
        self.assertEqual([a["codec"] for a in audio.probe_audio(self.out, ffprobe)], ["aac"])
        self.assertEqual((job["audio_result"]["from"], job["audio_result"]["to"]), ("ac3", "aac"))
        self.assertTrue(any(n.startswith("audio ac3 -> aac") for n in job["notes"]), job["notes"])
        self.assertEqual(job["output_bytes"], os.path.getsize(self.out))
        st, text, _ = self.h.call("GET", f"/jobs/{job['id']}/log")
        self.assertIn(b"===== audio -> aac", text)
        # already AAC with a clean edit list: nothing to do, file untouched
        before = open(self.out, "rb").read()
        self.assertIsNone(audio.fix_output(self.out, "aac", ffmpeg, ffprobe))
        self.assertEqual(open(self.out, "rb").read(), before)
        # an unsupported codec is refused at submit
        st, body, _ = self.submit(preset="other", output_path=self.out.replace("LTX", "other"), audio="opus")
        self.assertEqual(st, 400, body)

    def test_untagged_sd_output_is_retagged_bt601(self):
        from jasna_bridge import audio
        ffmpeg, ffprobe = audio.find_tools()
        if not (ffmpeg and ffprobe):
            self.skipTest("ffmpeg not installed")
        lavfi = [ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=10", "-t", "1"]
        # the source: SD with no colour tags; the output: what Jasna 0.12.3 writes for it, tagged BT.709
        made = subprocess.run([*lavfi, "-c:v", "mpeg4", self.src], capture_output=True, text=True)
        self.assertEqual(made.returncode, 0, made.stderr)
        out = os.path.join(self.tmp, "jasna-out.mp4")
        made = subprocess.run([*lavfi, "-c:v", "libx264", "-colorspace", "bt709", "-color_primaries", "bt709",
                               "-color_trc", "bt709", out], capture_output=True, text=True)
        if made.returncode != 0:
            self.skipTest(f"ffmpeg cannot make the fixture: {made.stderr.strip()[-200:]}")
        self.assertTrue(audio.untagged_sd(self.src, ffprobe))
        self.assertIsNone(audio.fix_output(out, "", ffmpeg, ffprobe))               # not asked: left alone
        result = audio.fix_output(out, "", ffmpeg, ffprobe, "", source_sd_untagged=True)
        self.assertTrue(result and result["colour"], result)
        self.assertEqual(audio.probe_video(out, ffprobe)["color_space"], "smpte170m")
        self.assertIsNone(audio.fix_output(out, "", ffmpeg, ffprobe, "", source_sd_untagged=True))   # done once
        # a tagged source is taken at its word: BT.709 is left alone, BT.601 (any size) is re-tagged (0.8.2)
        made = subprocess.run([*lavfi, "-c:v", "libx264", "-colorspace", "bt709", "-f", "matroska", self.src],
                              capture_output=True, text=True)
        self.assertEqual(made.returncode, 0, made.stderr)
        self.assertFalse(audio.bt601_source(self.src, ffprobe))
        big = [ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=1280x720:rate=10", "-t", "1"]
        for tag in ("smpte170m", "bt470bg"):
            made = subprocess.run([*big, "-c:v", "libx264", "-colorspace", tag, "-f", "matroska", self.src],
                                  capture_output=True, text=True)
            self.assertEqual(made.returncode, 0, made.stderr)
            self.assertTrue(audio.bt601_source(self.src, ffprobe), tag)
        made = subprocess.run([*big, "-c:v", "libx264", "-f", "matroska", self.src], capture_output=True, text=True)
        self.assertEqual(made.returncode, 0, made.stderr)
        self.assertFalse(audio.bt601_source(self.src, ffprobe))      # untagged HD: BT.709
        for size, sd in (("720x576", True), ("704x600", False)):     # the 576-line rule (0.8.3)
            made = subprocess.run([ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i",
                                   f"testsrc=size={size}:rate=10", "-t", "1", "-c:v", "libx264", "-f", "matroska",
                                   self.src], capture_output=True, text=True)
            self.assertEqual(made.returncode, 0, made.stderr)
            self.assertEqual(audio.bt601_source(self.src, ffprobe), sd, size)

    def test_av1_output_is_retagged_bt601(self):
        from jasna_bridge import audio
        ffmpeg, ffprobe = audio.find_tools()
        if not (ffmpeg and ffprobe):
            self.skipTest("ffmpeg not installed")
        out = os.path.join(self.tmp, "jasna-out-av1.mp4")
        made = subprocess.run([ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=10",
                               "-t", "1", "-c:v", "libsvtav1", "-colorspace", "bt709", "-color_primaries", "bt709",
                               "-color_trc", "bt709", out], capture_output=True, text=True)
        if made.returncode != 0:
            self.skipTest(f"ffmpeg cannot make an AV1 fixture: {made.stderr.strip()[-200:]}")
        result = audio.fix_output(out, "", ffmpeg, ffprobe, "", source_sd_untagged=True)
        self.assertTrue(result and result["colour"], result)
        self.assertEqual(audio.probe_video(out, ffprobe)["color_space"], "smpte170m")

    def test_retarget_is_left_out_for_a_source_mislabelled_high_rate(self):
        from jasna_bridge import audio
        ffmpeg, ffprobe = audio.find_tools()
        if not (ffmpeg and ffprobe):
            self.skipTest("ffmpeg not installed")
        # MPEG-4 at a 60 fps time base carrying every other frame: says 60 fps, frames come at 30
        # (the shape of a WMV with 1 ms timestamps that ffprobe and Jasna read as 59.94)
        made = subprocess.run([ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=60",
                               "-t", "4", "-vf", "select=not(mod(n\\,2))", "-fps_mode", "passthrough", "-c:v", "mpeg4",
                               self.src], capture_output=True, text=True)
        if made.returncode != 0:
            self.skipTest(f"ffmpeg cannot make the fixture: {made.stderr.strip()[-200:]}")
        label, measured = audio.mislabelled_high_rate(self.src, ffprobe)
        self.assertEqual(round(label), 60)
        self.assertAlmostEqual(measured, 30, delta=0.5)
        st, body, _ = self.submit(flags=["--fake-delay", "0.2", "--fake-passthrough", "--retarget-high-fps"])
        self.assertEqual(st, 201, body)
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertNotIn("--retarget-high-fps", job["command"])
        self.assertTrue(any(n.startswith("--retarget-high-fps left out") for n in job["notes"]), job["notes"])
        # a real 60 fps source keeps the flag
        made = subprocess.run([ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=60",
                               "-t", "4", "-c:v", "mpeg4", self.src], capture_output=True, text=True)
        self.assertEqual(made.returncode, 0, made.stderr)
        self.assertIsNone(audio.mislabelled_high_rate(self.src, ffprobe))
        st, body, _ = self.submit(flags=["--fake-delay", "0.2", "--fake-passthrough", "--retarget-high-fps"],
                                  preset="other", output_path=self.out.replace("LTX", "other"))
        self.assertEqual(st, 201, body)
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertIn("--retarget-high-fps", job["command"])

    def test_broken_edit_list_is_rewritten(self):
        from jasna_bridge import audio
        ffmpeg, ffprobe = audio.find_tools()
        if not (ffmpeg and ffprobe):
            self.skipTest("ffmpeg not installed")
        # libx264 with B-frames: the first frame's PTS is the decode delay and ffmpeg
        # writes a video edit list whose media_time points at it
        made = subprocess.run([ffmpeg, "-y", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=10",
                               "-f", "lavfi", "-i", "sine=frequency=440", "-t", "1", "-c:v", "libx264", "-preset", "veryfast",
                               "-bf", "2", "-c:a", "aac", "-shortest", "-f", "mp4", self.src], capture_output=True, text=True)
        # (-f mp4: the fixture path ends in .mkv, and only an MP4 has an elst box)
        if made.returncode != 0:
            self.skipTest(f"ffmpeg cannot make the fixture: {made.stderr.strip()[-200:]}")
        self.assertFalse(audio.broken_edit_list(self.src, ffprobe))           # a normal file is clean
        frames = video_packets(self.src, ffprobe)
        self.assertGreaterEqual(frames, 10)
        if not patch_video_elst(self.src, offset_fraction=0.1):
            self.skipTest("fixture has no video edit list to patch")
        self.assertTrue(audio.broken_edit_list(self.src, ffprobe))            # media_time now points off the keyframe
        # the job asks for AAC (already AAC): only the edit list is rewritten, audio untouched
        st, body, _ = self.submit(flags=["--fake-delay", "0.2", "--fake-passthrough"], audio="aac")
        self.assertEqual(st, 201, body)
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "done", job["error"])
        self.assertFalse(audio.broken_edit_list(self.out, ffprobe))
        self.assertEqual(video_packets(self.out, ffprobe), frames)
        self.assertEqual([a["codec"] for a in audio.probe_audio(self.out, ffprobe)], ["aac"])
        self.assertEqual(job["audio_result"]["edit_list"], True)
        self.assertNotIn("from", job["audio_result"])
        self.assertTrue(any(n.startswith("edit list rewritten") for n in job["notes"]), job["notes"])
        self.assertFalse(any(n.startswith("audio ") for n in job["notes"]), job["notes"])
        st, text, _ = self.h.call("GET", f"/jobs/{job['id']}/log")
        self.assertIn(b"===== edit list:", text)
        # a job that asked for no audio codec still gets the edit list fixed
        shutil.copyfile(self.out, self.src); patch_video_elst(self.src, offset_fraction=0.1)
        self.assertTrue(audio.broken_edit_list(self.src, ffprobe))
        out2 = self.out.replace("LTX", "other")
        st, body, _ = self.submit(flags=["--fake-delay", "0.2", "--fake-passthrough"], preset="other", output_path=out2, audio="")
        self.assertEqual(st, 201, body)
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "done", job["error"])
        self.assertFalse(audio.broken_edit_list(out2, ffprobe))
        self.assertEqual(job["audio_result"], {"edit_list": True, "colour": False, "seconds": job["audio_result"]["seconds"]})

    def test_disabled_bridge_answers_404(self):
        plain = BridgeHarness()
        try:
            st, body, _ = plain.call("GET", "/jobs")
            self.assertEqual(st, 404); self.assertIn("batch.enabled", body["error"])
            st, body, _ = plain.call("GET", "/health")
            self.assertEqual(body["batch"], {"enabled": False})
        finally:
            plain.close()

    def test_check_reports_environment(self):
        st, body, _ = self.h.call("GET", "/batch/check")
        self.assertEqual(st, 200, body)
        labels = {c["label"]: c for c in body["checks"]}
        self.assertTrue(labels["Jasna binary"]["ok"])
        self.assertEqual(body["jasna_version"], "0.10.0")
        self.assertTrue(labels["scratch dir writable"]["ok"])
        self.assertTrue(labels[f"output root {self.out_root}"]["ok"])
        self.assertTrue(labels["Stash reachable from the bridge"]["ok"])
        self.assertIn("model_weights", labels)  # the fake has none; reported, not fatal to the call

    def wrapper_script(self, check_exit=0):
        path = os.path.join(self.tmp, "wrap.sh")
        with open(path, "w") as fh:
            fh.write(f'#!/bin/sh\nif [ "$1" = --check ]; then echo wrap ready; exit {check_exit}; fi\n'
                     f'echo "wrapped $1" > "{self.tmp}/wrapped"\nexec "$@"\n')
        os.chmod(path, 0o755)
        return path

    def test_wrapper_runs_in_front_of_jasna(self):
        self.h.cfg.batch_wrapper = shlex.quote(self.wrapper_script())
        st, body, _ = self.submit()
        self.assertEqual(st, 201, body)
        job = self.wait_state(body["job"]["id"], {"done", "failed"})
        self.assertEqual(job["state"], "done", job["error"])
        self.assertEqual(job["command"][0], os.path.join(self.tmp, "wrap.sh"))
        with open(os.path.join(self.tmp, "wrapped")) as fh:
            self.assertEqual(fh.read().strip(), f"wrapped {self.h.cfg.jasna_binary}")

    def test_wrapper_is_reported(self):
        st, body, _ = self.h.call("GET", "/batch")
        self.assertFalse(body["wrapper"])
        st, body, _ = self.h.call("GET", "/batch/check")
        self.assertNotIn("batch wrapper", {c["label"] for c in body["checks"]})
        self.h.cfg.batch_wrapper = shlex.quote(self.wrapper_script())
        st, body, _ = self.h.call("GET", "/batch")
        self.assertTrue(body["wrapper"])
        st, body, _ = self.h.call("GET", "/batch/check")
        labels = {c["label"]: c for c in body["checks"]}
        self.assertTrue(labels["batch wrapper"]["ok"]); self.assertEqual(labels["batch wrapper"]["detail"], "wrap ready")
        self.h.cfg.batch_wrapper = shlex.quote(self.wrapper_script(check_exit=1))
        st, body, _ = self.h.call("GET", "/batch/check")
        self.assertFalse({c["label"]: c for c in body["checks"]}["batch wrapper"]["ok"])

    def test_interrupted_job_is_requeued_on_restart(self):
        st, body, _ = self.submit(flags=["--fake-delay", "5"])
        job_id = body["job"]["id"]
        pid = None
        deadline = time.time() + 15
        while time.time() < deadline and not pid:
            st, body, _ = self.h.call("GET", f"/jobs/{job_id}")
            pid = body["job"]["pid"]
            time.sleep(0.1)
        self.h.jobs.shutdown()   # a bridge restart leaves Jasna running...
        os.kill(pid, 9)          # ...but here the machine rebooted: the process is gone
        time.sleep(0.5)
        with open(self.h.jobs.state_file) as fh:
            self.assertEqual(json.load(fh)["jobs"][0]["state"], "running")
        reloaded = JobQueue(self.h.cfg, self.h.sessions, None, lambda p: p)
        reloaded._load()
        job = reloaded.jobs[job_id]
        self.assertEqual(job.state, "queued"); self.assertEqual(job.attempts, 1)
        self.assertIn("re-queued", job.notes[0])
        # a second interruption exhausts batch.max_attempts (2)
        job.state, job.attempts = "running", 2
        reloaded._save()
        again = JobQueue(self.h.cfg, self.h.sessions, None, lambda p: p)
        again._load()
        self.assertEqual(again.jobs[job_id].state, "failed")
        self.assertIn("giving up", again.jobs[job_id].error)
        self.h.jobs = None  # already shut down


class FakeCopier:
    """Stands in for the rclone RC copy (staging.RcCopier): copies from a
    local folder after a short delay; `fail` copies fail first."""

    def __init__(self, root, delay=0.3, fail=0):
        self.root, self.delay, self.fail = root, delay, fail
        self.jobs, self.started, self.stopped = {}, [], []
        self.n = 0

    def start(self, remote_path, dst_dir, dst_name):
        self.n += 1
        h = self.n
        self.started.append(remote_path)
        self.jobs[h] = {"finished": False, "success": False, "error": "", "bytes": 0}

        def run():
            time.sleep(self.delay)
            if self.fail:
                self.fail -= 1
                self.jobs[h] = {"finished": True, "success": False, "error": "boom", "bytes": 0}
                return
            dst = os.path.join(dst_dir, dst_name)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copyfile(os.path.join(self.root, remote_path), dst)
            self.jobs[h] = {"finished": True, "success": True, "error": "", "bytes": os.path.getsize(dst)}
        threading.Thread(target=run, daemon=True).start()
        return h

    def poll(self, h):
        return dict(self.jobs[h])

    def stop(self, h):
        self.stopped.append(h)


class FakeBudget:
    def __init__(self):
        self.value = {"known": True, "pace_held": False, "left": 10**13}
        self.error = None

    def state(self):
        return self.value

    def cached(self):
        return self.value


class Staging(unittest.TestCase):
    """0.7.0: a cloud source is copied to the NAS first, and Jasna reads the copy."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="bridge-stage-")
        self.cloud = os.path.join(self.tmp, "cloud")
        self.src_dir = os.path.join(self.cloud, "Scraped", "CODE-1 Name - Title (2020)")
        os.makedirs(self.src_dir)
        self.src = os.path.join(self.src_dir, "CODE-1.mp4")
        with open(self.src, "wb") as fh:
            fh.write(b"mosaic")
        with open(os.path.join(self.src_dir, "CODE-1.lut.json"), "w") as fh:
            fh.write('{"blend": 0.5, "manual": true}')
        self.local = os.path.join(self.tmp, "pool", "CODE-2.mp4")
        os.makedirs(os.path.dirname(self.local))
        with open(self.local, "wb") as fh:
            fh.write(b"local")
        self.out_root = os.path.join(self.tmp, "out")
        os.makedirs(self.out_root)
        self.stage_dir = os.path.join(self.tmp, "staging")
        fake_stash.SCENES["9"] = [self.src]
        fake_stash.SCENES["10"] = [self.local]
        self.h = BridgeHarness(managed=True, overrides={
            "batch": {"enabled": True, "scratch_dir": os.path.join(self.tmp, "scratch"), "grace_s": 0,
                      "min_free_gb": 0, "output_roots": [self.out_root], "stage_dir": self.stage_dir,
                      "stage_mount": f"{self.cloud} = fake:", "stage_rc_url": "http://127.0.0.1:9"},
            "session": {"heartbeat_idle_s": 5, "stream_linger_s": 0.3, "reaper_interval_s": 0.1},
        })
        st = self.h.jobs.stager
        self.copier, self.budget = FakeCopier(self.cloud), FakeBudget()
        st.copier, st.budget, st.POLL_S = self.copier, self.budget, 0.1

    def tearDown(self):
        self.h.close()
        fake_stash.SCENES.pop("9", None); fake_stash.SCENES.pop("10", None)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def submit(self, scene="9", flags=("--fake-delay", "0.2")):
        src, name = (self.src, "CODE-1") if scene == "9" else (self.local, "CODE-2")
        body = {"scene_id": scene, "file_path": src, "preset": "LTX", "flags": list(flags),
                "output_path": os.path.join(self.out_root, f"{name} [LTX]", f"{name}_LTX_jasna.mp4")}
        st, body, _ = self.h.call("POST", "/jobs", body)
        self.assertEqual(st, 201, body)
        return body["job"]["id"]

    def job(self, job_id):
        return self.h.call("GET", f"/jobs/{job_id}")[1]["job"]

    def wait(self, job_id, states, timeout=15):
        deadline = time.time() + timeout
        while time.time() < deadline:
            j = self.job(job_id)
            if j["state"] in states:
                return j
            time.sleep(0.1)
        self.fail(f"job {job_id} did not reach {states}: {j['state']} {j.get('stage')} {j['error']}")

    def test_cloud_source_is_copied_and_jasna_reads_the_copy(self):
        jid = self.submit()
        j = self.wait(jid, {"done", "failed"})
        self.assertEqual(j["state"], "done", j["error"])
        staged = j["command"][j["command"].index("--input") + 1]
        self.assertEqual(staged, os.path.join(self.stage_dir, jid, "CODE-1.mp4"))
        self.assertEqual(self.copier.started, ["Scraped/CODE-1 Name - Title (2020)/CODE-1.mp4"])
        self.assertTrue(any(n.startswith("read from a copy staged on the NAS") for n in j["notes"]), j["notes"])
        self.assertEqual(j["stash_source"], self.src)   # the plugin still sees the cloud path
        self.assertFalse(os.path.exists(os.path.join(self.stage_dir, jid)))   # deleted once done
        self.assertEqual(j["staged"], "")

    def test_lut_sidecar_travels_with_the_copy(self):
        self.copier.delay = 0.1
        self.h.jobs.pause()
        jid = self.submit()
        deadline = time.time() + 10
        while time.time() < deadline and (self.job(jid).get("stage") or {}).get("state") != "ready":
            time.sleep(0.1)
        self.assertTrue(os.path.isfile(os.path.join(self.stage_dir, jid, "CODE-1.lut.json")))
        self.h.jobs.resume()
        self.assertEqual(self.wait(jid, {"done", "failed"})["state"], "done")

    def test_budget_holds_cloud_copies_and_local_jobs_run_meanwhile(self):
        self.budget.value = {"known": True, "pace_held": True, "pace_why": "ahead of the month's pace", "left": 10**13}
        cloud = self.submit()
        local = self.submit(scene="10")
        self.assertEqual(self.wait(local, {"done", "failed"})["state"], "done")
        j = self.job(cloud)
        self.assertEqual(j["state"], "queued")
        self.assertEqual(j["stage"]["state"], "held")
        self.assertIn("pace", j["stage"]["why"])
        self.assertEqual(self.copier.started, [])
        self.budget.value = {"known": True, "pace_held": False, "left": 10**13}
        self.assertEqual(self.wait(cloud, {"done", "failed"})["state"], "done")
        self.assertEqual(len(self.copier.started), 1)

    def test_too_little_quota_left_holds_the_copy(self):
        self.budget.value = {"known": True, "pace_held": False, "left": 3}
        jid = self.submit()
        deadline = time.time() + 5
        while time.time() < deadline and not (self.job(jid).get("stage") or {}).get("state"):
            time.sleep(0.1)
        self.assertEqual(self.job(jid)["stage"]["state"], "held")
        self.assertIn("left this month", self.job(jid)["stage"]["why"])

    def test_unreadable_budget_holds_nothing(self):
        self.assertIsNone(staging.held_for(None, 10**10))
        self.assertIsNone(staging.held_for({"known": False}, 10**10))

    def test_failed_copies_are_retried_then_fail_the_job(self):
        self.copier.fail, self.copier.delay = 5, 0.05
        with unittest.mock.patch.object(staging, "RETRY_S", 0):
            jid = self.submit()
            j = self.wait(jid, {"failed", "done"})
        self.assertEqual(j["state"], "failed")
        self.assertIn("could not copy the source", j["error"])
        self.assertEqual(len(self.copier.started), staging.MAX_TRIES)

    def test_a_failed_copy_is_retried_and_the_job_runs(self):
        self.copier.fail, self.copier.delay = 1, 0.05
        with unittest.mock.patch.object(staging, "RETRY_S", 0):
            jid = self.submit()
            self.assertEqual(self.wait(jid, {"failed", "done"})["state"], "done")
        self.assertEqual(len(self.copier.started), 2)

    def test_failed_job_keeps_its_copy_for_a_retry(self):
        jid = self.submit(flags=("--fake-delay", "0.1", "--fake-fail", "3"))
        self.assertEqual(self.wait(jid, {"failed", "done"})["state"], "failed")
        self.assertTrue(os.path.isfile(os.path.join(self.stage_dir, jid, "CODE-1.mp4")))
        # the retry runs from the same copy, with the failing flag gone
        with self.h.jobs.lock:
            self.h.jobs.jobs[jid].flags = ["--fake-delay", "0.1"]
        st, body, _ = self.h.call("POST", f"/jobs/{jid}/retry")
        self.assertEqual(st, 200, body)
        self.assertEqual(self.wait(jid, {"failed", "done"})["state"], "done")
        self.assertEqual(len(self.copier.started), 1)

    def test_cancel_while_queued_deletes_the_copy(self):
        self.h.jobs.pause()
        self.copier.delay = 0.05
        jid = self.submit()
        path = os.path.join(self.stage_dir, jid, "CODE-1.mp4")
        deadline = time.time() + 10
        while time.time() < deadline and not os.path.isfile(path):
            time.sleep(0.05)
        while time.time() < deadline and (self.job(jid).get("stage") or {}).get("state") != "ready":
            time.sleep(0.05)
        st, body, _ = self.h.call("DELETE", f"/jobs/{jid}")
        self.assertEqual(st, 200, body)
        self.assertFalse(os.path.exists(os.path.join(self.stage_dir, jid)))

    def test_sweep_removes_orphans_only(self):
        orphan = os.path.join(self.stage_dir, "0123456789ab")
        other = os.path.join(self.stage_dir, "keep-me")
        os.makedirs(orphan); os.makedirs(other)
        self.h.jobs.stager.sweep()
        self.assertFalse(os.path.exists(orphan))
        self.assertTrue(os.path.exists(other))

    def test_status_file_names_the_copy_in_progress(self):
        self.h.jobs.pause()
        self.copier.delay = 1.5
        jid = self.submit()
        status = os.path.join(self.h.jobs.scratch_dir, "staging.json")
        deadline = time.time() + 5
        seen = None
        while time.time() < deadline:
            try:
                with open(status) as fh:
                    seen = json.load(fh)
            except (OSError, ValueError):
                seen = None
            if seen and seen["copying"]:
                break
            time.sleep(0.05)
        self.assertEqual(seen["copying"][0]["path"], "Scraped/CODE-1 Name - Title (2020)/CODE-1.mp4")
        self.assertEqual(seen["copying"][0]["job"], jid)

    # ----- fetches (0.9.0) -----
    def fetch(self, scene="9", status=(200, 202)):
        src = self.src if scene == "9" else self.local
        st, body, _ = self.h.call("POST", "/fetches", {"scene_id": scene, "file_path": src})
        self.assertIn(st, status, body)
        return body

    def fetched(self, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            fs = self.h.call("GET", "/fetches")[1]["fetches"]
            if fs and fs[0]["state"] == "ready":
                return fs[0]
            time.sleep(0.05)
        self.fail(f"no fetch became ready: {fs}")

    def test_fetch_copies_ahead_and_the_job_reads_that_copy(self):
        self.copier.delay = 0.05
        self.assertEqual(self.fetch()["fetch"]["state"], "queued")
        f = self.fetched()
        key = staging.fetch_key(self.src)
        self.assertEqual(f["path"], os.path.join(self.stage_dir, key, "CODE-1.mp4"))
        self.assertEqual(f["stash_source"], self.src)
        self.assertEqual(f["scene_id"], "9")
        # a LUT saved beside the copy (the Jasna tab) travels with it to the job
        with open(os.path.join(self.stage_dir, key, "CODE-1.lut.json"), "w") as fh:
            fh.write('{"blend": 0.3, "manual": true, "skin_hue": 4}')
        self.assertEqual(self.fetch()["fetch"]["state"], "ready")   # asking again copies nothing
        jid = self.submit()
        j = self.wait(jid, {"done", "failed"})
        self.assertEqual(j["state"], "done", j["error"])
        self.assertEqual(j["command"][j["command"].index("--input") + 1], f["path"])
        self.assertEqual(len(self.copier.started), 1)
        self.assertTrue(any("fetched to the NAS beforehand" in n for n in j["notes"]), j["notes"])
        # done: the copy goes, and so does the fetch
        self.assertFalse(os.path.exists(os.path.join(self.stage_dir, key)))
        self.assertEqual(self.h.call("GET", "/fetches")[1]["fetches"], [])

    def test_fetch_ignores_the_pace_but_not_the_quota(self):
        self.copier.delay = 0.05
        self.budget.value = {"known": True, "pace_held": True, "pace_why": "ahead", "left": 10**13}
        self.fetch()
        self.fetched()
        self.budget.value = {"known": True, "pace_held": False, "left": 3}
        self.fetch(scene="9")   # ready already: nothing to hold
        st = staging.held_for(self.budget.value, 10, pace=False)
        self.assertIn("left this month", st)
        self.assertIsNone(staging.held_for({"known": True, "pace_held": True, "left": 10**13}, 10, pace=False))

    def test_job_waits_for_a_fetch_under_way(self):
        self.copier.delay = 1.0
        self.fetch()
        jid = self.submit()
        deadline = time.time() + 5
        while time.time() < deadline and (self.job(jid).get("stage") or {}).get("state") != "waiting":
            time.sleep(0.05)
        self.assertEqual(self.job(jid)["stage"]["why"], "being fetched to the NAS")
        j = self.wait(jid, {"done", "failed"})
        self.assertEqual(j["state"], "done", j["error"])
        self.assertEqual(len(self.copier.started), 1)
        self.assertIn(staging.fetch_key(self.src), j["command"][j["command"].index("--input") + 1])

    def test_a_queued_jobs_own_copy_answers_a_fetch(self):
        self.h.jobs.pause()
        self.copier.delay = 0.05
        jid = self.submit()
        deadline = time.time() + 10
        while time.time() < deadline and (self.job(jid).get("stage") or {}).get("state") != "ready":
            time.sleep(0.05)
        f = self.fetch()["fetch"]
        self.assertEqual((f["by"], f["state"], f["jobs"]), ("job", "ready", [jid]))
        self.assertEqual(f["path"], os.path.join(self.stage_dir, jid, "CODE-1.mp4"))
        self.assertEqual(len(self.copier.started), 1)

    def test_cancelled_job_gives_the_fetched_copy_back(self):
        self.copier.delay = 0.05
        self.fetch()
        f = self.fetched()
        self.h.jobs.pause()
        jid = self.submit()
        deadline = time.time() + 5
        while time.time() < deadline and self.job(jid)["staged"] != f["path"]:
            time.sleep(0.05)
        self.assertEqual(self.h.call("GET", "/fetches")[1]["fetches"][0]["jobs"], [jid])
        self.assertEqual(self.h.call("DELETE", f"/jobs/{jid}")[0], 200)
        self.assertTrue(os.path.isfile(f["path"]))
        self.assertEqual(self.h.call("GET", "/fetches")[1]["fetches"][0]["jobs"], [])

    def test_fetch_of_a_local_source_is_refused(self):
        body = self.fetch(scene="10", status=(409,))
        self.assertIn("needs no fetch", body["error"])

    def test_unused_fetches_expire(self):
        self.copier.delay = 0.05
        self.fetch()
        f = self.fetched()
        st = self.h.jobs.stager
        stray = os.path.join(self.stage_dir, "f-0123456789abcdef")
        os.makedirs(stray)
        with self.h.jobs.lock:
            st.fetches[staging.fetch_key(self.src)]["used"] = time.time() - st.cfg.batch_fetch_keep_h * 3600 - 1
        st.sweep()
        self.assertFalse(os.path.exists(os.path.dirname(f["path"])))
        self.assertFalse(os.path.exists(stray))
        self.assertEqual(st.fetches, {})

    def test_fetches_survive_a_restart(self):
        self.copier.delay = 0.05
        self.fetch()
        self.fetched()
        st = self.h.jobs.stager
        again = staging.Stager(st.cfg, self.h.jobs, copier=self.copier, budget=self.budget)
        again._load_fetches()
        self.assertEqual(again.fetches[staging.fetch_key(self.src)]["state"], "ready")

    def test_parse_mount(self):
        self.assertEqual(staging.parse_mount("/mnt/pikpak = pikpak:"), ("/mnt/pikpak/", "pikpak:"))
        self.assertIsNone(staging.parse_mount("pikpak:"))


class GpuProbe(unittest.TestCase):
    def test_a_probe_that_never_answers_times_out_without_blocking(self):
        from jasna_bridge import gpucheck
        with unittest.mock.patch.object(gpucheck, "PROBE", "import time; time.sleep(30)"):
            started = time.time()
            ok, detail = gpucheck.probe(0.5)
        self.assertFalse(ok); self.assertIn("within 0.5s", detail)
        self.assertLess(time.time() - started, 5)

    def test_a_failing_probe_names_the_cuda_error(self):
        from jasna_bridge import gpucheck
        with unittest.mock.patch.object(gpucheck, "PROBE", "print('cuInit failed: CUDA_ERROR_NO_DEVICE'); raise SystemExit(2)"):
            ok, detail = gpucheck.probe(10)
        self.assertFalse(ok); self.assertIn("CUDA_ERROR_NO_DEVICE", detail)


class RetargetFlag(unittest.TestCase):
    """--retarget-high-fps is a bare switch up to Jasna 0.12, a choice
    (auto|on|off) from 0.13, which rejects the bare form."""

    def flags(self, version: str, flags: list[str], mislabelled=None) -> list[str]:
        import threading
        from types import SimpleNamespace
        from jasna_bridge import audio
        q = object.__new__(JobQueue)
        q.cfg = SimpleNamespace(jasna_binary=f"/opt/jasna-linux-nvidia-{version}/jasna", batch_ffmpeg="")
        q.lock = threading.Lock()
        job = SimpleNamespace(id="j", source=__file__, notes=[])
        with unittest.mock.patch.object(audio, "find_tools", return_value=("ffmpeg", "ffprobe")), \
             unittest.mock.patch.object(audio, "mislabelled_high_rate", return_value=mislabelled):
            return q._jasna_flags(job, flags)

    def test_old_jasna_keeps_the_bare_switch(self):
        self.assertEqual(self.flags("0.12.4", ["--cq", "25", "--retarget-high-fps", "--ltx-overlap", "17"]),
                         ["--cq", "25", "--ltx-overlap", "17", "--retarget-high-fps"])
        self.assertEqual(self.flags("0.12.4", ["--retarget-high-fps"], mislabelled=(59.94, 29.97)), [])
        self.assertEqual(self.flags("0.12.4", ["--cq", "25"], mislabelled=(59.94, 29.97)), ["--cq", "25"])

    def test_new_jasna_gets_a_value(self):
        self.assertEqual(self.flags("0.13.0", ["--retarget-high-fps", "--ltx-overlap", "17"]),
                         ["--ltx-overlap", "17", "--retarget-high-fps", "on"])
        self.assertEqual(self.flags("0.13.0", ["--retarget-high-fps", "auto"]), ["--retarget-high-fps", "auto"])
        self.assertEqual(self.flags("0.13.0", ["--cq", "25"]), ["--cq", "25"])

    def test_new_jasna_turns_halving_off_for_a_mislabelled_source(self):
        self.assertEqual(self.flags("0.13.0", ["--retarget-high-fps"], mislabelled=(59.94, 29.97)),
                         ["--retarget-high-fps", "off"])
        # 0.13 halves LTX jobs by default, so no flag at all still needs "off"
        self.assertEqual(self.flags("0.13.0", ["--cq", "25"], mislabelled=(59.94, 29.97)),
                         ["--cq", "25", "--retarget-high-fps", "off"])
        self.assertEqual(self.flags("0.13.0", ["--retarget-high-fps", "off"], mislabelled=(59.94, 29.97)),
                         ["--retarget-high-fps", "off"])


class JasnaOptions(unittest.TestCase):
    """GET /options: Jasna's options from `jasna --help`, for the
    jasna-batch preset builder."""

    HELP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "jasna_help_0.13.0.txt")

    def groups(self):
        from jasna_bridge.options import parse_help
        with open(self.HELP) as fh:
            return {g["title"]: {o["flag"]: o for o in g["options"]} for g in parse_help(fh.read())}

    def test_parse_kinds_and_defaults(self):
        g = self.groups()
        self.assertIn("Restoration", g)
        self.assertIn("Encoding", g)
        model = g["Restoration"]["--restoration-model-name"]
        self.assertEqual(model["kind"], "choice")
        self.assertIn("ltx-8step", model["choices"])
        self.assertEqual(model["default"], "basicvsrpp")
        canvas = g["Restoration"]["--ltx-large-canvas"]
        self.assertEqual((canvas["kind"], canvas["default"]), ("bool", False))
        self.assertIs(g["Restoration"]["--compile-basicvsrpp"]["default"], True)
        split = g["Restoration"]["--ltx-auto-split"]
        self.assertEqual((split["kind"], split["metavar"], split["default"], split["number"]),
                         ("value", "PERCENT", "0", True))
        self.assertNotIn("(default", split["help"])
        self.assertEqual(g["Encoding"]["--fmp4"]["kind"], "flag")
        self.assertEqual(g["Encoding"]["--codec"]["default"], "hevc")   # "Default: hevc", no parentheses
        self.assertNotIn("default", g["Encoding"]["--cq"])
        self.assertEqual(g["General"]["--log-level"]["choices"], ["debug", "info", "warning", "error"])
        # a word argparse broke at the margin is joined again
        self.assertIn("--post-export-action=command", g["Post-export action"]["--post-export-command"]["help"])

    def test_endpoint_reads_the_binary_once(self):
        tmp = tempfile.mkdtemp(prefix="jasna-opts-")
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        count = os.path.join(tmp, "count")
        binary = os.path.join(tmp, "jasna")
        with open(binary, "w") as fh:
            fh.write(f"#!/bin/sh\n[ \"$1\" = --help ] || {{ echo 0.13.0; exit 0; }}\n"
                     f"echo x >> {shlex.quote(count)}\ncat {shlex.quote(self.HELP)}\n")
        os.chmod(binary, 0o755)
        h = BridgeHarness({"jasna": {"binary": binary}})
        self.addCleanup(h.close)
        for _ in range(2):
            status, body, _ = h.call("GET", "/options")
            self.assertEqual(status, 200, body)
        titles = [g["title"] for g in body["groups"]]
        self.assertIn("Upscale whole video", titles)
        self.assertIn("version", body)
        with open(count) as fh:
            self.assertEqual(len(fh.read().split()), 1)

    def test_endpoint_without_a_binary(self):
        h = BridgeHarness({"jasna": {"binary": ""}})
        self.addCleanup(h.close)
        status, body, _ = h.call("GET", "/options")
        self.assertEqual(status, 503)
        self.assertIn("binary", body["error"])
