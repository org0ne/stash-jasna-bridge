"""tools/pikpak_meter: the NAS meter's per-file deltas, the sampler's ownership
and the report's attribution.
Run: python3 -m unittest -v tests.test_pikpak_meter"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools", "pikpak_meter"))

import client_sampler  # noqa: E402
import nas_meter  # noqa: E402
import report  # noqa: E402


def dl(name, b, **kw):
    return {"name": name, "bytes": b, "srcFs": "pikpak:", "group": "global_stats", **kw}


class TrackerTest(unittest.TestCase):
    def setUp(self):
        self.t = nas_meter.Tracker()
        old = [dl("old.mp4", 999, started_at="a", completed_at="b")]
        self.assertEqual(self.t.step([dl("a.mp4", 100)], old), {})     # first poll: a baseline, history ignored
        self.old = old

    def test_growth_in_flight(self):
        self.assertEqual(self.t.step([dl("a.mp4", 350)], self.old), {"a.mp4": 250})

    def test_finished_between_polls(self):
        done = self.old + [dl("a.mp4", 500, started_at="s1", completed_at="c1")]
        self.assertEqual(self.t.step([], done), {"a.mp4": 400})
        self.assertEqual(self.t.step([], done), {})                     # counted once

    def test_started_and_finished_between_polls(self):
        done = self.old + [dl("b.mp4", 70, started_at="s2", completed_at="c2")]
        self.assertEqual(self.t.step([dl("a.mp4", 100)], done), {"b.mp4": 70})

    def test_two_downloaders_on_one_file(self):
        self.assertEqual(self.t.step([dl("a.mp4", 150), dl("a.mp4", 40)], self.old), {"a.mp4": 90})

    def test_uploads_ignored(self):
        up = {"name": "x.srt", "bytes": 5000, "dstFs": "pikpak:", "group": "job/1"}
        self.assertEqual(self.t.step([dl("a.mp4", 100), up], self.old + [dict(up, started_at="u", completed_at="v")]), {})

    def test_server_side_moves_ignored(self):
        mv = dl("_review/X/y.mp4", 4_951_895_896, dstFs="pikpak:", started_at="m1", completed_at="m2")
        to_nas = dl("_review/X/z.mp4", 300, dstFs="/storage/pool/Downloads/jav-scout/joins/X",
                    started_at="j1", completed_at="j2")
        self.assertEqual(self.t.step([dl("a.mp4", 100)], self.old + [mv, to_nas]), {"_review/X/z.mp4": 300})

    def test_read_env(self):
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            f.write("# c\nexport RCLONE_RC_USER='u'\nRCLONE_RC_PASS=\"p w\"\n")
        try:
            self.assertEqual(nas_meter.read_env(f.name), {"RCLONE_RC_USER": "u", "RCLONE_RC_PASS": "p w"})
        finally:
            os.unlink(f.name)


class ClassifyTest(unittest.TestCase):
    def test_stash_plugin_ffmpeg(self):
        chain = [("ffmpeg", "ffmpeg -i /mnt/pikpak/x.mp4"),
                 ("python3", "python3 /srv/stash-plugins/plugins/subtitle-sync/subtitle-sync.py"),
                 ("stash-linux", "/srv/stash/stash-linux -c c.yml"), ("systemd", "/sbin/init")]
        self.assertEqual(client_sampler.classify(chain), ("stash", "subtitle-sync:ffmpeg"))

    def test_bridge_wrapper(self):
        chain = [("jasna", "/home/scott/Applications/jasna/jasna --input x"),
                 ("python3", "python3 /srv/stash-plugins/plugins/jasna-batch/jasna_batch_upscale.py"),
                 ("python3", "/usr/bin/python3 -m jasna_bridge -c bridge.toml"), ("systemd", "/lib/systemd/systemd --user")]
        self.assertEqual(client_sampler.classify(chain), ("jasna-bridge", "jasna-batch:jasna"))

    def test_service_started_from_terminal_is_still_the_service(self):
        chain = [("ffprobe", "ffprobe x"), ("stash-linux", "/srv/stash/stash-linux"), ("bash", "bash"),
                 ("sshd-session", "sshd: scott"), ("systemd", "/sbin/init")]
        self.assertEqual(client_sampler.classify(chain), ("stash", "ffprobe"))

    def test_names_in_later_arguments_do_not_count(self):
        chain = [("sleep", "sleep 6"), ("bash", "bash -c x"),
                 ("claude", "/x/native-binary/claude --add-dir=/home/scott/Projects/whisperjav_fleet"),
                 ("systemd", "/sbin/init")]
        self.assertEqual(client_sampler.classify(chain), ("manual (claude)", "sleep"))
        self.assertEqual(client_sampler.service_of("python3", "/usr/bin/python3 /opt/whisperjav-fleet/agent/agent.py"),
                         "whisperjav")

    def test_manual_and_other(self):
        self.assertEqual(client_sampler.classify([("head", "head -c 1 f"), ("bash", "bash"),
                                                  ("claude", "x/native-binary/claude"), ("systemd", "init")]),
                         ("manual (claude)", "head"))
        self.assertEqual(client_sampler.classify([("cat", "cat f"), ("cron", "/usr/sbin/cron"), ("systemd", "init")]),
                         ("other:cron", "cat"))


class SamplerTest(unittest.TestCase):
    def test_sessions_open_and_close(self):
        db = sqlite3.connect(":memory:")
        db.executescript(client_sampler.SCHEMA)
        s = client_sampler.Sampler(db, "/mnt/pikpak/")
        me = os.getpid()
        s.tick(100.0, {(me, "Scraped/a.mp4"): 10})
        s.tick(101.0, {(me, "Scraped/a.mp4"): 5000})
        s.tick(102.0, {})
        rows = db.execute("SELECT path, start, last, pos_max, owner FROM sessions").fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][:4], ("Scraped/a.mp4", 100.0, 101.0, 5000))

    def test_bridge_staging_copy_is_a_bridge_session(self):
        d = tempfile.mkdtemp()
        try:
            status = os.path.join(d, "staging.json")
            with open(status, "w") as fh:
                json.dump({"copying": [{"path": "Scraped/B (2021)/b.mp4", "since": 1.0, "job": "0123456789ab"}]}, fh)
            seen = client_sampler.staged(status)
            self.assertEqual(seen, {(0, "Scraped/B (2021)/b.mp4"): 0})
            self.assertEqual(client_sampler.staged(os.path.join(d, "missing.json")), {})
            db = sqlite3.connect(":memory:")
            db.executescript(client_sampler.SCHEMA)
            s = client_sampler.Sampler(db, "/mnt/pikpak/")
            s.tick(100.0, seen)
            s.tick(160.0, seen)
            s.tick(161.0, {})
            rows = db.execute("SELECT path, start, last, owner, detail FROM sessions").fetchall()
            self.assertEqual(rows, [("Scraped/B (2021)/b.mp4", 100.0, 160.0, "jasna-bridge", "staged copy")])
        finally:
            shutil.rmtree(d, ignore_errors=True)


class ScanTest(unittest.TestCase):
    def test_args_under(self):
        cmd = "\0".join(["/x/jasna", "--input", "/mnt/pikpak/Scraped/A B (2021)/a b.mp4", "--output=/mnt/pikpak/out.mkv",
                          "--model", "/home/m.pt", ""])
        orig = client_sampler._read
        client_sampler._read = lambda path: cmd
        try:
            self.assertEqual(client_sampler.args_under(1, "/mnt/pikpak/"), ["Scraped/A B (2021)/a b.mp4", "out.mkv"])
        finally:
            client_sampler._read = orig


class ReportTest(unittest.TestCase):
    def test_attribution(self):
        ses = report.Sessions([
            ("Scraped/a.mp4", 100, 200, "stash", "ffmpeg", "ffmpeg -ss 5 -i /mnt/pikpak/Scraped/a.mp4 -t 0.75 -vf scale=640:-2 out.mp4"),
            ("Scraped/a.mp4", 150, 160, "jasna-bridge", "jasna", ""),
            ("Scraped/b.mp4", 100, 110, "whisperjav", "ffmpeg", ""),
        ])
        dls = [{"ts": 120, "name": "Scraped/a.mp4", "bytes": 10},
               {"ts": 155, "name": "Scraped/a.mp4", "bytes": 20},
               {"ts": 300, "name": "Scraped/a.mp4", "bytes": 5},
               {"ts": 120, "name": "Scraped/b.mp4", "bytes": 7},
               {"ts": 120, "name": "_review/X/y.mp4", "bytes": 3}]
        got = [(n, b, w) for _, n, b, w in report.attribute(dls, ses, slack=15)]
        stash = ("stash", "ffmpeg [-ss -i -t -vf scale=N:-N]")
        self.assertEqual(got, [
            ("Scraped/a.mp4", 10, [stash]),
            ("Scraped/a.mp4", 20, [("jasna-bridge", "jasna"), stash]),
            ("Scraped/a.mp4", 5, [("unattributed", "")]),
            ("Scraped/b.mp4", 7, [("whisperjav", "ffmpeg")]),
            ("_review/X/y.mp4", 3, [("jav-scout", "http view")]),
        ])
        out = report.render(report.attribute(dls, ses, 15), 0, 5)
        self.assertIn("jav-scout", out)


if __name__ == "__main__":
    unittest.main()


class ServeTest(unittest.TestCase):
    """The endpoints jav-scout's Usage tab reads."""

    def _get(self, port, path, token="t0k"):
        import json as _json
        import urllib.error
        import urllib.request
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", headers={"Authorization": f"Bearer {token}"})
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status, _json.load(r)
        except urllib.error.HTTPError as e:
            return e.code, None

    def test_meter_sums_downloads_per_minute(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "m.db")
            db = nas_meter.open_db(path)
            db.executemany("INSERT INTO downloads VALUES (?,?,?)",
                           [(120.0, "a.mp4", 5), (150.0, "a.mp4", 7), (185.0, "a.mp4", 1), (130.0, "b.mp4", 2)])
            db.execute("INSERT INTO totals VALUES (100, 1000, 0, 0)")
            db.commit()
            srv = nas_meter.serve("127.0.0.1:0", path, "t0k")
            port = srv.server_address[1]
            try:
                self.assertEqual(self._get(port, "/downloads", "nope")[0], 401)
                code, body = self._get(port, "/downloads?since=0&until=1000")
                self.assertEqual(code, 200)
                self.assertEqual(sorted(map(tuple, body["rows"])), [(120, "a.mp4", 12), (120, "b.mp4", 2), (180, "a.mp4", 1)])
                self.assertEqual(self._get(port, "/downloads?since=180")[1]["rows"], [[180, "a.mp4", 1]])
                self.assertEqual(self._get(port, "/totals")[1]["rows"], [[100.0, 1000, 0, 0]])
                self.assertEqual(self._get(port, "/nope")[0], 404)
            finally:
                srv.shutdown()

    def test_sampler_returns_sessions_open_in_the_window(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "s.db")
            db = sqlite3.connect(path)
            db.executescript(client_sampler.SCHEMA)
            for p, s, l in (("a", 10, 20), ("b", 30, 40), ("c", 50, 60)):
                db.execute("INSERT INTO sessions (pid, path, start, last, owner, detail, cmd) VALUES (1,?,?,?,'stash','ffmpeg','x')",
                           (p, s, l))
            db.commit()
            srv = client_sampler.serve("127.0.0.1:0", path, "t0k")
            try:
                code, body = self._get(srv.server_address[1], "/sessions?since=35&until=55")
                self.assertEqual(code, 200)
                self.assertEqual([r[0] for r in body["rows"]], ["b", "c"])
            finally:
                srv.shutdown()
