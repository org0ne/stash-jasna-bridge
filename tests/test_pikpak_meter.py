"""tools/pikpak_meter: the NAS meter's per-file deltas, the sampler's ownership
and the report's attribution.
Run: python3 -m unittest -v tests.test_pikpak_meter"""
from __future__ import annotations

import os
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
        out = report.render(report.attribute(dls, ses, 15), [], 0, 5)
        self.assertIn("jav-scout", out)

    def test_counter_growth_survives_restart(self):
        self.assertEqual(report.counter_growth([{"rc_bytes": b} for b in (100, 150, 20, 50)]), 50 + 20 + 30)


if __name__ == "__main__":
    unittest.main()
