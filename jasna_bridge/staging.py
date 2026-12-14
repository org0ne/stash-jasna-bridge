"""Staging cloud sources on the NAS before Jasna reads them (0.7.0).

PikPak bills every byte it sends, including what rclone's mount asks for and
then drops. Jasna reading a source through the NAS's rclone mount costs the
file plus that waste: 5-14 % on an uncached file, and 5-9 GB more on one
that Stash's previews left cached in pieces (2026-12-09 measurements). A
whole-file copy through the mount's RC (operations/copyfile from the
remote's root Fs to a folder on the NAS) cost exactly the file's size.

So a job whose source is under the rclone mount gets a copy first, in
<stage_dir>/<job id>/, and Jasna reads that. The job's source stays the
cloud path, so the plugin's Sync, sidecars and cloud archive see no change.
The copy is deleted when the job is done or cancelled, and `stage_keep_failed_h`
after it fails (a Retry within that time reuses it).

The stager copies one file at a time, for the next `stage_ahead` + 1 queued
cloud jobs in queue order, so the next source is usually waiting when the
GPU frees. Before each copy it asks jav-scout's budget (`budget_url`,
GET /api/pikpak/budget): while PikPak downloads run ahead of the month's pace,
or the quota left is less than the file, no copy starts, and the worker runs
the queue's local jobs meanwhile (or waits). A budget it cannot read holds
nothing. A copy that has started finishes.

While a copy runs, <scratch_dir>/staging.json names its source, so the
PikPak meter's sampler on this host credits the download to the bridge.

Fetches (0.9.0): POST /fetches copies a scene's cloud source to
<stage_dir>/f-<key>/ before any job exists, so jav-scout's Jasna tab can
preview and measure it (and save a manual LUT beside it) without reading
PikPak again. A fetch is someone's request: it goes before job copies, and
waits only for a quota smaller than the file or a full staging folder, not
for the month's pace. A job queued for that source later claims the copy
(sidecars included) instead of copying again; the copy is deleted once a
job that used it is done, and kept `fetch_keep_h` after its last use
otherwise (a cancelled or failed job gives its claim back). Fetches are
kept in <scratch_dir>/fetches.json.
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import shutil
import threading
import time
import urllib.error
import urllib.request

log = logging.getLogger("bridge.staging")

JOB_DIR_RE = re.compile(r"^[0-9a-f]{12}$")   # Job ids: secrets.token_hex(6)
FETCH_DIR_RE = re.compile(r"^f-[0-9a-f]{16}$")   # fetches: f-<sha1 of the source path>
RETRY_S = 600            # a failed copy is tried again after this long...
MAX_TRIES = 3            # ...and the job fails after this many failed copies
SWEEP_S = 300
LUT_SIDECARS = (".lut.json", ".lut.cube")   # jasna-batch's per-video LUT; a manual one must travel with the copy


class StageError(Exception):
    pass


def fetch_key(source: str) -> str:
    return "f-" + hashlib.sha1(source.encode()).hexdigest()[:16]


def parse_mount(text: str) -> tuple[str, str] | None:
    """'/mnt/pikpak = pikpak:' -> ('/mnt/pikpak/', 'pikpak:'): where the
    bridge sees the remote, and the remote's name on the RC."""
    if not text or "=" not in text:
        return None
    local, remote = (p.strip() for p in text.split("=", 1))
    if not local.startswith("/") or not remote.endswith(":"):
        return None
    return local.rstrip("/") + "/", remote


def read_env(path: str) -> dict[str, str]:
    out: dict[str, str] = {}
    try:
        with open(os.path.expanduser(path)) as fh:
            for line in fh:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    out[k.strip()] = v.strip().strip("'\"")
    except OSError:
        pass
    return out


class RcClient:
    """rclone's remote control, as the NAS mount serves it (--rc)."""

    def __init__(self, url: str, user: str = "", password: str = "", timeout: float = 30):
        self.url = url.rstrip("/")
        self.timeout = timeout
        self.auth = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode() if user else ""

    def call(self, method: str, params: dict | None = None) -> dict:
        req = urllib.request.Request(f"{self.url}/{method}", data=json.dumps(params or {}).encode(), method="POST",
                                     headers={"Content-Type": "application/json",
                                              **({"Authorization": self.auth} if self.auth else {})})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as err:
            with err:
                body = err.read()
            try:
                msg = json.loads(body).get("error") or body.decode(errors="replace")
            except ValueError:
                msg = body.decode(errors="replace")
            raise StageError(f"rclone {method}: {msg[:300]}")
        except (OSError, ValueError) as err:
            raise StageError(f"rclone {method}: {err}")


class RcCopier:
    """Whole-file copies from the remote's root Fs to a folder on the NAS,
    run as RC jobs (_async) so a long copy outlives one HTTP request. Every
    call names the root Fs ("pikpak:") plus a path in it, never
    "pikpak:<path>": each such Fs is a login of its own, and PikPak rotates
    the token on every login, logging the mount out."""

    def __init__(self, rc: RcClient, remote: str):
        self.rc, self.remote = rc, remote

    def start(self, remote_path: str, dst_dir: str, dst_name: str) -> int:
        r = self.rc.call("operations/copyfile", {"srcFs": self.remote, "srcRemote": remote_path,
                                                 "dstFs": dst_dir, "dstRemote": dst_name, "_async": True})
        if "jobid" not in r:
            raise StageError(f"rclone operations/copyfile answered no job id: {r}")
        return int(r["jobid"])

    def poll(self, handle: int) -> dict:
        """{"finished", "success", "error", "bytes"}; StageError when the RC no
        longer knows the job (finished more than a minute ago, or rclone restarted)."""
        st = self.rc.call("job/status", {"jobid": handle})
        try:
            done = self.rc.call("core/stats", {"group": f"job/{handle}"}).get("bytes")
        except StageError:
            done = None
        return {"finished": bool(st.get("finished")), "success": bool(st.get("success")),
                "error": st.get("error") or "", "bytes": done}

    def stop(self, handle: int) -> None:
        try:
            self.rc.call("job/stop", {"jobid": handle})
        except StageError as err:
            log.info("stopping rclone job %s: %s", handle, err)


class BudgetClient:
    """jav-scout's PikPak budget (GET /api/pikpak/budget), read at most once a minute."""

    def __init__(self, url: str, timeout: float = 10, cache_s: float = 60):
        self.url, self.timeout, self.cache_s = url, timeout, cache_s
        self._at = 0.0
        self._state: dict | None = None
        self.error: str | None = None

    def state(self) -> dict | None:
        now = time.time()
        if now - self._at < self.cache_s:
            return self._state
        self._at = now
        try:
            with urllib.request.urlopen(self.url, timeout=self.timeout) as resp:
                self._state, self.error = json.loads(resp.read()), None
        except (OSError, ValueError) as err:
            if self.error != str(err):
                log.warning("PikPak budget unreadable (%s): copies are not held", err)
            self._state, self.error = None, str(err)
        return self._state

    def cached(self) -> dict | None:
        return self._state


def held_for(state: dict | None, need: int, pace: bool = True) -> str | None:
    """Why a copy of `need` bytes must wait, or None. jav-scout's reserve
    holds only its own reads (the reserve is kept for Jasna); the pace and a
    quota too small for the file hold Jasna's copies. pace=False (a fetch
    someone asked for): only the quota."""
    if not state or not state.get("known"):
        return None
    if pace and state.get("pace_held"):
        return state.get("pace_why") or "PikPak downloads are ahead of the month's pace"
    left = state.get("left")
    if left is not None and left < need * 1.05:
        return f"PikPak has {left / 1e9:.1f} GB of downloads left this month, less than this {need / 1e9:.1f} GB source"
    return None


def _free_gb(path: str) -> float | None:
    try:
        st = os.statvfs(path)
    except OSError:
        return None
    return st.f_bavail * st.f_frsize / 1e9


class Stager:
    """Keeps staged copies for the queue's next cloud jobs (see the module doc).
    Runs in its own thread; everything it changes on a Job is done under the
    queue's lock and saved through the queue."""

    POLL_S = 2.0

    def __init__(self, cfg, queue, copier=None, budget=None):
        self.cfg, self.q = cfg, queue
        self.mount = parse_mount(cfg.batch_stage_mount)
        self.dir = cfg.batch_stage_dir.rstrip("/") if cfg.batch_stage_dir else ""
        self.dir_nas = (cfg.batch_stage_dir_nas or self.dir).rstrip("/")
        if copier is None and self.enabled:
            env = read_env(cfg.batch_stage_rc_credentials) if cfg.batch_stage_rc_credentials else {}
            rc = RcClient(cfg.batch_stage_rc_url, env.get("RCLONE_RC_USER", ""), env.get("RCLONE_RC_PASS", ""))
            copier = RcCopier(rc, self.mount[1])
        self.copier = copier
        if budget is None and cfg.batch_budget_url:
            budget = BudgetClient(cfg.batch_budget_url)
        self.budget = budget
        self.active = None            # the Job being copied
        self.handle = None            # its copier handle (or the fetch's)
        self.fetching = None          # the key of the fetch being copied (never with active)
        self.fetches: dict[str, dict] = {}
        self.fetch_file = os.path.join(queue.scratch_dir, "fetches.json")
        self._next_sweep = 0.0
        self._status_written = None
        self.status_file = os.path.join(queue.scratch_dir, "staging.json")
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="stager", daemon=True)

    @property
    def enabled(self) -> bool:
        return bool(self.dir and self.mount and self.cfg.batch_stage_rc_url)

    # ----- what the worker asks -----
    def needs(self, job) -> bool:
        return self.enabled and job.source.startswith(self.mount[0])

    def path(self, job) -> str:
        return os.path.join(self.dir, job.id, os.path.basename(job.source))

    def ready(self, job) -> bool:
        if not job.staged:
            return False
        try:
            return os.path.getsize(job.staged) == job.source_bytes
        except OSError:
            return False

    def blocked(self, job) -> bool:
        """True while no copy is coming for this job soon: the budget or the
        staging folder holds it, or its last copy failed."""
        return (job.stage or {}).get("state") in ("held", "error")

    def input_for(self, job) -> str:
        """The file Jasna reads for this job."""
        return job.staged if self.needs(job) and self.ready(job) else job.source

    # ----- lifecycle -----
    def start(self) -> None:
        if self.enabled:
            os.makedirs(self.dir, exist_ok=True)
            self._load_fetches()
            self._thread.start()
            log.info("staging cloud sources under %s into %s%s", self.mount[0], self.dir,
                     f" (budget {self.cfg.batch_budget_url})" if self.budget else " (no budget)")

    def shutdown(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=10)   # an RC copy runs on; the next start adopts it

    def release(self, job) -> None:
        """The job is over: delete its copy (done or cancelled)."""
        if not self.enabled:
            return
        if self.active is job and self.handle is not None:
            self.copier.stop(self.handle)
            self.active = self.handle = None
        key = self._fetch_of(job)
        if key:
            self._unclaim(job, key, drop=job.state == "done")
        else:
            self._remove(job.id)
        with self.q.lock:
            job.staged = ""
            if job.stage and job.stage.get("state") != "ready":
                job.stage = None

    def _remove(self, job_id: str) -> None:
        d = os.path.join(self.dir, job_id)
        if os.path.isdir(d):
            shutil.rmtree(d, ignore_errors=True)
            log.info("job %s: staged copy deleted", job_id)

    # ----- the loop -----
    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.tick()
            except Exception:   # never let the stager die
                log.exception("staging: unexpected error")
            self._stop.wait(self.POLL_S)

    def tick(self) -> None:
        changed = False
        if self.active is not None:
            changed |= self._poll()
        elif self.fetching is not None:
            changed |= self._poll_fetch()
        changed |= self._claim()
        want = self._wanted()
        if self.active is None and self.fetching is None:
            changed |= self._adopt(want) or self._adopt_fetch() or self._begin_fetch() or self._begin(want)
        changed |= self._clear_unwanted(want)
        if time.time() >= self._next_sweep:
            self._next_sweep = time.time() + SWEEP_S
            self.sweep()
        self._write_status()
        if changed:
            self.q._save()
            self.q._wake.set()

    def _wanted(self) -> list:
        """The next stage_ahead + 1 queued cloud jobs, in queue order (a job
        whose source is being fetched waits for the fetch: _claim)."""
        jobs = [j for j in self.q.queued() if self.needs(j) and not self._fetch_pending(j.source)]
        return jobs[: max(0, int(self.cfg.batch_stage_ahead)) + 1]

    def _set(self, job, **stage) -> None:
        with self.q.lock:
            job.stage = {**(job.stage or {}), **stage}

    def _adopt(self, want: list) -> bool:
        """A copy running when the bridge last stopped: follow it to the end."""
        for job in want:
            st = job.stage or {}
            if st.get("state") == "copying" and st.get("rc_job") is not None and not self.ready(job):
                self.active, self.handle = job, st["rc_job"]
                log.info("job %s: following the copy started before the restart (rclone job %s)", job.id, self.handle)
                return True
        return False

    def _begin(self, want: list) -> bool:
        now = time.time()
        changed = False
        pending = []
        for job in want:
            if self.ready(job):
                if (job.stage or {}).get("state") != "ready":
                    self._set(job, state="ready", why="")
                    changed = True
            else:
                pending.append(job)
        if not pending:
            return changed
        why = self._hold_reason(pending[0].source_bytes or 0)
        for job in pending:
            st = job.stage or {}
            if st.get("state") == "error":
                continue                                  # waits for its retry time, below
            if why and (st.get("state") != "held" or st.get("why") != why):
                # Every copy waits for the same reason: marked held, so the
                # worker runs the queue's local jobs meanwhile.
                self._set(job, state="held", why=why, since=now)
                changed = True
            elif not why and st.get("state") in (None, "held", "ready"):
                self._set(job, state="waiting", why="", since=now)
                changed = True
        if why:
            return changed
        for job in pending:
            st = job.stage or {}
            if st.get("state") == "error" and now < st.get("retry_at", 0):
                continue
            if self._hold_reason(job.source_bytes or 0):
                break                                     # a bigger file than the first: wait for room
            return self._start_copy(job, st) or True
        return changed

    def _hold_reason(self, need: int) -> str | None:
        why = held_for(self.budget.state() if self.budget else None, need)
        if why:
            return why
        free = _free_gb(self.dir)
        if free is not None and free < need / 1e9 + self.cfg.batch_min_free_gb:
            return f"only {free:.0f} GB free in {self.dir} for a {need / 1e9:.1f} GB copy"
        return None

    def _start_copy(self, job, st: dict) -> bool:
        rel = job.source[len(self.mount[0]):]
        name = os.path.basename(job.source)
        self._remove(job.id)   # a partial copy from before is of no use
        try:
            handle = self.copier.start(rel, self.dir_nas, f"{job.id}/{name}")
        except StageError as err:
            return self._failed(job, str(err))
        self.active, self.handle = job, handle
        self._set(job, state="copying", why="", since=time.time(), rc_job=handle, bytes=0,
                  total=job.source_bytes, tries=st.get("tries", 0))
        log.info("job %s: copying %s (%.2f GB) from %s to %s", job.id, rel, (job.source_bytes or 0) / 1e9,
                 self.mount[1], self.dir_nas)
        return True

    def _poll(self) -> bool:
        job, handle = self.active, self.handle
        if job.state != "queued":
            # Cancelled (or failed) while its copy ran: stop the copy, drop it.
            self.copier.stop(handle)
            self.active = self.handle = None
            if job.state != "running":
                self._remove(job.id)
            return True
        try:
            st = self.copier.poll(handle)
        except StageError as err:
            # The RC has forgotten the job: rclone restarted, or the job ended
            # over a minute ago (after a bridge restart). Judge by the file.
            self.active = self.handle = None
            if self._check(job):
                return True
            log.info("job %s: rclone job %s is gone (%s); copying again", job.id, handle, err)
            self._set(job, state="waiting", rc_job=None)
            return True
        if st["bytes"] is not None:
            self._set(job, bytes=st["bytes"])
        if not st["finished"]:
            return False
        self.active = self.handle = None
        if not st["success"]:
            return self._failed(job, st["error"] or "rclone copy failed")
        if not self._check(job, wait_s=120):
            return self._failed(job, "the copy finished but the staged file is missing or short")
        return True

    def _check(self, job, wait_s: float = 0) -> bool:
        """The staged file is complete: mark the job ready. The CIFS client
        may take a moment to see a file the NAS just wrote, so look again
        for up to wait_s."""
        path = self.path(job)
        deadline = time.time() + wait_s
        while True:
            try:
                if os.path.getsize(path) == job.source_bytes:
                    break
            except OSError:
                pass
            if time.time() >= deadline or self._stop.is_set():
                return False
            time.sleep(2)
        self._copy_sidecars(job, path)
        since = (job.stage or {}).get("since")
        took = f" in {time.time() - since:.0f}s" if since else ""
        with self.q.lock:
            job.staged = path
            job.stage = {"state": "ready", "why": "", "bytes": job.source_bytes, "total": job.source_bytes}
            note = f"read from a copy staged on the NAS ({(job.source_bytes or 0) / 1e9:.2f} GB from {self.mount[1]}{took})"
            job.notes = [n for n in job.notes if not n.startswith("read from a copy staged")] + [note]
        log.info("job %s: staged %s%s", job.id, path, took)
        return True

    def _copy_sidecars(self, job, path: str) -> None:
        stem, dst_stem = os.path.splitext(job.source)[0], os.path.splitext(path)[0]
        for ext in LUT_SIDECARS:
            if os.path.isfile(stem + ext):
                try:
                    shutil.copyfile(stem + ext, dst_stem + ext)
                except OSError as err:
                    log.warning("job %s: could not copy %s: %s", job.id, stem + ext, err)

    def _failed(self, job, error: str) -> bool:
        tries = (job.stage or {}).get("tries", 0) + 1
        self._remove(job.id)
        if tries >= MAX_TRIES:
            log.error("job %s: copying the source failed %d times: %s", job.id, tries, error)
            with self.q.lock:
                job.stage = None
            self.q._finish(job, "failed", f"could not copy the source from {self.mount[1]} ({tries} tries): {error}"[:500])
            return True
        log.warning("job %s: copying the source failed (try %d of %d, again in %d min): %s", job.id, tries,
                    MAX_TRIES, RETRY_S // 60, error)
        self._set(job, state="error", why=f"copy failed: {error}"[:300], tries=tries, retry_at=time.time() + RETRY_S,
                  rc_job=None)
        return True

    def _clear_unwanted(self, want: list) -> bool:
        """A queued job that dropped out of the next few (moved down the
        queue) loses a held or waiting mark; a finished copy stays."""
        changed = False
        ids = {j.id for j in want}
        with self.q.lock:
            for j in self.q.jobs.values():
                if j.state == "queued" and j.id not in ids and j.stage and j.stage.get("state") in ("held", "waiting") \
                    and not j.stage.get("fetch"):
                    j.stage = None
                    changed = True
        return changed

    def sweep(self) -> None:
        """Delete the copies no job needs: done, cancelled, gone from the
        queue, or failed longer than stage_keep_failed_h ago."""
        try:
            names = os.listdir(self.dir)
        except OSError:
            return
        now = time.time()
        keep_s = self.cfg.batch_stage_keep_failed_h * 3600
        for name in names:
            if not JOB_DIR_RE.match(name):
                continue
            job = self.q.get(name)
            if job is not None and (job.state in ("queued", "running")
                                    or (job.state == "failed" and now - (job.finished or now) < keep_s)):
                continue
            if self.active is not None and self.active.id == name:
                continue
            self._remove(name)
            if job is not None:
                with self.q.lock:
                    job.staged = ""
        self._sweep_fetches(names, now, keep_s)

    def _write_status(self) -> None:
        """staging.json: the copy in progress, for the PikPak meter's sampler."""
        job, f = self.active, self.fetches.get(self.fetching) if self.fetching else None
        status = {"copying": [{"path": job.source[len(self.mount[0]):], "since": (job.stage or {}).get("since"),
                               "job": job.id}] if job is not None else
                  [{"path": f["source"][len(self.mount[0]):], "since": f.get("since"), "fetch": f["key"]}] if f else []}
        if status == self._status_written:
            return
        tmp = self.status_file + ".tmp"
        try:
            with open(tmp, "w") as fh:
                json.dump(status, fh)
            os.replace(tmp, self.status_file)
            self._status_written = status
        except OSError as err:
            log.warning("could not write %s: %s", self.status_file, err)

    def snapshot(self) -> dict:
        """For the queue page; reads no budget (the stager's last reading)."""
        b = self.budget.cached() if self.budget else None
        free = _free_gb(self.dir) if self.enabled else None
        return {"enabled": self.enabled, "dir": self.dir, "free_gb": round(free, 1) if free is not None else None,
                "copying": self.active.id if self.active is not None else None,
                "fetching": self.fetching,
                "fetches": len(self.fetches),
                "budget": None if b is None else {k: b.get(k) for k in ("known", "pace_held", "pace_why", "left",
                                                                         "allowance_per_day", "used_day")},
                "budget_error": self.budget.error if self.budget else None}

    # ----- fetches (0.9.0): a cloud source copied before any job asks -----
    def fetch(self, source: str, stash_source: str, scene_id: str) -> dict:
        """Copy `source` to the NAS ahead of its job (POST /fetches). A copy
        that exists or is under way (a fetch's, or a queued job's) is
        answered as it is; a failed or vanished one is asked again."""
        if not self.enabled:
            raise StageError("staging is off on this bridge (batch.stage_dir, stage_rc_url)")
        if not source.startswith(self.mount[0]):
            raise StageError(f"{source} is not under {self.mount[0]}: it needs no fetch")
        total = os.path.getsize(source)
        now = time.time()
        with self.q.lock:
            job = self._job_copy(source)
            if job is not None:
                return self._job_view(job)
            key = fetch_key(source)
            f = self.fetches.get(key)
            if f is None or f["state"] == "error" or (f["state"] == "ready" and not self._fetch_ready(f)):
                fresh = f is None or f["state"] == "error"
                f = {"key": key, "source": source, "stash_source": stash_source, "scene_id": str(scene_id),
                     "total": total, "bytes": 0, "state": "queued", "why": "", "requested": now, "used": now,
                     "jobs": [] if f is None else f["jobs"], "tries": 0}
                self.fetches[key] = f
                log.info("fetch %s: %s (%.2f GB) asked for scene %s%s", key, source, total / 1e9, scene_id,
                         "" if fresh else " again (its copy is gone)")
            else:
                f["used"] = now
            view = self._fetch_view(f)
        self._save_fetches()
        return view

    def fetch_list(self) -> list[dict]:
        """Every NAS copy of a cloud source: fetches, and queued or running
        jobs' own copies (being made or ready), one per source."""
        out: dict[str, dict] = {}
        with self.q.lock:
            for f in self.fetches.values():
                out[f["source"]] = self._fetch_view(f)
            for job in self.q.jobs.values():
                if job.state in ("queued", "running") and self.needs(job) and job.source not in out \
                        and (job.stage or {}).get("state") in ("copying", "ready"):
                    out[job.source] = self._job_view(job)
        return list(out.values())

    def fetch_path(self, f: dict) -> str:
        return os.path.join(self.dir, f["key"], os.path.basename(f["source"]))

    def _fetch_ready(self, f: dict) -> bool:
        try:
            return os.path.getsize(self.fetch_path(f)) == f["total"]
        except OSError:
            return False

    def _fetch_pending(self, source: str) -> bool:
        f = self.fetches.get(fetch_key(source))
        return bool(f) and f["state"] in ("queued", "held", "copying")

    def _fetch_of(self, job) -> str | None:
        """The fetch whose copy this job reads, if it claimed one."""
        if not job.staged:
            return None
        key = os.path.basename(os.path.dirname(job.staged))
        return key if FETCH_DIR_RE.match(key) else None

    def _job_copy(self, source: str):
        """A queued or running job's own copy of this source, made or under way."""
        for job in self.q.jobs.values():
            if job.state in ("queued", "running") and job.source == source and not self._fetch_of(job) \
                    and (job.stage or {}).get("state") in ("copying", "ready"):
                return job
        return None

    def _fetch_view(self, f: dict) -> dict:
        ready = f["state"] == "ready"
        return {"source": f["source"], "stash_source": f.get("stash_source", ""), "scene_id": f.get("scene_id", ""),
                "state": f["state"], "why": f.get("why", ""), "bytes": f["total"] if ready else f.get("bytes") or 0,
                "total": f["total"], "path": self.fetch_path(f) if ready else "", "by": "fetch",
                "jobs": list(f.get("jobs") or []), "requested": f.get("requested"), "since": f.get("since"),
                "done_at": f.get("done_at")}

    def _job_view(self, job) -> dict:
        st = job.stage or {}
        ready = st.get("state") == "ready" and self.ready(job)
        return {"source": job.source, "stash_source": job.stash_source, "scene_id": job.scene_id,
                "state": "ready" if ready else "copying", "why": "",
                "bytes": job.source_bytes if ready else st.get("bytes") or 0, "total": job.source_bytes,
                "path": job.staged if ready else "", "by": "job", "jobs": [job.id], "requested": job.created,
                "since": st.get("since"), "done_at": None}

    def _claim(self) -> bool:
        """Queued jobs read a fetched copy of their source: claim a ready
        one, wait for one under way, and copy as usual after a failed one."""
        changed = False
        now = time.time()
        for job in self.q.queued():
            if not self.needs(job) or self.ready(job):
                continue
            key = fetch_key(job.source)
            f = self.fetches.get(key)
            st = job.stage or {}
            if f and f["state"] == "ready" and self._fetch_ready(f):
                with self.q.lock:
                    job.staged = self.fetch_path(f)
                    job.stage = {"state": "ready", "why": "", "bytes": f["total"], "total": f["total"], "fetch": key}
                    note = f"read from a copy fetched to the NAS beforehand ({f['total'] / 1e9:.2f} GB from {self.mount[1]})"
                    job.notes = [n for n in job.notes if not n.startswith("read from a copy")] + [note]
                    if job.id not in f["jobs"]:
                        f["jobs"].append(job.id)
                    f["used"] = now
                log.info("job %s: reads the fetched copy %s", job.id, job.staged)
                changed = True
            elif f and f["state"] in ("queued", "held", "copying"):
                # a held fetch holds the job too, so the worker runs local jobs meanwhile
                state, why = ("held", f"its fetch waits: {f.get('why')}") if f["state"] == "held" \
                    else ("waiting", "being fetched to the NAS")
                if st.get("fetch") != key or st.get("state") != state or st.get("why") != why:
                    self._set(job, state=state, why=why, fetch=key, since=now)
                    changed = True
            elif st.get("fetch") and st.get("state") != "ready":
                with self.q.lock:
                    job.stage = None        # the fetch failed or went: the job copies on its own
                changed = True
        if changed:
            self._save_fetches()
        return changed

    def _unclaim(self, job, key: str, drop: bool) -> None:
        """A job is over with a fetched copy: a done job's copy goes (unless
        another job still reads it); otherwise the claim is given back."""
        with self.q.lock:
            f = self.fetches.get(key)
            if f is not None:
                f["jobs"] = [j for j in f["jobs"] if j != job.id]
                f["used"] = time.time()
                drop = drop and not f["jobs"]
                if drop:
                    del self.fetches[key]
        if f is None or drop:
            self._remove_dir(key, f"fetch {key}: copy deleted (job {job.id} is {job.state})")
        self._save_fetches()

    def _hold_fetch(self, need: int) -> str | None:
        why = held_for(self.budget.state() if self.budget else None, need, pace=False)
        if why:
            return why
        free = _free_gb(self.dir)
        if free is not None and free < need / 1e9 + self.cfg.batch_min_free_gb:
            return f"only {free:.0f} GB free in {self.dir} for a {need / 1e9:.1f} GB copy"
        return None

    def _adopt_fetch(self) -> bool:
        for f in self.fetches.values():
            if f["state"] == "copying" and f.get("rc_job") is not None:
                self.fetching, self.handle = f["key"], f["rc_job"]
                log.info("fetch %s: following the copy started before the restart (rclone job %s)", f["key"], self.handle)
                return True
        return False

    def _begin_fetch(self) -> bool:
        """The oldest fetch asked for goes first; the rest wait behind it."""
        now = time.time()
        for f in sorted(self.fetches.values(), key=lambda f: f.get("requested") or 0):
            if f["state"] == "error":
                if f.get("retry_at") is None or now < f["retry_at"]:
                    continue
            elif f["state"] not in ("queued", "held"):
                continue
            why = self._hold_fetch(f["total"])
            if why:
                if f["state"] != "held" or f.get("why") != why:
                    with self.q.lock:
                        f.update(state="held", why=why)
                    self._save_fetches()
                    return True
                return False
            return self._start_fetch(f)
        return False

    def _start_fetch(self, f: dict) -> bool:
        rel = f["source"][len(self.mount[0]):]
        self._remove_dir(f["key"])
        try:
            handle = self.copier.start(rel, self.dir_nas, f"{f['key']}/{os.path.basename(f['source'])}")
        except StageError as err:
            return self._fetch_failed(f, str(err))
        self.fetching, self.handle = f["key"], handle
        with self.q.lock:
            f.update(state="copying", why="", rc_job=handle, since=time.time(), bytes=0)
        self._save_fetches()
        log.info("fetch %s: copying %s (%.2f GB) from %s to %s", f["key"], rel, f["total"] / 1e9, self.mount[1],
                 self.dir_nas)
        return True

    def _poll_fetch(self) -> bool:
        key, handle = self.fetching, self.handle
        f = self.fetches.get(key)
        if f is None:                       # dropped while it ran
            self.copier.stop(handle)
            self.fetching = self.handle = None
            self._remove_dir(key)
            return True
        try:
            st = self.copier.poll(handle)
        except StageError as err:
            self.fetching = self.handle = None
            if self._check_fetch(f):
                return True
            log.info("fetch %s: rclone job %s is gone (%s); copying again", key, handle, err)
            with self.q.lock:
                f.update(state="queued", rc_job=None)
            self._save_fetches()
            return True
        if st["bytes"] is not None and st["bytes"] != f.get("bytes"):
            with self.q.lock:
                f["bytes"] = st["bytes"]
        if not st["finished"]:
            return False
        self.fetching = self.handle = None
        if not st["success"]:
            return self._fetch_failed(f, st["error"] or "rclone copy failed")
        if not self._check_fetch(f, wait_s=120):
            return self._fetch_failed(f, "the copy finished but the file is missing or short")
        return True

    def _check_fetch(self, f: dict, wait_s: float = 0) -> bool:
        deadline = time.time() + wait_s
        while not self._fetch_ready(f):
            if time.time() >= deadline or self._stop.is_set():
                return False
            time.sleep(2)
        took = f" in {time.time() - f['since']:.0f}s" if f.get("since") else ""
        with self.q.lock:
            f.update(state="ready", why="", bytes=f["total"], rc_job=None, done_at=time.time(), used=time.time())
        self._save_fetches()
        log.info("fetch %s: copied %s%s", f["key"], self.fetch_path(f), took)
        return True

    def _fetch_failed(self, f: dict, error: str) -> bool:
        tries = f.get("tries", 0) + 1
        self._remove_dir(f["key"])
        last = tries >= MAX_TRIES
        with self.q.lock:
            f.update(state="error", why=f"copy failed: {error}"[:300], tries=tries, rc_job=None,
                     retry_at=None if last else time.time() + RETRY_S)
        self._save_fetches()
        log.warning("fetch %s: copying %s failed (try %d of %d%s): %s", f["key"], f["source"], tries, MAX_TRIES,
                    "" if last else f", again in {RETRY_S // 60} min", error)
        return True

    def _sweep_fetches(self, names: list[str], now: float, keep_failed_s: float) -> None:
        """Claims of jobs that are over go back; fetches no job uses expire
        fetch_keep_h after their last use; folders without a fetch go."""
        changed = False
        keep_s = self.cfg.batch_fetch_keep_h * 3600
        for key, f in list(self.fetches.items()):
            for jid in list(f["jobs"]):
                job = self.q.get(jid)
                if job is not None and (job.state in ("queued", "running")
                                        or (job.state == "failed" and now - (job.finished or now) < keep_failed_s)):
                    continue
                with self.q.lock:
                    f["jobs"].remove(jid)
                    f["used"] = now
                    if job is not None and self._fetch_of(job) == key:
                        job.staged = ""
                changed = True
            if not f["jobs"] and f["state"] != "copying" and key != self.fetching and now - f.get("used", now) > keep_s:
                with self.q.lock:
                    del self.fetches[key]
                self._remove_dir(key, f"fetch {key}: unused for {self.cfg.batch_fetch_keep_h:g} h, copy deleted")
                changed = True
        for name in names:
            if FETCH_DIR_RE.match(name) and name not in self.fetches and name != self.fetching:
                self._remove_dir(name, f"fetch {name}: folder without a fetch deleted")
        if changed:
            self._save_fetches()
            self.q._save()

    def _remove_dir(self, name: str, message: str = "") -> None:
        d = os.path.join(self.dir, name)
        if os.path.isdir(d):
            shutil.rmtree(d, ignore_errors=True)
            if message:
                log.info("%s", message)

    def _load_fetches(self) -> None:
        try:
            with open(self.fetch_file) as fh:
                data = json.load(fh)
        except FileNotFoundError:
            return
        except (OSError, ValueError) as err:
            log.warning("cannot read %s: %s (no fetches kept)", self.fetch_file, err)
            return
        for f in data.get("fetches", []):
            if isinstance(f, dict) and FETCH_DIR_RE.match(str(f.get("key"))) and f.get("source"):
                f.setdefault("jobs", [])
                self.fetches[f["key"]] = f

    def _save_fetches(self) -> None:
        with self.q.lock:
            data = {"fetches": [dict(f) for f in self.fetches.values()]}
        tmp = self.fetch_file + ".tmp"
        try:
            os.makedirs(os.path.dirname(self.fetch_file), exist_ok=True)
            with open(tmp, "w") as fh:
                json.dump(data, fh, indent=1)
            os.replace(tmp, self.fetch_file)
        except OSError as err:
            log.warning("could not write %s: %s", self.fetch_file, err)
