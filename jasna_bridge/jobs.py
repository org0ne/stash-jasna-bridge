"""Batch job queue: offline `jasna --input --output` runs, one at a time, on
the GPU the stream shares.

A job is submitted by the Stash jasna-batch plugin with the source file,
the preset's flags and where the finished file must land. The worker waits
until no live session holds the GPU (plus `batch.grace_s` after the last
one ended), stops the stream process, runs Jasna with its output in the
local scratch directory, moves the finished file to the output path, and
tells Stash by running the plugin's Sync task. While a job runs,
POST /session answers 409 {"reason": "batch"}.

Jobs are persisted to a JSON file after every change, so a bridge restart
keeps the queue; a job that was running at the restart is re-queued (its
partial output is discarded) up to `batch.max_attempts` times.

A source in the cloud (under the rclone mount) is first copied whole to a
staging folder on the NAS, and Jasna reads the copy (staging.py, 0.7.0).
While no copy can be made (PikPak's budget, a failed copy), the worker runs
the first queued job that needs none.
"""
from __future__ import annotations

import json
import logging
import os
import re
import secrets
import shlex
import shutil
import signal
import subprocess
import threading
import time
from dataclasses import asdict, dataclass, field

from .config import validate_custom_preset
from .stash import StashError
from . import audio as audio_fix
from . import gpucheck
from .staging import Stager, StageError

log = logging.getLogger("bridge.jobs")

STATES = ("queued", "running", "done", "failed", "cancelled")
ACTIVE = ("queued", "running")
OUTPUT_EXT = ".mp4"


class JobError(Exception):
    """A submit that cannot be accepted; `status` is the HTTP code to answer."""

    def __init__(self, message: str, status: int = 400, **extra):
        super().__init__(message)
        self.status = status
        self.extra = extra


@dataclass
class Job:
    id: str
    scene_id: str
    stash_source: str      # the file as Stash sees it
    source: str            # the same file as Jasna sees it ([[paths.map]] applied)
    stash_output: str      # where the finished file goes, Stash-side
    output: str            # ... and Jasna-side
    preset: str
    flags: list[str] = field(default_factory=list)
    state: str = "queued"
    client: str = ""
    created: float = field(default_factory=time.time)
    started: float | None = None
    finished: float | None = None
    duration_s: float | None = None
    exit_code: int | None = None
    error: str = ""
    command: list[str] = field(default_factory=list)
    jasna_version: str = ""
    source_bytes: int | None = None
    output_bytes: int | None = None
    log_file: str = ""
    attempts: int = 0
    ingested: bool = False   # the plugin acknowledged it (copied sidecars, scanned, ...)
    result_scene_id: str | None = None   # the Stash scene made from the output, as the plugin reported it on ack
    audio: str = ""          # "aac": re-encode non-AAC audio of the finished file before the move (audio.py)
    audio_result: dict | None = None     # {"from", "to", "channels", "bitrate", "seconds"} when that happened
    notes: list[str] = field(default_factory=list)
    pid: int | None = None   # Jasna's pid while running (so a restarted bridge can adopt it)
    head: bool = False       # put back at the front by a pause (shown on the queue page)
    rank: float | None = None   # queue order, lowest runs first: submission time until moved (move())
    # Parsed from Jasna's progress bar in the log: {"percent", "eta_s", "rate", "detail", "updated"};
    # "updated" is when the log was last written, not when it was last read
    progress: dict | None = None
    output_at: float | None = None   # the job log's last write while running (stall detection)
    staged: str = ""         # 0.7.0: the complete copy of a cloud source Jasna reads (staging.py)
    stage: dict | None = None   # 0.7.0: its copy's state: {"state": waiting|copying|ready|held|error, "why", ...}

    def __post_init__(self):
        if self.rank is None:
            self.rank = self.created

    def public(self) -> dict:
        d = asdict(self)
        running = self.state == "running" and self.started
        d["running_s"] = round(time.time() - self.started, 1) if running else None
        # seconds since Jasna last wrote to its log: the queue page flags a quiet job
        d["quiet_s"] = round(max(0.0, time.time() - (self.output_at or self.started)), 1) if running else None
        return d

    def brief(self) -> dict:
        return {"id": self.id, "scene_id": self.scene_id, "preset": self.preset, "state": self.state,
                "started": self.started, "running_s": round(time.time() - self.started, 1) if self.started and self.state == "running" else None,
                "source": os.path.basename(self.stash_source)}


class JobQueue:
    POLL_S = 2.0

    def __init__(self, cfg, sessions, stash, map_path):
        self.cfg = cfg
        self.sessions = sessions
        self.stash = stash
        self.map_path = map_path
        self.scratch_dir = os.path.expanduser(cfg.batch_scratch_dir) or os.path.expanduser(
            "~/.cache/stash-jasna-bridge/batch")
        self.state_file = os.path.expanduser(cfg.batch_state_file) or os.path.join(self.scratch_dir, "jobs.json")
        self.log_dir = os.path.join(self.scratch_dir, "logs")
        self.jobs: dict[str, Job] = {}
        self.lock = threading.RLock()
        self.current: Job | None = None
        self.proc: subprocess.Popen | None = None
        self._cancel_requested: set[str] = set()
        self._requeue_requested: set[str] = set()   # running jobs to stop and put back at the head (pause)
        self.paused = False            # start no job while set; persisted with the queue
        self.paused_since: float | None = None
        self.gpu_fault: dict | None = None   # why the GPU check paused the queue; cleared on resume
        self.gpu_probe = gpucheck.probe
        self._adopt: list[tuple[Job, int]] = []   # running jobs found alive at start, (job, pid)
        self._save_lock = threading.Lock()        # one writer of the state file at a time
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._worker = threading.Thread(target=self._loop, name="batch", daemon=True)
        self.stager = Stager(cfg, self)
        self.stats = {"submitted": 0, "completed": 0, "failed": 0, "cancelled": 0, "notify_failures": 0}

    # ----- lifecycle -----
    def start(self) -> None:
        os.makedirs(self.log_dir, exist_ok=True)
        self._load()
        for job, pid in self._adopt:
            threading.Thread(target=self._adopt_running, args=(job, pid), name=f"adopt-{job.id}", daemon=True).start()
        self._worker.start()
        self.stager.start()
        log.info("batch queue on (%d queued, %d adopted), scratch %s", len(self.queued()), len(self._adopt),
                 self.scratch_dir)

    def shutdown(self) -> None:
        self._stop.set()
        self._wake.set()
        self.stager.shutdown()
        with self.lock:
            job, proc = self.current, self.proc
        if proc is not None and proc.poll() is None:
            if self.cfg.batch_keep_running_on_restart:
                log.info("job %s: bridge shutting down; Jasna (pid %s) keeps running and the next bridge start "
                         "adopts it", job.id, proc.pid)
            else:
                log.info("job %s: bridge shutting down, killing Jasna; the job is re-queued at the next start",
                         job.id)
                self._kill(proc)
        self._worker.join(timeout=15)

    # ----- persistence -----
    def _load(self) -> None:
        try:
            with open(self.state_file) as fh:
                data = json.load(fh)
        except FileNotFoundError:
            return
        except (OSError, ValueError) as err:
            log.warning("cannot read %s: %s (starting with an empty queue)", self.state_file, err)
            return
        fields = {f for f in Job.__dataclass_fields__}
        unranked = False
        for raw in data.get("jobs", []):
            unranked = unranked or "rank" not in raw
            try:
                job = Job(**{k: v for k, v in raw.items() if k in fields})
            except TypeError as err:
                log.warning("skipping unreadable job record: %s", err)
                continue
            if job.state == "running":
                pid = job.pid if job.pid and self._is_job_process(job.pid, job) else self._find_job_pid(job)
                if pid:
                    # Still running from the previous bridge: watch it to the end.
                    job.pid = pid
                    job.notes.append("bridge restarted while running; adopted")
                    self._adopt.append((job, pid))
                    self.jobs[job.id] = job
                    continue
                # Interrupted by the last shutdown. Its scratch output is
                # incomplete; run it again, or give up after max_attempts.
                if job.attempts >= self.cfg.batch_max_attempts:
                    job.state, job.finished = "failed", time.time()
                    job.error = f"interrupted by a bridge restart {job.attempts} time(s); giving up"
                else:
                    job.state, job.started = "queued", None
                    job.notes.append("interrupted by a bridge restart; re-queued")
                self._discard_scratch(job)
            self.jobs[job.id] = job
        if unranked:
            # A state file from before 0.6.0 ordered by (head first, submission).
            old = sorted((j for j in self.jobs.values() if j.state == "queued"), key=lambda j: (not j.head, j.created))
            self._renumber(old)
        self.stats.update({k: v for k, v in data.get("stats", {}).items() if k in self.stats})
        self.paused = bool(data.get("paused"))
        self.paused_since = data.get("paused_since") if self.paused else None
        self.gpu_fault = data.get("gpu_fault") if self.paused else None

    def _save(self) -> None:
        with self.lock:
            finished = [j for j in self.jobs.values() if j.state not in ACTIVE]
            if len(finished) > self.cfg.batch_keep_jobs:
                # Oldest acknowledged first, then oldest of the rest.
                finished.sort(key=lambda j: (not j.ingested, j.finished or j.created))
                for j in finished[: len(finished) - self.cfg.batch_keep_jobs]:
                    del self.jobs[j.id]
            data = {"jobs": [asdict(j) for j in self.jobs.values()], "stats": dict(self.stats),
                    "paused": self.paused, "paused_since": self.paused_since, "gpu_fault": self.gpu_fault}
        os.makedirs(os.path.dirname(self.state_file), exist_ok=True)
        tmp = self.state_file + ".tmp"
        with self._save_lock:
            with open(tmp, "w") as fh:
                json.dump(data, fh, indent=1)
            os.replace(tmp, self.state_file)

    # ----- queries -----
    def get(self, job_id: str) -> Job | None:
        with self.lock:
            return self.jobs.get(job_id)

    def list(self, states: set[str] | None = None, unacked_only: bool = False) -> list[Job]:
        with self.lock:
            out = [j for j in self.jobs.values()
                   if (states is None or j.state in states) and (not unacked_only or not j.ingested)]
        return sorted(out, key=lambda j: (j.rank, j.created))

    def queued(self) -> list[Job]:
        return self.list({"queued"})

    def snapshot(self) -> dict:
        with self.lock:
            cur = self.current
            return {
                "enabled": True,
                "paused": self.paused,
                "paused_since": self.paused_since,
                "gpu_fault": self.gpu_fault,
                "running": cur.brief() if cur else None,
                "queued": len([j for j in self.jobs.values() if j.state == "queued"]),
                "unacknowledged": len([j for j in self.jobs.values()
                                       if j.state in ("done", "failed") and not j.ingested]),
                "scratch_dir": self.scratch_dir,
                "scratch_free_gb": _free_gb(self.scratch_dir),
                "wrapper": bool(self.cfg.batch_wrapper),
                "stats": dict(self.stats),
                "staging": self.stager.snapshot() if self.stager.enabled else None,
            }

    # ----- commands -----
    def submit(self, scene_id: str, stash_source: str, stash_output: str, preset: str,
               flags: list[str], client: str, audio: str = "") -> Job:
        if not stash_source or not stash_output:
            raise JobError("file_path and output_path are required")
        audio = (audio or "").strip().lower()
        if audio and audio not in audio_fix.ALLOWED_CODECS:
            raise JobError(f"audio must be empty or one of {sorted(audio_fix.ALLOWED_CODECS)}")
        if not os.path.isabs(stash_output) or not stash_output.lower().endswith(OUTPUT_EXT):
            raise JobError(f"output_path must be an absolute path ending in {OUTPUT_EXT}")
        roots = self.cfg.batch_output_roots
        if roots and not any(stash_output.startswith(r + "/") for r in roots):
            raise JobError(f"output_path must be under one of {roots}", 403)
        try:
            validate_custom_preset(preset, flags)
        except ValueError as err:
            raise JobError(str(err))
        try:
            files = self.stash.scene_files(scene_id)
        except StashError as err:
            raise JobError(str(err), 404)
        if stash_source not in files:
            raise JobError(f"file_path is not one of scene {scene_id}'s files", 404)
        source = self.map_path(stash_source)
        if not os.path.isfile(source):
            raise JobError(f"source file not visible to the bridge: {source} (check [[paths.map]])", 404)
        output = self.map_path(stash_output)
        with self.lock:
            for j in self.jobs.values():
                if j.state in ACTIVE and j.source == source and j.preset == preset:
                    raise JobError("an identical job is already queued or running", 409, job=j.public())
            job = Job(id=secrets.token_hex(6), scene_id=str(scene_id), stash_source=stash_source, source=source,
                      stash_output=stash_output, output=output, preset=preset, flags=list(flags), client=client,
                      source_bytes=os.path.getsize(source), audio=audio)
            self.jobs[job.id] = job
            self.stats["submitted"] += 1
        self._save()
        log.info("job %s: queued scene %s preset %s (%s) for %s", job.id, scene_id, preset,
                 os.path.basename(source), client)
        self._wake.set()
        return job

    def fetch(self, scene_id: str, stash_source: str) -> dict:
        """Copy a scene's cloud source to the NAS before any job (0.9.0,
        staging.py): previews and LUTs then read the copy, and the job that
        comes later uses it."""
        if not str(scene_id).isdigit() or not stash_source:
            raise JobError("scene_id and file_path are required")
        try:
            files = self.stash.scene_files(scene_id)
        except StashError as err:
            raise JobError(str(err), 404)
        if stash_source not in files:
            raise JobError(f"file_path is not one of scene {scene_id}'s files", 404)
        source = self.map_path(stash_source)
        if not os.path.isfile(source):
            raise JobError(f"source file not visible to the bridge: {source} (check [[paths.map]])", 404)
        try:
            out = self.stager.fetch(source, stash_source, str(scene_id))
        except StageError as err:
            raise JobError(str(err), 409)
        self._save()
        return out

    def fetches(self) -> list[dict]:
        return self.stager.fetch_list() if self.stager.enabled else []

    def cancel(self, job_id: str) -> Job:
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                raise JobError("no such job", 404)
            if job.state == "running":
                self._cancel_requested.add(job.id)
                proc = self.proc
                if proc is not None and proc.poll() is None:
                    log.info("job %s: cancel requested, killing Jasna", job.id)
                    self._kill(proc)
                return job
            if job.state != "queued":
                raise JobError(f"job is already {job.state}", 409)
            job.state, job.finished = "cancelled", time.time()
            self.stats["cancelled"] += 1
        if self.stager.active is not job:   # a copy in progress is stopped and dropped by the stager
            self.stager.release(job)
        self._save()
        log.info("job %s: cancelled while queued", job.id)
        self._notify(job, "cancelled")
        return job

    def retry(self, job_id: str) -> Job:
        """Put a failed or cancelled (stopped / removed) job back on the
        queue, at the end, as a fresh run: same id, source, preset and flags,
        its attempts and acknowledgement cleared so the plugin's Sync tags
        the scene Queued again. Cancelled since 0.10.0 (the queue page's
        Re-queue)."""
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                raise JobError("no such job", 404)
            if job.state not in ("failed", "cancelled"):
                raise JobError(f"job is {job.state}; only failed or cancelled jobs can be queued again", 409)
            was = job.state
            for j in self.jobs.values():
                if j.state in ACTIVE and j.source == job.source and j.preset == job.preset:
                    raise JobError("an identical job is already queued or running", 409, job=j.public())
            if not os.path.isfile(job.source):
                raise JobError(f"source file not visible to the bridge: {job.source}", 404)
            if os.path.exists(job.output):
                # Another job made it since (BUR-144, 2026-11-20: a 99-minute retry
                # of a job redone and ingested ten days earlier, refused at the move).
                raise JobError(f"output already exists: {job.output}; nothing to retry", 409)
            if was == "cancelled":
                job.notes.append("re-queued after: " + (job.error or "cancelled while queued"))
            else:
                job.notes.append(f"retried after: {job.error}" if job.error else "retried")
            job.state, job.started, job.finished, job.duration_s = "queued", None, None, None
            job.exit_code, job.error, job.progress, job.pid, job.head = None, "", None, None, False
            job.attempts, job.ingested, job.output_bytes, job.audio_result = 0, False, None, None
            if not self.stager.ready(job):
                job.staged, job.stage = "", None   # copied again when its turn nears
            job.rank = time.time()   # the end of the queue, like a new submission
            job.created = job.rank
        self._discard_scratch(job)
        self._save()
        log.info("job %s: %s, queued again", job.id, "re-queued after a cancel" if was == "cancelled" else "retried")
        self._notify(job, "retried")
        self._wake.set()
        return job

    def move(self, job_id: str, before: str | None = None, after: str | None = None) -> Job:
        """Put a queued job just before or just after another queued job
        (the queue page's drag). Anchoring on a job, not a position, keeps
        the drop right when the queue changed while the user dragged."""
        if bool(before) == bool(after):
            raise JobError("give one of before or after: the id of another queued job")
        anchor_id = before or after
        with self.lock:
            job, anchor = self.jobs.get(job_id), self.jobs.get(anchor_id)
            if job is None or anchor is None:
                raise JobError("no such job", 404)
            for j in (job, anchor):
                if j.state != "queued":
                    raise JobError(f"job {j.id} is {j.state}; only queued jobs can be moved", 409)
            if job is anchor:
                return job
            order = [j for j in self.queued() if j is not job]
            at = order.index(anchor) + (0 if before else 1)
            order.insert(at, job)
            self._renumber(order)
            for j in order[1:] if order[0].head else order:
                j.head = False   # "back at the head after a pause" holds only while it is first
            position = at + 1
        self._save()
        log.info("job %s: moved to position %d of %d", job.id, position, len(order))
        self._wake.set()
        return job

    @staticmethod
    def _renumber(order: list[Job]) -> None:
        """Ranks 0, 1, 2 ... in the given order: below any submission time,
        so jobs submitted later still go to the end."""
        for i, j in enumerate(order):
            j.rank = float(i)

    def pause(self, stop_running: bool = False) -> dict:
        """Start no more jobs until resume(). With stop_running, also kill
        the running Jasna and put its job back at the head of the queue
        (its progress is lost: Jasna cannot resume a run), so the GPU is
        free for other work at once. Returns the snapshot plus the id of
        the job being stopped, if any."""
        stopping = None
        with self.lock:
            if not self.paused:
                self.paused, self.paused_since = True, time.time()
                log.info("batch queue paused%s", " (stopping the running job)" if stop_running else "")
            job, proc = self.current, self.proc
            if stop_running and job is not None and job.state == "running" and job.id not in self._cancel_requested:
                self._requeue_requested.add(job.id)
                stopping = job.id
                if proc is not None and proc.poll() is None:
                    log.info("job %s: stopping for the pause, re-queued at the head", job.id)
                    self._kill(proc)
                # an adopted job (no proc) is stopped by its watcher thread
        self._save()
        return {**self.snapshot(), "stopping": stopping}

    def resume(self) -> dict:
        with self.lock:
            self.gpu_fault = None
            if self.paused:
                self.paused, self.paused_since = False, None
                log.info("batch queue resumed (%d queued)", len([j for j in self.jobs.values() if j.state == "queued"]))
        self._save()
        self._wake.set()
        return self.snapshot()

    def _requeue(self, job: Job, note: str) -> None:
        """A running job stopped on purpose goes back to the front of the
        queue, as if it had never started."""
        with self.lock:
            job.state, job.started, job.finished, job.duration_s = "queued", None, None, None
            job.exit_code, job.error, job.progress, job.pid, job.head = None, "", None, None, True
            job.attempts = max(0, job.attempts - 1)   # a pause is not a failed attempt
            job.rank = min((j.rank for j in self.jobs.values() if j.state == "queued" and j is not job),
                           default=job.rank) - 1
            job.notes.append(note)
            if self.current is job:
                self.current = None
        self._save()
        log.info("job %s: %s", job.id, note)
        self._notify(job, "requeued")

    def ack(self, job_id: str, result_scene_id: str | None = None) -> Job:
        """The plugin has dealt with a finished job; result_scene_id is the
        new Stash scene when it made one. Repeating an ack is fine (it can
        add the scene id later)."""
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                raise JobError("no such job", 404)
            if job.state in ACTIVE:
                raise JobError(f"job is still {job.state}", 409)
            job.ingested = True
            if result_scene_id:
                job.result_scene_id = str(result_scene_id)
        self._save()
        return job

    def check(self) -> dict:
        """What the plugin's Check Settings task shows: is this bridge able
        to run a batch job right now. Read-only apart from creating the
        scratch directory."""
        cfg = self.cfg
        checks: list[dict] = []

        def add(label: str, ok: bool, detail: str = "") -> None:
            checks.append({"label": label, "ok": bool(ok), "detail": detail})

        binary = cfg.jasna_binary
        add("Jasna binary", bool(binary) and os.path.isfile(binary) and os.access(binary, os.X_OK), binary)
        version = self.sessions.procs.version_string()
        add("Jasna version", bool(version), version or "could not determine (path has no version, --version failed)")
        models: list[str] = []
        weights = os.path.join(os.path.dirname(os.path.abspath(binary)), "model_weights") if binary else ""
        if weights and os.path.isdir(weights):
            try:
                models = sorted(os.listdir(weights))
            except OSError:
                models = []
            add("model_weights", True, f"{len(models)} entries")
            add("LTX model (ltx-restore)", "ltx-restore" in models,
                "present" if "ltx-restore" in models else "missing: an LTX preset would stop at Jasna's download prompt")
        else:
            add("model_weights", False, f"{weights or '?'} not found")
        activation = _activation_file()
        add("Jasna activation", activation is not None,
            activation or "no license.json in Jasna's config dir; supporter models (unet-4x) will be refused")
        try:
            os.makedirs(self.scratch_dir, exist_ok=True)
            free = _free_gb(self.scratch_dir)
            add("scratch dir writable", os.access(self.scratch_dir, os.W_OK), self.scratch_dir)
            add("scratch free space", free is not None and free >= cfg.batch_min_free_gb,
                f"{free} GB free, need {cfg.batch_min_free_gb:g} GB" if free is not None else "unknown")
        except OSError as err:
            add("scratch dir", False, f"{self.scratch_dir}: {err}")
        for root in cfg.batch_output_roots:
            mapped = self.map_path(root)
            add(f"output root {root}", os.path.isdir(mapped) and os.access(mapped, os.W_OK),
                "writable" if os.path.isdir(mapped) and os.access(mapped, os.W_OK) else f"{mapped} not a writable directory")
        if cfg.batch_wrapper:
            try:
                out = subprocess.run([*shlex.split(cfg.batch_wrapper), "--check"], capture_output=True, text=True,
                                     timeout=30, stdin=subprocess.DEVNULL)
                add("batch wrapper", out.returncode == 0, (out.stdout or out.stderr).strip()[:200])
            except (OSError, ValueError, subprocess.SubprocessError) as err:
                add("batch wrapper", False, f"{cfg.batch_wrapper}: {err}")
        ffmpeg, ffprobe = audio_fix.find_tools(cfg.batch_ffmpeg)
        add("ffmpeg + ffprobe (audio fix-up)", bool(ffmpeg and ffprobe),
            f"{ffmpeg}, {ffprobe}" if ffmpeg and ffprobe else "not found; jobs asking for AAC audio keep Jasna's audio")
        gpu = shutil.which("nvidia-smi")
        if gpu:
            try:
                name = subprocess.run([gpu, "--query-gpu=name,memory.used,memory.total", "--format=csv,noheader"],
                                      capture_output=True, text=True, timeout=10).stdout.strip().splitlines()
                add("NVIDIA GPU", bool(name), name[0] if name else "nvidia-smi listed no GPU")
            except (OSError, subprocess.SubprocessError):
                add("NVIDIA GPU", False, "nvidia-smi did not answer")
        else:
            add("NVIDIA GPU", False, "nvidia-smi not found")
        started = time.time()
        ok, detail = self.gpu_probe(cfg.batch_gpu_check_timeout_s)
        add("GPU runs CUDA work", ok, f"1 MiB memset in {time.time() - started:.1f}s"
            + ("" if cfg.batch_gpu_check else "; batch.gpu_check is off, jobs start unchecked") if ok else detail)
        try:
            self.stash.graphql("{ version { version } }")
            add("Stash reachable from the bridge", True, cfg.stash_url)
        except StashError as err:
            add("Stash reachable from the bridge", False, f"{cfg.stash_url}: {err}")
        add("Stash callback", bool(cfg.batch_notify_plugin and cfg.batch_notify_task),
            f"{cfg.batch_notify_plugin} / {cfg.batch_notify_task}" if cfg.batch_notify_task else "off: the plugin's Sync task must be run by hand")
        return {"ok": all(c["ok"] for c in checks), "checks": checks, "jasna_version": version, "models": models,
                **self.snapshot()}

    def log_tail(self, job_id: str, limit: int = 65536) -> str:
        job = self.get(job_id)
        if job is None:
            raise JobError("no such job", 404)
        if not job.log_file:
            return ""
        try:
            size = os.path.getsize(job.log_file)
            with open(job.log_file, "rb") as fh:
                if size > limit:
                    fh.seek(size - limit)
                return fh.read().decode(errors="replace")
        except OSError:
            return ""

    # ----- worker -----
    def _loop(self) -> None:
        while not self._stop.is_set():
            job = None
            if not self.paused:
                job = self._pick(self.queued())   # head-of-queue jobs first, then by submission
            if job is None or not self._acquire_gpu(job):
                self._wake.wait(self.POLL_S)
                self._wake.clear()
                continue
            try:
                if not self._gpu_ok(job):
                    continue
                self._run(job)
            except Exception as err:  # never let the worker die
                log.exception("job %s: unexpected error", job.id)
                self._finish(job, "failed", f"bridge error: {err}")
            finally:
                self.sessions.batch_release()

    def _pick(self, queued: list[Job]) -> Job | None:
        """The job to run next: the first queued one, unless its source is
        still being copied to the NAS (then wait, keeping the queue's order)
        or can't be copied for now (PikPak's budget, a failed copy: then the
        first job after it that needs no copy, or whose copy is ready)."""
        for job in queued:
            if not self.stager.needs(job) or self.stager.ready(job):
                return job
            if not self.stager.blocked(job):
                return None
        return None

    def _acquire_gpu(self, job: Job) -> bool:
        return self.sessions.batch_acquire(job.brief(), self.cfg.batch_grace_s)

    def _gpu_ok(self, job: Job) -> bool:
        """Probe the GPU before giving it a job (gpucheck.py). A GPU that
        fails pauses the queue with the reason, and the job stays first: on
        2026-11-25 a job started into a GPU locked since the end of the one
        before hung for 12 hours."""
        if not self.cfg.batch_gpu_check:
            return True
        ok, detail = self.gpu_probe(self.cfg.batch_gpu_check_timeout_s)
        if ok:
            return True
        with self.lock:
            self.paused, self.paused_since = True, time.time()
            self.gpu_fault = {"at": self.paused_since, "detail": detail, "job": job.id}
        log.error("job %s not started and the batch queue paused: %s. Reboot the host (reset the VM if the "
                  "reboot stalls), then resume the queue.", job.id, detail)
        self._save()
        return False

    def _run(self, job: Job) -> None:
        cfg = self.cfg
        out_tmp = os.path.join(self.scratch_dir, f"{job.id}{OUTPUT_EXT}")
        work = os.path.join(self.scratch_dir, f"work-{job.id}")
        job.log_file = os.path.join(self.log_dir, f"{job.id}.log")
        source = self.stager.input_for(job)   # the staged copy of a cloud source (0.7.0)
        flags = self._jasna_flags(job, [*cfg.jasna_common_flags, *cfg.batch_common_flags, *job.flags], source)
        cmd = [*shlex.split(cfg.batch_wrapper), cfg.jasna_binary,
               "--input", source, "--output", out_tmp, "--working-directory", work,
               *([] if cfg.batch_progress else ["--no-progress"]), *flags]
        with self.lock:
            job.state, job.started, job.attempts, job.head = "running", time.time(), job.attempts + 1, False
            job.command, job.error, job.exit_code, job.progress, job.pid = cmd, "", None, None, None
            job.output_at = None
            job.jasna_version = self.sessions.procs.version_string() if hasattr(self.sessions.procs, "version_string") else ""
            self.current = job
        self._save()
        self._notify(job, "started")
        log.info("job %s: starting (attempt %d): %s", job.id, job.attempts, " ".join(cmd[:5]) + " ...")

        problem = self._preflight(job, out_tmp)
        if problem:
            return self._finish(job, "failed", problem)
        os.makedirs(work, exist_ok=True)
        cwd = cfg.jasna_workdir or os.path.dirname(os.path.abspath(cfg.jasna_binary)) or None
        try:
            with open(job.log_file, "ab", buffering=0) as logfh:
                logfh.write(f"===== {time.strftime('%Y-%m-%d %H:%M:%S')} job {job.id} scene {job.scene_id} "
                            f"preset {job.preset}\n{' '.join(cmd)}\n\n".encode())
                proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=logfh, stderr=subprocess.STDOUT,
                                        start_new_session=True, cwd=cwd)
        except OSError as err:
            return self._finish(job, "failed", f"could not start Jasna: {err}")
        with self.lock:
            self.proc = proc
            job.pid = proc.pid
        self._save()
        deadline = time.monotonic() + cfg.batch_job_timeout_h * 3600 if cfg.batch_job_timeout_h else None
        timed_out = False
        stalled = None
        last_progress = 0.0
        while proc.poll() is None:
            if self._stop.is_set() and cfg.batch_keep_running_on_restart:
                return  # shutdown: Jasna runs on, the record stays "running" with its pid; adopted next start
            if deadline and time.monotonic() > deadline:
                timed_out = True
                log.warning("job %s: over batch.job_timeout_h (%.1fh), killing", job.id, cfg.batch_job_timeout_h)
                self._kill(proc)
                break
            if time.monotonic() - last_progress >= self.PROGRESS_POLL_S:
                last_progress = time.monotonic()
                self._update_progress(job)
                stalled = self._stalled(job)
                if stalled:
                    log.error("job %s: no output for %.0f min (batch.stall_min), killing", job.id, stalled / 60)
                    self._kill(proc)
                    break
            time.sleep(0.5)
        if stalled:
            with self.lock:
                self.proc = None
                self._cancel_requested.discard(job.id)
                self._requeue_requested.discard(job.id)
            return self._fail_stalled(job, stalled, proc.poll() is None, out_tmp, work)
        proc.wait()
        with self.lock:
            self.proc = None
            cancelled = job.id in self._cancel_requested
            requeue = job.id in self._requeue_requested and not cancelled
            self._cancel_requested.discard(job.id)
            self._requeue_requested.discard(job.id)
        job.exit_code = proc.returncode
        shutil.rmtree(work, ignore_errors=True)
        if cancelled:
            self._discard(out_tmp)
            return self._finish(job, "cancelled", "cancelled while running")
        if requeue:
            self._discard(out_tmp)
            return self._requeue(job, "stopped for a pause of the queue; runs first after resume")
        if timed_out:
            self._discard(out_tmp)
            return self._finish(job, "failed", f"killed after batch.job_timeout_h ({cfg.batch_job_timeout_h}h)")
        if self._stop.is_set() and not cfg.batch_keep_running_on_restart:
            return  # shutdown killed it: left as "running" on disk, re-queued at the next start
        if proc.returncode != 0:
            self._discard(out_tmp)
            return self._finish(job, "failed", f"Jasna exited with code {proc.returncode} (see the job log)")
        self._finalize_output(job, out_tmp)

    PROGRESS_POLL_S = 3.0

    def _finalize_output(self, job: Job, out_tmp: str) -> None:
        """Jasna is gone without being killed: move a complete output into
        place, or fail the job."""
        self._update_progress(job)
        if not os.path.isfile(out_tmp) or os.path.getsize(out_tmp) == 0:
            self._discard(out_tmp)
            return self._finish(job, "failed", "Jasna exited but wrote no output file")
        job.output_bytes = os.path.getsize(out_tmp)
        self._fix_output(job, out_tmp)
        job.output_bytes = os.path.getsize(out_tmp)
        if os.path.exists(job.output):
            # The plugin checks this before submitting; a file appearing
            # meanwhile is not ours to replace. Keep the result where a human
            # can find it.
            aside = os.path.join(self.scratch_dir, f"{job.id}-unmoved{OUTPUT_EXT}")
            os.replace(out_tmp, aside)
            return self._finish(job, "failed", f"output already exists: {job.output}; result left at {aside}")
        try:
            os.makedirs(os.path.dirname(job.output), exist_ok=True)
            moved = _move(out_tmp, job.output)
        except OSError as err:
            self._discard(out_tmp)
            return self._finish(job, "failed", f"could not move the output to {job.output}: {err}")
        if not moved:
            return self._finish(job, "failed", f"output copy to {job.output} came up short; result left at {out_tmp}")
        self._finish(job, "done", "")

    RETARGET_FLAG = "--retarget-high-fps"

    RETARGET_VALUES = ("auto", "on", "off")
    # 0.13.0 made the switch a choice (auto|on|off, default auto = halve with
    # LTX) and rejects the bare flag: "expected one argument".
    RETARGET_VALUE_SINCE = (0, 13, 0)

    def _jasna_flags(self, job: Job, flags: list[str], source: str | None = None) -> list[str]:
        """The job's flags with --retarget-high-fps fitted to the Jasna about
        to run. Up to 0.12 it is a bare switch; from 0.13 it takes a value,
        so a bare one (presets, jobs queued before the upgrade) becomes "on".
        When the source only says it is 50-60 fps, Jasna goes by the
        container rate and would keep every other frame of a 29.97 fps file
        (WMVs with 1 ms timestamps read as 59.94): the switch is then left
        out (0.12) or set to "off" (0.13, whose default halves LTX jobs too).
        Without halving Jasna keeps every frame and the source's timing
        (checked on DV-1400.wmv, 2026-11-14)."""
        from .jasna import jasna_version_from_path
        takes_value = (jasna_version_from_path(self.cfg.jasna_binary) or (0, 0, 0)) >= self.RETARGET_VALUE_SINCE
        # pull every --retarget-high-fps [value] out; the last one wins, as in argparse
        rest: list[str] = []
        setting: str | None = None
        i = 0
        while i < len(flags):
            arg = flags[i]
            if arg == self.RETARGET_FLAG:
                if i + 1 < len(flags) and flags[i + 1] in self.RETARGET_VALUES:
                    setting, i = flags[i + 1], i + 2
                else:
                    setting, i = "on", i + 1
                continue
            if arg.startswith(self.RETARGET_FLAG + "="):
                setting = arg.split("=", 1)[1]
            else:
                rest.append(arg)
            i += 1

        def with_setting(value: str | None) -> list[str]:
            if value is None or (not takes_value and value == "off"):
                return rest
            return [*rest, self.RETARGET_FLAG, *([value] if takes_value else [])]

        # 0.12 halves only with the switch; 0.13 also by default ("auto")
        halves = setting in ("on", "auto") or (takes_value and setting is None)
        source = source or job.source
        if not halves or not os.path.isfile(source):
            return with_setting(setting)
        _, ffprobe = audio_fix.find_tools(self.cfg.batch_ffmpeg)
        if not ffprobe:
            return with_setting(setting)
        try:
            wrong = audio_fix.mislabelled_high_rate(source, ffprobe)
        except audio_fix.AudioError as err:
            log.warning("job %s: source frame rate not checked: %s", job.id, err)
            return with_setting(setting)
        if not wrong:
            return with_setting(setting)
        note = (f"{self.RETARGET_FLAG} {'set to off' if takes_value else 'left out'}: the source says "
                f"{wrong[0]:.2f} fps but its frames come at {wrong[1]:.2f} fps, so Jasna would drop every other frame")
        log.info("job %s: %s", job.id, note)
        with self.lock:
            if note not in job.notes:
                job.notes.append(note)
        return with_setting("off")

    def _fix_output(self, job: Job, out_tmp: str) -> None:
        """One stream-copy remux of the finished file when its audio is not
        job.audio (Jasna copies the source stream) or its edit list is
        broken (audio.py). A failure keeps Jasna's file and is noted on the
        job rather than failing it."""
        ffmpeg, ffprobe = audio_fix.find_tools(self.cfg.batch_ffmpeg)
        if not (ffmpeg and ffprobe):
            if job.audio:
                with self.lock:
                    job.notes.append(f"audio left as Jasna wrote it: ffmpeg/ffprobe not found, cannot convert to {job.audio}")
                log.warning("job %s: ffmpeg/ffprobe not found; audio not converted to %s", job.id, job.audio)
            return
        try:
            sd_untagged = audio_fix.bt601_source(self.stager.input_for(job), ffprobe)
        except audio_fix.AudioError as err:
            log.warning("job %s: source colour not checked: %s", job.id, err)
            sd_untagged = False
        try:
            result = audio_fix.fix_output(out_tmp, job.audio, ffmpeg, ffprobe, job.log_file, sd_untagged)
        except audio_fix.AudioError as err:
            log.warning("job %s: output left as Jasna wrote it: %s", job.id, err)
            with self.lock:
                job.notes.append(f"output left as Jasna wrote it (audio/edit list fix-up failed): {err}"[:300])
            return
        if not result:
            return
        with self.lock:
            job.audio_result = result
            if result.get("from"):
                job.notes.append(f"audio {result['from']} -> {result['to']} {result['bitrate']} "
                                 f"({result['channels']}ch, ffmpeg {result['seconds']}s)")
            if result.get("edit_list"):
                job.notes.append(f"edit list rewritten (stream-copy remux, {result['seconds']}s)")
            if result.get("colour"):
                job.notes.append("colour tag BT.709 -> BT.601: the source is BT.601 (Jasna reads every source as BT.709)")
        done = ([f"audio {result['from']} -> {result['to']}"] if result.get("from") else []) + \
            (["edit list rewritten"] if result.get("edit_list") else []) + \
            (["colour tag BT.709 -> BT.601"] if result.get("colour") else [])
        log.info("job %s: output fixed in %.0fs: %s", job.id, result["seconds"], ", ".join(done))

    def _adopt_running(self, job: Job, pid: int) -> None:
        """Watch a Jasna left running by the previous bridge until it exits,
        then finish the job from its output file (the exit code of a
        process that is not our child cannot be read)."""
        out_tmp = os.path.join(self.scratch_dir, f"{job.id}{OUTPUT_EXT}")
        work = os.path.join(self.scratch_dir, f"work-{job.id}")
        while not self.sessions.batch_acquire(job.brief(), 0.0):
            if self._stop.wait(1.0):
                return
        log.info("job %s: adopted running Jasna pid %s", job.id, pid)
        with self.lock:
            self.current = job
        self._save()
        try:
            last_progress = 0.0
            while self._is_job_process(pid, job):
                if self._stop.is_set():
                    return  # another restart: still running, adopted again next time
                if job.id in self._cancel_requested or job.id in self._requeue_requested:
                    log.info("job %s: %s requested on an adopted job, killing pid %s", job.id,
                             "cancel" if job.id in self._cancel_requested else "stop for a pause", pid)
                    for sig in (signal.SIGTERM, signal.SIGKILL):
                        try:
                            os.killpg(pid, sig)
                        except ProcessLookupError:
                            break
                        if not self._is_job_process(pid, job):
                            break
                        time.sleep(5)
                    break
                if time.monotonic() - last_progress >= self.PROGRESS_POLL_S:
                    last_progress = time.monotonic()
                    self._update_progress(job)
                    stalled = self._stalled(job)
                    if stalled:
                        log.error("job %s: no output for %.0f min (batch.stall_min), killing adopted pid %s",
                                  job.id, stalled / 60, pid)
                        for sig in (signal.SIGTERM, signal.SIGKILL):
                            try:
                                os.killpg(pid, sig)
                            except ProcessLookupError:
                                break
                            time.sleep(10 if sig == signal.SIGTERM else 5)
                            if not self._is_job_process(pid, job):
                                break
                        with self.lock:
                            self._cancel_requested.discard(job.id)
                            self._requeue_requested.discard(job.id)
                        return self._fail_stalled(job, stalled, self._is_job_process(pid, job), out_tmp, work)
                time.sleep(1.0)
            with self.lock:
                cancelled = job.id in self._cancel_requested
                requeue = job.id in self._requeue_requested and not cancelled
                self._cancel_requested.discard(job.id)
                self._requeue_requested.discard(job.id)
            shutil.rmtree(work, ignore_errors=True)
            if cancelled:
                self._discard(out_tmp)
                return self._finish(job, "cancelled", "cancelled while running (adopted)")
            if requeue:
                self._discard(out_tmp)
                return self._requeue(job, "stopped for a pause of the queue (adopted); runs first after resume")
            job.notes.append("finished under a restarted bridge; exit code unknown, judged by the output file")
            self._finalize_output(job, out_tmp)
        except Exception as err:
            log.exception("job %s: error while adopted", job.id)
            self._finish(job, "failed", f"bridge error while adopted: {err}")
        finally:
            self.sessions.batch_release()

    def _is_job_process(self, pid: int, job: Job) -> bool:
        """True if `pid` is alive and is this job's Jasna (its command line
        names the job's scratch output), so a reused pid is not mistaken."""
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as fh:
                argv = fh.read().split(b"\0")
        except OSError:
            return False
        out_tmp = os.path.join(self.scratch_dir, f"{job.id}{OUTPUT_EXT}").encode()
        return out_tmp in argv

    def _find_job_pid(self, job: Job) -> int | None:
        """The pid of a Jasna writing this job's scratch output, if one is
        running (a record from an older bridge may lack the pid)."""
        try:
            pids = [int(d) for d in os.listdir("/proc") if d.isdigit()]
        except OSError:
            return None
        for pid in pids:
            if self._is_job_process(pid, job):
                return pid
        return None

    def _update_progress(self, job: Job) -> None:
        """Read Jasna's latest progress-bar line from the job log."""
        if not job.log_file:
            return
        try:
            st = os.stat(job.log_file)
            with self.lock:
                job.output_at = st.st_mtime
            if job.progress and job.progress.get("updated") == st.st_mtime:
                return   # nothing new since the last read
            with open(job.log_file, "rb") as fh:
                if st.st_size > 16384:
                    fh.seek(st.st_size - 16384)
                tail = fh.read().decode(errors="replace")
        except OSError:
            return
        parsed = parse_progress(tail)
        if parsed is not None:
            parsed["updated"] = st.st_mtime
            with self.lock:
                job.progress = parsed

    def _stalled(self, job: Job) -> float | None:
        """Seconds the running job's log has been quiet, once that is over
        batch.stall_min; None while it is not (or the check is off). Jasna's
        progress bar writes every few seconds; the quietest normal stretches
        (model loads, the wrapper reading a large source) take minutes. On
        2026-11-28 a GPU wedge (Xid 38/109) at the start of an LTX compose pass
        left the job hung, writing nothing, for 3 hours."""
        limit = self.cfg.batch_stall_min * 60
        since = job.output_at or job.started
        if not limit or not since:
            return None
        quiet = time.time() - since
        return quiet if quiet > limit else None

    def _fail_stalled(self, job: Job, quiet_s: float, alive: bool, out_tmp: str, work: str) -> None:
        """Fail a job killed for going quiet. A Jasna that will not die (a
        thread stuck in the NVIDIA driver) or a GPU that then fails the probe
        pauses the queue, as the pre-job check would; otherwise the queue goes
        on with the next job."""
        mins = quiet_s / 60
        if alive:
            ok, detail = False, "Jasna would not die after SIGKILL (stuck in the GPU driver)"
        elif self.cfg.batch_gpu_check:
            ok, detail = self.gpu_probe(self.cfg.batch_gpu_check_timeout_s)
        else:
            ok, detail = True, ""
        if not ok:
            with self.lock:
                self.paused, self.paused_since = True, time.time()
                self.gpu_fault = {"at": self.paused_since, "job": job.id,
                                  "detail": f"job {job.id} stalled ({mins:.0f} min without output): {detail}"}
            log.error("batch queue paused after the stall of job %s: %s. Reboot the host (reset the VM if the "
                      "reboot stalls), then resume the queue.", job.id, detail)
        self._discard(out_tmp)
        if not alive:
            shutil.rmtree(work, ignore_errors=True)
        error = f"stalled: no output for {mins:.0f} min (batch.stall_min), killed"
        if not ok:
            error += f"; {detail}; queue paused, reboot the host"
        self._finish(job, "failed", error)

    def _preflight(self, job: Job, out_tmp: str) -> str:
        cfg = self.cfg
        if not os.path.isfile(job.source):
            return f"source file is gone: {job.source}"
        if os.path.exists(job.output):
            # Made by another job since this one was queued; the move would refuse it after the whole run.
            return f"output already exists: {job.output}; not run"
        try:
            os.makedirs(self.scratch_dir, exist_ok=True)
        except OSError as err:
            return f"scratch dir {self.scratch_dir}: {err}"
        need = max(cfg.batch_min_free_gb, 2 * (job.source_bytes or 0) / 1e9)
        free = _free_gb(self.scratch_dir)
        if free is not None and free < need:
            return f"only {free:.1f} GB free on scratch {self.scratch_dir}; need {need:.1f} GB"
        out_dir = os.path.dirname(job.output)
        probe = out_dir
        while probe and not os.path.isdir(probe):
            probe = os.path.dirname(probe)
        if not probe:
            return f"output volume for {out_dir} does not exist"
        free = _free_gb(probe)
        if free is not None and free < need:
            return f"only {free:.1f} GB free under {probe} for the output; need {need:.1f} GB"
        self._discard(out_tmp)
        return ""

    def _finish(self, job: Job, state: str, error: str) -> None:
        with self.lock:
            job.state, job.finished, job.error = state, time.time(), error
            if job.started:
                job.duration_s = round(job.finished - job.started, 1)
            if self.current is job:
                self.current = None
            key = {"done": "completed", "failed": "failed", "cancelled": "cancelled"}[state]
            self.stats[key] += 1
        if state in ("done", "cancelled"):
            self.stager.release(job)   # a failed job's copy waits for a Retry (staging.py sweep)
        self._save()
        if state == "done":
            log.info("job %s: done in %.0fs, %s (%.2f GB)", job.id, job.duration_s or 0, job.output,
                     (job.output_bytes or 0) / 1e9)
        else:
            log.warning("job %s: %s: %s", job.id, state, error)
        self._notify(job, state)

    def _notify(self, job: Job, event: str) -> None:
        """Run the plugin's Sync task in Stash so the scene's status tag
        follows the job; a failure here is logged and the plugin's own task
        catches up later."""
        if not self.cfg.batch_notify_plugin or not self.cfg.batch_notify_task:
            return
        try:
            self.stash.run_plugin_task(self.cfg.batch_notify_plugin, self.cfg.batch_notify_task,
                                       {"job_id": job.id, "event": event})
        except StashError as err:
            with self.lock:
                self.stats["notify_failures"] += 1
            log.warning("job %s: could not run Stash task %s/%s: %s", job.id, self.cfg.batch_notify_plugin,
                        self.cfg.batch_notify_task, err)

    def _discard_scratch(self, job: Job) -> None:
        self._discard(os.path.join(self.scratch_dir, f"{job.id}{OUTPUT_EXT}"))
        shutil.rmtree(os.path.join(self.scratch_dir, f"work-{job.id}"), ignore_errors=True)

    @staticmethod
    def _discard(path: str) -> None:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        except OSError as err:
            log.warning("could not remove %s: %s", path, err)

    @staticmethod
    def _kill(proc: subprocess.Popen) -> None:
        for sig, wait in ((signal.SIGTERM, 10), (signal.SIGKILL, 5)):
            try:
                os.killpg(proc.pid, sig)
            except ProcessLookupError:
                return
            try:
                proc.wait(timeout=wait)
                return
            except subprocess.TimeoutExpired:
                continue


_PERCENT_RE = re.compile(r"(\d{1,3})%")
_ETA_RE = re.compile(r"<\s*(\d+):(\d{2})(?::(\d{2}))?")
_RATE_RE = re.compile(r"([\d.]+)\s*(frames?/s|fps|it/s|s/it|steps?/s|s/step)")
# "LTX 4/4 compose:  33%|..." -> pass 4 of 4, stage "compose" (Jasna 0.11.3)
_PASS_RE = re.compile(r"(\d+)\s*/\s*(\d+)\s+([A-Za-z][\w-]*)")
# tqdm postfix Jasna adds on multi-pass runs: whole-run time remaining
_RUN_LEFT_RE = re.compile(r"run\s+(?:(\d+):)?(\d+):(\d{2})\s+left")


def _hms(h: str | None, m: str, s: str) -> int:
    return int(h or 0) * 3600 + int(m) * 60 + int(s)


def parse_progress(text: str) -> dict | None:
    """The last progress-bar update in a chunk of Jasna's output. tqdm
    rewrites its line with carriage returns, so the chunk is split on both
    CR and LF and the last piece with a percentage wins. Returns
    {"percent", "eta_s", "rate", "detail", "label", "pass", "passes", "stage",
    "run_left_s"} or None when there is none. percent and eta_s are for the
    current pass (the bar restarts per pass: an LTX run is "LTX 1/4 scan",
    "2/4 encode", "3/4 denoise", "4/4 compose"); run_left_s is Jasna's own
    whole-run estimate from the bar's postfix, when it prints one."""
    for piece in reversed(re.split(r"[\r\n]+", text)):
        m = _PERCENT_RE.search(piece)
        if not m or "%" not in piece:
            continue
        percent = min(100, int(m.group(1)))
        eta = _ETA_RE.search(piece)
        eta_s = None
        if eta:
            h, mnt, sec = eta.groups()
            eta_s = _hms(h, mnt, sec) if sec is not None else _hms(None, h, mnt)
        rate = _RATE_RE.search(piece)
        detail = piece[m.end():].strip(" |,")
        label = piece[:m.start()].split("|")[0].strip(" :|\t")   # drop a bar drawn before the percent
        passes = _PASS_RE.search(label)
        run_left = _RUN_LEFT_RE.search(piece)
        return {"percent": percent, "eta_s": eta_s, "rate": rate.group(0) if rate else None,
                "detail": detail[:120], "label": label[:60] or None,
                "pass": int(passes.group(1)) if passes else None,
                "passes": int(passes.group(2)) if passes else None,
                "stage": passes.group(3) if passes else None,
                "run_left_s": _hms(*run_left.groups()) if run_left else None}
    return None


def _activation_file() -> str | None:
    from .jasna import jasna_license_candidates
    for path in jasna_license_candidates():
        if os.path.isfile(path):
            return path
    return None


def _free_gb(path: str) -> float | None:
    try:
        st = os.statvfs(path)
    except OSError:
        return None
    return round(st.f_bavail * st.f_frsize / 1e9, 1)


def _move(src: str, dst: str) -> bool:
    """Move a finished output into place. Same volume: a rename. Otherwise a
    copy to a temporary name beside the destination, a size check, then a
    rename, so a reader never sees a half-written file at the final name."""
    try:
        os.rename(src, dst)
        return True
    except OSError:
        pass
    tmp = dst + ".part"
    shutil.copyfile(src, tmp)
    if os.path.getsize(tmp) != os.path.getsize(src):
        os.remove(tmp)
        return False
    os.replace(tmp, dst)
    os.remove(src)
    return True
