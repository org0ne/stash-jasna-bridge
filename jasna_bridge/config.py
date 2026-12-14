"""TOML config loading with defaults. See bridge.toml.example."""
from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass, field


@dataclass
class Preset:
    name: str
    flags: list[str] = field(default_factory=list)
    description: str = ""


@dataclass
class Config:
    # [server]
    host: str = "127.0.0.1"
    port: int = 8770
    # Stripped from incoming request paths when present, so the bridge can sit
    # under a reverse-proxy location like /jasna/ without rewrite rules.
    path_prefix: str = "/jasna"
    # Origins allowed to call the bridge cross-origin (plain-HTTP Stash on
    # another origin, or a dev setup). "*" allows any origin. Same-origin
    # deployments (bridge under the Stash domain) need nothing here.
    cors_origins: list[str] = field(default_factory=list)

    # [stash]
    stash_url: str = "http://127.0.0.1:9999"
    stash_api_key: str = ""
    # [[paths.map]]: (stash_root, jasna_root) prefix rewrites, first match wins.
    path_map: list[tuple[str, str]] = field(default_factory=list)

    # [jasna]
    jasna_url: str = "http://127.0.0.1:8765"
    manage_process: bool = False
    jasna_binary: str = ""
    jasna_workdir: str = ""  # cwd for the spawned process; default: the binary's directory
    jasna_log_file: str = ""  # append Jasna's stdout/stderr here (managed only); empty = inherit
    jasna_stream_port: int = 8765
    jasna_common_flags: list[str] = field(default_factory=list)
    # Jasna persists the supporter license at ~/.config/jasna/license.json;
    # the bridge reads it and passes --license-email/--license-key so the key
    # need not be duplicated in this file. Set a path to override, or put the
    # flags in common_flags to take precedence. "" = the default location.
    jasna_license_file: str = ""
    jasna_start_timeout_s: float = 180.0
    jasna_open_timeout_s: float = 60.0
    process_idle_minutes: float = 15.0
    prewarm_path: str = ""
    default_preset: str = "default"
    # Let POST /session carry ad-hoc flags (the plugin's "Custom presets"
    # setting). Managed mode only. Off by default: it lets any client that can
    # create a session choose Jasna's launch flags (see CUSTOM_FLAG_DENYLIST).
    custom_presets: bool = False

    # [presets.<name>]
    presets: dict[str, Preset] = field(default_factory=dict)
    # Ad-hoc presets registered at runtime from /session {preset, flags} when
    # custom_presets is on. Keyed by the client-chosen name; never listed by
    # /presets (the plugin owns that list) and never persisted.
    custom: dict[str, Preset] = field(default_factory=dict)

    # [session]
    heartbeat_idle_s: float = 90.0
    stream_linger_s: float = 120.0
    reaper_interval_s: float = 5.0
    takeover_idle_s: float = 20.0   # a forced request may pre-empt an owner not watching (paused or silent) this long
    # Active+playing session, Jasna answering /status but no segment served for
    # this long -> restart. Was 45s; a healthy pass goes quiet that long while
    # it restores one --max-clip-size 180 clip (seen 2026-09-30), and every
    # false restart puts a seam in the viewer's timeline.
    pipeline_stall_s: float = 180.0
    # Minimum time between seeks forwarded to Jasna. Every seek starts a render
    # pass and Jasna 0.10.0 can deadlock at a pass start (reproduced
    # 2026-10-07: bursts of rapid seeks hang it within ~20-70 pass starts), so
    # a scrub's intermediate positions are dropped rather than rendered.
    # 0 forwards every seek at once.
    seek_spacing_s: float = 1.5

    # [auth]
    auth_mode: str = "none"  # none | token | stash_cookie
    auth_token: str = ""
    auth_cache_s: float = 300.0

    # [cache]
    cache_enabled: bool = True
    cache_dir: str = ""          # default: ~/.cache/stash-jasna-bridge/segments
    cache_max_gb: float = 5.0
    cache_version: str = ""      # cache-key salt; default: parsed from jasna.binary path, else "v0"

    # [batch]: offline `jasna --input --output` jobs queued by the Stash
    # jasna-batch plugin. One job at a time, on the same GPU as the stream,
    # so a running job holds the GPU and POST /session answers 409 "batch"
    # until it is done. Needs manage_process (the binary path, and the
    # stream process must be stoppable to free VRAM).
    batch_enabled: bool = False
    batch_scratch_dir: str = ""      # default: ~/.cache/stash-jasna-bridge/batch; Jasna writes here, the
                                     # finished file is then moved to the job's output path
    batch_state_file: str = ""       # default: <scratch_dir>/jobs.json
    batch_min_free_gb: float = 20.0  # refuse to start a job with less free space on scratch or the output volume
    batch_grace_s: float = 120.0     # wait this long after the last live session ends before taking the GPU
    batch_job_timeout_h: float = 0.0 # kill a job running longer than this; 0 = no limit
    batch_common_flags: list[str] = field(default_factory=list)  # added to every batch run after jasna.common_flags
    batch_wrapper: str = ""          # command put in front of Jasna's in batch runs; it must end up running Jasna
    batch_output_roots: list[str] = field(default_factory=list)  # Stash-side prefixes an output path must be under; [] = any
    batch_notify_plugin: str = "jasna-batch"   # Stash plugin whose task is run on every job state change
    batch_notify_task: str = "Sync jobs"       # ("" disables the callback; the plugin's own Sync task sweeps instead)
    batch_keep_jobs: int = 200       # finished jobs kept in the state file (oldest acknowledged ones dropped first)
    batch_max_attempts: int = 2      # a job interrupted by a bridge restart is re-queued this many times
    batch_progress: bool = True      # let Jasna print its progress bar into the job log and report percent/ETA
    batch_keep_running_on_restart: bool = True  # a bridge stop leaves the running Jasna alone; the next bridge
                                     # start adopts it (needs KillMode=process in the unit)
    batch_ffmpeg: str = ""           # ffmpeg for the audio fix-up of finished outputs (audio.py); blank: on PATH
    batch_gpu_check: bool = True     # run a small CUDA probe before every job; a GPU that fails it pauses the queue
    batch_gpu_check_timeout_s: float = 30.0   # (gpucheck.py) how long the probe may take
    batch_stall_min: float = 30.0    # a job whose log gets no output for this long is killed and failed; 0 = never
    # Staging (0.7.0, staging.py): a job whose source is under stage_mount's
    # folder gets a whole-file copy through the mount's rclone RC into
    # stage_dir first, and Jasna reads that. Blank stage_dir: off.
    batch_stage_dir: str = ""        # where the bridge sees the copies, e.g. /storage/pool/Downloads/jasna-staging
    batch_stage_dir_nas: str = ""    # the same folder as the NAS's rclone sees it; blank: the same path
    batch_stage_mount: str = "/mnt/pikpak = pikpak:"   # where the bridge sees the remote = the remote's name on the RC
    batch_stage_rc_url: str = ""     # the mount's rclone RC, e.g. http://192.168.11.102:5572
    batch_stage_rc_credentials: str = ""   # env file with RCLONE_RC_USER / RCLONE_RC_PASS
    batch_stage_ahead: int = 1       # copies kept ready beyond the next job's
    batch_stage_keep_failed_h: float = 24.0   # a failed job's copy is kept this long for a Retry
    batch_fetch_keep_h: float = 168.0   # 0.9.0: a copy fetched ahead (POST /fetches) no job uses is kept this long
    batch_budget_url: str = ""       # jav-scout's GET /api/pikpak/budget; copies wait while it says so. Blank: never

    # [gpu]: whole-GPU load sampled with nvidia-smi for the queue page's
    # sparkline (gpu.py). Off automatically where nvidia-smi is missing.
    gpu_sample: bool = True
    gpu_sample_seconds: float = 3.0
    gpu_history: int = 100           # samples kept (100 x 3 s = 5 min)
    gpu_nvidia_smi_bin: str = ""     # blank: found on PATH

    def preset(self, name: str) -> Preset:
        """Configured preset or a registered custom one; KeyError if neither."""
        try:
            return self.presets[name]
        except KeyError:
            return self.custom[name]

    def has_preset(self, name: str) -> bool:
        return name in self.presets or name in self.custom


# Flags a custom preset may not set: they would take the process out from
# under the bridge (stream mode, port, browser), change what the bridge does
# with the output (batch input/output, post-export hooks, benchmarks), or
# invalidate the segment cache's fixed-4s assumption. Everything else
# (models, thresholds, clip sizes, codec, LUT, ...) is fair game.
CUSTOM_FLAG_DENYLIST = frozenset({
    "-h", "--help", "--version", "--benchmark", "--benchmark-filter", "--benchmark-video",
    "--input", "--output", "--output-pattern", "--working-directory", "--segments",
    "--stream", "--stream-port", "--stream-segment-duration", "--no-browser",
    "--license-email", "--license-key",
    "--post-export-action", "--post-export-command", "--post-export-video-command",
})
CUSTOM_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._+-]{0,39}$")
CUSTOM_MAX_FLAGS = 64
CUSTOM_MAX_FLAG_LEN = 512


def validate_custom_preset(name, flags) -> Preset:
    """Check a /session {preset, flags} pair and return the Preset. Raises
    ValueError with a message fit for a 400 response."""
    if not isinstance(name, str) or not CUSTOM_NAME_RE.match(name):
        raise ValueError("custom preset name must be 1-40 characters: letters, digits, space, . _ + -")
    if not isinstance(flags, list) or not flags:
        raise ValueError("custom preset flags must be a non-empty list of strings")
    if len(flags) > CUSTOM_MAX_FLAGS:
        raise ValueError(f"custom preset has too many flags (max {CUSTOM_MAX_FLAGS})")
    out: list[str] = []
    for f in flags:
        if not isinstance(f, str) or not f.strip():
            raise ValueError("custom preset flags must be non-empty strings")
        if len(f) > CUSTOM_MAX_FLAG_LEN or any(ord(c) < 32 for c in f):
            raise ValueError("custom preset flag is too long or contains control characters")
        f = f.strip()
        # "--flag=value" and "--flag" both count as the flag itself.
        head = f.split("=", 1)[0] if f.startswith("-") else ""
        if head in CUSTOM_FLAG_DENYLIST:
            raise ValueError(f"flag {head} is not allowed in a custom preset")
        out.append(f)
    if not out[0].startswith("-"):
        raise ValueError(f"custom preset flags must start with a flag, not {out[0]!r}")
    return Preset(name, out, "custom")


def map_path(cfg: Config, path: str) -> str:
    """A Stash-side path as Jasna sees it ([[paths.map]], first match wins)."""
    for stash_root, jasna_root in cfg.path_map:
        if path.startswith(stash_root):
            return jasna_root + path[len(stash_root):]
    return path


def _get(table: dict, key: str, default):
    value = table.get(key, default)
    if default is not None and value is not None and not isinstance(value, type(default)):
        # allow int where float expected
        if isinstance(default, float) and isinstance(value, int):
            return float(value)
        raise ValueError(f"config key {key!r}: expected {type(default).__name__}, got {type(value).__name__}")
    return value


def from_dict(data: dict) -> Config:
    cfg = Config()
    server = data.get("server", {})
    cfg.host = _get(server, "host", cfg.host)
    cfg.port = _get(server, "port", cfg.port)
    cfg.path_prefix = _get(server, "path_prefix", cfg.path_prefix).rstrip("/")
    cfg.cors_origins = list(_get(server, "cors_origins", []))

    stash = data.get("stash", {})
    cfg.stash_url = _get(stash, "url", cfg.stash_url).rstrip("/")
    cfg.stash_api_key = _get(stash, "api_key", cfg.stash_api_key)

    paths = data.get("paths", {})
    for entry in paths.get("map", []):
        cfg.path_map.append((entry["stash"], entry["jasna"]))

    jasna = data.get("jasna", {})
    cfg.jasna_url = _get(jasna, "url", cfg.jasna_url).rstrip("/")
    cfg.manage_process = _get(jasna, "manage_process", cfg.manage_process)
    cfg.jasna_binary = _get(jasna, "binary", cfg.jasna_binary)
    cfg.jasna_workdir = _get(jasna, "workdir", cfg.jasna_workdir)
    cfg.jasna_log_file = _get(jasna, "log_file", cfg.jasna_log_file)
    cfg.jasna_stream_port = _get(jasna, "stream_port", cfg.jasna_stream_port)
    cfg.jasna_common_flags = list(_get(jasna, "common_flags", []))
    cfg.jasna_license_file = _get(jasna, "license_file", cfg.jasna_license_file)
    cfg.jasna_start_timeout_s = _get(jasna, "start_timeout_s", cfg.jasna_start_timeout_s)
    cfg.jasna_open_timeout_s = _get(jasna, "open_timeout_s", cfg.jasna_open_timeout_s)
    cfg.process_idle_minutes = _get(jasna, "process_idle_minutes", cfg.process_idle_minutes)
    cfg.prewarm_path = _get(jasna, "prewarm_path", cfg.prewarm_path)
    cfg.default_preset = _get(jasna, "default_preset", cfg.default_preset)
    cfg.custom_presets = _get(jasna, "custom_presets", cfg.custom_presets)

    for name, table in data.get("presets", {}).items():
        if not isinstance(table, dict):
            raise ValueError(f"[presets.{name}] must be a table")
        cfg.presets[name] = Preset(name, list(table.get("flags", [])), table.get("description", ""))
    if not cfg.presets:
        cfg.presets["default"] = Preset("default", [], "Jasna defaults")
    if cfg.default_preset not in cfg.presets:
        raise ValueError(f"default_preset {cfg.default_preset!r} is not a defined preset")

    session = data.get("session", {})
    cfg.heartbeat_idle_s = _get(session, "heartbeat_idle_s", cfg.heartbeat_idle_s)
    cfg.stream_linger_s = _get(session, "stream_linger_s", cfg.stream_linger_s)
    cfg.reaper_interval_s = _get(session, "reaper_interval_s", cfg.reaper_interval_s)
    cfg.takeover_idle_s = _get(session, "takeover_idle_s", cfg.takeover_idle_s)
    cfg.pipeline_stall_s = _get(session, "pipeline_stall_s", cfg.pipeline_stall_s)
    cfg.seek_spacing_s = _get(session, "seek_spacing_s", cfg.seek_spacing_s)

    auth = data.get("auth", {})
    cfg.auth_mode = _get(auth, "mode", cfg.auth_mode)
    if cfg.auth_mode not in ("none", "token", "stash_cookie"):
        raise ValueError(f"auth.mode must be none, token or stash_cookie, not {cfg.auth_mode!r}")
    cfg.auth_token = _get(auth, "token", cfg.auth_token)
    if cfg.auth_mode == "token" and not cfg.auth_token:
        raise ValueError("auth.mode = token requires auth.token")
    cfg.auth_cache_s = _get(auth, "cache_s", cfg.auth_cache_s)

    cache = data.get("cache", {})
    cfg.cache_enabled = _get(cache, "enabled", cfg.cache_enabled)
    cfg.cache_dir = _get(cache, "dir", cfg.cache_dir)
    cfg.cache_max_gb = _get(cache, "max_gb", cfg.cache_max_gb)
    cfg.cache_version = _get(cache, "version", cfg.cache_version)

    batch = data.get("batch", {})
    cfg.batch_enabled = _get(batch, "enabled", cfg.batch_enabled)
    cfg.batch_scratch_dir = _get(batch, "scratch_dir", cfg.batch_scratch_dir)
    cfg.batch_state_file = _get(batch, "state_file", cfg.batch_state_file)
    cfg.batch_min_free_gb = _get(batch, "min_free_gb", cfg.batch_min_free_gb)
    cfg.batch_grace_s = _get(batch, "grace_s", cfg.batch_grace_s)
    cfg.batch_job_timeout_h = _get(batch, "job_timeout_h", cfg.batch_job_timeout_h)
    cfg.batch_common_flags = list(_get(batch, "common_flags", []))
    cfg.batch_wrapper = _get(batch, "wrapper", cfg.batch_wrapper)
    cfg.batch_output_roots = [str(r).rstrip("/") for r in _get(batch, "output_roots", []) if str(r).strip()]
    cfg.batch_notify_plugin = _get(batch, "notify_plugin", cfg.batch_notify_plugin)
    cfg.batch_notify_task = _get(batch, "notify_task", cfg.batch_notify_task)
    cfg.batch_keep_jobs = _get(batch, "keep_jobs", cfg.batch_keep_jobs)
    cfg.batch_max_attempts = _get(batch, "max_attempts", cfg.batch_max_attempts)
    cfg.batch_progress = _get(batch, "progress", cfg.batch_progress)
    cfg.batch_keep_running_on_restart = _get(batch, "keep_running_on_restart", cfg.batch_keep_running_on_restart)
    cfg.batch_ffmpeg = _get(batch, "ffmpeg", cfg.batch_ffmpeg)
    cfg.batch_gpu_check = _get(batch, "gpu_check", cfg.batch_gpu_check)
    cfg.batch_gpu_check_timeout_s = _get(batch, "gpu_check_timeout_s", cfg.batch_gpu_check_timeout_s)
    cfg.batch_stall_min = _get(batch, "stall_min", cfg.batch_stall_min)
    cfg.batch_stage_dir = _get(batch, "stage_dir", cfg.batch_stage_dir)
    cfg.batch_stage_dir_nas = _get(batch, "stage_dir_nas", cfg.batch_stage_dir_nas)
    cfg.batch_stage_mount = _get(batch, "stage_mount", cfg.batch_stage_mount)
    cfg.batch_stage_rc_url = _get(batch, "stage_rc_url", cfg.batch_stage_rc_url)
    cfg.batch_stage_rc_credentials = _get(batch, "stage_rc_credentials", cfg.batch_stage_rc_credentials)
    cfg.batch_stage_ahead = _get(batch, "stage_ahead", cfg.batch_stage_ahead)
    cfg.batch_stage_keep_failed_h = _get(batch, "stage_keep_failed_h", cfg.batch_stage_keep_failed_h)
    cfg.batch_fetch_keep_h = _get(batch, "fetch_keep_h", cfg.batch_fetch_keep_h)
    cfg.batch_budget_url = _get(batch, "budget_url", cfg.batch_budget_url)
    gpu = data.get("gpu", {})
    cfg.gpu_sample = _get(gpu, "sample", cfg.gpu_sample)
    cfg.gpu_sample_seconds = _get(gpu, "sample_seconds", cfg.gpu_sample_seconds)
    cfg.gpu_history = _get(gpu, "history", cfg.gpu_history)
    cfg.gpu_nvidia_smi_bin = _get(gpu, "nvidia_smi_bin", cfg.gpu_nvidia_smi_bin)
    if cfg.batch_enabled and not cfg.manage_process:
        raise ValueError("batch.enabled = true requires jasna.manage_process = true (and jasna.binary)")
    for f in cfg.batch_common_flags:
        head = f.split("=", 1)[0] if f.startswith("-") else ""
        if head in CUSTOM_FLAG_DENYLIST:
            raise ValueError(f"batch.common_flags may not contain {head} (the bridge sets input/output itself)")

    if cfg.manage_process and not cfg.jasna_binary:
        raise ValueError("jasna.manage_process = true requires jasna.binary")
    return cfg


def load(path: str) -> Config:
    with open(path, "rb") as fh:
        return from_dict(tomllib.load(fh))
