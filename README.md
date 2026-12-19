# stash-jasna-bridge

A small stdlib-only Python service that sits between the Stash
[jasna-switch](https://github.com/org0ne/stash-plugins/tree/main/plugins/jasna-switch)
plugin and an unmodified `jasna --stream` process. It adds what Jasna's
stream server lacks: session ownership, idle timeout, auth, one exposed
origin, and (optionally) process supervision with named presets.

```
Browser (Stash UI + jasna-switch)
   |  /jasna/... same origin as Stash when reverse-proxied
   v
Bridge  (this, 127.0.0.1:8770 or LAN)     owns sessions, policy, the process
   |
Jasna --stream --no-browser --stream-port 8765 [preset flags]
```

Status: all four phases of the bridge plan are in: sessions and process
supervision (A), reverse-proxy deployment (B), the segment cache (C) and
preset selection with custom presets (D), plus splicing of Jasna's render
passes into one continuous timeline.

## Install

Python 3.11+ (tomllib), no packages. On the Jasna host:

```sh
git clone <this repo> ~/Projects/stash-jasna-bridge
cd ~/Projects/stash-jasna-bridge
python3 -m jasna_bridge install --stash-url http://127.0.0.1:9999
```

`install` finds the Jasna binary, writes `bridge.toml` and a systemd **user**
unit, enables linger, starts it, and prints the two steps it cannot do for
you: the firewall rule (needs sudo) and the reverse-proxy `/jasna` location.
No license goes in `bridge.toml`. With Jasna 0.10 the bridge reads the
supporter email and key from Jasna's own store (Linux `~/.config/jasna`,
Windows `%LOCALAPPDATA%\jasna`, macOS `~/Library/Application Support/jasna`;
`jasna.license_file` overrides) and passes them at launch. Jasna 0.11 dropped
those flags for a per-machine activation it keeps itself: activate once with
`jasna --license-code CODE` (online) or `jasna --machine-key` plus
`jasna --activation-key KEY`, and the bridge passes nothing. The bridge tells
the versions apart by the version in the binary's path (`jasna-linux-nvidia-0.11.1/`),
or by asking `jasna --help` when the path has none. Then:

```sh
python3 -m jasna_bridge doctor      # pass/fail check of the whole path; exits 1 on a failure
```

Reverse-proxy snippets (NPM, nginx, Caddy, Cloudflare Tunnel):
`deploy/reverse-proxy.md`. Firewall: `deploy/nftables-jasna.conf`. In Stash,
install the **Jasna Switch** plugin; it auto-detects the bridge at
`<stash-origin>/jasna`, so no plugin settings are needed.

### Manual

```sh
cp bridge.toml.example bridge.toml   # edit; chmod 600 if it holds a token
python3 -m jasna_bridge -c bridge.toml [-v]
```

Tests (fake Stash + fake Jasna, ~20s): `python3 -m unittest -v tests.test_bridge`

## API (what the plugin calls)

All paths are also accepted under `server.path_prefix` (default `/jasna`).

| Method | Path | Purpose |
|---|---|---|
| POST | `/session` | `{scene_id, time?, preset?, flags?, force?}` → `{token, playlist_path, reused, cold, switched, ready_seconds, heartbeat_seconds, duration}`; **409** `{error:"busy", reason, scene_id, idle_seconds, takeover_available, ...}` when someone else owns Jasna. `flags` (a list of Jasna CLI tokens) makes `preset` a custom preset, see below |
| POST | `/session/{token}/heartbeat` | `{time, paused}` every ~30s while ON; **410** once the session is gone |
| DELETE | `/session/{token}` | toggle OFF / scene change |
| POST | `/session/{token}/end` | same, for `navigator.sendBeacon` on `pagehide` |
| GET | `/session` | current owner, lingering stream, stats |
| GET | `/hls/{token}/stream.m3u8` | Jasna's VOD manifest, only for the live token |
| GET | `/hls/{token}/seg_NNNNN.ts` | segment proxied from Jasna (blocks while it renders) |
| GET | `/presets` | preset names, default, currently running, warm, `custom_allowed` |
| GET | `/options` | Jasna's options for the jasna-batch plugin's preset builder: `{version, groups: [{title, options: [{flag, kind, choices?, metavar?, default?, number?, help}]}]}`, parsed from `jasna --help` of `jasna.binary` (read once per binary file, so a new Jasna in place is read again). `kind`: `bool` (`--x` / `--no-x`), `choice`, `value`, `flag` (bare switch). **503** when the help cannot be read |
| GET | `/health` | Jasna reachable/streaming/managed/pid/warm + session snapshot; `gpu` = whole-GPU util %, VRAM and a short util history from nvidia-smi (`[gpu]`), or null |
| POST | `/jobs` | `{scene_id, file_path, output_path, preset, flags}` → **201** `{job, position}`; **409** when the same file+preset is already queued or running; **403** outside `batch.output_roots`. Batch jobs, see below |
| GET | `/jobs[?state=queued,running&unacknowledged=1]` | job list |
| GET / DELETE | `/jobs/{id}` | one job / cancel it (a running one is killed) |
| POST | `/jobs/{id}/move` | `{"before": "<job id>"}` or `{"after": "<job id>"}`: put a queued job next to another queued job → `{job, queued}` (the new order); **409** when either is not queued. Persisted |
| POST | `/jobs/{id}/retry` | put a failed or cancelled (stopped / removed; 0.10.0) job back at the end of the queue as a fresh run (same id; attempts, error and `ingested` cleared; the plugin's *Sync* is run with event `retried`) → `{job, position}`; **409** when it is not failed or cancelled, its output already exists, or an identical job is queued or running |
| POST | `/jobs/{id}/ack` | the plugin has ingested the result; optional body `{"scene_id"}` = the Stash scene made from the output (`result_scene_id`, which the queue page links a done job to) |
| GET | `/jobs/{id}/log` | tail of Jasna's output for the job (text) |
| GET | `/fetches` | every NAS copy of a cloud source, fetched ahead or a queued job's (0.9.0) |
| POST | `/fetches` | copy a scene's cloud source to the NAS now, before its job (0.9.0) |
| GET | `/batch`, `/batch/check` | queue snapshot (`paused`, `paused_since`, `running`, `queued`, ...) / environment checks for the plugin's *Check settings* task |
| POST | `/batch/pause` | start no more jobs; body `{"stop_running": true}` also kills the running Jasna and puts its job back at the head of the queue (progress lost) so the GPU is free at once. Persisted: a restarted bridge stays paused |
| POST | `/batch/resume` | start jobs again (a job stopped by a pause runs first) |
| GET | `/queue[?nodes=name = /jasna; name2 = /jasna-3060]` | the queue as a page for a phone or desktop browser: per bridge node its GPU load sparkline, status, Pause / Pause now / Resume, running job, queued jobs with Remove and each source's duration, dragged by their position number to reorder them (mouse or touch) or sent to the front with *Top*; the last finished ones of all nodes with their log; refreshes every 5s. `nodes` lists the bridges to show (same-origin reverse-proxy paths, or absolute URLs whose `cors_origins` allow this origin); without it the page shows the bridge serving it |

The browser never sends filesystem paths: the bridge resolves `scene_id`
through Stash GraphQL (`findScene { files { path } }`) and applies the
optional `[[paths.map]]` rewrites.

## Behaviour

- **Ownership.** One session at a time. A second `POST /session` gets 409
  while the owner is alive. The token is the credential for heartbeat, end
  and HLS routes, so a stale tab cannot pull the new owner's segments.
- **Takeover.** A 409 reports `takeover_available: true` once the current
  owner has not been *watching* for `session.takeover_idle_s` (20s):
  no segment fetch and no unpaused heartbeat in that time, so a paused tab
  qualifies even though its heartbeats keep it from being idle-released. A
  `POST /session` with `force: true` then pre-empts that owner (a
  fresh, playing owner is never forced out). This is how a viewer reclaims
  Jasna from a paused or background tab without waiting out the full idle
  timeout.
- **Segment cache** (`[cache]`, on by default). Every segment the bridge
  proxies is written to `cache.dir` under a key of (file path, preset flags,
  Jasna version), LRU-evicted at `cache.max_gb`. A repeat request for a
  segment is served from disk (`X-Bridge-Cache: hit`), so backward seeks and
  OFF/ON near the same spot never touch the GPU. Jasna's manifest is kept
  per stream; once every segment it lists is on disk the stream is
  *complete* and the next session for it is served entirely from cache
  (`cached: true` in the `/session` reply, `from_cache` in the snapshot)
  without opening Jasna at all. A miss on such a session (eviction made a
  hole) opens Jasna on demand for that file. `/health` reports the cache
  under `cache`. Each stream's `meta.json` records the source file's size
  and mtime; if the file at that path changes (re-encoded, replaced) its
  cached segments are dropped at the next session (`source_changed`).
- **Seams.** Jasna's segments do not sit on its playlist's fixed 4s grid
  (measured on 0.10.0): segment files are cut every 120 frames and at scene
  changes, so which source range lands under `seg_NNNNN.ts` drifts by
  seconds over a pass, while the PTS inside stay honest (source time +
  1.4s). Two adjacent segments from different render passes therefore
  overlap or gap by a few seconds. hls.js copes with that after a seek but
  not on a *contiguous* fragment: it shifts the overlapping video frames
  and resets the audio, so the picture runs seconds behind the sound. The
  bridge reads every segment's real PTS span (`jasna_bridge/mpegts.py`)
  and splices on the fly: a sequential segment that does not meet the one
  just served is re-stamped (PTS/DTS/PCR shifted, header bytes only, ~3ms,
  nothing re-encoded) so the player sees one continuous timeline, the new
  pass's lead-in audio is trimmed, and the shift is kept for the rest of
  the run (`X-Bridge-Offset`, `seams_restamped` in the session stats).
  At an overlap the viewer sees those seconds once more, in sync, instead
  of a desync; at a gap a few seconds are skipped instead of stalling; the player clock then runs ahead of file time by that much until
  the next seek. The cache keeps Jasna's original bytes and is always
  served first: a join between two cached passes is spliced like any
  other, rather than re-rendered (which would cancel Jasna's current pass
  and make a new seam). An hls.js retry of the segment it just got keeps
  the current shift. A seek is placed by real PTS, so it resets the shift.
- **Re-timed playlist.** Jasna's playlist calls every segment 4.000s, but
  its segments are 120 frames (4.004s at 29.97fps) and anything from 0.5s to
  7s at scene cuts, so within a pass the content drifts seconds away from
  the slot its name implies (-3.5s after 85 segments, measured 2026-10-12).
  hls.js pins the *first* fragment it loads to that fragment's playlist
  position and places the rest by timestamp, so a session that starts on a
  cached mid-pass segment ran the whole time with the picture that far from
  the clock, and subtitles (keyed to the clock) with it. The bridge records
  where every cached segment's video starts (`spans` in `meta.json`) and
  serves the playlist with those entries moved to their real positions;
  unknown segments stay on the nominal grid, which is where a fresh Jasna
  pass starts them (`X-Bridge-Retimed`). A native HLS player (Safari) keeps
  the playlist grid as its clock for segments rendered live after the
  playlist was fetched, so there a residual drift remains until Jasna's
  segments are regular.
- **Lead-in audio.** The first segment of every Jasna pass starts its
  video exactly on its 4s slot but carries 1.4-8s of audio from before that
  (ffmpeg `-ss` with `-c:a copy` keeps audio from the preceding keyframe).
  Players anchor the stream's clock to the earliest sample of the first
  fragment they load, so left in, the picture ran that many seconds behind
  the clock for the whole session: subtitles early by a different amount
  after every toggle or seek, and a toggle landing a few seconds before where
  it left off (measured 2026-10-12: 7.9s with hls.js 1.7.2). The bridge drops
  audio that precedes a segment's first video frame on the way out
  (`X-Bridge-Audio-Trimmed`, `/health` `audio_leads_trimmed`); the cache
  keeps Jasna's original bytes.
- **Partial segments.** Jasna's stream server hands a segment file out as
  soon as it exists, and ffmpeg writes it through a 32 KiB buffer, so a read
  at the live edge of a pass (or of the file a killed ffmpeg left behind) can
  be short: a whole number of 32 KiB blocks, its last frame cut off, and a
  hole before the next segment. That was the strobing / frozen picture seen
  on 2026-10-06, 10-08, 10-09 and 10-11 (the bridge logged each as a -3.3s
  "seam"). The bridge now treats a body that is empty, not a whole number of
  TS packets, or exactly a block multiple as unfinished, re-reads it every
  0.3s for up to 45s (503 if it never completes or the viewer seeks away),
  never caches a partial, and drops any it finds in the cache at startup.
  `/health` counts `partial_reads` and `cache.partials_dropped`.
- **Stall recovery.** Two failures are watched for. If Jasna stops
  answering `/status` at all (a wedged HTTP server), the reaper restarts it
  after two missed probes, or after one while a segment fetch is waiting on
  it (a healthy Jasna answers `/status` at once even with many segment
  requests parked). If `/status` still answers but the render pass
  goes quiet - no segment served to an active, *playing* session for
  `session.pipeline_stall_s` (180s) though it keeps asking - that is a
  pipeline stall (seen 2026-09-09 on a long file), and the reaper restarts
  Jasna and re-opens on the same token too. A paused tab pulls no segments,
  so it never counts as a stall. Keep the timeout above what one
  `--max-clip-size` clip takes to restore: a healthy pass goes quiet that
  long mid-clip (45s fired twice on 2026-09-30), and every restart mid-pass
  is a seam for the viewer.
- **Seek spacing.** Every seek that reaches Jasna starts a render pass, and
  Jasna 0.10.0 can deadlock at a pass start (reproduced 2026-10-07: bursts
  of rapid seeks hang the whole process, `/status` included, within some
  20-70 pass starts). A cache miss that would make Jasna seek is held until
  `session.seek_spacing_s` (1.5s) has passed since the last one; if the
  player asks for another segment meanwhile (it scrubbed on), the held
  request gets 503 and Jasna never sees it. A lone seek and sequential
  playback are not delayed. `/health` counts `seeks_forwarded` and
  `seeks_coalesced`.
- **Idle.** A session is released after `session.heartbeat_idle_s` (90s)
  without a heartbeat *or* a segment fetch. A released owner's next
  heartbeat gets 410 and the plugin drops back to the Stash source.
- **Linger.** After release the Jasna stream stays open for
  `session.stream_linger_s` (120s); a new session for the same file and
  preset reuses it (`reused: true`, ~0.02s instead of a cold `/open`).
  Then the stream is closed (`DELETE /open` on Jasna 0.11, `POST /stop` on
  0.10). A different file pre-empts a lingering stream immediately.
- **Adoption.** On start, a stream Jasna already has open (started by
  hand, or left by a previous bridge) is tracked as lingering, so it is
  reused or closed rather than leaked.
- **Process (managed mode).** With `jasna.manage_process = true` the bridge
  spawns Jasna with `common_flags + presets.<name>.flags`, waits for
  `/status`, restarts it on a preset change (only when no session is
  active), restarts it after a crash on the next request, and terminates it
  `process_idle_minutes` after the last stream closed. `prewarm_path` opens
  a clip once after each start so TensorRT engine caches exist.
- **Custom presets (managed mode, opt-in).** With `jasna.custom_presets =
  true`, `POST /session` may carry `flags: ["--cq", "30", ...]` next to a
  `preset` name of the client's choosing (this is what the plugin's *Custom
  presets* setting sends). The bridge validates the pair (a 1-40 character
  name that does not collide with a configured preset; up to 64 string
  tokens, none from a denylist: `--stream`, `--stream-port`,
  `--stream-segment-duration`, `--no-browser`, `--input`, `--output`,
  `--output-pattern`, `--working-directory`, `--segments`,
  `--license-email`, `--license-key`, `--post-export-*`, `--benchmark*`,
  `--help`, `--version`), then treats it like a configured preset for that
  and later sessions: `common_flags + flags`, restart on change, its own
  cache key. Re-sending a name with different flags restarts Jasna on the
  new flags. Custom presets are never listed by `/presets` (the plugin
  keeps that list) and do not survive a bridge restart. Off by default:
  anyone who can create a session then chooses Jasna's launch flags.
- **Batch jobs (opt-in, managed mode).** With `batch.enabled = true` the
  bridge also runs offline restorations for the Stash
  [jasna-batch](https://github.com/org0ne/stash-plugins/tree/main/plugins/jasna-batch)
  plugin: `POST /jobs` names a scene, one of its files, the preset's flags
  (validated like a custom preset) and where the finished `.mp4` must land.
  Jobs run one at a time in submission order. A job waits until no live
  session is active or being prepared and `batch.grace_s` has passed since
  the last one ended, then closes any lingering stream, stops the stream
  Jasna (VRAM) and runs `jasna --input <file> --output <scratch>/<id>.mp4
  --working-directory <scratch>/work-<id> --no-progress common_flags
  batch.common_flags flags`. While it runs, `POST /session` answers 409
  `{"reason": "batch", "job": {...}}` (the plugin shows `JASNA: BATCH`) and
  `/health` reports the job under `batch.running` / `batch_job`. On exit 0
  the output is moved to its final path (copy + rename across volumes, so
  the final name never holds a half-written file); a non-zero exit, an
  empty output, a timeout (`batch.job_timeout_h`) or a file that appeared
  at the destination meanwhile fails the job with the reason in its record
  and Jasna's output in `GET /jobs/{id}/log`. Every state change runs the
  plugin's *Sync jobs* task in Stash (`batch.notify_plugin` /
  `notify_task`), which moves the scene's status tag and ingests finished
  jobs; a job stays listed as unacknowledged until the plugin `ack`s it.
  The queue is persisted to `<scratch>/jobs.json`: a bridge restart keeps
  it, and a job that was running is re-queued (partial output discarded)
  up to `batch.max_attempts` times. Free space on scratch and on the output
  volume is checked before each run (`batch.min_free_gb`, and twice the
  source size), and a job whose output file already exists (made by
  another job since it was queued) fails at once, without running. Jasna's interactive prompts are never answered: a preset
  naming a model that is not downloaded fails at Jasna's download prompt,
  which `GET /batch/check` (and the plugin's *Check settings*) warns about
  for LTX.
- **Wrapping Jasna.** `batch.wrapper` is a command put in front of Jasna's
  in every job, for work that must happen on the job's GPU turn. It gets
  Jasna's whole command line and must end up exec'ing it; cancel, pause,
  timeouts, adoption after a restart and removal of the working directory
  treat it as Jasna. `<wrapper> --check` is run by `GET /batch/check`, and
  `/batch` reports `wrapper` so the plugin can route around nodes without
  one. jasna-batch's `jasna_batch_upscale.py` uses this for `--pre-upscale`.
- **Pausing a node.** `POST /batch/pause` holds the queue: the running
  job finishes and no other starts, until `POST /batch/resume`. With
  `{"stop_running": true}` the running Jasna is killed as well and its
  job goes back to the head of the queue (`head: true`, attempt not
  counted, scratch discarded; Jasna cannot resume a run, so its progress
  is lost), which frees the GPU for other work within seconds. An adopted
  job (running from before a restart) is stopped the same way. The flag
  is in the state file, so a restart keeps the pause; `/health` and
  `/batch` report `paused` / `paused_since`, the plugin's *Sync* is run
  with event `requeued`, and the jasna-batch plugin sends new jobs to
  another node while this one is paused. The `/queue` page has the
  buttons, one set per node.
- **GPU check before every job.** `nvidia-smi` only reads driver
  counters and can keep answering after the GPU has locked up: on
  2026-11-25 the RTX 4090 hit Xid 38 as one LTX job ended, the driver's
  RC watchdog reported "GPU is probably locked!" from then on, and the
  next job was started into the dead card and hung in the kernel for 12
  hours. So before handing the GPU to a job the bridge runs a small probe
  (`gpucheck.py`, the CUDA driver API via ctypes, about 0.3 s): create a
  context, set 1 MiB of device memory, wait for the GPU. A probe that
  fails, or takes longer than `batch.gpu_check_timeout_s` (30 s), pauses
  the queue instead: the job stays first and is not counted as an
  attempt, the reason is in the log, in `/health` and `/batch` as
  `gpu_fault` (kept across a restart with the pause), and on the `/queue`
  page. The probe runs in its own process, so a probe stuck in the
  kernel only strands itself. A locked GPU needs a reboot (on a VM, reset
  it from the host if the reboot stalls on the NVIDIA driver's shutdown);
  *Resume* clears the fault. `/batch/check` runs the same probe.
  `batch.gpu_check = false` turns it off.
- **Stalled jobs.** Jasna's progress bar writes to the job log every few
  seconds, so a log that stays quiet means a hung job: on 2026-11-28 the
  4090 wedged (Xid 38/109) as an LTX job's compose pass began, and the job
  sat for 3 hours writing nothing, its LTX worker a zombie with a thread
  stuck in the driver. A running job (adopted ones too) whose log gets no
  new output for `batch.stall_min` minutes (30; 0 turns it off) is killed
  and failed with "stalled: no output for N min". If Jasna will not die,
  or the GPU probe then fails, the queue is paused with `gpu_fault` as the
  pre-job check would; otherwise the next job starts. While a job runs,
  `GET /jobs` reports `quiet_s` (seconds since the log was last written)
  and `progress.updated` is the log's last write, not the last poll, so the
  `/queue` page shows "no output for ..." once a job has been quiet for
  5 minutes.
- **Staging cloud sources (0.7.0).** PikPak bills every byte it sends,
  including what the NAS's rclone mount asks for and then drops. On
  2026-12-09 a Jasna job reading an uncached source through the mount cost
  5-14 % over the file's size, and one whose source Stash's previews had
  left cached in pieces cost 5-9 GB more; a whole-file copy through the
  mount's RC cost exactly the file's size. So with `batch.stage_dir` set, a
  job whose source is under `stage_mount`'s folder is copied first
  (`operations/copyfile`, an RC job, into `<stage_dir>/<job id>/`) and
  Jasna reads the copy; the job's `source` stays the cloud path, so the
  plugin sees no change, and a manual `.lut.json` beside the source goes
  along. The stager copies one file at a time, for the next
  `stage_ahead` + 1 queued cloud jobs, so the next source is usually ready
  when the GPU frees. A job waits for its copy (the queue keeps its
  order); before each copy the stager asks `budget_url` (jav-scout's
  `GET /api/pikpak/budget`), and while PikPak's downloads run ahead of the
  month's pace, or less quota is left than the file, no copy starts and
  the worker runs the first queued job that needs none. A failed copy is
  tried again 10 minutes later, and the job fails after 3. The copy is
  deleted when its job is done or cancelled, and `stage_keep_failed_h`
  (24) after a failure (a Retry within that time reuses it). `GET /jobs`
  shows each job's `stage` (`waiting`, `copying` with bytes, `ready`,
  `held` or `error` with `why`), the `/queue` page says so under the job,
  and `/health`'s batch snapshot carries the last budget reading. While a
  copy runs, `<scratch_dir>/staging.json` names it, so the PikPak meter's
  sampler credits the download to the bridge.
- **Fetching ahead** (0.9.0). `POST /fetches` (`{"scene_id", "file_path"}`,
  the Stash path as for `/jobs`) copies a cloud source to
  `<stage_dir>/f-<key>/` before any job exists, so jav-scout's Jasna tab
  (through jasna-batch 0.28's `fetch` mode) can preview and measure the
  file, and save a manual `.lut.json` beside the copy, without reading
  PikPak again. A fetch is someone's request: it goes before job copies and
  waits only for a quota smaller than the file or a full staging folder,
  not for the month's pace. A job queued for that source claims the copy,
  sidecars and all, instead of copying again (while the fetch runs, the job
  waits for it); the copy is deleted when a job that read it is done, and
  `fetch_keep_h` (168) after its last use otherwise (a cancelled or failed
  job gives its claim back). Asking again for a source that has a copy, a
  fetch's or a queued job's own, answers that copy. `GET /fetches` lists
  every copy (`source`, `stash_source`, `scene_id`, `state` queued, held,
  copying, ready or error with `why`, `bytes`, `total`, `path` once ready,
  `by` fetch or job, `jobs`). Fetches are kept in
  `<scratch_dir>/fetches.json` across restarts.
- **Queue order.** Jobs run lowest `rank` first; a job's rank is its
  submission time until `POST /jobs/{id}/move` (the `/queue` page's
  drag) renumbers the queued jobs 0, 1, 2 ..., so later submissions still
  go to the end. A job stopped by *Pause now* gets a rank below every
  queued job. A state file from before 0.6.0 (no ranks) keeps its old
  order: head-of-queue jobs first, then by submission.
- **Output fix-up (audio, edit list, colour tag).** Every finished file is
  probed on scratch before the move and repaired with one stream-copy
  ffmpeg pass (`-c:v copy`, `-map_metadata 0`, `+faststart`) when any of
  these applies.
  *Audio:* Jasna copies the source's audio stream, so an MP3 or AC3
  source becomes an MP4 with MP3 or AC3 audio, which browsers will not
  play; a job submitted with `audio: "aac"` (the plugin's *Audio codec*
  setting, default) gets any other audio re-encoded to AAC at 96 kbit/s
  per channel. *Edit list:* Jasna 0.11.3 sometimes writes a video edit
  list whose media_time is off the first keyframe (it carries over the
  source's start delay), and players that honour it show the video a
  constant ~100 ms off the audio; ffprobe warns about it ("Missing key
  frame while searching for timestamp" / "Cannot find an index entry
  before timestamp") in a fraction of a second, and the remux writes a
  clean one. *Colour tag:* Jasna up to 0.13.0 reads every source as BT.709, whatever
  its tag, and tags its output BT.709, while the pixels keep the source's
  values, so players show the restores of BT.601 (SD) sources warm and red.
  Jasna 0.13.1 (measured 2026-12-13) honours the tag, reads an untagged
  source as BT.601 at 576 lines or less, and tags its output to match, so
  this step finds nothing to do on it. When the
  source is BT.601 (tagged `smpte170m`/`bt470bg` at any size since 0.8.2,
  or untagged and 576 lines or less since 0.8.3, was under 720) and the output says BT.709, the tag is
  rewritten to BT.601 (`h264_metadata`/`hevc_metadata`/`av1_metadata` and
  the container's tags; no pixel changes). An upscale preset's 720p
  intermediate keeps the source's matrix and tag, and Jasna's output of
  it says BT.709 too, so it is re-tagged the same way. The
  job records `audio_result` (`edit_list`, `colour`, `seconds`, and
  `from`/`to` when the audio changed) and a note per fix; a file that
  needs none is left byte-identical. A failed fix-up keeps Jasna's
  file and notes why. `batch.ffmpeg` names the binary when it is not on
  PATH; `GET /batch/check` reports it.
- **`--retarget-high-fps` and mislabelled frame rates.** Jasna goes by
  the container's frame rate, and with this flag keeps every other frame
  of a 50-60 fps source. WMVs with 1 ms timestamps (and some others) say
  59.94 fps while their frames come at 29.97, so Jasna would halve them.
  Before a job starts, the bridge measures the rate of the first two
  minutes of the source's packets; when the container says 47 fps or more
  but the frames come at under two thirds of that, the flag is left out
  of the command and the job gets a note. Without it Jasna keeps every
  frame and the source's timing.
  Jasna 0.13.0 made the flag a choice (`auto|on|off`, default `auto`:
  halve LTX jobs) and rejects it bare. For 0.13 and later (by the
  version in the binary's path) the bridge turns a bare flag, from a
  preset or a job queued before the upgrade, into `--retarget-high-fps
  on`, and a mislabelled source gets `--retarget-high-fps off`, even
  with no flag, because `auto` would halve it.
- **Progress and restarts.** Jobs run with Jasna's progress bar on
  (`batch.progress`); the bridge reads its last update from the job log
  every 3s and reports `progress: {percent, eta_s, rate, pass, passes,
  stage, run_left_s}` on the job. percent and eta_s are for the current
  pass (Jasna 0.11.3 labels its bars "LTX 1/4 scan", "2/4 encode", "3/4
  denoise", "4/4 compose", and the bar restarts for each); run_left_s is
  Jasna's own whole-run estimate from the bar's postfix. The `/queue` page
  draws one bar segment per pass (finished ones full, the current one at
  its percent) with the stage name and both estimates. A bridge restart
  does not lose a
  running job: with `batch.keep_running_on_restart` (default) the bridge
  leaves Jasna running on shutdown and the next bridge adopts it by pid
  (found through `/proc` when the record has none), holds the GPU for it,
  and finishes from the output file when it exits (the exit code of a
  process that is not a child cannot be read, so the job notes say so).
  This needs `KillMode=process` in the unit, as
  `deploy/stash-jasna-bridge.service` and `install` write it; with
  `KillMode=mixed` systemd kills Jasna with the bridge and the job is
  re-queued instead.
- **Auth.** `none`, `token` (Authorization: Bearer / X-Bridge-Token on
  `/session`, `/presets`), or `stash_cookie` (the browser's Stash cookie is
  forwarded to Stash GraphQL and cached for `cache_s`). Token-in-path
  routes need no extra auth. Jasna itself binds 0.0.0.0 unauthenticated:
  firewall 8765 to localhost or the bridge's auth is decorative.
- **CORS.** Only for origins in `server.cors_origins` (plain-HTTP Stash on
  another origin). Under the Stash domain nothing is needed.

## Measured (preset rfdetr-v6-large + unet-4x, RTX 4090)

| case | toggle → first frame |
|---|---|
| stream already open for this file (warm `/open`) | ~6s |
| ON after OFF within linger (`reused`) | ~6.5s, `/session` 0.02s |
| switch to another file (`switched`, `/open` 10.8s) | ~16s |

Most of the remaining time is Jasna rendering the first segment; the
plugin now passes `startPosition` to hls.js so segment 0 is no longer
fetched for nothing.

## License

MIT. See [LICENSE](LICENSE). Jasna itself is a separate program (AGPL) that
this service only talks to over HTTP; nothing from it is bundled here.
