# pikpak_meter

Where PikPak's monthly download quota goes. Standalone tools, not part of the bridge.

- `nas_meter.py` runs on the NAS (192.168.11.102) next to the rclone mount. Every 5 s it reads the mount's RC (`core/stats` and `core/transferred`) and records how many bytes each file downloaded from PikPak. Reads served from the VFS cache are not counted. Server-side moves and copies (pikpak: to pikpak:, as in jav-scout's accepts and jasna-batch's cloud archive) are not counted either: rclone lists them at full size, but they cost no quota (tested 2026-12-08).
- `client_sampler.py` runs on debeast as a systemd user service (`pikpak-sampler.service`). Every second it records which processes have files under `/mnt/pikpak` open, and which service each belongs to: Stash (with the plugin, if any), the Jasna bridge, the WhisperJAV agent, or manual. Jasna's binary makes itself non-dumpable, which hides its fds even from its own user, so for a process like that, files under the mount named in its arguments (`--input`) count as open.
  Since bridge 0.7.0 a Jasna job's PikPak source is copied to the NAS through the mount's RC before the job, so no process here holds it. While a copy runs, the bridge names it in `~/.cache/stash-jasna-bridge/batch/staging.json` (`--staging-file`), and the sampler records it as the bridge's (`jasna-bridge`, detail `staged copy`).
- `report.py` (on debeast) pulls the NAS rows over ssh and credits each download to the processes that had the file open at that moment. Downloads under `_review/` that nobody on debeast had open came through the NAS http view, so they are jav-scout's.

```
python3 tools/pikpak_meter/report.py --since 7d       # or 12h, or 2026-12-01
```

## What PikPak bills

PikPak's own counter (jav-scout's quota meter, `vip/v1/quantity/list`) is the only true total. It moves within ~20 s of a read. Measured 2026-12-08 against the per-file numbers here:

- a sequential 500 MB read: rclone counted 535 MB, PikPak billed 577 MB (+8%);
- 20 scattered 1 MB reads (seeks): rclone counted 713 MB, PikPak billed 1,500 MB (2.1x rclone, 75x the data used), with `--vfs-read-chunk-size 32M --buffer-size 32M`.

So seek-heavy readers (Stash previews and covers, jav-scout reviews) cost PikPak about twice what this meter shows for them, and that difference never shows up per file. rclone's own `core/stats` bytes are no check either: they include server-side moves and drop when rclone prunes old transfers.

## Install

NAS (no linger and no sudo there, so crontab with a `flock` keep-alive):

```
mkdir -p ~/pikpak-meter && cp nas_meter.py ~/pikpak-meter/
L='flock -n $HOME/pikpak-meter/.lock python3 $HOME/pikpak-meter/nas_meter.py --db $HOME/pikpak-meter/meter.db run --serve 0.0.0.0:8794 >> $HOME/pikpak-meter/meter.log 2>&1'
(crontab -l; echo "@reboot $L"; echo "*/5 * * * * $L") | crontab -
```

The RC login comes from `~/.config/rclone/rc.env`, the `rclone-pikpak` unit's EnvironmentFile.

debeast:

```
cp tools/pikpak_meter/pikpak-sampler.service ~/.config/systemd/user/
systemctl --user daemon-reload && systemctl --user enable --now pikpak-sampler
```

The sampler's database is `~/.local/state/pikpak-meter/sampler.db`.

## jav-scout's Usage tab

Both services also answer over HTTP for jav-scout's Usage tab (0.70): the NAS meter with `run --serve 0.0.0.0:8794` (per-minute downloads and the RC counter), and the sampler with `--serve 0.0.0.0:8793` (its sessions). Every call needs `Authorization: Bearer <token>`, with the token read from `~/.config/pikpak-meter/token` (mode 600, the same on both machines). jav-scout's `.env` has the same value as `PIKPAK_METER_TOKEN`. The crontab line and `pikpak-sampler.service` already pass `--serve`.

When restarting the NAS meter by hand, don't `pkill -f` a pattern that also appears in your own ssh command line, or it kills the session. Start it from a script file instead.

Tests: `python3 -m unittest -v tests.test_pikpak_meter`
