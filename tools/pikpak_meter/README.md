# pikpak_meter

Where PikPak's monthly download quota goes. Standalone tools, not part of the bridge.

- `nas_meter.py` runs on the NAS (192.168.11.102) next to the rclone mount. Every 5 s it reads the mount's RC (`core/stats` and `core/transferred`) and records how many bytes each file downloaded from PikPak. Reads served from the VFS cache are not counted, so this is what the quota sees.
- `client_sampler.py` runs on debeast as a systemd user service (`pikpak-sampler.service`). Every second it records which processes have files under `/mnt/pikpak` open, and which service each belongs to: Stash (with the plugin, if any), the Jasna bridge, the WhisperJAV agent, or manual.
- `report.py` (on debeast) pulls the NAS rows over ssh and credits each download to the processes that had the file open at that moment. Downloads under `_review/` that nobody on debeast had open came through the NAS http view, so they are jav-scout's.

```
python3 tools/pikpak_meter/report.py --since 7d       # or 12h, or 2026-12-01
```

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
