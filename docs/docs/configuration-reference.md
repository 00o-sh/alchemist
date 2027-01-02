---
title: Configuration Reference
description: Full configuration reference for Alchemist.
---

Default config file location:

- Linux/macOS: `~/.config/alchemist/config.toml`
- Linux/macOS with XDG: `$XDG_CONFIG_HOME/alchemist/config.toml`
- Windows: `%APPDATA%\Alchemist\config.toml`
- Override: `ALCHEMIST_CONFIG_PATH`

Docker images set `ALCHEMIST_CONFIG_PATH=/app/config/config.toml`.
That is the path inside the container. With a volume such as
`/data/alchemist/config:/app/config`, the same file is stored on
the Docker host at `/data/alchemist/config/config.toml`.

## `[appearance]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `active_theme_id` | string | optional | Saved web UI color theme/profile identifier |

## `[updates]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `channel` | string | `"stable"` | Release channel checked by the About dialog and background update task. Valid values: `stable`, `rc`, `nightly` |
| `auto_check` | bool | `true` | Check the configured channel in the background while the server is running |
| `check_interval_hours` | int | `24` | Update-check cache interval. Must be between 1 and 168 hours |

Only direct Linux/macOS binary installs are eligible for in-app replacement.
Docker, Homebrew, AUR, Windows, and source builds return package-manager or
manual update guidance instead.

## `[transcode]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `queue_order` | string | `added` | Which queued file of the same priority goes first: `added` (oldest), `biggest_savings` (the one likely to free the most space) or `unwatched_first` (films and shows that nobody played in the last 12 months, the biggest savings first; needs `[integrations.tautulli]`, and goes by the folder name of the film or show) |
| `leave_watched_shows` | bool | `false` | Leave shows alone of which somebody played an episode in the last 12 months. They wait in the queue, whatever their priority, until this is off or a year has passed. Files of which it is not known yet wait as well, usually a minute. Needs `[integrations.tautulli]`, and goes by the folder name of the show |
| `leave_watched_movies` | bool | `false` | The same for films that somebody played in the last 12 months |
| `size_reduction_threshold` | float | `0.3` | Minimum predicted size reduction required before a transcode is worth doing |
| `min_bpp_threshold` | float | `0.1` | Minimum bits-per-pixel threshold used by the planner to decide whether a file is already efficiently compressed |
| `min_file_size_mb` | int | `50` | Skip files smaller than this size |
| `concurrent_jobs` | int | `1` | Files encoded at the same time (64 at most), before engine-mode overrides. Others get ready meanwhile, and encoded files are joined, checked and saved without holding up the next encode. In `balanced` mode, one file per disk at a time |
| `threads` | int | `0` | CPU thread count per job; `0` means automatic |
| `quality_profile` | string | `"balanced"` | Quality/speed tradeoff preset |
| `output_codec` | string | `"av1"` | Target codec: `av1`, `hevc`, or `h264` |
| `allow_fallback` | bool | `true` | Allow codec fallback when the requested codec is unavailable |
| `hdr_mode` | string | `"preserve"` | Preserve HDR metadata or tonemap to SDR |
| `dolby_vision` | string | `"skip"` | Films with Dolby Vision: `skip` leaves them alone, `keep` converts them to AV1 in MKV and carries Dolby Vision over (as profile 10; the extra picture layer of a profile 7 Blu-ray is not kept; films that cannot keep it are left alone), `hdr10` converts them and keeps only the HDR10 (or HLG, SDR) picture. Profile 5 has no such picture and is never converted. Without effect on other profiles when `hdr_mode` is `tonemap` |
| `tonemap_algorithm` | string | `"hable"` | HDR tonemapping algorithm |
| `tonemap_peak` | float | `1000.0` | Tonemap peak luminance target |
| `tonemap_desat` | float | `0.2` | Tonemap desaturation factor |
| `subtitle_mode` | string | `"copy"` | Subtitle handling: `copy`, `burn`, `extract`, or `none`. `extract` writes text tracks (SRT, ASS, VTT) as sidecar files and keeps image tracks (DVD, PGS) inside the output; an MP4 output that cannot hold them is skipped |

## `[transcode.stream_rules]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `strip_audio_by_title` | list | `[]` | Remove audio tracks whose title contains any configured case-insensitive substring |
| `keep_audio_languages` | list | `[]` | Keep only audio tracks with matching ISO 639-2 language tags; untagged tracks are kept |
| `keep_only_default_audio` | bool | `false` | Keep only the default audio track after other filters run |
| `keep_subtitle_languages` | list | `[]` | When subtitles are copied, keep only subtitle tracks with matching ISO 639-2 language tags; untagged tracks are kept. Empty keeps every track |
| `keep_forced_subtitles` | bool | `true` | With `keep_subtitle_languages` set, also keep forced subtitle tracks whatever their language |

## `[hardware]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `preferred_vendor` | string | `auto` | Pin hardware selection to `nvidia`, `intel`, `amd`, `apple`, or `cpu` |
| `device_path` | string | optional | Explicit render node such as `/dev/dri/renderD128` on Linux |
| `allow_cpu_fallback` | bool | `true` | Allow fallback to CPU when no supported GPU path succeeds |
| `cpu_preset` | string | `"medium"` | CPU encoder speed/quality preset |
| `allow_cpu_encoding` | bool | `true` | Allow software encoding at all |
| `cpu_lane_jobs` | int | `0` | Films encoded on the processor while the GPU works through its own. The settings page goes up to 8. Needs `allow_cpu_encoding` |
| `cpu_lane_preset` | int | `8` | SVT-AV1 preset for those films; lower is slower and smaller |
| `cpu_lane_crf` | int | optional | CRF for those films. Unset follows the quality profile |

## `[scanner]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `directories` | list | `[]` | Library directories to scan |
| `watch_enabled` | bool | `false` | Enable realtime watch behavior for configured directories |
| `extra_watch_dirs` | list | `[]` | Extra watch objects with `path` and `is_recursive` |
| `exclude_paths` | list | `[]` | Files and folders to leave alone. A full path covers everything below it; a bare name covers every file or folder called that, ignoring case, with `*` and `?` as wildcards |

## `[notifications]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `enabled` | bool | `false` | Whether the old `webhook_url` and `discord_webhook` settings send anything. Each entry in `targets` has its own `enabled` |
| `allow_local_notifications` | bool | `false` | Allow notification targets to point at local/private network addresses. Off by default for SSRF safety |
| `daily_summary_time_local` | string | `"09:00"` | Global local-time send window for daily summary notifications |
| `quiet_hours_enabled` | bool | `false` | Suppress non-critical notifications inside the configured local-time quiet-hours window |
| `quiet_hours_start_local` | string | `"22:00"` | Quiet-hours start time in `HH:MM` local time |
| `quiet_hours_end_local` | string | `"08:00"` | Quiet-hours end time in `HH:MM` local time |
| `targets` | list | `[]` | Notification target objects with `name`, `target_type`, `config_json`, `events`, and `enabled` |

Supported `target_type` values and required `config_json`
keys:

| Target | Required `config_json` |
|--------|------------------------|
| `discord_webhook` | `webhook_url` |
| `discord_bot` | `bot_token`, `channel_id` |
| `gotify` | `server_url`, `app_token` |
| `ntfy` | `server_url`, `topic`; optional `access_token` |
| `webhook` | `url`; optional `auth_token` |
| `telegram` | `bot_token`, `chat_id` |
| `email` | `smtp_host`, `from_address`, `to_addresses` |

Supported target events: `encode.queued`,
`encode.started`, `encode.completed`, `encode.failed`,
`scan.completed`, `engine.idle`, `disk.space_low`, and
`daily.summary`. `disk.space_low` fires when the disk-space
guardrail holds jobs (see `min_free_space_gb`).

## `[files]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `delete_source` | bool | `false` | Delete the original file after a verified successful transcode |
| `trash_days` | int | `0` | With `delete_source` on, keep each original this many days in a hidden `.alchemist-trash` folder of its library first. `0` deletes it at once. The space is free only after that time |
| `output_extension` | string | `"mkv"` | Output file extension |
| `output_suffix` | string | `"-alchemist"` | Suffix added to the output filename |
| `replace_strategy` | string | `"keep"` | Replace behavior for output collisions |
| `output_root` | string | optional | If set, Alchemist mirrors the source library directory structure under this root path instead of writing outputs alongside the source files |

## `[schedule]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `windows` | list | `[]` | Time window objects; each window has `start_time`, `end_time`, and `days_of_week` |

`days_of_week` uses integers `0-6`. The config validator
requires at least one day in every window.

## `[quality]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `enable_vmaf` | bool | `false` | Check the picture after each encode: up to five 10-second clips, or one from each 10 minutes of a longer film, lined up with the source and scored with VMAF. Needs an FFmpeg with libvmaf (`ALCHEMIST_VMAF_FFMPEG`, else `ffmpeg-vmaf`, else `ffmpeg`) |
| `min_vmaf_score` | float | `90.0` | Minimum average score |
| `min_clip_vmaf_score` | float | `80.0` | Minimum score of the worst clip |
| `revert_on_low_quality` | bool | `true` | Throw the encode away if either score is too low |
| `max_quality_retries` | int | `2` | With `enable_vmaf` on, try the quality setting on a few short clips before encoding a file, and move to a better one where they score too low. If the finished encode still scores too low, queue the file again at a better setting, this many times, behind all other jobs of its priority. `0` turns both off. Not used with VideoToolbox |

With `enable_vmaf` on, the source is deleted (`delete_source`) only after a
passing score. If the picture cannot be scored, the encode is kept and so is
the source.

## `[system]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `monitoring_poll_interval` | float | `2.0` | Poll interval for system monitoring and dashboard resource refresh |
| `conversion_upload_limit_gb` | int | `8` | Maximum allowed upload size for the Convert workflow, in GiB. Must be >= 1. Uploads above this size are rejected before the file is written to disk |
| `conversion_download_retention_hours` | int | `1` | Hours to retain a completed Convert output after the user downloads it, before the cleanup pass removes the upload and output. Must be between 1 and 24 |
| `min_free_space_gb` | int | `10` | Disk-space guardrail. Before starting a job, the engine checks free space on the scratch folder and on that job's output filesystem; if either is below this many GiB, the engine holds queued jobs (they stay queued and retry) instead of starting an encode that could fill the disk mid-run. A film that is being encoded waits between parts for the same reason. The hold and reason are shown in System Status. Set to `0` to disable. Fails open: if free space cannot be determined for a path, the job proceeds |
| `log_retention_days` | int | `30` | Log retention period in days |
| `metrics_enabled` | bool | `false` | Enable the Prometheus `/metrics` endpoint |
| `engine_mode` | string | `"balanced"` | Runtime engine mode: `background`, `balanced`, or `throughput` |
| `start_paused` | bool | `true` | Whether the background processing engine starts paused when the server boots, waiting for an explicit user action before it picks up jobs. Set to `false` to have it start running immediately |
| `https_only` | bool | `false` | Add HSTS (`Strict-Transport-Security: max-age=31536000`, without `includeSubDomains`) when Alchemist is served behind HTTPS. Do not enable for plain HTTP: a browser that has seen the header over HTTPS refuses plain HTTP to that host name for a year. Takes effect on the next request after saving. It does not mark the session cookie `Secure`; set `ALCHEMIST_COOKIE_SECURE=true` for that |
| `trusted_proxies` | list | `[]` | Reverse proxy IPs (exact addresses, e.g. `"172.18.0.2"`) whose `X-Forwarded-For` / `X-Real-IP` headers are trusted; requests from them are attributed to the client the headers name. Empty: forwarding headers are ignored and the TCP peer is treated as the client. Behind a reverse proxy, list the proxy's IP here: otherwise every client shares the proxy's rate-limit bucket, and the setup page and `/metrics` refuse requests that carry forwarding headers (`403`). A warning naming the proxy's IP is logged once when this happens |
| `arr_path_translations` | list | `[]` | Optional path prefix mappings for ARR webhook ingestion, each entry `{ from, to }`; longest matching `from` prefix wins |

## `[integrations.radarr]` and `[integrations.sonarr]`

Alchemist asks Radarr and Sonarr for the original language and the runtime of a
title, and tells them when it has replaced a file.

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `url` | string | none | Address as Alchemist reaches it, such as `http://radarr:7878` |
| `api_key` | string | none | API key, masked when read back |
| `remote_root` | string | optional | The library folder as Radarr or Sonarr sees it, when that differs |
| `local_root` | string | optional | The same folder as Alchemist sees it |
| `rename_files` | bool | `false` | After a conversion, have the new file renamed after the naming scheme there. Without it, a name with the codec in it keeps the old codec. The quality (such as Remux-2160p) and the edition stay those of the original either way |

## `[integrations.tautulli]`

With Tautulli, the Intelligence page shows whether AV1 files play as they are or
are converted by Plex, by device. The watch history is offered over the API and
MCP.

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `url` | string | none | Address as Alchemist reaches it, such as `http://tautulli:8181` |
| `api_key` | string | none | API key from Tautulli's Settings → Web Interface, masked when read back |

## `[mcp]`

| Field | Type | Default | Description |
|------|------|---------|-------------|
| `allow_writes` | bool | `false` | Offer MCP tools that change state (queue files, cancel or retry jobs, engine control, scans, transcode settings) to full-access API tokens. See [MCP Server](/docs/mcp) |

## Example

```toml
[transcode]
size_reduction_threshold = 0.3
min_bpp_threshold = 0.1
min_file_size_mb = 50
concurrent_jobs = 1
threads = 0
quality_profile = "balanced"
output_codec = "av1"
allow_fallback = true
hdr_mode = "preserve"
tonemap_algorithm = "hable"
tonemap_peak = 1000.0
tonemap_desat = 0.2
subtitle_mode = "copy"

[transcode.stream_rules]
strip_audio_by_title = ["commentary", "description"]
keep_audio_languages = ["eng"]
keep_only_default_audio = false

[hardware]
preferred_vendor = "intel"
allow_cpu_fallback = true
cpu_preset = "medium"
allow_cpu_encoding = true

[scanner]
directories = ["/media/movies", "/media/tv"]
watch_enabled = true

[files]
delete_source = false
output_extension = "mkv"
output_suffix = "-alchemist"
replace_strategy = "keep"

[quality]
enable_vmaf = false
min_vmaf_score = 90.0
min_clip_vmaf_score = 80.0
revert_on_low_quality = true
max_quality_retries = 2

[notifications]
enabled = false
daily_summary_time_local = "09:00"
quiet_hours_enabled = false
quiet_hours_start_local = "22:00"
quiet_hours_end_local = "08:00"

[updates]
channel = "stable"
auto_check = true
check_interval_hours = 24

[system]
monitoring_poll_interval = 2.0
conversion_upload_limit_gb = 8
min_free_space_gb = 10
conversion_download_retention_hours = 1
log_retention_days = 30
metrics_enabled = false
engine_mode = "balanced"
arr_path_translations = [
  { from = "/container/media", to = "/mnt/media" }
]
```
