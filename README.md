# Navi-Broadcast

A small self-hosted bridge between **iBroadcast** and **Downtify**.

It gives Downtify a Navidrome-style Subsonic API, downloads iBroadcast songs into a shared music folder, keeps mapped files in sync in both directions, uploads new Downtify songs, and mirrors playlists with one iBroadcast folder per Downtify user.

**[Wiki documentation](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki)** · [Getting Started](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Getting-Started) · [Configuration](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Configuration) · [API and Automation](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/API-and-Automation)

## What it does

- **Download sync:** downloads playable iBroadcast tracks into `<AlbumArtist>/<Album>/<TrackArtist> - <Title>.<ext>`, writes current iBroadcast tags and cover art, validates each file, and confirms it in Downtify.
- **Repair and tag sync:** watches mapped local files for tag, cover and audio changes and sends them to iBroadcast; writes iBroadcast tag and cover edits back into local files.
- **Upload new songs:** sends Downtify songs that have no iBroadcast match, including files in Downtify's `slskd/` and `ext/` folders, without duplicates.
- **Playlists:** mirrors Downtify playlists to iBroadcast and a user folder per owner, and copies managed iBroadcast folder playlists back to Downtify.
- **Durable jobs:** downloads, uploads, repairs, playlist sync, folder sync and manual actions share one SQLite job queue in `navi.db`. Failed work stays visible in **Needs attention** with Retry and Dismiss.
- **What-if and dry run:** preview downloads, edits, uploads and playlist changes before a sync, and test Downtify safely without writing to iBroadcast or local files.
- **Setup checklist:** connects Downtify and iBroadcast, scans and links both libraries, checks the shared music folder, and gates sync until setup is complete.
- **Web UI and API:** tabs for Dashboard, Library, Playlists, Activity and Settings, plus an API key for Subsonic and `/api/*` endpoints.

## Quick start

The container image is published as `ghcr.io/alecmccutcheon/navi-broadcast:latest`.

```bash
cp .env.example .env        # optional: set APP_DATA_FOLDER and MUSIC_FOLDER
podman compose pull
podman compose up -d
# or: docker compose pull && docker compose up -d
```

Open <http://127.0.0.1:4533>, read the first-run token from the container log (`podman logs navi-broadcast | grep "FIRST-RUN"`), then follow the setup checklist in the web UI.

| Host folder | Container path | Purpose |
| --- | --- | --- |
| `APP_DATA_FOLDER` (default `./data`) | `/data` | Settings, connections, tokens, track map and cached library. Back this up. |
| `MUSIC_FOLDER` (default `./music`) | `/music` | Shared music folder. Map the same host folder Downtify uses. |

To build the image locally instead of pulling it:

```bash
podman compose -f compose.yaml -f compose.build.yaml up -d --build
```

Full install steps, iBroadcast and Downtify connection details, and the setup checklist are in **[Getting Started](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Getting-Started)**.

## Documentation

| Wiki page | What it covers |
| --- | --- |
| [Getting Started](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Getting-Started) | Compose and Podman/Docker setup, host folders, first run, iBroadcast login, setup checklist, Downtify connection. |
| [Sync Engine](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Sync-Engine) | Download sync, durable job queue and order, confirmations, background sync, auto sync, What-if and dry run. |
| [Repair and Uploads](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Repair-and-Uploads) | Repair and tag sync, audio replacement, and uploading new Downtify songs to iBroadcast. |
| [Playlists](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Playlists) | Two-way playlist sync and one iBroadcast playlist folder per Downtify user. |
| [Duplicates](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Duplicates) | Duplicate rules, iBroadcast cleanup, artist-prefixed MP3 cleanup, and Downtify merge aliases. |
| [Configuration](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Configuration) | `/data` and `/music` folders, backups, settings, and every environment variable. |
| [API and Automation](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/API-and-Automation) | API key, endpoint overview, iBroadcast proxy, sync controls, jobs API, and activity trace. |
| [Limits and Notes](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Limits-and-Notes) | Known limits, service notes, and safety details. |
| [Development](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Development) | Local build, test commands, and container image workflow. |

## Before you sync

- Back up the app data folder (`APP_DATA_FOLDER`, `/data` in the container). It holds `navi.db` with all settings, tokens and the track map.
- Use **What-if** before the first real sync and check the preview.
- Do not share the `/data` folder with another app.
- The Compose file mounts folders with `:Z` so Podman on SELinux systems can read and write them. Docker and non-SELinux systems ignore this label.

## Development

```bash
cargo check
cargo test          # integration tests use a fake iBroadcast server
cargo run -- serve  # uses NAVI_DATA_DIR and NAVI_MUSIC_DIR, defaults /data and /music
```

See **[Development](https://github.com/AlecMcCutcheon/Navi-Broadcast/wiki/Development)** for the container image workflow and CLI commands.
