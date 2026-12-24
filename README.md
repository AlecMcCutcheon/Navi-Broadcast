# Navi-Broadcast

A small self-hosted bridge between **iBroadcast** and **Downtify**.

- It speaks the **Navidrome-style Subsonic API**, so Downtify can connect to it as if it were Navidrome and mirror its playlists into iBroadcast.
- It syncs iBroadcast songs **down** into a folder that you map into the container, usually the same folder Downtify uses.
- It keeps a **map** of iBroadcast track IDs to local files. When Downtify (or you) repairs or upgrades a mapped file, or edits its tags or cover, the change is sent **back to iBroadcast** on the next sync (**repair & tag sync**). Edits made in iBroadcast to a mapped song's tags or cover are written into its local file.
- It has a tabbed web UI (Dashboard, Library, Playlists, Activity, Settings) for setup, iBroadcast login, the API key, sync settings, parallel work, playlist sync and a **What-if** preview.
- **One iBroadcast playlist folder per Downtify user.** Downtify can have several users, but its Navidrome integration mirrors all their playlists through one Subsonic login (this server). Navi-Broadcast reads each playlist's owner username from Downtify and files the mirrored playlist in an iBroadcast playlist folder named after that user.

Downtify's Navidrome integration only reads this server and mirrors playlists; it never downloads audio from here. Navi-Broadcast also reads Downtify's own API to get each song's stable Downtify track ID and file path, so the map can follow files when Downtify moves or renames them.
- A **setup checklist** gates sync: Downtify API details, iBroadcast login, scan & link (build the map with Downtify IDs + iBroadcast matches), recheck both libraries, then turn on download sync. A **Library & sync status** view lists every song with its Downtify ID, iBroadcast ID and sync state.

## What it does

1. **Download sync (one way, iBroadcast → folder)**
   - Downloads each playable iBroadcast track to `<AlbumArtist>/<Album>/<TrackArtist> - <Title>.<ext>`, the same layout Downtify uses. If that file name is already used, the new file gets a copy number such as `Song (2).wav`, never the iBroadcast track ID. On the next full sync or Sync next song, old downloaded files with a `[track_id]` suffix in the name are renamed to the clean name and relinked in Downtify, and an old track ID at the end of the local title tag is removed. Navi-Broadcast does not write the track ID into song titles.
   - Uses the original file first; if that fails, it falls back to the 128 kbps stream. Only one file is downloaded per song. The file is saved with the extension of its real audio format (for example `.flac` for FLAC audio even when iBroadcast marks it as MP3), so Downtify reads its tags and cover. Downloads with a wrong old extension are renamed on the next full sync or Sync next song, then relinked in Downtify.
   - **Missing cover art can be fixed from the web UI.** The **Find and fix missing cover art** button in the Repair & tag sync card scans Downtify songs that are linked to iBroadcast and whose file is in the shared music folder. It checks both Downtify's own cover state and the local tags. First it renames downloaded files whose extension does not match their audio format, because Downtify cannot read an embedded cover through a wrong extension. Files with no usable embedded cover art get the current iBroadcast cover, without changing the audio or other tags. The sync map baseline is updated so the next sync does not send these files again. It needs Downtify, iBroadcast and Scan & link. With What-if on it only counts the songs that need a cover and changes no files. A running sync must finish or stop first. The same action is at `POST /api/library/fix-covers`.
   - **Current iBroadcast tags and cover are written to each downloaded file.** After the one download succeeds, Navi-Broadcast writes the song's current iBroadcast metadata (title, artist, album, album artist, genre, year, track number, and the iBroadcast custom metadata field named ISRC) and cover art (the track's artwork, else its album artwork) into that file. This replaces stale tags and cover from the original upload. A failed cover request is retried a few times first; if the cover still cannot be fetched, the file keeps its existing cover and the log shows a warning. If writing tags fails, the audio file is kept, the log shows a warning, and the next sync tries to fill in the cover. Later edits made in iBroadcast to mapped songs are written into their local files by repair & tag sync; iBroadcast's own **Download Updated Metadata** setting is not needed.
   - Each download goes to a temporary `.nbpart` file first and is validated as audio before it is moved into place.
   - **Each downloaded file is confirmed in Downtify.** Download workers (`NAVI_DOWNLOAD_WORKERS`, default 3, up to 8; can also be set in the Settings tab) take durable jobs from a SQLite queue and fetch several songs at the same time. Jobs store only the track ID, target path, quality and result IDs, never a saved library or Downtify snapshot. Before a worker starts a song it checks the current watcher snapshots and map again: it recomputes the target from the latest iBroadcast track, skips a file that already exists at the current or repaired path without downloading it again, and checks again under the map lock before saving. If the iBroadcast track is removed, becomes unplayable, or its fields or artwork change while the file is downloading, the downloaded file is removed and the job is checked again; a changed playable track is queued again without using a retry. After a file is moved into place, the worker sends it to one shared confirmer task and starts the next song. Jobs left running by a crash or restart are reconciled at startup from the map and files on disk: a finished mapped file is completed or waits for Downtify, and an unfinished job returns to the queue. Downloads that fail use a bounded retry schedule (1, 5 and 30 minutes); the fourth failure moves the job to needs attention. Stop and What-if drain files that are still waiting for Downtify confirmation instead of leaving jobs open. The confirmer asks Downtify to rescan its folder (`GET /api/v1/library?since=<cursor>&refresh=true`) once per check and compares every waiting file against that reply. Each file is checked against the Downtify files known before it was written, and one Downtify ID is never given to two files. Confirmed Downtify track IDs are saved in the map rows through the shared map lock; the confirmation lock is held only during a poll and its map writes, not while waiting. If Downtify does not list a file after the configured checks (`NAVI_DOWNTIFY_CONFIRM_ATTEMPTS`, default 10, one second apart), that file counts as failed, the sync continues, and it finishes as `completed with errors`. The downloaded file, the download record and the map row stay saved; the next Scan & link, Recheck or sync links the file when Downtify lists it. After 5 unconfirmed files in a row with no success, downloads stop with a clear message. Each check asks Downtify to rescan its music folder, so on a very large library a check can take a few seconds; sharing one poll across waiting files reduces the number of rescans. If a file stays unlisted, check that Downtify can read it and that its format is supported, and check that both containers see the same music folder. The confirmer first checks every waiting file by its exact path. Only then does it match a remaining file by title, artist and length if the match is unique; this covers a new song Downtify lists under a slightly different path (for example after it organizes files). It never matches a Downtify file that is another song's path in the map. It also keeps each download's target path (including a path with a changed file extension) reserved until its map row is saved, so a file that is on disk but not mapped yet cannot match another song.
   - **A download edit or restart does not lose work.** A job that was waiting for Downtify when the app stopped is loaded again on the next download run. Edits made to a queued song before a worker starts it update its target and tags for that download. The confirmer stops saving map rows as soon as Stop or What-if is seen, and the last-resort cleanup never leaves a job running or waiting after a batch ends.
   - **Duplicates are skipped.** A song is skipped when it was already downloaded (tracked in the database) or when a matching track (same normalized title, artist, and length within 4 s) is already in the music folder, for example a file Downtify downloaded itself. Titles also match when one has the artist name in front (`Artist - Song`), a repeated artist prefix (`Artist - Artist - Song`), or a `[Clean]`/`(Explicit)` or feature/remaster tag. A song that already has a live Downtify copy with the same artist, clean title and length within 3 s is skipped as well, even when the local file is not matched or the titles differ only by those tags.
   - **Files in an `incomplete` folder are never synced.** Any path with a folder named `incomplete` (for example `slskd/incomplete/...`, in any letter case) is skipped in both directions. Navi-Broadcast does not download, upload, link, update tags or covers, or clean up duplicates for those files, and the What-if preview lists them as skipped.
2. **Repair, tag sync and new-song upload (mapped songs sync both ways)**
   - Every iBroadcast song gets a map entry pointing to its local file: songs Navi-Broadcast downloads, and songs already in the folder that match an iBroadcast song (for example files Downtify downloaded). The map lives in `navi.db`.
   - On each sync, mapped files are checked against their last synced state in both directions. **Local tag edits** (title, artist, album, album artist, genre, year, track number, ISRC), **cover changes**, and **audio repairs/upgrades** (new audio format, bitrate, sample rate, channels, or length) are sent to iBroadcast. The local ISRC tag syncs with the iBroadcast custom metadata field named `ISRC` (any letter case). Updating ISRC keeps the track's lyrics and other custom metadata fields in iBroadcast; other custom fields are not synced. If iBroadcast does not confirm an ISRC update, the next full sync tries it again and it stays listed under **Changes to sync**. iBroadcast has no batch endpoint for custom metadata, so Navi-Broadcast keeps a 12-hour cache and checks up to 250 songs per sync (songs that already have an ISRC go first). Refresh preview checks another batch, so a large library can take some syncs to check every song. **Tag and cover edits made in iBroadcast** are written into the mapped local file when the local file did not change the same field itself. **Artist-name prefixes in titles are cleaned up.** When one side has a title like `Artist - Song` and the other side has the plain title `Song` for the same song, Navi-Broadcast treats the titles as matching and fixes the title on the side with the prefix: it sends the clean title to iBroadcast, or writes the clean title into the local file. If both sides have the prefix, it changes them only when iBroadcast also has a plain-titled copy of the same song with a close length, and uses that copy's title.
   - Audio replacements are uploaded as a new iBroadcast track. Its tags and cover are set, the old track is moved to the trash, and iBroadcast playlists that had the old track are changed to the new track. Old track IDs still work in Subsonic calls (`getSong`, `stream`, playlists) and point to the new track.
   - Sync is field by field. A local edit wins when both sides changed the same field; an iBroadcast edit is applied when only iBroadcast changed it. Unrelated edits on the other side are kept, so edits made in iBroadcast are not overwritten by unrelated local changes.
   - **New Downtify songs are uploaded.** Any Downtify track that has no iBroadcast match yet is uploaded to iBroadcast (see [Upload new Downtify songs to iBroadcast](#upload-new-downtify-songs-to-ibroadcast)). Songs in the shared music folder are read from there. Songs in Downtify's `slskd/` or `ext/` folders are outside the shared folder; Navi-Broadcast reads them from Downtify (`GET /media/<path>`) for the upload without copying them into the shared folder. After the upload, Navi-Broadcast waits for iBroadcast to list the song (or finds it by title, artist and length), sets its tags and cover from the file and Downtify metadata, and points the map and download rows at the new iBroadcast track and its Downtify ID. If the song does not show up in 4 minutes, it is uploaded again; a song that still does not show up stays pending and is retried automatically by the next sync.
   - **Queued changes run before bulk downloads, and new changes are handled while downloads run.** A real sync first sends local tag, cover and audio changes to iBroadcast, writes iBroadcast tag and cover edits into local files, uploads new Downtify songs and mirrors playlist folders. Sync workers (`NAVI_SYNC_WORKERS`, default 3, up to 8; can also be set in the Settings tab) handle different files and uploads at the same time; shared state is locked so workers do not lose each other's changes. Audio replacements and playlist sync still run one at a time so playlist track lists stay consistent. Bulk downloads start after those steps, using the refreshed iBroadcast library. While download workers run, a background sync pass checks for new Downtify songs and moves, local edits and iBroadcast edits every `NAVI_SIDE_SYNC_INTERVAL_SECONDS` (default 15, 0 turns it off; can also be changed in the Settings tab), and at once when a sync is queued. It links new files, uploads new Downtify songs, applies edits and refreshes playlist folders with the sync workers. The update plan locks only tracks that are actively downloading or waiting for Downtify confirmation, not songs that are still queued. Map writes use shared locks, and the Downtify watcher owns snapshot and cursor updates, so the map and snapshot stay consistent. New iBroadcast songs found during downloads are planned into the current download run when the library watcher publishes a new generation, and any queued sync request runs as a full follow-up sync when the downloads finish. If What-if mode is turned on during a sync, the sync stops after the current step.
3. **Subsonic API for Downtify**
   - Navidrome-compatible endpoints (browsing, search, playlists, ratings, starring, cover art, streaming, scan status) with JSON output.
   - Downtify playlist changes are sent one way to iBroadcast playlists.
   - **Playlist folders per Downtify user.** See [Playlist mirror and user folders](#playlist-mirror-and-user-folders).
4. **What-if preview**
   - Shows which iBroadcast songs would be downloaded, which would be skipped as duplicates, which repairs/tag/cover changes would be sent to iBroadcast, which iBroadcast tag/cover edits would be applied to local files, which new Downtify songs would be uploaded to iBroadcast, which Downtify playlist changes would be mirrored, and which playlist folder each would use.
   - A **dry-run** switch makes syncs and playlist mirroring preview-only: nothing is downloaded, no changes are uploaded, and iBroadcast playlists are not changed.

## Quick start (Podman or Docker Compose)

The GitHub Actions workflow (`.github/workflows/container.yml`) tests the code and builds the container image on every push to `main` and on version tags. The image is published to GitHub Container Registry:

`ghcr.io/alecmccutcheon/navi-broadcast:latest`

```bash
cp .env.example .env        # optional: set APP_DATA_FOLDER and MUSIC_FOLDER on the host
podman compose pull
podman compose up -d
# or: docker compose pull && docker compose up -d
```

Then open <http://127.0.0.1:4533>.

To build the image on your own machine instead of pulling it:

```bash
podman compose -f compose.yaml -f compose.build.yaml up -d --build
# or: docker compose -f compose.yaml -f compose.build.yaml up -d --build
```

### Host folders to map into the container

Map two host folders and one port:

| Host folder | Container folder | What goes there |
| --- | --- | --- |
| App data folder (set `APP_DATA_FOLDER` in `.env`, default `./data`) | `/data` | Everything Navi-Broadcast saves: `navi.db` with settings, tokens, the track map, playlist folder map and sessions, plus the cached iBroadcast library. Back this folder up. |
| Music folder (set `MUSIC_FOLDER` in `.env`, default `./music`) | `/music` | The shared music folder. Map the same host folder that Downtify uses as its music folder, so downloaded songs appear in Downtify and Scan & link can check the folder. |
| Port `4533` on the host | Port `4533` in the container | Web UI and Subsonic API (`4533:4533`). |

Example `.env` with host paths:

```dotenv
APP_DATA_FOLDER=/srv/navi-broadcast/data
MUSIC_FOLDER=/srv/music
```

Without Compose, map the same two folders and port with `podman run` or `docker run`:

```bash
podman run -d --name navi-broadcast --restart unless-stopped \
  -p 4533:4533 \
  -v /srv/navi-broadcast/data:/data:Z \
  -v /srv/music:/music:Z \
  ghcr.io/alecmccutcheon/navi-broadcast:latest
# docker uses the same command; drop :Z on Docker or non-SELinux systems.
```

Do not map a folder to `/data` that another app also writes to. Keep it for Navi-Broadcast only.

### First run

On first start, Navi-Broadcast prints a setup token in the container log:

```bash
podman logs navi-broadcast | grep "FIRST-RUN"
# or run the helper command inside the container:
podman exec navi-broadcast navi-broadcast token
```

Enter that token in the web UI to create the admin account (username `admin` plus your password). After setup the token is removed. The admin password is also the Subsonic password, so use a real password.

### Connect iBroadcast

1. In iBroadcast, create a developer app (Apps → Developer) to get a **Client ID** (and optional **Client Secret**).
2. In the Navi-Broadcast web UI, enter them and press **Connect**.
3. Open the shown link, approve the code in iBroadcast, and the UI confirms the connection.

Navi-Broadcast asks for the `user.upload` permission so it can upload repaired audio and covers. If you connected iBroadcast with an older version, press **Disconnect account** and connect again once to grant it.

### Setup checklist (required before any sync)

The web UI shows a checklist at the top. Finish the steps in order; **Sync now**, the timer and bulk downloading stay locked until all steps are done. After steps 1 to 4, **Sync next song** works even before step 5: it downloads and confirms only the next new iBroadcast song, so you can check the log, the file, its tags and the Downtify confirmation before opening the full sync. It needs **What-if off** (What-if never downloads) and is refused while a sync is running. It changes no iBroadcast data or playlists.

1. **Downtify API details (required).** Enter the Downtify URL (default port `8000`, for example `http://downtify:8000` or the host IP), plus the Downtify username and password, or a Downtify token (`dtfy_…`). Navi-Broadcast calls `POST /api/auth/token` once to get a device token (the password is never stored) and reads `GET /api/v1/library` with that token. If Downtify has accounts turned off, leave username and password empty. Downtify gives each track a stable ID (`t` + 16 hex characters) with its file path; Navi-Broadcast stores this ID in the map. Navi-Broadcast also reads `GET /api/v1/playlists` and `GET /api/v1/usernames` to learn user names and playlist owners for playlist folders. An admin login sees every normal playlist, which is best for the primary connection. Downtify does not give an admin login each user's own Liked Songs list, and SSO accounts cannot be signed in as other users. Liked Songs playlists are therefore skipped; normal playlists are stored with their owner names and sync into each user's folder. If the saved token is refused, reconnect Downtify.
2. **Connect iBroadcast** in the iBroadcast card (device code flow above).
3. **Scan Downtify & link library.** Navi-Broadcast reads both libraries, stores Downtify IDs in the map, matches Downtify songs to iBroadcast songs (by mapped file path, or by title, artist and length; a title with the artist name in front also matches the plain title), and follows files Downtify moved or renamed. Songs only in Downtify are listed as unmatched; upload them to iBroadcast with the upload button after step 3, or automatically on a full sync when Repair & tag sync is on. The scan also checks the container's music folder (`/music`) against the Downtify API: it compares the file paths Downtify lists with the files inside the folder. If Downtify lists files and fewer than half of them are in `/music`, the scan stops with a folder mismatch error. Mount the same host folder Downtify uses (`MUSIC_FOLDER`), then scan again. Recheck and every sync run the same check and stop on a mismatch. Downtify tracks under its `slskd/` and `ext/` folders live outside the shared music folder and are skipped by this check; an empty Downtify library passes with a note, and a warning shows if `/music` already has audio files.
4. **Run sync check (recheck both libraries).** Refreshes both libraries, follows renames, and shows the song status list. Then, if songs are still only in Downtify, press **Upload missing songs to iBroadcast**. It needs steps 1 to 3 done, works even when Repair & tag sync is off, only previews while What-if is on, and is refused while a sync is running. The **Library & sync status** view lists every song from Downtify and iBroadcast: Synced, Local file changed (sync pending), Linked but file missing, Linked - file in Downtify's slskd/ext folder (not the shared folder), Only in Downtify (split into shared folder, slskd/ext folder and no readable file), Only in iBroadcast, or iBroadcast song gone. You can filter by state and search by title, artist, ID or file.
5. **Enable download sync.** Only available after steps 1 to 4. New iBroadcast songs are then downloaded by **Sync now** or the timer.

Changing the Downtify or iBroadcast connection clears the checklist (and Downtify IDs on disconnect) so the steps run again. Scan & link and Recheck are refused while a sync is running.

To change the saved Downtify URL or login without disconnecting, press **Update Downtify credentials** (or call `POST /api/downtify/update`). Navi-Broadcast checks the new login and reads the Downtify library first, then saves it. A wrong password or token leaves the old working connection in place. A successful update keeps the checklist, the download sync setting, pending uploads, playlist sync state, linked iBroadcast folders and all Downtify track IDs in the map. It refreshes the Downtify library snapshot, the folder check and the cached Downtify user list. Leave the password and token empty to keep the saved login, for example to change only the URL. **Disconnect Downtify** is still the full reset and removes the track IDs.

Downtify's track IDs survive in-place re-tagging, moves and renames. If a file is moved and re-tagged in the same Downtify scan, Downtify gives it a new ID; the old ID appears in its deleted list. Scan & link or Recheck clears the stale ID and matches the song again by title, artist and length (a change to the title or artist tag itself needs a manual check, because that no longer matches the iBroadcast song).

### API key

An API key is generated automatically. It is shown in the web UI, with a **Copy** button and a **Rotate** button. Rotating makes the old key invalid immediately. The key works as:

- the Subsonic password (with user `admin`), and
- a bearer token for the `/api/*` endpoints (`Authorization: Bearer <key>` or `X-API-Key: <key>`).

### iBroadcast API proxy

With the API key you can send one iBroadcast API call through Navi-Broadcast with the saved iBroadcast login. This helps to check what iBroadcast returns for a track, for example its custom metadata:

```bash
curl -sS -X POST -H "X-API-Key: $NAVI_KEY" -H "Content-Type: application/json" \
  -d '{"mode":"gettrackuserdata","track_id":568411395}' \
  http://127.0.0.1:4533/api/ibroadcast/proxy
```

`POST /api/ibroadcast/proxy` takes a flat JSON body: `mode` plus the request fields for that iBroadcast mode. The reply is the iBroadcast JSON reply unchanged. Navi-Broadcast adds the saved login, token, user ID and client fields; the request may not set `client`, `version`, `device_name`, `user_agent`, `supported_types`, `token` or `user_id`. Modes may use only letters, digits and underscores. This endpoint needs the same login or API key as the other `/api/*` endpoints. It returns 409 when iBroadcast is not connected and 502 when iBroadcast refuses the call. It forwards every mode, including modes that change iBroadcast data, so use a read mode unless you mean to change the account.

### Connect Downtify

In Downtify's Navidrome settings use:

| Setting | Value |
| --- | --- |
| Navidrome URL | `http://<host>:4533` (no `/rest` suffix) |
| Username | `admin` |
| Password | your admin password, or the API key |

Press **Test** in Downtify. Downtify will call `ping`, `getUser`, `search3`, and the playlist endpoints. Use **What-if** in the Navi-Broadcast UI before a real sync to see what Downtify wants to mirror.

## What-if and dry run

The **What-if** panel has four parts:

- **Download preview**: songs to download (with target path), songs already in the folder (including songs in Downtify's own `slskd/`/`ext/` folder, which are not downloaded again), and duplicates skipped.
- **Changes to sync**: tag edits, cover changes, and audio replacements found in mapped local files (to iBroadcast), and tag/cover edits found in iBroadcast for mapped songs (applied to local files). Pending ISRC updates that the next full sync will retry, and songs whose iBroadcast ISRC has not been checked yet, also show here. Each row has a tag that names the direction (`cover`, `tags` or `replace audio` to iBroadcast; `cover from iBroadcast` or `tags from iBroadcast` to the local file).
- **Upload preview**: Downtify songs with no iBroadcast match yet that would be uploaded, and whether each file comes from the shared music folder or from Downtify's `slskd/`/`ext/` folder.
- **Playlist mirror preview**: Downtify/Subsonic playlist actions that would be applied to iBroadcast.

The **Refresh preview** button reloads the iBroadcast library before it plans, so tag and cover edits made in iBroadcast appear right away. The automatic 12-second preview refresh uses the cached library (reloaded at most once per `NAVI_LIBRARY_TTL_SECONDS`, default 120 s; can also be changed in the Settings tab), so it does not refetch the whole iBroadcast account each time. A preview does not write to iBroadcast or local files; it can add map rows in `navi.db` for files already in the folder. With dry run on, a sync only plans and logs: it downloads nothing, uploads nothing, writes no local files, and sends no metadata or playlist writes to iBroadcast.

With **dry run** turned on, a sync only plans and logs. Subsonic playlist changes are kept in a local preview list (`preview-N` playlists) and are not sent to iBroadcast, so you can test Downtify safely. Downtify's Subsonic `stream` and `download` calls are refused while dry run is on, so Downtify can not pull audio into the shared folder either. Turning dry run on while a sync is already running stops that sync before the next song. Folder creation and filing are also preview-only in dry run: mirror events show `would_folder` with the target folder.

## Automatic two-way playlist sync

On the **Playlists** tab (and by `POST /api/playlists/sync`, or automatically in the background every `NAVI_PLAYLIST_SYNC_INTERVAL_SECONDS`, default 60 s, 0 turns it off; can also be changed in the Settings tab), Navi-Broadcast keeps Downtify playlists and iBroadcast playlists in sync while the service runs. The timer runs beside downloads while both accounts are connected, the checklist is done, auto sync is not paused and What-if is off. A full sync also runs playlist sync after the folder step and before downloads.

- **Downtify → iBroadcast.** Every Downtify normal playlist is copied to an iBroadcast playlist inside a folder named after its owner. Downtify's `Liked Songs` rows are skipped: an admin login does not receive each user's own liked songs, and the admin `GET /api/likes` reply merges every user's likes. Downtify's activity log has per-user like events, but it deletes entries after 90 days, so it is not a reliable full liked list. When a linked playlist moves to another folder and leaves its old folder empty, Navi-Broadcast deletes the empty folder (iBroadcast refuses an empty track list update); the playlist itself is kept. Only songs that are in the map are copied, in Downtify order, with no repeats. Unmapped songs are ignored until they get a map row; the next pass adds them. Removing a mapped song in Downtify removes it from the iBroadcast playlist.
- **iBroadcast → Downtify.** A playlist inside a user folder in iBroadcast is copied back to Downtify as a manual playlist through Downtify's own API (`POST /api/v1/playlists` and `/api/v1/playlists/tracks`). Only mapped songs are copied; unmapped iBroadcast songs are ignored until mapped, then added. Unmapped or extra songs added by hand in Downtify are kept. Removing a song this sync manages in iBroadcast removes it in Downtify; a removal in Downtify is limited to tracks the sync had added.
- **No ping-pong, Downtify wins on conflicts.** For each linked pair the service stores both source lists at the last pass. A change on one side is pushed to the other. If both sides changed, Downtify wins. A second pass with no changes writes nothing. Reverse-created Downtify playlists are linked to their iBroadcast playlist so the forward pass does not make a duplicate.
- **Name clashes.** If an iBroadcast folder playlist's name is already used by a linked, imported or reserved playlist, the new Downtify playlist gets `<owner> - <name>` (with a counter if needed). Imported playlists that Downtify reports as not editable are skipped with a note; their bases are still updated so nothing loops.
- **What-if.** With What-if on, playlist sync only previews: the report counts would-be creates/updates and rows show up in the Playlist mirror events list. Nothing is written to iBroadcast or Downtify.
- **Safety limits.** Tracks in a playlist that has no map entry are left alone. Downtify playlist writes send the changed tracks in one request and return clear errors in the Playlists tab and the log (`last_error` per pair). Pairs are keyed by owner and playlist name, so two Downtify users can use the same playlist name without sharing a pair; fills or updates for a reverse folder playlist whose Downtify playlist was deleted recreate the Downtify playlist.
- **Playlist writes do not overwrite each other.** Playlist track-list changes from scheduled sync, Subsonic requests, audio replacements and duplicate cleanup are serialized by one shared lock. Each writer refreshes the iBroadcast library and re-reads the map before it builds the new track list, so it keeps track ID changes and songs added by a writer that just finished. Subsonic playlist create, update and delete requests wait for the same lock and finish after the current playlist pass. Folder updates take a second lock after the playlist lock. Duplicate cleanup does not trash a track when it cannot refresh the library before the playlist update.
- **Map rows keep concurrent changes.** A map row is saved by updating the fields the current step owns. Other fields saved by a background pass while a download or upload ran are kept, including single fields inside the local tag, iBroadcast metadata and audio property records, so a Downtify link or a two-way sync baseline is not overwritten by an older row.

Playlist pair state is saved in `navi.db` (`playlist_sync_state`), and the last report and linked pairs are in `/api/status` under `playlists` (`report` with `playlists_moved`, `pairs`, `running`, `auto`, `last_result`, `last_error`, `last_trigger`, `interval_seconds`). Old saved liked-playlist pairs, linked-account tokens and manual folder-owner settings are removed on startup; existing iBroadcast playlists are left in place.

Downtify's own playlist page can show a **Not in Navidrome** filter because it reads its cached `navidrome_tracks` index. Downtify only fills that index when it matches and creates playlists itself. With **Let Navidrome import the M3U playlists** and **Create playlists in Navidrome** both on, Downtify writes the M3U, returns before matching songs, and leaves that cache empty. The live track check on a song still succeeds through Subsonic `search3` (`GET /api/library/song-details/navidrome`). Navi-Broadcast is not missing a Subsonic endpoint here. Leave those two Downtify settings as they are: Navi-Broadcast syncs playlists both ways itself, so Downtify must not create a second copy through Subsonic. Turning **Let Navidrome import the M3U playlists** off makes Downtify start matching and mirroring playlists (and filling that cache), which can create duplicate playlists beside Navi-Broadcast's two-way sync. Turning **Create playlists in Navidrome** off hides the stale filter, but it also hides Downtify's track-info **Check** button because Downtify gates that check on the same setting. If both settings are on, choose **Accept** or do the live track check from track info; the filter is only a cached display value. When a linked playlist moves to another folder and leaves its old folder empty, Navi-Broadcast deletes the empty folder; the playlist itself is kept.

## Playlist mirror and user folders

Downtify can have multiple user accounts, but its Navidrome integration logs in to the Subsonic server with **one** shared Navidrome username and password, and its playlist writes carry no owner field. Navi-Broadcast therefore reads the owner from Downtify's own mobile API:

- `GET /api/v1/playlists` lists playlists with `name`, `display_name`, and the owner's `username`.
- `GET /api/v1/usernames` lists every other Downtify account name when the Downtify admin turned on playlist sharing (`Allow users to share playlists`); it returns an empty list when sharing is off. This is how users with no playlists yet get a folder.
- `GET /api/users` lists every Downtify account, but only a browser admin session may call it. Downtify's device tokens (what Navi-Broadcast uses) get 403, so this call is best effort and normally adds nothing.

When Downtify's Subsonic call creates, replaces or updates a real iBroadcast playlist, Navi-Broadcast finds that playlist's owner in the Downtify playlist list and files it in an iBroadcast **playlist folder named after the owner's username** (for example `claire`).

- **One folder per Downtify user.** On connect, Scan & link, Recheck, each sync, and the **Sync playlist folders** button, Navi-Broadcast makes sure every known Downtify user has a folder: every playlist owner, plus every account name that `GET /api/v1/usernames` lists when playlist sharing is on. An existing iBroadcast folder with the same name (case ignored) is reused, not duplicated. Folders that Navi-Broadcast did not create or adopt (manual folders, M3U import folders) are never changed or removed; delete cleanup only touches folders Navi-Broadcast manages.
- **Sync playlist folders** (in the Playlist mirror section) creates missing folders and files all owner-matched mirrored playlists at once. The automatic run after each mirrored playlist write only files that playlist.
- **Owner changes move the playlist.** If a playlist's owner changes in Downtify, the next update of that playlist removes it from the old owner's folder and adds it to the new owner's folder.
- **Renames stay in the folder.** Playlist IDs in folders are unchanged by a rename, and the new name is matched to the owner on the next update.
- **Deletes are cleaned up.** When Downtify deletes a playlist through Subsonic, Navi-Broadcast removes its ID from any folder that still lists it (iBroadcast can leave a stale child ID in folders). The folder itself stays.
- **Unclear owners stay unfiled.** A playlist with no owner in Downtify's list, or whose name is used by two different owners, is not filed until the owner is clear. Check the sync log for the reason.
- **Subsonic hides folders.** `getPlaylists` and `getPlaylist` skip iBroadcast playlist folders, and update/delete calls on a folder ID return Subsonic error 70 (`Playlist not found`), so Downtify only sees and mirrors real playlists. Folder entries are also left out of the playlist count.
- **What-if.** With dry run on, folder sync and playlist writes preview only: events `would_create_folder` show folders that would be made and `would_folder` shows the target folder for each playlist; no folders or playlist changes are written to iBroadcast.
- **Fresh owners for real writes.** A real folder sync reads the Downtify user and owner list again before it writes. If that read fails (for example a refused token), it stops with an error and changes nothing in iBroadcast; What-if previews can use the last saved list. Folder writes are serialized so two runs cannot create the same folder twice.

Limits and notes:

- iBroadcast playlist folders are not in iBroadcast's public developer API docs. Navi-Broadcast uses the calls of the iBroadcast web player: `createplaylistfolder` (`name`) to create a folder, and `appendplaylist` (`playlist` = folder ID, `tracks` = playlist IDs) or `updateplaylist` (`playlist` = folder ID, `tracks` = the folder's child playlist IDs) to change its children. The API modes are posted to `<api_url>/s/API/<mode>`, like the web player. These calls can change without notice; check the result in the iBroadcast web player after the first folder sync.
- An iBroadcast playlist folder is a playlist entry with `type: "folder"`; its `tracks` array holds child playlist IDs, not song IDs. Navi-Broadcast reads this from the library and caches it in `library.json`.
- A non-admin Downtify login only sees its own and shared playlists, so other users' private playlists are not mirrored and have no owner to match. Use an account that can see all playlists if you need every playlist mirrored.
- A Downtify user who has never made a playlist only gets a folder when playlist sharing is on (`GET /api/v1/usernames` lists them) or when `/api/users` is readable. Otherwise their folder appears when they own a playlist.
- Downtify can leave folders with stale child IDs after a delete; Navi-Broadcast removes the deleted playlist's ID from folders it manages.

Use **Sync now** (or `POST /api/sync/now`) to start a sync at once; it needs the checklist done and download sync enabled. Use **Sync next song** (or `POST /api/sync/next`) to download and confirm just the next new song: it needs checklist steps 1 to 4, not Enable download sync, and it is refused while What-if is on or another sync is running. It runs a normal sync plan first, then downloads, tags, maps and Downtify-confirms only the first song to download; if nothing is left to download it says so. The log shows the plan, the song, the download, the tags and the Downtify confirmation.

## Start, stop and automatic sync

The **Settings** tab has an **Automatic sync** card for the timers and a **Sync engine** card for workers and confirmation timings. Saved values are kept in `navi.db` and win over the `NAVI_*` environment defaults. Changes apply while the service runs: timer changes wake the schedulers at once, and new worker counts apply to work that starts after you save.

- **Auto sync is one switch for all automatic work.** While it is on and setup is complete (both accounts connected, checklist done, **Enable download sync** on), Navi-Broadcast runs a full sync every **30 minutes by default** (`NAVI_SYNC_INTERVAL_SECONDS` / **Full sync interval**, default `1800`; `0` turns scheduled full syncs off), two-way playlist sync every **60 seconds by default** (**Playlist sync interval**, `0` turns it off), and retries pending uploads **60 seconds by default** after a sync that left songs pending (**Pending upload retry after last sync**). While downloads run, a background pass also checks for new songs and edits every **15 seconds by default** (**Background pass during downloads**, `0` turns it off).
- **One watcher per service.** One background task polls Downtify and one refreshes the iBroadcast library. Each publishes a numbered snapshot for readers, and callers ask the watcher for fresh data instead of fetching the service themselves. Upload waiters subscribe to the published library snapshot and do not fetch the library themselves. They wake only on a new snapshot, a settings change, a stop request, or the confirmation deadline. The Downtify watcher is the only writer of the saved Downtify snapshot and cursor. It saves a new snapshot before it publishes it; if saving fails, the previous snapshot, cursor and generation stay in place and the error is returned. The watchers use the configured background interval and library cache TTL when idle, and poll faster only while a download or upload confirmation is waiting. A waiter change uses a watch channel, so a waiter that starts while the watcher is idle wakes it reliably. A Downtify poll asks Downtify to rescan its music folder.
- **Download coordinator and durable jobs.** Full-sync downloads are saved as SQLite jobs in `navi.db` (`jobs` table, `src/jobs.rs`). The download coordinator (`src/coordinator.rs`) owns worker scheduling and job state (`queued`, `running`, `completed`, `failed`, `cancelled`). A job keeps only its intent and resource IDs (track ID, target path, quality), not a saved library snapshot. Before a file or map row is written, the coordinator revalidates the track in the current iBroadcast watcher snapshot and checks the map gate again. Running jobs left by a restart return to `queued` at startup and are reconciled with the next download plan. Uploads, playlist edits and other actions do not use this job store yet.
- **Upgrade from the old hourly default.** An install that saved the old `3600` second default before this change gets `1800` seconds once. A different saved value stays as it is.
- **A full sync works on its own.** **Sync now** or a timer run includes repair/tag sync, new Downtify song uploads, playlist sync and folder refresh before bulk downloads. It does not need the playlist timer or the background pass to be on.
- **Stop sync** in the download card or the Settings tab (or `POST /api/sync/stop`) turns auto sync off. No automatic timer runs: no startup full sync, no scheduled full sync, no automatic playlist sync and no automatic pending-upload retry. It also stops a running sync after its current step (between songs and upload attempts), keeps what was already downloaded or uploaded, and ends with result `stopped`. The paused state is saved in `navi.db`, so a container restart stays paused.
- **Start auto sync** (or `POST /api/sync/start`) turns auto sync back on. When the checklist is done, iBroadcast is connected and the full sync interval is above 0, it starts a full sync now; the timers then run as usual.
- **Manual actions still work while auto sync is off.** **Sync now** runs one full sync (including its playlist and upload steps). **Sync next song**, **Sync playlists now** and the upload button also run when you press them.
- **Startup.** When the container starts and everything is already set up, auto sync is on and the full sync interval is above 0, Navi-Broadcast runs a full sync right away, then one every interval. A fresh setup still waits one interval after step 5 because enabling download sync does not start a sync by itself; a manual sync or **Start auto sync** runs one at once.
- **What-if.** Automatic playlist sync and automatic pending-upload retry do not run while **What-if** is on. A full sync still runs and only previews.
- **Status.** The download card and the Settings tab show **Auto sync: ON**, **PAUSED**, **OFF (interval 0)** or **waiting for setup**, the next run time and **Stopping…** while a stop is in progress. `/api/status` shows `sync.auto_paused`, `sync.auto_active`, `sync.auto_next_run_seconds`, `sync.stopping`, `sync.interval_seconds` and the effective values under `settings` (`sync_interval_seconds`, `download_quality`, `download_workers`, `sync_workers`, `side_sync_interval_seconds`, `playlist_sync_interval_seconds`, `pending_upload_retry_seconds`, `upload_confirm_timeout_seconds`, `upload_confirm_interval_seconds`, `downtify_confirm_attempts`, `downtify_confirm_delay_ms`, `library_ttl_seconds`). `POST /api/settings` accepts those same keys and returns the saved `settings`.

## Activity & reasoning trace (UI and API)

The **Activity & reasoning** card in the web UI shows a live feed (every 2 s while **Live** is on) of what a sync or scan is doing. Every row has a time, a kind, a summary and a plain reason line; open **Raw data** to see the exact values behind it, such as the search query, each candidate's IDs, matching fields, mismatch reasons and the final choice. You can filter by kind, search text, pause **Live**, and **Clear trace**.

Event kinds: `run` (run start/end, phases, scan/upload plans), `match` (track searches, each candidate checked and why it matched or was rejected, link decisions), `decision` (metadata changes, which side wins, repairs, what was skipped), `download` (download tried, fallback, validation), `upload` (upload start, checksum skip, reply, iBroadcast confirmation search, mapped result), `apply` (tag/cover/audio writes and confirmations), `error` (failures). The 12-second What-if preview poll does not add trace events; a real sync run with What-if on still traces its plan and decisions. To keep the feed readable on large libraries, folder matches, folder search misses, unmatched Downtify songs and link path conflicts list only the first 40 to 60 rows per run, with one note when the cap is hit.

The trace is an in-memory ring buffer of the newest 3000 events; it is cleared when the container restarts. Secrets (tokens, passwords, API keys) are not written to it. Read it from scripts with the API key:

```bash
curl -sS -H "X-API-Key: $NAVI_KEY" "http://127.0.0.1:4533/api/trace?limit=50"
# follow only new events every 2 s (the response tells you last_id and has_more):
curl -sS -H "X-API-Key: $NAVI_KEY" "http://127.0.0.1:4533/api/trace?since_id=1234&kind=match&q=Artist"
curl -sS -X POST -H "X-API-Key: $NAVI_KEY" http://127.0.0.1:4533/api/sync/stop
curl -sS -X POST -H "X-API-Key: $NAVI_KEY" http://127.0.0.1:4533/api/sync/start
curl -sS -X POST -H "X-API-Key: $NAVI_KEY" http://127.0.0.1:4533/api/trace/clear
```

`GET /api/trace` parameters: `since_id` (only events with a higher ID, oldest first), `limit` (default 100, max 1000), `kind`, `q` (case-insensitive text in summary, reason or JSON data), `run_id`. Without `since_id` it returns the newest matching events in time order. The response has `events`, `last_id` (pass it as the next `since_id`), `has_more` (more matching events are waiting; keep polling while true), `stored`, `capacity`, `run` (latest run ID, job and trigger) and `filters`. `POST /api/sync/stop` returns `auto_paused`, `running`, `stopping` and `message`; `POST /api/sync/start` returns `auto_paused`, `started`, `running` and `message`. All endpoints need the API key (401 without it).

## Repair and tag sync

The **Repair & tag sync** card in the web UI has a switch to turn this feature on or off (default: on). When it is off, downloads still work, but local repairs and tag edits stay local, iBroadcast edits are not applied to local files, and full sync does not upload new Downtify songs; the **Upload missing songs to iBroadcast** button still works when you press it.

How it works:

- **Mapping.** A song is mapped when Navi-Broadcast downloads it, when Scan & link / a sync matches a Downtify track to an iBroadcast song (by file path or by title, artist and length), or when a sync or What-if preview finds that a file already in the folder matches an iBroadcast song by tags and length. Map rows store the iBroadcast track ID, the Downtify track ID and the local file path. When Downtify moves or renames a mapped file, Navi-Broadcast follows the Downtify ID to the new path before it plans any changes. Mapping is local bookkeeping in `navi.db` only; it writes nothing to iBroadcast or the folder, so What-if can preview changes for files that were already there. Only mapped files are checked for changes. New files in Downtify that have no iBroadcast match yet go through the upload path below: full sync uploads them when Repair & tag sync is on, and the **Upload missing songs to iBroadcast** button after step 4 uploads them when you press it.
- **Change detection.** Each map entry stores the file's MD5, size, modification time, change time, audio facts (format, bitrate, sample rate, channels, length), tag and cover fingerprints, the tags last seen locally, and the tags and artwork ID last seen in iBroadcast. A file whose size, modification time and change time all match the saved values is skipped without hashing, but its iBroadcast edits are still checked. The file change time (ctime) is checked too, so a rewrite that kept the old size and modification time is still read. Cover art is compared by an MD5 of the MIME type and all embedded picture bytes, not by image size or resolution.
- **Local tag edits** are sent for fields that changed locally and differ in iBroadcast. If you only changed the title, other fields edited in iBroadcast are left alone. New artist names are created in iBroadcast as needed.
- **Local cover changes** upload the new embedded front cover and apply it to the track.
- **iBroadcast edits.** Tag fields changed in iBroadcast since the last sync are written into the local file when the local file has not changed that field. A new iBroadcast artwork ID (track artwork, else album artwork) writes the current iBroadcast cover into the local file when the local cover has not changed. When both sides changed the same field or the cover, the local file wins. Both directions are handled in one sync, and a follow-up sync settles the rest. Preview rows for this direction are tagged `tags from iBroadcast`, `cover from iBroadcast` or `tags + cover from iBroadcast`. If a download could not fetch the cover (network error or server error), the file keeps its old or no cover for that run, the map row remembers it, and the next repair & tag sync writes the current iBroadcast cover into the file.
- **Audio replacement** happens when the audio facts change (for example a repair that changes the length, or an upgrade to a higher bitrate or another format). Navi-Broadcast uploads the local file as a new track, sets its tags and cover, moves the old track to the trash, and updates iBroadcast playlists. The map, the download list, and an old-ID → new-ID alias are updated. Empty local tags keep the old track's values, and the old track's rating is copied to the new track.
- **Safe retries.** Before uploading, Navi-Broadcast checks iBroadcast's upload checksum list through `POST https://upload.ibroadcast.com` with the OAuth bearer token and an empty body. If the checksum list cannot be read, Navi-Broadcast does not upload the file. Right after an upload succeeds, the new track ID is saved as a pending replacement (for repairs) or a pending upload (for new Downtify songs, see below for its wait, search and automatic retry). If setting tags, trashing the old track, updating playlists, or saving the map fails, the next sync or upload run finishes those steps with the saved track ID and does not upload the file again.
- **Confirmation.** After sending changes, Navi-Broadcast reloads the library and checks the result. Fields that iBroadcast did not confirm are logged and the sync ends with `completed with errors`. If writing a local file fails, the sync logs it, ends with `completed with errors`, and retries on the next sync.
- **Recheck before writes.** Before a change from iBroadcast is written to a local file, Navi-Broadcast checks again that the local file and the iBroadcast track still match the planned change. If the local file changed, or iBroadcast changed or removed the track, it skips that write and plans again. Before local changes are sent, the file is checked again as well. Saved baselines hold the values that were actually sent or written, not a later re-read of the file.
- **Older map rows.** Map rows saved before iBroadcast artwork IDs and change times were stored have no baseline for them. On their first real sync, the current iBroadcast artwork ID is saved as the baseline and the file change time is stored, but the local cover is not overwritten just because the two covers differ. A cover edit made in iBroadcast before this version is therefore not pulled into a song with an old row; cover edits made after the first real sync (a new artwork ID) are pulled as usual. This keeps local cover upgrades safe. What-if never downloads iBroadcast artwork just to compare old rows.
- **Status chip.** The **Local file changed - sync pending** status in Library & sync status still looks only at the local file's size, modification time and change time against its saved snapshot. An iBroadcast-only edit does not mark the song as changed there; it appears under **Changes to sync** in What-if.

Notes and limits:

- Tag edits, cover uploads, trash, and audio uploads use iBroadcast web/uploader endpoints that are not part of the official public API. They can change without notice.
- A sync can read the local tags that were in the file, not every field: lyrics, comments, composers, and extra artists are not sent.
- Empty local fields are never pushed, so clearing a tag locally does not clear it in iBroadcast, and removing a cover locally does not remove it there. Empty iBroadcast fields are not pulled into local files either.
- Covers are read only from the audio file's embedded pictures (front cover, else the first picture). Separate image files such as `cover.jpg` in the same folder are not checked. If a tool adds a second front-cover picture instead of replacing the first, the first front cover is the one compared and uploaded.
- If a replacement file keeps the same format, bitrate, sample rate, channels, and length (within 1.5 s) and its tags did not change, it is treated as unchanged audio.
- iBroadcast refuses album edits while the account setting **Combine Multi-Disc Album Sets** is on; album field changes then fail and show as errors.
- A replacement upload is a new track in iBroadcast. It gets the old album name (with the old tags), but it is not merged back into the old album entry, so an album can be split after a replacement.
- A new-song upload is also a new track with its own album entry (renamed to the file's album). When several songs of one album are uploaded, iBroadcast can keep one album entry per track.
- Uploads have a 30 minute timeout rather than the 60 second API timeout, but the whole file is held in memory while it is sent.

### Upload new Downtify songs to iBroadcast

Downtify songs that have no iBroadcast match (shown as **Only in Downtify** in Library & sync status) are uploaded to iBroadcast so both libraries hold the same songs.

- **Where the audio comes from.** If the file is in the shared music folder (`/music`), it is uploaded from there. Files under Downtify's `slskd/` (Soulseek downloads left in place) or `ext/` folders live outside the shared folder; Navi-Broadcast reads them from Downtify (`GET /media/<path>` with the Downtify token) into a temporary `.nbpart` file for the upload, then deletes the temporary file. Nothing is copied into `/music` for those songs. Downtify-only songs with no readable file in either place are reported and skipped.
- **When it runs.** A full sync (Sync now or the timer) uploads them when checklist is complete, download sync is on and **Repair & tag sync** is on (default). The **Upload missing songs to iBroadcast** button after step 4 uploads them at once: it needs checklist steps 1 to 3, works when Repair & tag sync is off, and is refused while another sync runs. While **What-if** is on, both only preview the upload (no file is fetched from Downtify and nothing is uploaded). A song that is not confirmed yet never needs a manual restart: when the checklist is complete, download sync is on, **Repair & tag sync** is on and **What-if** is off, the timer retries pending uploads by itself about one minute after the last sync run, without waiting the full sync interval.
- **Confirmation after each upload.** After an upload, Navi-Broadcast waits for the iBroadcast library watcher to publish a library that lists the new song, checking every 5 seconds (`NAVI_UPLOAD_CONFIRM_INTERVAL_SECONDS`) for up to 4 minutes (`NAVI_UPLOAD_CONFIRM_TIMEOUT_SECONDS`; both can also be changed in the Settings tab) and only then starts the next song. While any upload waits, the watcher reads the library at that interval, and every waiting upload checks the same published snapshot. First it looks for the track ID from the upload reply. If the reply named no ID, or that ID is not in the library yet, it also searches the library for the song by title, artist and length and uses that track only when the match is unique and the track is not mapped to another Downtify song. It then maps that ID, sets its tags and cover, and removes the pending entry. If the song is still not listed after 4 minutes, the audio is uploaded again and checked for another 4 minutes. If the library cannot be read at all during the wait, the audio is not uploaded again; the song stays pending until a later run can read the library. A transient upload error (network error, timeout, server error or rate limit) also waits and searches before the upload is tried again. If the song is still not listed after the wait, it is counted as failed for this run, the pending entry is kept with its uploaded IDs, and the next run checks and tries again (the log shows the waiting and retry steps). With **What-if** on, or when **Repair & tag sync** is off, pending uploads are only retried when you press the upload button with What-if off.
- **What is set on the new track.** Tags come from the local file, with empty fields filled from Downtify's metadata; the cover is uploaded when the file has one. The map and download rows are saved under the new iBroadcast track ID with the Downtify track ID, so the song shows as linked and synced.
- **Duplicates.** Before any audio upload, Navi-Broadcast applies the same duplicate rules iBroadcast uses after uploads: the upload checksum list (MD5 byte match), the iBroadcast library (same track number, title, artist and album, or the same stored file path) and copies already claimed by another worker in the same run. The checksum list is required for every real audio upload, including audio replacement, so nothing is uploaded when that check fails. These tag checks treat a title with the artist name in front (`Artist - Song`), a repeated artist prefix (`Artist - Artist - Song`), or a `[Clean]`/`(Explicit)` or feature/remaster tag as matching the clean plain title when the artist, album and track number match. The plan and the upload worker also skip a Downtify song when iBroadcast already has the same artist, clean title and length within 3 s (or a copy claimed in the same run), even when the track number, album or tags differ. The tag and path checks before upload are pre-upload guards; iBroadcast's own path check is mainly for MediaSync Lite and desktop app uploads, and stored library paths are often folder labels, so Navi-Broadcast only matches an exact normalized file path. The What-if preview skips tag duplicates confirmed against the local file tags and exact stored-path matches; MD5 duplicates are caught at upload time. The duplicate check also runs before a pending upload is sent again, so a copy that iBroadcast removed is not uploaded again; its pending entry is cleared. Downtify copies that its duplicate review would merge into another file are skipped until the merge (`pending_merge_skipped`); only the copy Downtify recommends keeping is uploaded. A song is uploaded only once even if setting its tags, cover or map fails: the new track ID is saved in `pending_uploads`, and the next upload run finishes it without uploading the file again. If an upload retry created an extra copy of the song, Navi-Broadcast moves the extra copy to the iBroadcast trash after the confirmed track is mapped. A copy that is not listed in iBroadcast yet is remembered in `upload_leftovers` and moved to the trash on a later sync when it appears and matches the song; an ID that points at another song is left alone.
- **No second copy from download sync.** Mapped songs whose Downtify file is in `slskd/` or `ext/` are skipped by the download plan and the update plan (shown as "in Downtify's own folder"), so download sync does not fetch another copy into `/music`, and missing-file false alarms are not shown for them. Their status is **Linked - file is in Downtify's slskd/ext folder, not the shared music folder**.

### Duplicate songs

Navi-Broadcast shows the same duplicate groups as Downtify's Doctor and cleans up the iBroadcast side. It uses only the Downtify and iBroadcast HTTP APIs, does not start a Doctor job, and never deletes Downtify files or changes Downtify's merge state. The separate artist-prefixed MP3 copy cleanup below only moves the extra MP3 copies it lists to the app data backup folder.

- **Check duplicate songs** (`GET /api/library/duplicates`) reads both libraries and shows each duplicate group, which copy Downtify's Doctor recommends keeping, the copies to merge into it, and any merged iBroadcast copies to clean. It changes nothing.
- **Clean iBroadcast duplicates** (`POST /api/library/dedupe`) does the iBroadcast cleanup. With **What-if** on it only previews. It needs checklist steps 1 to 3, and it is refused while another sync or cleanup is running. Duplicate Downtify groups that are not merged yet are only reported: do the merge in Downtify's Doctor.
   - **Duplicate rules.** The rules match Downtify's Doctor: files are duplicates when they have the same base file name and size, or the same normalized artist and title with lengths within 3 seconds. Titles that differ only by an artist prefix (also repeated), a `[Clean]`/`(Explicit)` tag, or a feature/remaster tag match. Unknown lengths do not match. The recommended copy is the copy in the most playlists (from `playlists` in Downtify's library rows), with ties going to the largest file, then the first path in sorted order. This matches Downtify's Doctor duplicate review.
- **While a group waits for its merge.** Upload sync uploads only the copy Downtify recommends keeping. The extra copies wait until Downtify merges them and are counted as `pending_merge_skipped` in the upload plan and report. A linked extra copy does not stop the recommended copy from being uploaded; the extra iBroadcast copy stays until the merge cleanup.
- **Artist-prefixed MP3 copies.** An older upload bug could upload a Downtify MP3 whose title starts with the artist name (`TLibs - Apologies`) as a new iBroadcast song while a larger WAV or FLAC copy with the clean title (`Apologies`) already existed. `GET /api/library/prefixed-duplicates` previews these extra MP3 copies. `POST /api/library/prefixed-duplicates` moves each eligible MP3 to `/data/removed-duplicate-copies/<timestamp>/`, trashes its iBroadcast track, removes its map and download rows, and asks Downtify to rescan. It only acts when the kept copy is a larger lossless file in the shared folder with a clean iBroadcast title, the extra copy is an MP3 with an artist-prefixed iBroadcast title and the same clean title, and the extra track is not in Downtify playlists or likes or in an iBroadcast playlist. The kept original is never changed. With What-if on it only previews.
- **After a merge in Downtify.** Downtify removes the extra file and keeps an alias for the old track ID. When an iBroadcast track's mapped Downtify file is gone but its song is still in Downtify, Navi-Broadcast finds the kept file by the alias (`GET /api/v1/tracks/{id}`) or by the song and length. Old Downtify IDs are saved locally (`downtify_dead_ids`) before a map row clears them, so the alias lookup still works after a normal sync has run:
  - If another healthy iBroadcast track is linked to the kept file, it moves iBroadcast playlists to that track, trashes the extra track, and removes its map and download rows. If a playlist update fails, it does not trash that track and tries again on the next run.
  - If the old audio matches the kept file (same base name and size, or same MD5), it only points the map and download rows at the kept file without uploading.
  - If Downtify kept a different file, it uploads the kept file as a new iBroadcast track, sets its tags, cover and rating, moves playlists, trashes the wrong track, and points the map row at the kept file. Only one replacement per kept file runs at a time; the next run sees the new track as the healthy link and trashes any other stale copies.
   - **No new queues.** Upload sync skips an unlinked Downtify track when its song and length (or file name and size) match a song already linked in iBroadcast, or when iBroadcast already has the same artist, clean title and length within 3 s (or the same MD5, track number/title/artist/album with tag and prefix variants, or exact stored file path). Real uploads also reserve these keys across workers in the same run and stop if the checksum list cannot be read, so a duplicate copy is not uploaded. Download sync skips a stale iBroadcast track whose mapped file is missing when its song matches a live Downtify track that is already linked to another playable iBroadcast track (`duplicate_of_linked`), or when any live Downtify track has the same artist, clean title and length within 3 s (`duplicate_of_downtify`). It shows that reason instead of queueing a download.
- **Limits.** Downtify's device API does not list the Doctor's **Kept apart** choices or every account's folder owner. Cleanup does not apply those Doctor choices and does not split groups by account folder. Check the preview before a live run on a multi-account library. The alias lookup is best effort; if it fails, the song name and length match is used.

## Folder layout and volumes

Navi-Broadcast keeps everything it remembers in **one app data folder**. Map it to one host folder so it survives container restarts, upgrades and rebuilds.

| Host setting (`.env`) | Container path | Purpose |
| --- | --- | --- |
| `APP_DATA_FOLDER` (default `./data`) | `/data` | One app data folder. Holds `navi.db` with all settings and saved data: iBroadcast and Downtify connections (URLs, usernames, tokens, client ID/secret), admin login, sessions and API key, the Downtify track map (`sync_map`, `downloads`, `local_meta`, `track_aliases`), Downtify snapshot and checklist reports, mirror events, previews, pending replacements, pending uploads and late upload copies waiting for a trash check (`upload_leftovers`), the cached Downtify users and playlist owners (`downtify_playlist_directory`), and the iBroadcast folder map (`downtify_playlist_folders`). Also holds the cached iBroadcast library (`library.json`) and temporary upload files (`tmp/`). |
| `MUSIC_FOLDER` (default `./music`) | `/music` | Downloaded songs. Map it to the same host folder that Downtify uses as its music folder. Scan & link checks this folder against the Downtify API. |

No connection details or map data are kept anywhere else in the container. The `NAVI_*` and `IBROADCAST_*` environment variables are only defaults; connection details, sync timers, worker counts and confirmation timings entered in the web UI are saved in the app data folder and win over the defaults. `NAVI_DATA_DIR` can change the container path from `/data` when you run the binary directly. Back up the app data folder to keep all settings and the map.

## Environment variables

| Variable | Default | Notes |
| --- | --- | --- |
| `APP_DATA_FOLDER` | `./data` | Host app data folder with all settings, tokens, map and cached library (Compose only). |
| `MUSIC_FOLDER` | `./music` | Host music folder (Compose only). |
| `NAVI_DATA_DIR` | `/data` | App data folder inside the container. |
| `NAVI_MUSIC_DIR` | `/music` | Music folder inside the container. |
| `NAVI_PORT` | `4533` | HTTP port. |
| `NAVI_HOST` | `0.0.0.0` | Listen address. |
| `NAVI_SYNC_INTERVAL_SECONDS` | `1800` | Seconds between automatic full syncs (30 minutes by default); `0` disables scheduled full syncs. Can also be changed live in the Settings tab. |
| `NAVI_DOWNLOAD_WORKERS` | `3` | Number of parallel download workers (1 to 8). Each worker checks the map before it starts a song and sends finished downloads to one shared Downtify confirmer. Can also be changed in the Settings tab. |
| `NAVI_SYNC_WORKERS` | `3` | Number of parallel sync workers (1 to 8). They write local changes, send tag and cover changes to iBroadcast, and upload Downtify songs at the same time. Shared state is locked; audio replacements run one at a time so playlist updates stay consistent. Can also be changed in the Settings tab. |
| `NAVI_SIDE_SYNC_INTERVAL_SECONDS` | `15` | How often the background sync pass checks for new songs and edits while downloads are running (0 turns it off). A queued Sync now request wakes it at once. Can also be changed live in the Settings tab. |
| `NAVI_IB_RATE_LIMIT_PAUSE_MS` | `2500` | Base pause in milliseconds before retrying an iBroadcast API call that hit its rate limit. Retries pause all sync workers for longer on each repeat, then widen the spacing between API calls. |
| `NAVI_IB_REFRESH_RETRY_MS` | `15000` | Wait after a temporary iBroadcast login refresh failure before trying again. The saved account stays connected during outages and rate limits; only an explicit rejected login asks you to reconnect. |
| `NAVI_PLAYLIST_SYNC_INTERVAL_SECONDS` | `60` | Seconds between automatic two-way playlist syncs; `0` turns the playlist timer off. Can also be changed live in the Settings tab. |
| `NAVI_DOWNLOAD_QUALITY` | `orig` | `orig` or `128`. Can also be changed in the Settings tab. |
| `NAVI_DOWNTIFY_URL` | empty | Optional default Downtify URL (for example `http://downtify:8000`). The URL and login are normally entered in the setup checklist. |
| `NAVI_DOWNTIFY_CONFIRM_ATTEMPTS` | `10` | How many times to check Downtify for a new download (with a folder rescan) before that file counts as failed. After 5 unconfirmed files in a row with no success, downloads stop. Can also be changed in the Settings tab. |
| `NAVI_DOWNTIFY_CONFIRM_DELAY_MS` | `1000` | Milliseconds between those Downtify checks. Can also be changed in the Settings tab. |
| `NAVI_UPLOAD_CONFIRM_TIMEOUT_SECONDS` | `240` | How long (in seconds) to wait for iBroadcast to list an uploaded song before uploading it again. Can also be changed in the Settings tab. |
| `NAVI_UPLOAD_CONFIRM_INTERVAL_SECONDS` | `5` | Seconds between iBroadcast library checks during that wait. Can also be changed in the Settings tab. |
| `NAVI_PENDING_UPLOAD_RETRY_SECONDS` | `60` | Seconds after the last sync before the timer retries pending uploads automatically (when Repair & tag sync and download sync are on). Can also be changed live in the Settings tab. |
| `IBROADCAST_CLIENT_ID` | empty | Optional fallback app credentials. Normally entered in the UI. |
| `IBROADCAST_CLIENT_SECRET` | empty | Optional fallback app secret. |
| `NAVI_OAUTH_URL`, `NAVI_API_URL`, `NAVI_LIBRARY_URL`, `NAVI_STREAMING_URL`, `NAVI_ARTWORK_URL` | iBroadcast servers | Override endpoints (used by tests/mocks). |
| `NAVI_UPLOAD_URL`, `NAVI_ARTWORK_UPLOAD_URL` | iBroadcast upload servers | Override audio/cover upload endpoints (used by tests/mocks). |
| `NAVI_LIBRARY_TTL_SECONDS` | `120` | Library cache lifetime. Can also be changed in the Settings tab. |

Settings saved in the **Settings** tab are stored in `navi.db` and win over these defaults. `NAVI_DATA_DIR`, `NAVI_MUSIC_DIR`, `NAVI_HOST` and `NAVI_PORT` are startup settings and stay environment-only. The endpoint overrides (`NAVI_OAUTH_URL`, `NAVI_API_URL`, `NAVI_LIBRARY_URL`, `NAVI_STREAMING_URL`, `NAVI_ARTWORK_URL`, `NAVI_UPLOAD_URL`, `NAVI_ARTWORK_UPLOAD_URL`) and the iBroadcast retry waits (`NAVI_IB_RATE_LIMIT_PAUSE_MS`, `NAVI_IB_REFRESH_RETRY_MS`) also stay environment-only.

## Limits

- Song downloads are one way: new songs come only from iBroadcast → folder. (Playlists sync in both directions; see Automatic two-way playlist sync.) Uploads go the other way only for Downtify tracks that have no iBroadcast match yet (and for repairs/tag edits of mapped songs); Navi-Broadcast is not a general upload tool for files that Downtify does not list.
- Songs in Downtify's `slskd/`/`ext/` folders are uploaded by reading them from Downtify's `/media/<path>` endpoint. That endpoint is not part of Downtify's public API docs; if a Downtify update changes it, the upload fails with an error in the log and the song stays listed as Only in Downtify.
- New-song uploads use iBroadcast's uploader endpoints, like audio replacements; they are tested against the fake server in the test suite and need a real-world check with your own account.
- Repair & tag sync is new. Its write and upload calls follow iBroadcast's web and uploader traffic, not the public developer API, so the live account paths need real-world checking.
- Navi-Broadcast is a Subsonic bridge, not a full Navidrome replacement. It serves the endpoints Downtify needs plus common browse/search/cover/stream calls.
- The Downtify connection uses Downtify's own API (`/api/auth/token`, `/api/v1/library`). A sync stops with an error if Downtify can not be reached; the timer waits a full interval before trying again. The Downtify API was tested against a fake server; check it with your running Downtify instance. `NAVI_DOWNTIFY_URL` is only a default URL; the settings saved in the UI win.

## Development

```bash
cargo check
cargo test          # integration tests use a fake iBroadcast server
cargo run -- serve  # uses NAVI_DATA_DIR and NAVI_MUSIC_DIR, defaults /data and /music
```

The container workflow builds `linux/amd64` images. On a push to `main` it pushes `latest`, the branch name and the short commit SHA; a `v*` tag also pushes the version tag. Pull requests run the tests only.

Commands: `navi-broadcast serve` (default), `navi-broadcast token` (print the first-run setup token), `navi-broadcast version`.

> Note: the Compose file mounts the folders with `:Z` so Podman on SELinux systems (for example Fedora) can read and write them. Docker and non-SELinux systems ignore this label.
