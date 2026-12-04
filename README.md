# Stremnab for HolyArrs

> **Disclaimer & Non-Affiliation:** This repository is an open-source protocol adapter (bridge) only. It does **not** host, index, search public trackers, distribute copyrighted media, or ship pre-configured third-party addon/indexer URLs. All endpoints (`stremnab_url` and downstream streams) must be supplied and self-hosted by the end user.

A lightweight, standard-library-only Go plugin for **HolyArrs (v1.3.6+)** that bridges HolyArrs to your self-hosted **Stremnab** server and handles both user-supplied **direct HTTP/HTTPS streams** (`.mkv`, `.mp4`, `/resolve/...` links) and **BitTorrent streams** (`magnet:` / `infoHash`).

> **Important Dependency:** This plugin is a thin HolyArrs client/bridge and **requires the companion Stremnab Rust server package to be running separately on a server** (e.g., via Docker on the same host/network such as `http://stremnab:8787`, or another reachable machine). Without a running Stremnab Rust backend instance configured in `stremnab_url`, searches and stream resolution will not work.

## How the Bridge Works

Because HolyArrs's sandbox blocks unlisted outbound internet domains by default, running your own self-hosted **Stremnab** Rust server (`http://stremnab:8787`) on a separate container or host lets Stremnab query your user-configured addons unrestricted while this plugin integrates search and HTTP downloading natively inside HolyArrs:

1. **Torznab Bridge (`stremio.go` via `sources.releases`):**
   - HolyArrs sends movie (`t=movie`), episode (`t=tvsearch`), or text (`t=search`) queries to `plugin://stremnab/api`.
   - The plugin forwards them to `<stremnab_url>/api` (`http://stremnab:8787/api`).
   - Your Stremnab server queries all enabled Stremio addons in its Web UI list and returns Torznab XML.
   - The plugin splits the results cleanly:
     - **BitTorrent / magnet items** (`magnet:` / `application/x-bittorrent`) stay `torrent` so HolyArrs sends them straight to your configured torrent client (e.g. qBittorrent).
     - **Direct HTTP / Debrid links** (`http://` / `https://`) are cached and rewritten to `plugin://stremnab/get?id=...` (`application/x-stremio-http`) so HolyArrs routes them to this plugin's downloader.
2. **HTTP / Debrid Downloader (`downloader.go` via `sources.downloader`):**
   - Registers custom download type `stremio-http` (HolyArrs v1.3.6+).
   - Follows HTTP `301`/`302` redirects (e.g. `/resolve/...` to Debrid CDNs) through HolyArrs's outbound proxy.
   - Resolves `.mkv`/`.mp4` filenames from `Content-Disposition` or the final URL path, streams to a `.part` file inside HolyArrs's managed staging area (`HOLYARRS_PLUGIN_DATA/downloads`) with a fixed 64 KiB buffer, atomically renames on completion, and lets HolyArrs's importer automatically place and organize Movies and TV Shows into your configured library folders.
   - Cleans up `.part` files on cancellation or `SIGINT`/`SIGTERM`.
3. **Live Progress Visibility (`progress_ui.go` via `pages.home-widget`):**
   - Publishes a live **Stremnab Downloads** card to HolyArrs **Home** (`pages.home-widget`) showing active percentages, transferred bytes, speed, ETA, and recent completed/failed items linking straight to HolyArrs's built-in **Downloads** view (`/downloads`).
   - Emits transfer progress milestones every 30s to HolyArrs plugin logs.

## Project Structure

```text
LICENSE
README.md
holyarrs-plugin.json   # Plugin manifest (stremio-http, actions, settings)
icon.svg               # Plugin logo
go.mod                 # Go module (standard library only)
main.go                # Settings loader, HolyArrs Bearer IPC loops, signal handling
stremio.go             # Self-hosted Stremnab Torznab bridge and stream cache
downloader.go          # Redirect-following HTTP/Debrid downloader and staging manager
progress_ui.go         # Home widget card renderer and job sorting
stremio_test.go        # Bridge and Torznab tests
downloader_test.go     # Downloader redirect, staging, atomic rename, and cleanup tests
progress_ui_test.go    # Home widget, manifest, and notification callback tests
```

## Settings & Sandbox Permissions

### Settings (`HOLYARRS_PLUGIN_SETTING_<KEY>`)
- `stremnab_url` (`text`): Self-hosted Stremnab server URL (e.g. `http://stremnab:8787`). Also add `stremnab:8787` in HolyArrs's **Also allow your own server** box.
- `stremnab_api_key` (`secret`): Optional API key if authentication is enabled on your Stremnab server.
- `enable_http` (`toggle`, default `true`): Ingest HTTP/Debrid `stream.url` items via `stremio-http`.
- `enable_torrents` (`toggle`, default `true`): Emit torrent/magnet items for your configured torrent downloader.

### Sandbox Access
- **Hosts (`access.hosts`):** None pre-declared (`[]`, no wildcards or third-party domains). Add your own self-hosted bridge (`stremnab:8787`) and any stream host you use under HolyArrs's **Also allow your own server** box.
- **Folders (`access.folders`):** None requested (`[]`). Downloads stage automatically inside HolyArrs's managed `HOLYARRS_PLUGIN_DATA/downloads` directory without prompting for folder paths, and HolyArrs's own importer moves and names completed files into your Movies and TV library folders.
- **Actions (`access.actions`):** `sources.releases`, `sources.downloader`, `pages.home-widget`.

## Building for Linux

```sh
go vet ./...
go test -v ./...

# Linux amd64 (x86_64)
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -mod=readonly -o build/amd64/plugin .

# Linux arm64 (Raspberry Pi / aarch64)
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -mod=readonly -o build/arm64/plugin .

# Linux armv7
CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build -trimpath -mod=readonly -o build/armv7/plugin .
```

## Loading & Verifying in HolyArrs Developer Mode

1. In HolyArrs (v1.3.6+), enable **System > Plugins > Add (`+`) > Build with code > Turn on developer mode**.
2. Copy `holyarrs-plugin.json`, `icon.svg`, and the compiled `plugin` binary into `<config>/plugins/_dev/stremnab/` (`/config/plugins/_dev/stremnab/` in Docker).
3. In **Plugins**, click **Install from folder** (or **Reload**), and add `stremnab:8787` under **Also allow your own server** (no folder configuration needed).
4. Open **Settings** on the plugin card, set **Self-hosted Stremnab URL** to `http://stremnab:8787`, and save.
5. Add a **Source** (`Settings > Sources > Add`, format `Torznab`, URL `plugin://stremnab`, protocol `stremio-http`) and click **Test**.
6. Add a **Downloader** (`Settings > Downloaders > Add > From a plugin`, `plugin://stremnab`, type `stremio-http`) and click **Test**.
7. Ensure your Stremnab container has `TORRENTS_ONLY=false` if you want it to emit Debrid/HTTP links alongside magnets.
