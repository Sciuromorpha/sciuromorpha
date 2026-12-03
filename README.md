# Sciuromorpha

**English** | [简体中文](README.zh-CN.md)

**Sciuromorpha** is a self-hosted, lightweight personal data lake and media vault built in Rust. It decouples the control plane (PostgreSQL + NATS JetStream + Meilisearch) from the data plane (SHA-256 content-addressed staging and multi-tier storage), with a zero-bundler, zero-CDN SSR + HTMX web interface (light/dark themes and `en` / `zh-CN` / `zh-TW` / `ja` i18n).

---

## What It Can Do

- **Multi-Source Media Archiving & Derived Assets**
  - Captures videos, audio, image galleries, and posts via `yt-dlp` and `gallery-dl`, preserving original metadata and URLs (with automatic tracking-parameter stripping and deduplication).
  - Rule-driven derivatives via `ffmpeg`: automatically extracts MP3 audio tracks (with ID3 tags) for audio-only playback, generates WebP thumbnails, and extracts subtitle text for full-text search.
  - Pure-Rust **PDQ 256-bit** perceptual hashing + PostgreSQL `pgvector` HNSW index for automatic near-duplicate / similar image discovery.
- **Multi-Replica Content-Addressed Storage (CAS) & Cold Tiering**
  - Decouples logical `items`, physical `blobs` (SHA-256 deduplicated), and `blob_replicas`.
  - Syncs across **local ZFS**, **Garage (S3)**, mandatory-encrypted **`rclone crypt`** cloud remotes, **hot-plug cold disks** (with graceful pause/resume), and **offline LTO tape libraries** via [`ltoarc`](https://github.com/qip/ltoarc) (sequential batch archiving + linear tape-order stage-in with staging lease).
- **Read-Only Immich Federation**
  - Incrementally indexes photos from an existing Immich instance (GPS, people, albums, OCR text) without duplicating files, streams media through the backend proxy, and supports a safe **Promote** workflow (copy to local CAS, verify SHA-256, then move to Immich trash).
- **Provenance, Entity Resolution & Backfill**
  - Two-layer author model (`authors` + `author_identities`) so merging cross-platform handles never loses original attribution, plus an item-to-item relation graph (`item_relations`).
  - Non-destructive JSONB `extra_meta` merging (`||`) and an owner-only Backfill API to reprocess historical items whenever new workers are added.
- **CJK + English Search & Fine-Grained ACL**
  - **Meilisearch** full-text search with double-checked PostgreSQL ACL filtering and backend streaming proxy (HTTP `Range` supported).
  - **OIDC SSO** for the owner, scoped Personal Access Tokens (`sci_pat_...`), Peer Magic Links, and limited-use Guest share links.
  - Companion zero-build MV3 browser extension (`sciuromorpha-clipper`) with server-driven HTMX forms, ephemeral cookies, and an encrypted credential / OAuth proxy.

---

## Workspace Layout

| Crate | Role |
| :--- | :--- |
| `sciuromorpha-common` | Shared NATS command/event protocols, domain models, and `StagingStore` trait (LocalFS / S3) |
| `sciuromorpha-core` | Axum HTTP gateway, Askama + HTMX SSR UI, OIDC/PAT/Peer/Guest auth, Meilisearch sync, state machine |
| `ingest-agent-media` | Media ingestion worker wrapping `yt-dlp` and `gallery-dl` |
| `media-agent` | Processing worker for `ffmpeg` audio extraction, WebP thumbnails, subtitles, and PDQ perceptual hashing |
| `storage-agent` | Replication & stage-in worker (daemon for ZFS/Garage S3/`rclone crypt`, batch CLI for `cold-disk` and `lto`) |
| `connector-agent-immich` | Incremental read-only metadata sync connector for Immich |

---

## Quick Start

### 1. Prerequisites

- **Rust** toolchain (1.85+)
- **PostgreSQL 17+** with the [`pgvector`](https://github.com/pgvector/pgvector) extension
- **NATS Server** with JetStream enabled (`nats-server -js`)
- **Meilisearch**
- External media tools on `PATH`: `ffmpeg`, `ffprobe`, `yt-dlp`, `gallery-dl`
- *(Optional)* `rclone` (for encrypted cloud backup), `ltoarc` + `sqlite3` (for LTO tape archiving)

### 2. Configure Environment

```bash
cp .env.example .env
```

Edit `.env` to set `DATABASE_URL`, `NATS_URL`, `MEILI_URL`, `MEILI_API_KEY`, `STAGING_DIR`, and `ZFS_ARCHIVE_DIR`.

- For zero-copy local ZFS archiving, place `STAGING_DIR`, `TMPDIR`, and `ZFS_ARCHIVE_DIR` on the same ZFS dataset (e.g. `/mnt/zfs-hot/.cache`, `/mnt/zfs-hot/.cache/.work`, `/mnt/zfs-hot`); separate datasets automatically fall back to verified stream copy.
- For quick local testing without OIDC SSO, set `DEV_OWNER_MODE=true`.
- For production, keep `DEV_OWNER_MODE=false` and configure `OIDC_*`, `CREDENTIALS_MASTER_KEY`, and `WORKER_INTERNAL_TOKEN`.

### 3. Build & Run

```bash
cargo build --workspace
```

Start the core gateway first (it automatically applies SQL migrations in `migrations/` and configures the Meilisearch `vault_items` index), then start the workers:

```bash
# Terminal 1: Core gateway & Web UI (default http://0.0.0.0:3000)
./target/debug/sciuromorpha-core

# Terminal 2: Media ingestion worker
./target/debug/ingest-agent-media

# Terminal 3: Media derivative & PDQ pHash worker
./target/debug/media-agent

# Terminal 4: Storage replication daemon (ZFS / Garage S3 / rclone crypt)
./target/debug/storage-agent
```

Optional Phase 3 batch / connector commands:

```bash
# Immich incremental metadata sync
./target/debug/connector-agent-immich

# Hot-plug cold disk batch sync / restore
./target/debug/storage-agent cold-disk sync --backend cold-disk-1 --mount /mnt/cold-disk
./target/debug/storage-agent cold-disk restore --backend cold-disk-1 --mount /mnt/cold-disk

# Offline LTO tape batch sync / restore (via ltoarc)
./target/debug/storage-agent lto sync --backend lto-main --tape DC8001L8..DC8008L8 --catalog /srv/vault-state/ltoarc-catalog.db
./target/debug/storage-agent lto restore --backend lto-main --catalog /srv/vault-state/ltoarc-catalog.db
```

---

## Roadmap

- **Phase 1 — Core Vault & Multi-Replica CAS** *(Completed)*
  - PostgreSQL CAS schema, NATS JetStream control plane, Axum + Askama/HTMX UI, `yt-dlp`/`gallery-dl` ingest, `ffmpeg` MP3/thumbnail/subtitle derivatives, ZFS & Garage S3 backends, rule engine, author merging, Peer/Guest ACLs.
- **Phase 2 — Browser Clipper, SSO & Credential Proxy** *(Completed)*
  - Companion Chromium/Firefox MV3 clipper, OIDC SSO, scoped PATs (`sci_pat_...`), AES-256-GCM credential vault & OAuth PKCE proxy, URL cleaning/deduplication, cascading item/blob deletion.
- **Phase 3 — Federation, Cold Tiering & Perceptual Hashing** *(In Verification)*
  - [x] Immich read-only federation, streaming proxy, and safe Promote workflow.
  - [x] Mandatory-encrypted `rclone crypt`, hot-plug `cold-disk`, and `ltoarc` LTO batch sync/restore + `/storage/cold` UI.
  - [x] Pure-Rust PDQ 256-bit perceptual hashing + `pgvector` HNSW similarity graph.
  - [x] Web UI redesign with light/dark theme toggle, 4-language i18n (`en` / `zh-CN` / `zh-TW` / `ja`), and zero-CDN bundled HTMX.
  - [ ] Split services into dedicated production Incus LXC containers.
- **Phase 4 — Documents & Heterogeneous AI Workers** *(Planned)*
  - SingleFile HTML web snapshots and PDF full-text indexing.
  - Standalone Python/ONNX/GPU workers via NATS `meta_patch` + Backfill: AI image auto-tagging (WD14 / lightweight VLM), GPU OCR, and Whisper speech-to-text transcription.

---

## Documentation & License

- Detailed architecture & data model specification: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- Licensed under the [MIT License](LICENSE).
