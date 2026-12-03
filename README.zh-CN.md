# Sciuromorpha

[English](README.md) | **简体中文**

**Sciuromorpha** 是一个基于 Rust 构建的自托管、轻量无膨胀的个人数据湖与多媒体归档库。项目采用控制面（PostgreSQL + NATS JetStream + Meilisearch）与数据面（SHA-256 内容寻址热中转区 + 多层冷热存储）彻底解耦的架构，并提供零前端打包、零外部 CDN 的 SSR + HTMX Web 界面（支持浅/暗双主题与 `en` / `zh-CN` / `zh-TW` / `ja` 多语言）。

---

## 核心功能

- **多源媒体归档与衍生资产**
  - 封装 `yt-dlp` 与 `gallery-dl` 抓取视频、音频、多图/插画与帖文，自动清洗常见追踪参数并去重，完整保留原始元数据与出处。
  - 基于规则引擎自动调用 `ffmpeg` 生成衍生资产：从视频剥离 MP3 音轨（写入 ID3 标签，支持检索页一键“仅听音频”）、生成 WebP 缩略图、抽取字幕文本纳入全文检索。
  - 内置纯 Rust 实现的 **PDQ 256-bit** 感知哈希与 PostgreSQL `pgvector` HNSW 索引，自动发现相似图与重复图。
- **多副本内容寻址存储（Multi-Replica CAS）与冷热分层**
  - 逻辑条目（`items`）、物理内容（`blobs`，按 SHA-256 去重）与副本位置（`blob_replicas`）三层解耦。
  - 支持在 **本地 ZFS**、**Garage (S3)**、强制加密的 **`rclone crypt`** 云盘、**热插拔移动冷盘**（支持拔盘优雅暂停与断点续传）以及基于 [`ltoarc`](https://github.com/qip/ltoarc) 的 **离线 LTO 磁带库**（大缓存顺序批次归档 + 按带序线性回迁与热 Cache 冷却租约）之间分层归档。
- **Immich 零冗余联邦检索**
  - 单向增量同步现有 Immich 实例的照片元数据（GPS 地点、人脸人物、相册 ACL、OCR 文本），不重复拷贝原图；通过后端流式代理安全分发，并支持“先转存本地 CAS 校验 SHA-256，再移入 Immich 回收站”的渐进清洗（Promote）工作流。
- **数据血缘、两层作者归户与存量补跑**
  - 区分自然人/实体（`authors`）与跨平台账号/马甲（`author_identities`），合并大小号不丢失历史署名；通过 `item_relations` 记录条目间的引用、转发、二创与相似关系。
  - 支持 JSONB 增量合并（`extra_meta || patch`）与 Backfill API，后续接入新 Worker 时可随时对历史存量无痛补跑。
- **中日英高精度检索与细粒度 ACL**
  - **Meilisearch** 全文检索配合 PostgreSQL 二次鉴权双保险，所有媒体经由后端流式代理（支持 HTTP `Range` 拖动进度条）防盗链。
  - 支持 Owner **OIDC SSO** 登录、最小权限 API Token（`sci_pat_...`）、同伴 Peer Magic Link 与限次 Guest 分享链接。
  - 配套零构建 MV3 浏览器剪藏插件（`sciuromorpha-clipper`），支持服务端驱动 HTMX 表单、阅后即焚 Cookie 与 AES-256-GCM 加密的统一站点凭证 / OAuth 代理。

---

## Workspace 目录结构

| Crate | 职责 |
| :--- | :--- |
| `sciuromorpha-common` | 共享 NATS 控制面指令/事件协议、领域模型与 `StagingStore` 抽象（LocalFS / S3） |
| `sciuromorpha-core` | Axum 核心网关、Askama + HTMX SSR 界面、OIDC/PAT/Peer/Guest 鉴权、Meilisearch 同步与状态机 |
| `ingest-agent-media` | 媒体抓取 Worker，封装 `yt-dlp` 与 `gallery-dl` |
| `media-agent` | 衍生处理 Worker，负责 `ffmpeg` 音轨剥离、WebP 缩略图、字幕抽取与 PDQ 感知哈希 |
| `storage-agent` | 存储同步与回迁 Worker（常驻模式负责 ZFS / Garage S3 / `rclone crypt`，批次 CLI 负责 `cold-disk` 与 `lto`） |
| `connector-agent-immich` | Immich 只读增量元数据同步连接器 |

---

## 快速上手

### 1. 环境依赖

- **Rust** 工具链（1.85+）
- **PostgreSQL 17+**（需启用 [`pgvector`](https://github.com/pgvector/pgvector) 扩展）
- **NATS Server**（开启 JetStream：`nats-server -js`）
- **Meilisearch**
- 外部媒体工具（位于 `PATH`）：`ffmpeg`、`ffprobe`、`yt-dlp`、`gallery-dl`
- *(可选)* `rclone`（加密云盘同步）、`ltoarc` + `sqlite3`（LTO 磁带归档）

### 2. 配置环境变量

```bash
cp .env.example .env
```

编辑 `.env`，配置 `DATABASE_URL`、`NATS_URL`、`MEILI_URL`、`MEILI_API_KEY`、`STAGING_DIR` 与 `ZFS_ARCHIVE_DIR`。

- 本地 ZFS 零拷贝优化：将 `STAGING_DIR`、`TMPDIR` 与 `ZFS_ARCHIVE_DIR` 置于同一 ZFS dataset 下（如 `/mnt/zfs-hot/.cache`、`/mnt/zfs-hot/.cache/.work`、`/mnt/zfs-hot`）即可启用 `hard_link` 双向零拷贝；分挂不同 dataset 时自动回退为带校验的流式拷贝。
- 本地快速试用（免 OIDC）：可将 `DEV_OWNER_MODE=true`。
- 生产环境：保持 `DEV_OWNER_MODE=false`，并配置 `OIDC_*`、`CREDENTIALS_MASTER_KEY` 与 `WORKER_INTERNAL_TOKEN`。

### 3. 编译与启动

```bash
cargo build --workspace
```

先启动 `sciuromorpha-core`（启动时会自动执行 `migrations/` 下的数据库迁移并初始化 Meilisearch `vault_items` 索引），再启动各 Worker：

```bash
# 终端 1：核心网关与 Web UI（默认 http://0.0.0.0:3000）
./target/debug/sciuromorpha-core

# 终端 2：媒体抓取 Worker
./target/debug/ingest-agent-media

# 终端 3：衍生处理与 PDQ 感知哈希 Worker
./target/debug/media-agent

# 终端 4：常驻存储同步 Worker（ZFS / Garage S3 / rclone crypt）
./target/debug/storage-agent
```

可选的 Phase 3 联邦同步与冷备批次命令：

```bash
# Immich 增量元数据同步
./target/debug/connector-agent-immich

# 热插拔移动冷盘批次同步 / 回迁
./target/debug/storage-agent cold-disk sync --backend cold-disk-1 --mount /mnt/cold-disk
./target/debug/storage-agent cold-disk restore --backend cold-disk-1 --mount /mnt/cold-disk

# 离线 LTO 磁带批次同步 / 回迁（通过 ltoarc）
./target/debug/storage-agent lto sync --backend lto-main --tape DC8001L8..DC8008L8 --catalog /srv/vault-state/ltoarc-catalog.db
./target/debug/storage-agent lto restore --backend lto-main --catalog /srv/vault-state/ltoarc-catalog.db
```

---

## 演进路线（Roadmap）

- **Phase 1 — 核心架构与多副本 CAS** *(已完成)*
  - PostgreSQL CAS 模型、NATS JetStream 总线、Axum + Askama/HTMX 界面、`yt-dlp`/`gallery-dl` 抓取、`ffmpeg` MP3/缩略图/字幕衍生、ZFS & Garage S3 存储、自动化规则引擎、作者归户合并、Peer/Guest ACL。
- **Phase 2 — 浏览器剪藏、SSO 与统一凭证代理** *(已完成)*
  - Chromium/Firefox MV3 剪藏扩展、OIDC SSO、最小权限 PAT（`sci_pat_...`）、AES-256-GCM 凭证池与 OAuth PKCE 代理、URL 清洗去重、条目/资产级联删除。
- **Phase 3 — 联邦检索、冷备分层与相似图去重** *(联调验证中)*
  - [x] Immich 只读联邦同步、内网流式代理与安全 Promote 清洗工作流。
  - [x] 强制加密 `rclone crypt`、热插拔 `cold-disk` 与 `ltoarc` LTO 磁带批次同步/回迁及 `/storage/cold` 管理页。
  - [x] 纯 Rust PDQ 256-bit 感知哈希 + `pgvector` HNSW 相似图自动关联。
  - [x] Web UI 视觉重构：浅/暗双主题切换、4 语言国际化（`en` / `zh-CN` / `zh-TW` / `ja`）与零 CDN 内嵌 HTMX。
  - [ ] 生产期按微服务拆分为独立 Incus LXC 容器。
- **Phase 4 — 全类型文档与异构 AI 推理 Worker** *(规划中)*
  - 网页快照（SingleFile HTML）与 PDF 全文抽取归档。
  - 通过 NATS `meta_patch` + Backfill 接入独立 Python/ONNX/GPU 异构 Worker：AI 图片自动打标（WD14 / 轻量 VLM）、GPU OCR 与 Whisper 语音转写。

---

## 架构文档与协议

- 完整架构规格与数据模型详见 [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- 基于 [MIT License](LICENSE) 开源。
