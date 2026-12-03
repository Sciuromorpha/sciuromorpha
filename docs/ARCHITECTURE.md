# Sciuromorpha — Personal Data Lake & Media Vault Architecture

> **组织 / 仓库规划**: `github.com/Sciuromorpha/sciuromorpha` (Rust Cargo Workspace Monorepo)
>
> **核心理念**: 一个自托管、轻量无膨胀、控制面与数据面解耦的个人多媒体与数据集中管理平台。

## 1. 项目目标与核心特性

1. **多源内容归档与衍生处理（MVP 第一梯队）**
   * 支持社交媒体/网页媒体抓取（视频、音频、多图/插画、推文等），保留原始标题、作者、URL、发布时间及原始元数据。
   * **规则驱动的衍生资产（Derived Assets）**：支持按来源/标签规则或手动触发，自动从视频剥离音轨转码为 MP3（写入 ID3 元数据）并关联回原条目，支持在检索结果中一键切换“仅听音频”模式；同时支持图片/视频封面缩略图生成与字幕文本抽取。
2. **多副本内容寻址存储（Multi-Replica CAS）**
   * 逻辑条目（`items`）、物理内容（`blobs`，按 SHA-256 去重）与物理副本位置（`blob_replicas`）三层彻底解耦。
   * 支持同一份 Blob 在 **ZFS 本地池、Garage (S3)、加密公有云盘（rclone）、离线磁带（LTO）/冷备硬盘** 之间按策略多副本同步与冷热分层（例如：大体积原画视频落冷备/磁带，轻量 MP3 音轨与缩略图常驻热存储）。
3. **联邦检索（Immich 零冗余接入）**
   * 将现有 **Immich** 实例注册为只读上游存储与元数据提供者，增量同步照片的 GPS 地名、人脸人物、相册/标签与 OCR 文本进入统一索引，不重复拷贝照片本体。
4. **数据血缘、条目互引与两层作者归户（Provenance & Entity Resolution）**
   * 区分“统一自然人/实体（`authors`）”与“跨平台账号/马甲（`author_identities`）”。归档条目绑定到具体平台马甲；合并大小号时仅修改映射关系，历史血缘与原始平台署名零丢失。
   * **条目级引用图谱（Item-to-Item Graph）**：通过 `item_relations` 记录条目间的显式关联（如推文转发 B 站视频、笔记引用 PDF、原图与二创关联）。
5. **可演进的存量补跑与增量合并（Backfill & Meta Merge）**
   * 各微服务回写扩展元数据时采用 JSONB 增量合并语义（`extra_meta || $patch`），互不覆盖。
   * 支持按查询条件筛选存量条目并批量推入 NATS 队列（Backfill），方便未来接入新 Worker（如 Whisper 语音转写、pHash 相似图去重）时无痛补齐历史数据。
6. **高精度中日英检索与细粒度 ACL**
   * **Meilisearch** 专职中日英混排全文检索与多维过滤，**PostgreSQL** 作为 Single Source of Truth。
   * 默认私有，支持通过独立 `peer_tokens`（固定同伴）和 `share_links`（临时分享）授权只读访问；采用“Meilisearch 引擎层过滤 + PG 回查二次鉴权 + 后端流式代理防盗链”三重防护。

## 2. 技术栈与基础设施约束

| 层级 | 选型 | 职责与约束 |
| :--- | :--- | :--- |
| **应用语言** | **Rust** (Cargo Workspace) | 单仓库多二进制微服务，共享协议定义与依赖缓存 |
| **Web / UI** | **Axum** + **Askama** (SSR) + **HTMX** | 模板与静态资源内嵌于 `sciuromorpha-core`，零前端打包工具链 |
| **权威数据库** | **PostgreSQL** (`sqlx`) | 元数据、血缘、作者归户、多副本位置、规则、ACL 的唯一真相源 |
| **检索引擎** | **Meilisearch** | 独立 Index `vault_items`，独立 API Key，严禁直接暴露给前端 |
| **微服务总线** | **NATS (JetStream)** (`async-nats`) | 控制面实时通信：WorkQueue Pull Consumer（慢任务背压）+ 事件流 |
| **热 Cache (Staging)** | **ZFS 共享数据集** / **Garage S3** | 各微服务共享的临时数据面中转区，按 SHA-256 分桶 |
| **运行环境** | **Incus LXC** + **Traefik / Cloudflare Tunnel** | 开发期单 `dev` 容器多进程；生产期拆独立 LXC，共享内网网桥与 `security.shifted=true` ZFS 卷 |

## 3. Monorepo 目录结构 (Cargo Workspace)

核心 Rust 服务与 Web UI 统一收拢在主仓库中，编译出多个独立二进制；仅未来的异构端（如浏览器剪藏插件、Python GPU OCR、Flutter 移动端）在 `Sciuromorpha` 组织下独立建库。

```text
sciuromorpha/
├── docs/
│   └── ARCHITECTURE.md              # 本架构规格文档
├── Cargo.toml                       # Workspace 定义
├── migrations/                      # PostgreSQL DDL (sqlx migrate: 0001~0004)
└── crates/
    ├── sciuromorpha-common/         # 共享库：NATS 指令/事件协议、PG 领域模型、StagingStore Trait
    │   └── src/
    │       ├── lib.rs
    │       ├── events.rs            # NATS Payload 定义
    │       └── staging.rs           # LocalFs / S3(Garage) 热 Cache 抽象
    ├── sciuromorpha-core/           # 核心网关 + Web UI + 状态机 + ACL + Meilisearch 代理
    │   ├── assets/                  # 零外部 CDN 嵌入静态资源 (htmx.min.js, app.css, app.js, icon.svg, icons/)
    │   ├── locales/                 # 社区友好扁平 JSON 多语言词典 (en, zh-CN, zh-TW, ja)
    │   ├── templates/               # Askama SSR + HTMX 模板 (.html，支持浅/暗双主题与 i18n)
    │   │   ├── layout.html
    │   │   ├── index.html           # 检索主页（含目标媒体类型筛选）
    │   │   ├── partials/            # HTMX 局部刷新片段（卡片列表、播放器、投递状态、剪藏面板、磁带回迁进度）
    │   │   ├── item_detail.html     # 详情页（视频/纯音频切换、多图浏览、关联条目、副本状态、Immich直达）
    │   │   ├── authors.html         # 作者归户与马甲合并管理页
    │   │   ├── cold_storage.html    # 冷备后端与离线回迁队列管理页
    │   │   └── settings_credentials.html # API Token、托管凭证与 OAuth 授权页
    │   └── src/
    │       ├── main.rs
    │       ├── auth.rs              # Owner (OIDC SSO) / Scoped PAT / Peer / Guest 鉴权中间件
    │       ├── i18n.rs              # `?lang=` / Cookie / `Accept-Language` 语言协商与词典加载
    │       ├── routes/              # Web UI, Ingest API, Backfill API, Blob 流式代理路由
    │       ├── search.rs            # Meilisearch 同步与双保险检索
    │       └── state_machine.rs     # 订阅 VAULT_EVT，推进 PG 状态、JSONB Merge、触发规则与多副本同步
    ├── ingest-agent-media/          # MVP Worker：封装 yt-dlp / gallery-dl 抓取社媒落盘热 Cache
    ├── media-agent/                 # MVP Worker：封装 ffmpeg 剥离 MP3、生成缩略图、抽取字幕文本
    ├── storage-agent/               # 存储同步 Worker：ZFS 归档 / Garage S3 / rclone / 离线盘与磁带批次同步
    └── connector-agent-immich/      # Phase 3：Immich 增量元数据同步连接器
```

## 4. 控制面与数据面分离：热 Cache 与微服务通信

**核心原则**：NATS 仅传递轻量的控制面 JSON 消息（含 `sha256` 与指令），**绝不通过消息总线传输文件本体**；所有文件二进制数据均通过共享的 **热 Cache（Staging Area）** 交换（Claim Check Pattern）。

### 4.1 热 Cache (`StagingStore`) 生命周期

* **存储布局**：按 SHA-256 前四位分桶，例如 `/mnt/zfs-hot/.cache/ab/cd/abcd...`（或独立挂载 `/mnt/staging/ab/cd/abcd...`）。
* **同宿主机（默认，支持同 Dataset 硬链接零拷贝）**：宿主机 ZFS 数据集通过 Incus Custom Storage Volume（卷级开启 `security.shifted=true` 统一 UID/GID 映射，自动 `noatime`）挂载给各 LXC 容器。推荐按负载拆分 ZFS 块大小（`zfs.blocksize`）：
  * 热 Cache 与大文件归档卷设为 `1MiB`（不可变 CAS 顺序读写，减少 8 倍块指针元数据开销）；当 `ZFS_ARCHIVE_DIR`、`STAGING_DIR` 与 Worker `TMPDIR` 共处同一 ZFS dataset（例如 `/mnt/zfs-hot`、`/mnt/zfs-hot/.cache`、`/mnt/zfs-hot/.cache/.work`）时，`LocalFsStagingStore::put_file` 与 `storage-agent` 归档/回迁均自动走 `hard_link` + SHA-256 校验零拷贝路径（整条抓取→归档链路仅 1 次磁盘写）；若分挂独立 dataset，遇到 `EXDEV` 自动无缝回退到带校验的流式拷贝；
  * PostgreSQL 独立数据卷设为 `16KiB` 并关闭 `full_page_writes = off`（消除 PG 8K 页写放大与冗余 WAL）；
  * Meilisearch / NATS 状态卷保持默认 `128KiB`。
* **跨宿主机扩展**：`StagingStore` Trait 同时提供 `S3/Garage` 实现，远端 GPU 或独立磁带机节点可直接通过内网 S3 读写中转区。
* **防误删与 GC 机制**：
  1. **写入与归档（Stage-out）**：新写入的 Blob 在 PG 中标记 `staging_pinned = true`。仅当该 `sha256` 的所有提取/转码任务完成，且在 `blob_replicas` 中满足持久化副本策略（至少 1 份在线持久副本 `status = 'synced'`）后，解除 Pin，由后台 GC 按 LRU 策略清理热 Cache 空间。
  2. **离线冷介质（断电磁带 / 热插拔移动盘）的按需批次同步与回迁**：
     * LTO 磁带机平时断电、冷备移动盘按需插拔，**不为其常驻 NATS 单文件同步 Worker**（避免离线积压与磁带 shoe-shining）。
     * 介质离线（`is_online = false`）时，规则引擎仅在 `blob_replicas` 写入 `status = 'pending'` 形成持久化待备份清单（UI 可汇总展示待写文件数与总容量）；通电/插盘后按需触发一次性批次会话（移动盘支持插盘即跑、拔盘优雅暂停断点续传；LTO 磁带后端优先集成 [`ltoarc`](https://github.com/qip/ltoarc) CLI 对不可变 CAS 目录做大缓存增量流式归档与回读校验，写完从其 SQLite catalog 批量回写 `locator` 与 `synced`）。
     * 访问仅存于离线介质的 Blob 时，仅登记待回迁队列并提示所需卷标，待通电/插盘后一次性按带序调用 `ltoarc restore`（或移动盘拷贝）顺序 `stage_in` 恢复至热 Cache 并赋予冷却期租约（如 7 天不淘汰）。

### 4.2 NATS JetStream 流与 Subject 规范

建立两个 JetStream Stream：
* **`VAULT_CMD`**（`RetentionPolicy::WorkQueue`）：任务派发，各 Agent 使用 **Pull Consumer** 按自身算力主动拉取（`fetch(1)`），长耗时任务期间定期发送 `in_progress()` 续期，天然支持背压与多实例负载均衡。
* **`VAULT_EVT`**（`RetentionPolicy::Limits`）：结果回报与状态广播，由 `sciuromorpha-core` 订阅并驱动状态机。

| Subject | 方向 | 消费方 | 说明 |
| :--- | :--- | :--- | :--- |
| `vault.cmd.ingest.url` | `core` $\rightarrow$ `ingest` | `ingest-agent-media` | 抓取指定 URL（视频/音频/图集）到热 Cache |
| `vault.cmd.media.extract_audio` | `core` $\rightarrow$ `media` | `media-agent` | 从热 Cache 视频剥离 MP3 并写入 ID3 标签 |
| `vault.cmd.media.thumbnail` | `core` $\rightarrow$ `media` | `media-agent` | 生成图片/视频 WebP 缩略图 |
| `vault.cmd.storage.<backend>.replicate` | `core` $\rightarrow$ `storage` | 对应后端 Agent | 将热 Cache Blob 同步至指定存储介质 |
| `vault.cmd.storage.<backend>.stage_in` | `core` $\rightarrow$ `storage` | 对应后端 Agent | 将冷介质/磁带中的 Blob 恢复到热 Cache |
| `vault.evt.ingest.completed` | `ingest` $\rightarrow$ `core` | `sciuromorpha-core` | 抓取完成，上报标准化元数据、作者与 Blob 列表 |
| `vault.evt.media.derivative_ready` | `media` $\rightarrow$ `core` | `sciuromorpha-core` | 衍生 MP3/缩略图/字幕文本准备就绪 |
| `vault.evt.item.meta_patch` | `any agent` $\rightarrow$ `core` | `sciuromorpha-core` | **Meta Merge**：上报局部元数据补丁（如 OCR 文本、pHash、转写字幕），`core` 以 JSONB `||` 增量合并 |
| `vault.evt.storage.synced` | `storage` $\rightarrow$ `core` | `sciuromorpha-core` | 副本落盘完成，回写 `locator` 与 `synced` 状态 |
| `vault.evt.storage.stage_ready` | `storage` $\rightarrow$ `core` | `sciuromorpha-core` | 离线冷文件已恢复至热 Cache，通知前端可播/可下 |

### 4.3 存量数据批量补跑（Backfill）与增量合并机制

* **Meta Merge 语义**：多个独立 Agent 可能并发为同一条 `item` 补充扩展字段（如 `media-agent` 写时长与码率，`whisper-agent` 写转写文本，`phash-agent` 写感知哈希）。`sciuromorpha-core` 在处理 `vault.evt.item.meta_patch` 时，统一采用 PostgreSQL 的局部合并语句（`UPDATE items SET extra_meta = extra_meta || $1::jsonb WHERE id = $2`），避免并发覆盖，并异步触发 Meilisearch 局部重索引。
* **Backfill API（`POST /api/admin/backfill`，仅 Owner 可调）**：
  * 接收筛选条件（如 `source_type`、`item_type`、缺失某个 `role` 或缺失某个 `extra_meta` key）以及目标 `VAULT_CMD` Subject 与参数模板。
  * `sciuromorpha-core` 从 PG 查出符合条件的存量 `item_id` 与对应 `blob_sha256`（若文件不在热 Cache 则按需先触发热副本拉取），以流控方式批量推入 NATS `VAULT_CMD` 队列。
  * 下游新上线的 Worker 通过 Pull Consumer 按自身吞吐匀速消化，实现“先存下来，以后随时用新工具补全元数据”的长期演进能力。

## 5. PostgreSQL 权威数据模型

完整 DDL 以仓库内 `sqlx` 迁移文件为唯一真相源，按演进分为 4 个迁移：

* [`migrations/0001_init.sql`](../migrations/0001_init.sql)：核心 CAS 存储、两层作者归户、条目与衍生血缘、互引图谱、规则与基础 ACL。
* [`migrations/0002_default_rules.sql`](../migrations/0002_default_rules.sql)：默认 `processing_rules` 种子规则。
* [`migrations/0003_extractor_credentials.sql`](../migrations/0003_extractor_credentials.sql)：AES-256-GCM 加密的抓取器站点凭证池与 OAuth PKCE 临时态。
* [`migrations/0004_sso_and_tokens.sql`](../migrations/0004_sso_and_tokens.sql)：OIDC Owner 会话、最小权限 Scoped PAT、Guest 会话与限次分享计数。

| 领域层 | 核心表 | 关键约束与设计说明 |
| :--- | :--- | :--- |
| **Multi-Replica CAS** | `storage_backends`, `blobs`, `blob_replicas` | 物理内容按 SHA-256 去重；`blobs.staging_pinned` 与 `staging_lease_until` 控制热 Cache 防误删与冷回迁租约；`blob_replicas` 按 `read_priority` + `status = 'synced'` 路由读取 |
| **两层作者归户** | `authors`, `author_identities`, `item_authors` | `authors` 表示自然人/实体，`author_identities` 按 `(platform, platform_uid)` 唯一防改名；合并大小号仅改 `author_id` 映射，历史血缘零丢失 |
| **条目、互引与衍生血缘** | `items`, `item_relations`, `item_blobs` | `items` 以 `(source_type, source_external_id)` 唯一兜底去重，GIN 索引 `acl_tags`，`extra_meta` 采用 JSONB `\|\|` 增量合并；`item_relations` 记录引用/转发/二创/相似图；`item_blobs` 关联原始与衍生资产（`primary_video`/`derived_audio`/`derived_thumbnail`/`subtitle` 等） |
| **自动化规则** | `processing_rules` | 按 `match_condition` (JSONB) 自动触发音轨剥离、缩略图、字幕抽取与多副本同步 |
| **ACL 与认证授权** | `owner_sessions`, `api_tokens`, `peer_tokens`, `share_links`, `guest_sessions` | 令牌仅存 SHA-256 哈希；`api_tokens`（`sci_pat_...`）按最小 Scope 授权；`share_links` 支持 `max_uses`/`used_count` 原子扣次并兑换 `guest_sessions` |
| **统一抓取凭证** | `extractor_credentials`, `oauth_pending_states` | 持久化 Cookie / OAuth Refresh Token 经 `CREDENTIALS_MASTER_KEY` 加密存储，不经 NATS 明文传递 |

## 6. Meilisearch 索引与 ACL 双保险鉴权

### 6.1 `vault_items` 索引配置

索引 Schema 由 [`crates/sciuromorpha-core/src/search.rs`](../crates/sciuromorpha-core/src/search.rs) 启动时自动幂等配置：
* **`searchableAttributes`**：`title`、`author_names`、`author_handles`、`description`、`extracted_text`、`tags`
* **`filterableAttributes`**：`acl_tags`、`item_type`、`source_type`、`author_ids`、`available_roles`、`original_created_at`、`captured_at`
* **`sortableAttributes`**：`original_created_at`、`captured_at`
* **`displayedAttributes`**：仅返回卡片/回查所需的最小字段集（检索侧仅取命中 `id` 并由 PG 二次核验与补全）

* **目标媒体类型过滤**：前端支持按 `media_type`（`all` / `video` / `image` / `audio` / `document`）筛选，其中 `audio` 映射到 `item_type = "audio" OR available_roles = "derived_audio"`（同时覆盖原生音频与视频剥离音轨，列表卡片直接渲染 `<audio src="/blobs/{item_id}/role/derived_audio">` 实现零视频流量播放），`image` 映射到 `item_type IN ["image_set", "photo"] OR available_roles = "primary_image"`。

### 6.2 统一 Actor 鉴权与读取路由

所有外部请求经由 Traefik（内网/公网 IPv4 443 + 泛用 TLS 证书）或 Cloudflare 代理/Tunnel 进入 `sciuromorpha-core`：
1. **Actor 识别中间件（`DEV_OWNER_MODE` 默认关闭，严禁盲信未验签代理头）**：
   * **Owner（Web 会话）**：通过独立 OIDC SSO（如 Authelia `https://auth.example.com`，Authorization Code + PKCE S256）认证，校验 `OIDC_ALLOWED_GROUPS` / `OIDC_ALLOWED_USERS` 后签发 PG 托管的 `owner_sessions`（`sciuromorpha_owner` `HttpOnly; Secure; SameSite=Lax` Cookie），拥有全库读写与管理权限。
   * **Scoped API Token（PAT）**：Owner 在 `/settings/credentials` 签发的数据库托管令牌（`api_tokens`，前缀 `sci_pat_...`，仅存 SHA-256 哈希，支持按设备独立吊销），按最小权限 Scope（`clipper:ingest`、`credentials:read`、`credentials:sync`、`admin`）授权给浏览器剪藏插件或自动化脚本。
   * **Peer**：通过 Magic Link (`/auth/peer/{token}`) 兑换 `HttpOnly; Secure; SameSite=Lax` Cookie（关联 `peer_tokens`），仅限只读 `allowed_acl_tags` 范围内的条目。
   * **Guest**：通过 URL `/s/{share_token}` 访问（校验 `share_links`，支持 `max_uses` / `used_count` 原子扣次实现一次性/限次分享），兑换短效 `guest_sessions`（`sciuromorpha_guest` `HttpOnly` Cookie），仅限只读单条 `target_item_id` 或指定标签集合，且不因页面内多媒体 `Range` 请求提前耗尽次数。
2. **检索双保险**：`core` 向 Meilisearch 强制注入 `acl_tags IN [...]` 过滤条件 $\rightarrow$ 拿到命中的 `item_id` 列表 $\rightarrow$ 回查 PostgreSQL 校验最新 `acl_tags` 权限后再渲染 HTML。
3. **Blob 防盗链与分层读取路由** (`/blobs/{item_id}/role/{role}` 或 `/blobs/{item_id}/sha256/{hash}`)：
   * 先校验当前 `Actor` 对 `item_id` 的读权限。
   * 优先检查热 Cache 命中；未命中则查询 `blob_replicas` 中 `status = 'synced'` 且 `is_online = true` 的后端按 `read_priority` 路由：
     * `local_fs` (ZFS)：Axum 原生流式输出（支持 HTTP `Range` 分片拖动进度条）。
     * `s3` (Garage)：签发 60 秒短效 Presigned URL 重定向或流式代理。
     * `immich_api`：携带私有 Immich API Key 从内网流式代理缩略图或原图（同伴无需 Immich 账号）。
     * 仅存在于 `offline_tape`：返回 `202 Accepted` 及 HTMX 状态片段，提供“触发磁带回迁”按钮。

## 7. Immich 联邦检索集成规范

* **单向聚合与分阶段演进原则**：
  * **Phase 3.1（只读联邦，不动存量）**：Immich $\rightarrow$ Sciuromorpha 单向增量同步元数据，不复制照片文件，不将社媒杂图反向挂入 Immich；未来新收集的网图统一走 Sciuromorpha 分流。
  * **Phase 3.2（可选渐进清洗 / Promote）**：针对历史混入 Immich 的网图/插画，依托联邦索引结合无相机 EXIF/GPS、相册/文件名与 `pHash` 相似图筛选出候选，提供显式“转存至 Sciuromorpha（Promote）”操作——先拉取原图落盘本地 CAS 并 SHA-256 校验 `synced`，再将 Immich 原资产**移入回收站或标记相册**（绝不盲目硬删），由用户复核后手动清空。
* **元数据映射**：
  * `storage_backends` 注册 `id = 'immich-main'`, `driver = 'immich_api'`；`blob_replicas.locator` 存放 Immich `asset_id`。
  * GPS 逆地理编码 $\rightarrow$ `tags` & `extra_meta`；人脸人物（People）$\rightarrow$ `item_authors (role = 'depicted')`；特定共享相册（如 `Share:Friends`）$\rightarrow$ 自动映射为 `acl_tags`；描述/OCR $\rightarrow$ `description` / `extracted_text`。
  * Owner 在 UI 查看 Immich 来源卡片时，额外渲染直达原 Immich 详情页的快捷链接（双方均已接入统一 OIDC SSO 实现无缝跳转）。

## 8. 浏览器剪藏插件与统一凭证 / OAuth 代理规范

为避免将前端打包或浏览器商店发布流程引入纯 Rust 主仓库，浏览器剪藏扩展在组织下独立建库维护（`Sciuromorpha/sciuromorpha-clipper`，兼容 Chromium & Firefox MV3），与 `sciuromorpha-core` 通过稳定的 HTTP / HTMX 契约解耦。

### 8.1 HTMX 弹窗与本地 URL 清洗
* **架构原则**：插件本体保持极薄，仅负责读取当前标签页 URL/标题、本地实时 URL 清洗、鉴权头注入与可选 Cookie/OAuth 协作；所有归档选项表单均由 `sciuromorpha-core` 的 `GET /clipper/panel?url=...` 返回 HTMX HTML 片段驱动，后端升级选项时插件免更新。
* **MV3 CSP 合规**：插件内置本地 `htmx.min.js` 并启用 `<meta name="htmx-config" content='{"allowEval":false}'>`，服务端返回的剪藏片段仅使用声明式 `hx-*` 属性，禁止内联脚本与 `hx-on:*` 表达式。
* **鉴权方式**：在插件设置页配置 Vault 地址与受限 **Clipper API Token (`sci_pat_...`)**（仅需 `clipper:ingest`、`credentials:read`、`credentials:sync`，不授予 `admin`），通过 `htmx:configRequest` 统一注入 `Authorization: Bearer ...` 头；`manifest.json` 同时声明 `background.service_worker` 与 `background.scripts` 以兼容 Chromium 与 Firefox MV3。
* **URL 清洗与去重**：打开弹窗时在本地实时剥离常见追踪参数（`utm_*`、`fbclid`、`gclid`、`spm_id_from`、`vd_source`、YouTube `si`、X/Twitter `s`/`t` 等），并提供“使用清洗后 URL / 保留原始 URL”一键切换；`sciuromorpha-core` 侧同步执行一致的 URL 清洗，重复提交清洗后相同的 URL 时自动合并至已有条目并刷新 `captured_at`（不再产生重复条目），状态机同时按 `(source_type, source_external_id)` 兜底合并并对 `item_blobs` 去重。

### 8.2 统一凭证存储与一次性 OAuth 代理
为避免用户登录终端执行 `gallery-dl oauth:*` 或手动导出上传 `cookies.txt`，所有抽取工具所需的站点授权统一收口在 `sciuromorpha-core`：
* **三类授权模式**：
  1. **App 回调型 PKCE OAuth（如 Pixiv）**：`sciuromorpha-core` 生成 PKCE `code_verifier`/`code_challenge`（短效 TTL）并返回登录链接；安装插件时，插件通过只读 `webRequest.onBeforeRedirect` 在浏览器拦截未注册协议之前直接截获 `302 Location` 中的 `pixiv://account/login?code=...`（兼顾 `app-api.pixiv.net/.../callback`），自动回传 `POST /api/admin/oauth/{provider}/callback` 并关闭空白登录页；未安装插件时，Web 设置页（`/settings/credentials`）提供 Console/Network 回调链接粘贴兜底与实时 HTMX 错误回显。服务端完成换取 `refresh_token` 并安全落盘。
  2. **标准 Web OAuth（如 Reddit / Mastodon / Flickr / DeviantArt）**：由 `sciuromorpha-core` 直接提供 `/api/admin/oauth/{provider}/start` 与 `/callback` 代理完成授权码换 Token。
  3. **站点会话 Cookie（如 Bilibili / YouTube / X）**：插件按最小权限原则仅提取当前 Tab 根域名的 `HttpOnly` Cookie 并转为 Netscape `cookies.txt` 格式，支持两种策略：
     * **单次任务阅后即焚（默认）**：随 `POST /api/ingest/url` 提交，由 `core` 写入受限临时文件（`0600`），`ingest-agent-media` 用完后无论成败立即删除。
     * **托管站点凭证池（可选）**：用户主动点击“同步当前站点 Cookie 到 Vault”后按域名保存，供 Web UI / 移动端投递或 Backfill 复用。
* **安全与数据面约束**：
  * 持久化凭证统一存于 PostgreSQL `extractor_credentials` 表（使用 `CREDENTIALS_MASTER_KEY` 加密存储，UI 仅展示授权状态、更新时间与吊销/重授操作，不回显明文）。
  * **NATS JetStream 消息体严禁携带明文 Cookie 或 Token**；`ingest-agent-media` 通过受限临时文件引用或内网 Worker Token 按需拉取当前任务对应站点的短期凭证，执行完毕即刻销毁。

## 9. 演进路线

* **MVP — 单 Incus `dev` 容器跑通闭环 已完成**：
  - [x] Rust Cargo Workspace 骨架 + PostgreSQL `0001_init.sql`（含 `item_relations` 与默认后端种子）+ NATS JetStream (`VAULT_CMD` / `VAULT_EVT`) 自动初始化。
  - [x] `sciuromorpha-core`：Axum + Askama/HTMX 基础界面（检索主页、“仅听音频”筛选、URL 投递表单、详情页、作者列表）、Owner/Peer/Guest 基础鉴权提取器、Meilisearch `vault_items` 自动配置与双保险检索、JSONB `Meta Merge` 消费、`POST /api/admin/backfill` 补跑接口、热 Cache + 本地 ZFS 归档 HTTP `Range` 流式读取。
  - [x] `ingest-agent-media`（`yt-dlp --write-info-json` 抓取落盘热 Cache）、`media-agent`（`ffmpeg` 剥离 MP3 并写入 ID3 标签）、`storage-agent`（`local_fs` / `zfs-hot` 校验归档）。
* **Phase 1.1 功能补齐项 已完成**：
  - [x] `ingest-agent-media` 接入 `gallery-dl`（支持多图/插画/推文图集抓取及 `yt-dlp` 字幕/Cookie 支持）。
  - [x] `media-agent` 消费 `vault.cmd.media.thumbnail` 与 `vault.cmd.media.extract_subtitle`，生成 WebP 缩略图及字幕文本抽取清洗。
  - [x] `storage-agent` 实现 `s3` (`garage-s3`) 异步副本同步与 `stage_in` 回迁，`core` 侧实现 S3 后端流式代理读取（支持 HTTP `Range`）。
  - [x] `sciuromorpha-core` 补全 `processing_rules` 自动规则匹配引擎（含默认规则迁移与管理 API）、作者马甲合并写接口与 UI、以及 Peer Magic Link (`/auth/peer/{token}`) 与 Guest 分享 (`/s/{share_token}`) Cookie 鉴权路由。
* **Phase 2 剪藏体验与凭证代理 已完成**：
  * [x] 独立仓库 `Sciuromorpha/sciuromorpha-clipper` 上线 Chromium / Firefox MV3 扩展（内置本地 `htmx.min.js` 2.0.4、本地 URL 追踪参数清洗与原始 URL 切换、HTMX 归档弹窗、按域名 Netscape Cookie 提取与阅后即焚/同步、Pixiv PKCE `webRequest.onBeforeRedirect` 自动截获与 Firefox `background.scripts` 兼容）。
  * [x] 主仓库 `sciuromorpha-core` & `ingest-agent-media` 补齐 `migrations/0003_extractor_credentials.sql`（`extractor_credentials` AES-256-GCM 加密存储 + `oauth_pending_states`）、CORS 中间件、`/clipper/panel`、`/settings/credentials`、Pixiv PKCE / 标准 Web OAuth 代理、`/api/internal/credentials/resolve` 与阅后即焚 `0600` 临时 Cookie 机制。
* **Phase 2.1 统一 OIDC SSO、最小权限 PAT、去重与资源清理 已完成**：
  * [x] 新增 `migrations/0004_sso_and_tokens.sql`（`owner_sessions`、`api_tokens`、`guest_sessions`、`share_links.max_uses`/`used_count`）；`DEV_OWNER_MODE` 默认关闭，移除未验签 `Cf-Access-Jwt-Assertion` 信任。
  * [x] 接入标准 OIDC SSO（如 Authelia `auth.example.com`，`/auth/login` + `/auth/oidc/callback` + `/auth/logout`，支持 YubiKey/Passkey + TOTP），并在 `/settings/credentials` 提供受限 `sci_pat_...` API Token 签发与一键吊销（Clipper 仅持最小 Scope）。
  * [x] 实现服务端 URL 清洗去重与 `captured_at` 刷新、状态机 `(source_type, source_external_id)` 兜底合并与 `item_blobs` 去重。
  * [x] 新增 Owner 整条归档与单个原始/衍生资产删除（`DELETE /api/admin/items/{item_id}`、`/blobs/{blob_id}` + 详情页按钮），级联清理无引用的 Staging/ZFS/Garage S3 物理副本与 Meilisearch 索引文档。
* **Phase 3 (联邦、冷备与相似图去重)**：
  * [x] 上线 `connector-agent-immich` 只读增量同步个人照片元数据（默认安全数量上限 `--limit` / `IMMICH_SYNC_LIMIT`、相册前缀 ACL 映射、GPS/人物/OCR 映射）与 `sciuromorpha-core` 内网 `immich_api` 流式代理、Owner 直达 Immich 链接，以及“先转存本地 CAS 校验 `synced`、后移入 Immich 回收站（绝不硬删）”渐进清洗（Promote）工作流。
  * [x] 上线 `storage-agent` 的强制加密 `rclone crypt` 云盘同步（启动与上传前校验目标 remote 类型必须为 `crypt`，拒绝明文上传），以及面向断电 LTO 磁带（封装 [`ltoarc`](https://github.com/qip/ltoarc) CLI + SQLite catalog 回写，支持 `--sim` 与按 `(volume, offset)` 线性带序回迁）与热插拔移动盘（`cold-disk sync/restore`，支持拔盘优雅暂停断点续传）的“声明式 `pending` 清单 + `stage_in_requests` 持久化回迁队列 + `/storage/cold` 管理面板”模式。
  * [x] 感知哈希（纯 Rust Meta **PDQ 256-bit** + 质量分 + PostgreSQL `pgvector` `bit(256)` HNSW `bit_hamming_ops` 索引）Worker（`media-agent` 消费 `vault.cmd.media.phash`，兼容本地 CAS 与 Immich 缩略图免拷贝计算）与 Backfill 补跑、自动写入对称 `item_relations (relation_type = 'similar_to')` 并在详情页展示。
  * [x] Web UI 改版与 Clipper 面板 i18n 国际化：完成零外部 CDN 的浅/暗双主题界面重构、矢量化品牌图标资产（`icon.svg` + 多尺寸 PNG）与按鉴权状态自适应的导航/检索布局；在 `sciuromorpha-core` 的全部 Askama SSR 模板与 HTMX 片段（含 `/clipper/panel` 与接口提示文案）引入以 `en` 为基准的扁平 JSON 多语言词典（首批支持 `en` / `zh-CN` / `zh-TW` / `ja`），按 `?lang=`、用户偏好 Cookie（`sciuromorpha_lang`）与 `Accept-Language` 请求头协商语言，方便社区提交翻译 PR。
  * [ ] 按微服务拆分为独立 Incus LXC 容器（暂缓，待正式上线指令后执行）。
* **Phase 4 (全类型补齐与异构 AI 推理 Worker)**：
  * 接入文档/网页快照（SingleFile HTML、PDF 文本抽取）。
  * 接入独立异构 AI/ML Worker（Python/ONNX/GPU，通过 `VAULT_CMD` + `meta_patch` + Backfill 补跑）：**AI 图片自动打标**（如 WD14 / 轻量 VLM，结果写入独立 `extra_meta.ai_tags` 并合入 Meilisearch `tags`，不覆盖原站标签以支持换模型重跑）、GPU OCR 与 Whisper 语音转写。