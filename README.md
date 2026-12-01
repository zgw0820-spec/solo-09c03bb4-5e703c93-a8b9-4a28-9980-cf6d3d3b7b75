# MinIO 单键旧版本清理 API（FastAPI）

录像下架（普通 `DeleteObject`）后，MinIO 里仍保留所有历史版本，持续占用空间。
本服务提供**单键清理 API**：在桶开启版本控制 + 对象锁（Object Lock）的前提下，
只清理「最新版本是删除标记」的键，先删旧内容、二次列举确认后才回收删除标记；
遇到对象锁保护、删除失败或结果无法确认时，保留删除标记，保证旧录像仍无法从原地址下载。

## 1. 已实现的业务规则

| 规则 | 实现方式 |
| --- | --- |
| 桶开启版本控制与对象锁 | 演示脚本建桶时带 `ObjectLockEnabledForBucket` 并启用 Versioning |
| 每键最多 100 个版本（含删除标记） | 首次列举后计数，`> 100` 直接拒绝（HTTP 409 `too_many_versions`）；恰好 100 受理 |
| 只受理最新版本为删除标记的键 | 检查快照中 `IsLatest=true` 的条目是否为 DeleteMarker，否则 HTTP 409 |
| 按首次列出的版本 ID 清理 | 第一次 `list_object_versions` 的版本 ID 构成快照；删除请求只使用这些 ID |
| 同名新上传照常 | 首次列举之后出现的新版本不在删除清单内，原样保留并在响应中标注 `concurrent_new_version` |
| 确认旧内容全删后才回收删除标记 | 删除后**重新列举**逐版本核对；全部内容版本消失才逐个删除标记，并做最终列举确认 |
| 锁保护 / 删除失败 / 未确认 → 保留标记 | 任一内容版本仍在，则所有删除标记保留，原地址继续 404/405 |
| 返回已删 / 留出版本及原因 | 响应含 `deleted_versions`、`retained_versions`（带 reason/detail/lock）、`delete_markers` |
| 已确认的 COMPLIANCE 锁不再重复请求 | 有界缓存（≤1024 条）记住 MinIO 确认过的 COMPLIANCE 截止时间；未到期时跳过该版本的删除与查锁请求，见 §1.1 |

### 1.1 COMPLIANCE 保留期缓存（少发无效 MinIO 请求）

首次清理带 COMPLIANCE 锁的版本时，MinIO 会拒绝删除；随后 `get_object_retention`
返回的 `RetainUntilDate` 就是 **MinIO 自己确认的**截止时间。缓存把它按
`(bucket, key, 内容版本 ID)` 记下来：

- **命中条件**：本轮首次 `list_object_versions` 中再次出现**完全相同的**
  bucket、key 与内容版本 ID，且已确认的截止时间仍在未来。
- **命中效果**：本轮对该版本**不发** `delete_objects` 条目，也**不发**
  `get_object_retention` / `get_object_legal_hold`；复查列举仍会看到它，于是列入
  `retained_versions`，`reason=object_locked`、`lock_source=retention_cache`、
  `retained_until=<已确认截止时间>`、`detail` 注明「至少锁到何时」。删除标记照旧保留。
- **到期即恢复原流程**：截止时间一到，缓存条目立即失效（并在查询时删除），
  该版本重新走「尝试删除 → 查锁 → 复查」的完整流程。
- **不缓存的情况**：仅有 GOVERNANCE 保留、Legal Hold=ON、版本 ID 为 `null`、
  查锁失败（`AccessDenied`/`InternalError`/`5xx` 等）、或截止时间已过——一律原流程。
- **容量与冲突**：最多 1024 条，按 LRU 淘汰；同一 `(bucket,key,版本ID)` 以较晚的
  已确认截止时间为准（确认过的 COMPLIANCE 保留不会被缩短）。
- **语义边界**：缓存只在进程内、按本轮首次列举的精确三元组命中；未命中就完全按
  原流程执行，因此「锁定/删除/回收」的判断不会因缓存而放宽。回收删除标记仍要求
  复查列举确认**内容版本全无**，命中缓存的版本一定还在，所以标记不会被回收。

### 清理流程

```text
POST /cleanup {bucket, key}
  1. list_object_versions（首次列举 = 快照，自动翻页）
     ├─ 桶不存在 → 404 bucket_not_found
     ├─ 键无版本 → 404 key_not_found
     ├─ 版本数 > 100 → 409 too_many_versions
     └─ 最新条目不是删除标记 → 409 latest_not_delete_marker
  1b. 逐内容版本查 COMPLIANCE 缓存（未到期 → 本轮跳过删除与查锁）
  2. delete_objects 批量删除其余【内容版本】（保留删除标记）
  3. list_object_versions（二次列举确认）
     ├─ 逐版本比对：错误优先（object_locked / delete_failed），
     │   无错误但仍存在 → deletion_unconfirmed
     ├─ 命中缓存且仍在 → object_locked（lock_source=retention_cache）
     └─ 快照后新增版本 → concurrent_new_version（不动）
  4. 仅当不存在任何内容版本时，delete_object 逐个回收删除标记
     └─ 再次列举确认标记删除结果，失败/未确认同样如实上报
  5. 返回 completed（全清）或 retained（有保留，原地址仍不可下载）
```

### `retained_versions[].reason` 取值

- `object_locked`：对象锁保留期（COMPLIANCE/GOVERNANCE）或 Legal Hold 拦截，附 `lock` 详情
- `delete_failed`：S3/MinIO 返回了其他删除错误
- `deletion_unconfirmed`：删除调用未报错，但二次列举发现版本仍在
- `delete_marker_retained`：因旧内容仍存在而保留的删除标记
- `delete_marker_delete_failed`：删除标记本身的删除调用失败
- `concurrent_new_version`：首次列举之后才出现的新版本，本次不处理

`object_locked` 条目额外带 `lock_source`：

- `minio`：本轮真的发过删除并查到了锁信息；
- `retention_cache`：命中 COMPLIANCE 缓存，本轮未发删除/查锁请求，
  额外带 `retained_until`（已确认至少锁到该时间）。

## 2. API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/buckets/{bucket}/keys/{key:path}/versions` | 辅助查看某键的版本/删除标记与 latest 类型 |
| POST | `/cleanup` | 执行单键清理 |

请求体：

```json
{ "bucket": "videos", "key": "locked-recording.mp4" }
```

响应（`status` 为 `completed` 或 `retained`）：

```json
{
  "bucket": "videos",
  "key": "locked-recording.mp4",
  "status": "retained",
  "message": "old content remains protected or unconfirmed; delete markers kept ...",
  "snapshot_version_count": 3,
  "deleted_versions": [],
  "retained_versions": [
    {
      "version_id": "…", "is_delete_marker": false,
      "reason": "object_locked",
      "detail": "Object Lock - COMPLIANCE retention …",
      "lock": "retention=COMPLIANCE until 2026-12-01T…; legal_hold=ON",
      "lock_source": "minio"
    },
    {
      "version_id": "…", "is_delete_marker": false,
      "reason": "object_locked",
      "detail": "skipped: MinIO-confirmed COMPLIANCE retention has not expired yet (until 2026-12-02T08:00:00+00:00)",
      "lock": "retention=COMPLIANCE until 2026-12-02T08:00:00+00:00",
      "lock_source": "retention_cache",
      "retained_until": "2026-12-02T08:00:00+00:00"
    },
    {
      "version_id": "…", "is_delete_marker": true,
      "reason": "delete_marker_retained",
      "detail": "old content versions remain; original URL must stay inaccessible"
    }
  ],
  "delete_markers": [
    { "version_id": "…", "is_delete_marker": true, "deleted": false,
      "reason": "delete_marker_retained" }
  ]
}
```

交互式文档：服务启动后访问 `http://localhost:8000/docs`。

## 3. 用 Docker Compose 启动服务

```bash
docker compose up -d --build
# MinIO:       http://localhost:9000  控制台 http://localhost:9001 (minioadmin/minioadmin)
# 清理 API:    http://localhost:8000  （交互式文档 /docs）
# 请求计数代理：http://localhost:9002  → MinIO（仅 demo/verify_cache.py 用）
```

环境变量（`docker-compose.yml` 已配默认值）：
`MINIO_ENDPOINT`、`MINIO_ACCESS_KEY`、`MINIO_SECRET_KEY`、`MINIO_REGION`、
`MINIO_MAX_VERSIONS_PER_KEY`（默认 100）。

清理 API 容器的 `MINIO_ENDPOINT` 指向计数代理 `http://count-proxy:9002`；
不想用代理时可改成 `http://minio:9000`，缓存行为完全不受影响（代理只做计数）。

### 可直接试跑的 API 请求

```bash
# 健康检查
curl -s http://localhost:8000/health

# 注入样例数据（建桶 + 锁定/可清/活键三种场景）
docker compose exec cleaner python -m demo.seed

# 查看某个键的版本与锁状态
curl -s http://localhost:8000/buckets/videos/keys/locked-recording.mp4/versions | python3 -m json.tool

# 第一次清理：锁定键 → retained（真的发了删除与查锁请求）
curl -s -X POST http://localhost:8000/cleanup \
  -H 'Content-Type: application/json' \
  -d '{"bucket":"videos","key":"locked-recording.mp4"}' | python3 -m json.tool

# 立刻再清理一次：同一个 COMPLIANCE 版本命中缓存，
# retained_versions[].lock_source == "retention_cache"、带 retained_until，
# 代理计数里没有 delete/retention/legal-hold 请求
curl -s -X POST http://localhost:8000/cleanup \
  -H 'Content-Type: application/json' \
  -d '{"bucket":"videos","key":"locked-recording.mp4"}' | python3 -m json.tool
curl -s http://localhost:9002/__stats | python3 -m json.tool

# 可清键（无锁）：一次完成回收
curl -s -X POST http://localhost:8000/cleanup \
  -H 'Content-Type: application/json' \
  -d '{"bucket":"videos","key":"expired-lock-recording.mp4"}' | python3 -m json.tool

# 未下架键：409 latest_not_delete_marker
curl -s -X POST http://localhost:8000/cleanup \
  -H 'Content-Type: application/json' \
  -d '{"bucket":"videos","key":"not-taken-down.mp4"}' | python3 -m json.tool
```

脚本化的端到端校验：

```bash
docker compose exec cleaner python -m demo.run_demo     # 业务规则全分支断言
docker compose exec cleaner python -m demo.verify_cache # 缓存命中 / 到期回收 + 请求计数断言
```

## 4. 含锁定版本的样例与 API 演示

样例数据（桶 `videos`，建桶即开启对象锁 + 版本控制）：

| 键 | 内容 | 预期 |
| --- | --- | --- |
| `locked-recording.mp4` | v1 带 24h COMPLIANCE 保留；v2 带 Legal Hold=ON；最新为删除标记 | 旧版本全被锁拦截，标记保留，原地址持续 404；第二次清理命中过期缓存前不再发删除/查锁请求 |
| `expired-lock-recording.mp4` | v1 保留期已过（真实 MinIO 会拒绝写入过去时间，此时即无锁）；v2 无锁；最新为删除标记 | 旧内容全删、标记回收；随后同名重新上传可正常下载 |
| `not-taken-down.mp4` | 仅 1 个内容版本，无删除标记 | API 拒绝（409 `latest_not_delete_marker`） |

`demo.run_demo` 每次使用新的随机桶（也可用 `DEMO_BUCKET` 指定），可反复运行；
`demo.verify_cache` 用独立桶，验证 4 轮请求计数与到期回收。

## 5. 目录结构

```text
app/
  config.py      # MINIO_* 环境变量配置（pydantic-settings）
  s3.py          # boto3 客户端（path-style、SigV4）
  lock_cache.py  # COMPLIANCE 截止时间缓存（≤1024 条、LRU、线程安全）
  cleanup.py     # 核心清理逻辑（无 Web 依赖，可单测）
  main.py        # FastAPI 路由与错误映射
demo/
  seed.py        # 建桶 + 含锁定版本的样例数据
  run_demo.py    # 真实 HTTP 端到端演示（带断言）
  verify_cache.py# 计数代理下的缓存命中 / 到期回收验证（带断言）
scripts/
  count_proxy.py # 测试用请求计数反向代理
tests/
  fake_s3.py     # 实现对象锁语义的内存 S3（含请求计数）
  test_cleanup.py
  test_lock_cache.py
docker-compose.yml / Dockerfile / requirements.txt
```

## 6. 自测结果（本轮改动实测）

- 单元测试：`pytest` **35/35 通过**（原 18 条全部保留 + 新增 17 条缓存测试），
  覆盖：缓存命中时**零** delete/retention/legal-hold 请求、到期后恢复原流程并回收、
  GOVERNANCE 不缓存、Legal Hold=ON 不缓存、查锁失败不缓存、`null` 版本 ID 不缓存、
  1024 上限与 LRU 淘汰、同一版本取较晚截止时间、仅本轮首次列举的精确三元组可命中、
  跨 bucket/key 不复用、部分命中只删未缓存版本、boto3 `Retention.Mode` 结构、
  命中缓存的版本仍阻止删除标记回收、HTTP 层共享进程内缓存。
- **真实 MinIO**（本机编译 `minio@RELEASE.2024-12-18T13-15-44Z`，前置计数代理）
  实测 `demo/verify_cache.py` 全部分支通过：
  - COMPLIANCE 第 1 轮：1×`POST ?delete`、1×`GET ?retention`、1×`GET ?legal-hold`、2×列举；
  - COMPLIANCE 第 2 轮（未到期）：**只有 2×列举**，无删除、无查锁；
    `lock_source=retention_cache`、`retained_until` 为 MinIO 确认的截止时间，标记保留、原地址 404；
  - GOVERNANCE / Legal Hold 第 2 轮仍各有 1×`POST ?delete` 与对应查锁请求（不缓存）；
  - 到期后第 3 轮恢复原流程：`POST ?delete` 成功，内容与删除标记全部回收，列举为空。
- 同一真实 MinIO 上 `demo.run_demo` 连续运行两次均通过（锁定键保留且 404、
  可清键全清并可同名重传、活键 409）。
- 本轮实测发现并修复的问题：
  1. boto3 把 `GetObjectRetention` 解析为 `Retention.Mode`，旧代码读 `RetentionMode`，
     导致真实 MinIO 上 COMPLIANCE 详情为空且缓存写不进去 → 两种结构都兼容；
  2. 真实 MinIO 删除锁定版本返回 `InvalidRequest/Object is WORM protected...`，
     原有分类已能识别为 `object_locked`，已补测试覆盖；
  3. `demo.seed` 向真实 MinIO 写「已过期」的 `RetainUntilDate` 会被拒绝（MalformedXML）
     → 捕获后按「无锁」继续，场景语义不变；
  4. `demo.run_demo` 第二次运行会因上一轮已清空而失败 → 改为每次新随机桶。

## 7. 未完成 / 限制项

- 缓存是**进程内**的：多副本/多进程部署时各自独立，重启即清空（只会多查几次，
  不会放宽删除判断）。如需跨实例共享，可换成 Redis 等外部存储，键格式不变。
- 缓存只覆盖 COMPLIANCE；GOVERNANCE 允许 `BypassGovernanceRetention` 或其他方式
  提前解锁，到期时间不再绝对，故按要求不缓存。
- 本环境无 Docker 守护进程，未实跑 `docker compose up`；镜像/编排文件按同一版本
  依赖编写，Docker 环境可直接启动（真实 MinIO 二进制与 compose 中的 tag 一致）。
- API 未加认证/鉴权，按内网运维工具定位；如需暴露，应在反向代理或 FastAPI 层补齐。
- 清理为同步请求：单键上限 100 个版本，一次批量删除 + 数次列举即可完成，未做异步任务化。
