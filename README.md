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

### 清理流程

```text
POST /cleanup {bucket, key}
  1. list_object_versions（首次列举 = 快照，自动翻页）
     ├─ 桶不存在 → 404 bucket_not_found
     ├─ 键无版本 → 404 key_not_found
     ├─ 版本数 > 100 → 409 too_many_versions
     └─ 最新条目不是删除标记 → 409 latest_not_delete_marker
  2. delete_objects 批量删除快照中的全部【内容版本】（保留删除标记）
  3. list_object_versions（二次列举确认）
     ├─ 逐版本比对：错误优先（object_locked / delete_failed），
     │   无错误但仍存在 → deletion_unconfirmed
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
      "lock": "retention=COMPLIANCE until 2026-12-01T…; legal_hold=ON"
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

## 3. 用 Docker Compose 启动

```bash
docker compose up -d --build
# MinIO:       http://localhost:9000  控制台 http://localhost:9001 (minioadmin/minioadmin)
# 清理 API:    http://localhost:8000
```

环境变量（`docker-compose.yml` 已配默认值）：
`MINIO_ENDPOINT`、`MINIO_ACCESS_KEY`、`MINIO_SECRET_KEY`、`MINIO_REGION`、
`MINIO_MAX_VERSIONS_PER_KEY`（默认 100）。

## 4. 含锁定版本的样例与 API 演示

样例数据（桶 `videos`，建桶即开启对象锁 + 版本控制）：

| 键 | 内容 | 预期 |
| --- | --- | --- |
| `locked-recording.mp4` | v1 带 24h COMPLIANCE 保留；v2 带 Legal Hold=ON；最新为删除标记 | 旧版本全被锁拦截，标记保留，原地址持续 404 |
| `expired-lock-recording.mp4` | v1 保留期已过；v2 无锁；最新为删除标记 | 旧内容全删、标记回收；随后同名重新上传可正常下载 |
| `not-taken-down.mp4` | 仅 1 个内容版本，无删除标记 | API 拒绝（409 `latest_not_delete_marker`） |

```bash
# 1) 注入样例数据
docker compose exec cleaner python -m demo.seed
# 2) 跑端到端演示（内含断言：锁定键保留且原地址 404、全清键可同名重传、活键被拒）
docker compose exec cleaner python -m demo.run_demo
```

等价 curl：

```bash
curl -s http://localhost:8000/buckets/videos/keys/locked-recording.mp4/versions
curl -s -X POST http://localhost:8000/cleanup \
  -H 'Content-Type: application/json' \
  -d '{"bucket":"videos","key":"locked-recording.mp4"}'
```

## 5. 目录结构

```text
app/
  config.py      # MINIO_* 环境变量配置（pydantic-settings）
  s3.py          # boto3 客户端（path-style、SigV4）
  cleanup.py     # 核心清理逻辑（无 Web 依赖，可单测）
  main.py        # FastAPI 路由与错误映射
demo/
  seed.py        # 建桶 + 含锁定版本的样例数据
  run_demo.py    # 真实 HTTP 端到端演示（带断言）
tests/
  fake_s3.py     # 实现对象锁语义的内存 S3
  test_cleanup.py
docker-compose.yml / Dockerfile / requirements.txt
```

## 6. 自测结果（本仓库交付前实测）

- 单元测试：`pytest` **18/18 通过**，覆盖入口校验、100/101 版本边界、
  对象锁/Legal Hold、部分锁定、整批失败、静默失败二次确认、并发新上传、
  多删除标记、分页列举、仅标记键、HTTP 层全部状态码。
- 端到端：当前沙箱**没有 Docker 守护进程**，且 MinIO 官方二进制下载站已返回
  410（开源版归档），因此改用 PyPI 安装的 `moto[server]==5.0.20` 独立 S3
  服务做真实 HTTP 验证（其 `delete_objects` 会按对象锁逐版本返回
  `AccessDenied`，与 MinIO 行为一致）。`demo/run_demo.py` 全部分支断言通过：
  - 锁定键：两个内容版本均 `object_locked`，删除标记保留，清理前后原地址均为 HTTP 404；
  - 可清键：2 个内容版本 + 删除标记全部删除，列举为 0，同名重新上传后 HTTP 200 且内容正确；
  - 活键：HTTP 409 `latest_not_delete_marker`；
  - 额外实测：101 条 → 409 `too_many_versions`；恰好 100 条 → 200 `completed`。
- 自测中发现并修复的两个真实兼容性问题：
  1. 部分 S3 兼容服务的 `Errors` 条目不回显 `VersionId` → 增加按请求顺序回退匹配；
  2. 逐版本删除错误曾被二次列举结果覆盖成 `deletion_unconfirmed` → 改为服务端错误优先。

## 7. 未完成 / 限制项

- 未在真实 MinIO 容器中验证（环境无 Docker、MinIO 下载站 410）；`docker-compose.yml`
  固定了具体 RELEASE 镜像 tag，具备 Docker 的环境可直接 `docker compose up` 复现。
- moto 的 `get_object_retention` 对特定版本返回 500（其自身缺陷），代码已对该类
  查询错误容错；真实 MinIO 上会正常返回保留模式与到期时间。
- API 未加认证/鉴权，按内网运维工具定位；如需暴露，应在反向代理或 FastAPI 层补齐。
- 清理为同步请求：单键上限 100 个版本，一次批量删除 + 数次列举即可完成，未做异步任务化。
