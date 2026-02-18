# Bync — Implementation Plan

本计划描述 Bync 的完整实现方案：架构、模块划分、数据模型、协议、并发与持久化策略、可观测性与测试基线。

> 约束：
> - 不包含“编译器/构建器实现代码”
> - 不包含任何日期安排
> - 以 Bun + TypeScript 为主要运行与实现环境
> - 目标是“本地优先应用同步服务器”，核心是 WebSocket 下的 CRDT 更新中继 + 持久化

---

## 1. 目标与非目标

### 1.1 目标（Goals）

- 提供稳定的 WebSocket Sync Server，支持：
  - 文档订阅（join/leave）
  - 客户端增量更新上传（push）
  - 服务端按需补发（pull / diff）
  - 房间内广播（fan-out）
  - 更新持久化（SQLite Blob）
  - 快照与压缩（控制存储增长与重建成本）
- 支持多种 CRDT：
  - 内置 Yjs provider（主路径）
  - 内置 Automerge provider（次路径）
  - provider 可插拔扩展（统一接口）
- 在 Bun 下优化：
  - 高并发连接
  - 二进制 payload 直通
  - SQLite 写入优化（WAL、批量事务、预编译语句）

### 1.2 非目标（Non-goals）

- 不实现前端 CRDT 编辑器组件
- 不在服务端实现复杂业务数据模型（如文档权限系统的业务后台），只提供可插拔授权接口
- 不承诺跨地域强一致（首版以单实例强一致为主；多实例在扩展章节设计）

---

## 2. 总体架构

### 2.1 组件

- **WS Gateway**
  - 维护 WebSocket 连接
  - 解析控制帧与二进制帧
  - 路由到对应 provider 与 doc room
- **Room Manager**
  - 以 `docId` 为 key 管理订阅者集合
  - 维护每个 doc 的内存态（可选：缓存的 CRDT 文档对象）
  - 广播更新给房间内其他连接
- **Provider Layer（CRDT 适配层）**
  - 每种 CRDT 提供统一接口：
    - 验证更新格式
    - 计算补发（diff/pull）
    - 应用更新到内存态（可选）
    - 快照生成与加载
- **Storage Layer（SQLite）**
  - 文档元数据表
  - 更新日志表（append-only）
  - 快照表
  - 事务策略、压缩策略、清理策略
- **AuthZ（可插拔）**
  - 可选 JWT 解析
  - `authorize(ctx, action, docId)` 钩子
- **Observability**
  - 结构化日志
  - Metrics（连接数、广播量、写入耗时等）

---

## 3. 核心数据模型（SQLite）

### 3.1 表设计

> 注：所有 Blob 字段用于存储 provider 的二进制数据（Yjs update、state vector、snapshot；Automerge change/snapshot 等）。

#### `docs`

| column | type | notes |
|---|---|---|
| `doc_id` | TEXT PRIMARY KEY | 文档唯一标识 |
| `provider` | TEXT NOT NULL | `yjs` / `automerge` / ... |
| `created_at` | INTEGER NOT NULL | unix seconds |
| `updated_at` | INTEGER NOT NULL | unix seconds |
| `seq` | INTEGER NOT NULL | 文档更新序号（单调递增） |
| `snapshot_seq` | INTEGER NOT NULL | 最近一次快照对应的 seq |
| `snapshot_id` | INTEGER NULL | 指向 snapshots.id |
| `meta_json` | TEXT NULL | 可选：存放小型元信息 |

索引：
- `docs(provider)`
- `docs(updated_at)`（便于清理与运维）

#### `updates`

| column | type | notes |
|---|---|---|
| `id` | INTEGER PRIMARY KEY AUTOINCREMENT | 更新条目 id |
| `doc_id` | TEXT NOT NULL | 外键逻辑关联 |
| `seq` | INTEGER NOT NULL | 文档内序号（从 1 开始或从 snapshot_seq+1 开始） |
| `ts` | INTEGER NOT NULL | unix seconds |
| `client_id` | TEXT NULL | 发送者标识（用于审计/调试） |
| `payload` | BLOB NOT NULL | provider update/change 二进制 |
| `payload_len` | INTEGER NOT NULL | payload 大小，便于统计 |

唯一约束/索引：
- `UNIQUE(doc_id, seq)`
- `INDEX updates_doc_seq(doc_id, seq)`
- `INDEX updates_doc_ts(doc_id, ts)`

#### `snapshots`

| column | type | notes |
|---|---|---|
| `id` | INTEGER PRIMARY KEY AUTOINCREMENT | |
| `doc_id` | TEXT NOT NULL | |
| `seq` | INTEGER NOT NULL | 快照覆盖到的 seq |
| `ts` | INTEGER NOT NULL | |
| `payload` | BLOB NOT NULL | provider snapshot 二进制 |
| `payload_len` | INTEGER NOT NULL | |

索引：
- `UNIQUE(doc_id, seq)`
- `INDEX snapshots_doc_seq(doc_id, seq DESC)`（拿最新快照）

### 3.2 SQLite 配置建议

- `PRAGMA journal_mode=WAL;`
- `PRAGMA synchronous=NORMAL;`（按可靠性要求可调）
- `PRAGMA temp_store=MEMORY;`
- 对写入采用事务批处理（见 §7）

---

## 4. Wire Protocol（WebSocket）

### 4.1 帧类型

Bync 将消息分为两类：

1) **控制帧（Control Frame）**：JSON 文本帧  
2) **数据帧（Data Frame）**：二进制帧（Blob）

约定：很多操作使用“一个控制帧 + 一个紧随其后的二进制帧”来传递大 payload。

### 4.2 通用字段

控制帧通用字段：

- `t`: message type（字符串）
- `doc`: docId
- `rid`: request id（可选，用于请求-响应匹配）
- `provider`: provider 名称（订阅时必须）
- `client`: clientId（可选）

### 4.3 连接状态机

每个 WebSocket 连接状态：

- `CONNECTED`：刚建立，未订阅任何 doc
- `SUBSCRIBED`：已订阅一个或多个 doc（建议首版允许多 doc，但实现上需明确 per-connection 的订阅集合）
- `CLOSING`

首版推荐：
- 支持单连接多 doc（更通用）
- 但每条 update 必须显式带 `doc`

---

## 5. Provider 统一接口设计

### 5.1 Provider 接口（概念）

每个 provider 实现：

- `name: string`
- `validateUpdate(payload: Uint8Array): void`  
  - 校验格式/大小限制（避免异常 payload）
- `applyUpdateInMemory(docState, payload): docState`（可选）  
  - 用于内存缓存加速 diff/快照；如果不维护内存态，则此函数可为空
- `encodeDiff(docState, clientState): Uint8Array`（可选）  
  - 对支持 state vector 的 CRDT（Yjs）用于计算补丁
- `makeSnapshot(docState): Uint8Array`
- `loadSnapshot(snapshotPayload): docState`
- `replayUpdates(docState, updates[]): docState`  
  - 从 snapshot + 增量重放构建 docState

> provider 的“clientState”形态不同：
> - Yjs：state vector（二进制）
> - Automerge：heads/clock（可选；也可退化为“全量快照 + 之后 changes”）

### 5.2 Provider 与存储的边界

- Storage 层不理解 payload 内容，只负责：
  - append update blob
  - 按 seq 范围读取 updates
  - 存取 snapshots
- Provider 只处理：
  - diff 计算
  - docState 构建与应用（可选）
  - snapshot 编解码

---

## 6. Yjs Provider 方案（主路径）

### 6.1 同步策略

**场景 A：客户端首次订阅**
1. 客户端发送 `sub`
2. 服务端 `sub_ok`
3. 客户端发送 `y_state_vector` + binary(stateVector)
4. 服务端从缓存或存储构建 serverDoc（Y.Doc）
5. 服务端计算 diff：`encodeStateAsUpdateV2(serverDoc, stateVector)`
6. 服务端发送 `y_sync_update` + binary(diffUpdate)

**场景 B：客户端提交更新**
1. 客户端发送 `y_update` + binary(update)
2. 服务端：
   - 校验大小、rate limit
   - 写入 updates 表（获得 seq）
   -（若命中缓存）将 update apply 到内存 Y.Doc
   - 广播给房间内其他连接（控制帧 + binary）
   - 给发送者 ack（可选，便于客户端确认持久化成功）

### 6.2 内存缓存与重建

- 使用 LRU Cache（key = docId，value = `{ ydoc, lastAccess, seqApplied }`）
- 缓存 miss 时：
  1) 读取最新 snapshot（如存在）
  2) 加载 snapshot 得到 Y.Doc
  3) 读取 (snapshot_seq, current_seq] 的 updates
  4) 逐条 applyUpdate
  5) 放入缓存

### 6.3 快照与压缩（compaction）

触发条件（可配置）：

- updates 条数超过阈值（例如 1000）
- 或 updates 总字节超过阈值（例如 8MB）
- 或距离上次 snapshot 的时间/seq 超过阈值

流程：

1) 从缓存的 Y.Doc（或临时重建）生成 snapshot
2) 写入 snapshots 表（seq = 当前 doc seq）
3) 更新 docs.snapshot_seq / docs.snapshot_id
4) 删除旧 updates（`seq <= snapshot_seq`）或保留最近 N 条（可配置）

注意：
- 压缩必须在**文档级互斥**下执行，防止 seq 竞态（见 §7.3）

---

## 7. 并发、事务与一致性

### 7.1 一致性目标

单实例下：

- 对同一 doc 的 updates 分配全序 `seq`
- 广播顺序与持久化顺序一致（或至少可证明不会丢失更新）
- 客户端断线重连可通过 stateVector/heads 恢复

### 7.2 写入路径（append update）

对每条 update：

1) 进入 doc 的“写入队列”（或 mutex）
2) 开启 SQLite 事务（可以批量合并，见下）
3) `seq = docs.seq + 1`
4) INSERT updates(doc_id, seq, payload...)
5) UPDATE docs SET seq=?, updated_at=?
6) 提交事务
7) 广播给 room 内其他连接

### 7.3 文档级互斥（Doc Lock）

实现建议：

- `Map<docId, Mutex>` 或基于 promise 的串行队列
- 所有会影响 doc.seq / snapshot 的操作都必须在该 lock 内：
  - append update
  - compaction/snapshot
  - rebuild & cache fill（可共享读锁，但实现复杂；首版可简单串行化）

权衡：
- 串行化 per-doc，确保 seq 有序与快照安全
- 不同 doc 之间可并行

### 7.4 批量事务（Batching）

为提高吞吐：

- 每个 doc 或全局维护一个短窗口批处理队列（例如微任务队列或小延迟 flush）
- 将多个 update append 合并到一个事务中提交
- 仍需保证对同一 doc 的 seq 连续

实现方式（简单可控）：

- per-doc queue：
  - 收到更新 -> push queue
  - 若未 scheduled -> schedule flush（`queueMicrotask` / `setTimeout(0)`）
  - flush 时开一次事务写入所有 queued updates（按到达顺序分配 seq）

---

## 8. Room Manager 与广播策略

### 8.1 Room 数据结构

- `rooms: Map<docId, Set<Connection>>`
- `Connection` 保存：
  - socket
  - clientId
  - subscribedDocs set
  - user info（鉴权后）
  - backpressure 状态（发送队列大小等）

### 8.2 广播规则

- 默认：向同 doc 的所有连接广播，**排除发送者**（避免回声）
- 可配置：是否给发送者也回放（少数客户端需要）
- 广播应当：
  - 先发控制帧，再发二进制帧
  - 若发送失败（连接关闭/背压过大）则移除连接或降级

### 8.3 背压与限流

- 对每个连接维护“待发送字节数”或“待发送消息数”
- 超过阈值：
  - 丢弃非关键消息（如 presence）
  - 或直接断开该连接（保护整体）
- 对每个 doc 或每个用户做 rate limit：
  - `updates/sec`
  - `bytes/sec`

---

## 9. 鉴权与授权（AuthN / AuthZ）

### 9.1 Token 解析

支持两种模式：

- Anonymous（开发）：直接允许
- JWT（生产）：
  - 校验签名（公钥 PEM）
  - 校验 `iss/aud/exp`
  - 获取 `sub`、`org` 等 claims

### 9.2 授权接口（可插拔）

定义一个抽象：

- `authorize({ user, docId, action, provider }): Promise<boolean>`

action 示例：

- `sub`：订阅/读取
- `push`：写入更新
- `snapshot`：读取快照（可视为 read）
- `metrics`：访问 metrics（可选）

默认实现：

- 若匿名允许：放行
- 若 JWT：
  - 解析 docId 前缀中的 orgId
  - user claim 中包含 orgId 则放行，否则拒绝

---

## 10. Observability（日志、指标、追踪）

### 10.1 日志

结构化日志字段建议：

- `level`, `msg`, `docId`, `provider`, `clientId`, `userId`
- `event`: `ws_connect`, `ws_close`, `sub`, `push`, `broadcast`, `snapshot`, `compaction`
- `dur_ms`：关键路径耗时（append、diff、rebuild）

### 10.2 Metrics（Prometheus）

建议指标：

- `bync_ws_connections`（gauge）
- `bync_doc_subscribers{doc}`（gauge，可高基数；生产可按空间聚合）
- `bync_updates_total{provider}`（counter）
- `bync_update_bytes_total{provider}`（counter）
- `bync_sqlite_write_duration_ms`（histogram）
- `bync_diff_duration_ms{provider}`（histogram）
- `bync_snapshot_total{provider}`（counter）
- `bync_cache_hits_total / bync_cache_misses_total`（counter）
- `bync_rebuild_duration_ms`（histogram）

---

## 11. 错误处理与恢复策略

- 无效控制帧：
  - 返回 `error` 控制帧（包含 code/message）
  - 计数并在达到阈值后断开连接（防止滥用）
- 无效二进制 payload：
  - provider.validateUpdate 抛错 -> 返回 error + 可选断开
- SQLite 错误：
  - 若写入失败：
    - 不广播（避免“已广播但未持久化”）
    - 返回 `push_nack`（客户端可重试）
- 进程崩溃恢复：
  - SQLite WAL 保证事务一致性
  - 重启后从 snapshots + updates 重建缓存

---

## 12. 模块划分与文件布局（建议）

```text
src/
  config/
    env.ts                 # 读取并校验环境变量
  server/
    http.ts                # /healthz /metrics 等
    ws.ts                  # WebSocket upgrade & connection lifecycle
  protocol/
    control.ts             # 控制帧类型定义与解析
    errors.ts              # error code 体系
  rooms/
    roomManager.ts         # rooms Map、subscribe/unsubscribe、broadcast
    docLock.ts             # per-doc mutex/queue
  providers/
    index.ts               # provider registry
    yjs/
      yjsProvider.ts       # yjs 同步逻辑：diff/apply/snapshot
      yjsCodec.ts          # 编解码辅助
    automerge/
      automergeProvider.ts # automerge 同步逻辑（changes/snapshot）
  storage/
    db.ts                  # sqlite 初始化与 PRAGMA
    schema.ts              # 建表与迁移（轻量）
    docsRepo.ts            # docs CRUD
    updatesRepo.ts         # updates append/range query/delete
    snapshotsRepo.ts       # snapshots put/get
  auth/
    jwt.ts                 # JWT 校验（可选）
    authorize.ts           # 授权接口与默认实现
  observability/
    logger.ts
    metrics.ts
  utils/
    bytes.ts
    lru.ts
```

---

## 13. Automerge Provider 方案（次路径）

Automerge 的同步形态存在多种。为避免与特定上层库强绑定，Bync 的 Automerge provider 以“changes + snapshot”为主，提供可用的最小闭环。

### 13.1 存储策略

- updates.payload 存储 **change bytes**（或打包后的 changes）
- snapshots.payload 存储 **Automerge save/load** 形式的文档快照（由 provider 决定）

### 13.2 客户端同步 API（建议语义）

- `a_pull`：
  - 客户端提供一个“已知位置”（例如 lastSeq 或 heads hash）
  - 服务端返回从该位置之后的 changes（可能分批）
- `a_push`：
  - 客户端提交一个或多个 changes
  - 服务端持久化并广播
- `a_snapshot_req` / `a_snapshot`：
  - 客户端可请求快照（首次加入或差距过大）

为简化首版：
- 以 `seq` 为主：
  - 客户端持有 lastSeq
  - `a_pull` 传 lastSeq
  - 服务端返回 (lastSeq, currentSeq] 的 changes
- 这样不依赖 heads/clock，缺点是客户端必须保存 lastSeq（断线可从本地记录恢复）

> 若需要更“原生”的 Automerge 同步（基于 heads），可作为增强：服务端维护 docState 并支持从 heads 计算 changes。

---

## 14. 端到端流程（E2E）

### 14.1 新文档创建

- 客户端直接 `sub` 某 docId
- 服务端若 docs 表无记录：
  - 创建 docs 行（provider 来自 sub）
  - seq=0, snapshot_seq=0
- 返回 sub_ok

### 14.2 写入更新（push）

- 通过 docLock 串行写入
- 成功后广播
- 发送 ack（可带 `seq`）

### 14.3 新客户端加入并追赶

- Yjs：client stateVector -> server diff
- Automerge：client lastSeq -> server changes range
- 若差距过大：发送 snapshot + 之后增量

---

## 15. 测试计划

### 15.1 单元测试

- protocol 解析与校验（非法 JSON、缺字段、超限）
- docLock：并发写入 seq 连续性
- storage repo：
  - append update 后 seq 正确
  - range query 正确
  - snapshot 写入与读取
  - compaction 删除边界正确

### 15.2 集成测试

- 启动服务 + 两个 WS 客户端：
  - 订阅同 doc
  - A push update -> B 收到
  - A 断线重连 -> 通过 diff/pull 补齐
- 崩溃恢复模拟：
  - push 多条 update
  - 重启服务
  - 新客户端订阅 -> 能重建出一致状态（至少 updates 序列一致）

### 15.3 负载测试（基线）

关注指标：

- 单机连接数（例如 10k idle connections）
- updates/s（广播 fan-out）
- P50/P95/P99 延迟（push->persist->broadcast）
- SQLite 写入耗时分布
- snapshot/compaction 对写入尾延迟的影响

---

## 16. 安全与滥用防护

- 最大消息尺寸限制（控制帧与二进制帧）
- rate limit（按连接/按 doc/按 user）
- 订阅数上限（单连接可订阅 doc 数）
- 对高基数 docId 进行 basic 校验（长度、字符集）
- metrics 接口可加鉴权或仅内网开放

---

## 17. 可扩展性设计

### 17.1 Provider 插件化

- provider registry：按 `provider` 字符串选择实现
- 可允许外部注入 provider（例如从 `src/providers/custom`）

### 17.2 多实例（未来演进方向）

单实例是最简单与可靠的起点。扩展到多实例时，需要解决：

- 房间广播跨实例：引入消息总线（NATS/Redis pubsub）或一致性路由（按 docId 哈希到固定实例）
- 存储共享：SQLite 单机文件不适合多写者
  - 方案 A：按 docId 分片到不同实例（每实例独立 SQLite）
  - 方案 B：集中存储（Postgres + bytea）+ 缓存（复杂）
  - 方案 C：updates 写入日志系统，snapshot 到对象存储（复杂但扩展性强）

首版建议提供“按 docId 一致性路由”的部署指导（由 LB/网关实现 sticky routing）。

---

## 18. 交付清单（完成定义）

- 可运行的 Bun 服务：
  - /healthz
  - /ws
- Yjs provider 可用：
  - subscribe + stateVector diff
  - push update + broadcast
  - snapshot/compaction 可用（至少手动触发或阈值触发）
- SQLite 持久化可用：
  - 重启不丢失
- 基本鉴权/授权接口可用（可关闭）
- metrics 与日志可用
- 基础测试通过（单测 + 集成）
