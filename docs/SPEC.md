# 系统契约与接口规范（SPEC）

## 1. 领域实体与核心不变量

### 1.1 互斥槽位与分桶不变量
- 频道槽位空间为半开整数域 `[0, total_slots)`（默认 `total_slots = 10000`）。
- 每个实验槽位带 `MutexSlotBand` 由半开槽位区间 `[slot_start, slot_end)` 与半开生效时间窗 `[start_ts, end_ts)` 共同定义。
- 零重叠不变量：对任意时刻 `t` 及任意槽位 `s ∈ [0, total_slots)`，最多只存在 1 个处于生效状态的实验槽位带覆盖 `s`。
- 槽位整数守恒不变量：最大余额法分摊满足 `sum(allocated_slots) == free_slots`，且熔断回切快照满足 `allocated_slots == total_slots`。

### 1.1b 运行中频道坐标冻结与粘性最小迁移不变量（中途扩量调权）
- 频道版本谱系坐标冻结：频道首个已提交版本定义 `(total_slots, layer_salt)`；此后该频道的任何升版（含 `allocate` 调权与熔断回切）都必须继承同一坐标。分配入口在裁决阶段读取 WAL 当前版本并比对，显式请求不同 `total_slots` 或 `layer_salt` 立即抛出 `ChannelCoordinateFrozenError`（CLI 退出码 3，HTTP `409`），不得"改版暗换"。
- 粘性最小迁移：对已存在基线版本且全部提案为权重型的调权请求，M2 粘性引擎以基线切流时刻（`cutover_ts`，缺省取新提案最早 `start_ts`）生效槽段为锚，用子集动态规划在"连续单段、零重叠、整数守恒"约束下最小化**未涉变动活动**（新期望槽数与旧槽数相同的存活活动，或 `anchor_campaign_ids` 显式声明的活动）原槽段的迁出槽位数，其次最小化全域槽位标签 churn 与锚点位移；`unaffected_evacuation_optimal=true` 给出最优性证明，`planner_dp_optimal` 标记 DP 求解（活动数超过上限时退化为保序锚定贪心）。
- 读者分桶稳定：坐标冻结后 `bucket_slot = sha256(layer_salt|channel_id|reader_id) % total_slots` 跨版本不变；槽位标签 churn 即可能改臂的桶集合。分配裁决可携带 `reader_ids` 队列，输出 `ReaderMigrationMeasurement` 精确给出跨版改臂读者数及按旧活动的分布；未涉变动活动的锚定槽段在几何可行时逐槽保持，其读者迁移为 0。
- 切换失败原版保留：裁决（冻结校验、零重叠扫描、守恒、迁移预算 `migration_budget`、旧桶兼容与协变量穿越闸门）全部在 WAL CAS 与路由缓存绑定之前完成；任何裁决拒绝（`AllocationAdjudicationRejected`，HTTP `400`）、冲突（`MutexConflictError`，HTTP `409`）或乐观锁过期（`StaleEditionConflictError`，HTTP `409`）都不写 WAL、不换缓存，当前版本与 `(edition, config_hash)` 路由分桶继续生效。

### 1.1c 旧版样本跨版迁移不变量
- 旧桶兼容：跨版迁移的旧版样本必须用**旧版本快照的** `(layer_salt, total_slots)` 与旧生效槽段重放确定性分桶，得到 `legacy_bucket_slot` / `legacy_campaign_id` 作为历史归因；若样本携带 `recorded_bucket_slot` / `recorded_campaign_id`，必须与重放结果一致（`bucket_compatible=false` 计入 `bucket_incompatible_rows`，裁决拒绝）。
- 协变量评估窗防穿越：迁移行满足 `covariate_window_end_ts <= evaluation_window_start_ts`（新评估窗起点，缺省取 `cutover_ts`/新提案最早开始时间）且 `covariate_window_end_ts <= outcome_window_start_ts`；越界行隔离计入 `crossed_rows_blocked` 且不进入 `clean_migrated_rows`；`legacy_strict=true` 时抛出 `LegacyCovariateCrossingError` 并中止切换（HTTP `400`），非严格模式仅隔离并在 `LegacyMigrationReport` 中留痕（与 M5 防穿越语义一致，M5 评估时再次独立校验）。

### 1.2 SQLite WAL 版本控制与持久化表结构
核心状态存储位于 `src/news_ab_sentinel/core/push_wal_store.py`，开启 `PRAGMA journal_mode=WAL` 与 `PRAGMA synchronous=NORMAL`：
- `channel_editions`：保存各资讯频道当前最新版本（`channel_id`, `edition`, `config_hash`, `status`, `active_strategy`, `payload_json`, `reason`, `updated_at`）。
- `edition_history`：按 `(channel_id, edition)` 唯一约束记录全部历史版本，保证版本号单调递增且不可回退篡改。
- `kill_switch_tickets`：持久化熔断止损单（`ticket_id`, `source_edition`, `rollback_edition`, `source_config_hash`, `rollback_config_hash`, `fallback_strategy`, `severity`, `trigger_reason`）。
- `audit_snapshots`：持久化 M7 核验台账，记录零重叠校验结果与槽位守恒结论。

### 1.3 护栏与 CUPED 统计语义
- 负向投诉护栏状态枚举：`HEALTHY` / `WARNING` / `BREACHED` / `CRITICAL_BREACH` / `INSUFFICIENT_EXPOSURE` / `ANOMALOUS_DENOMINATOR`。
- 零曝光（`delivered_count == 0`）绝不折算为 `0.0` 健康率，统一输出 `None` 并归类为 `INSUFFICIENT_EXPOSURE`。
- 综合负向投诉率定义：`0.15 * dismiss_rate + 1.0 * unsubscribe_rate + 2.5 * report_rate`。
- CUPED 调整量：`Y_cuped = Y - theta * (X - mean(X))`，其中 `theta = Cov(Y, X) / Var(X)` 在对照与实验组合样本上按双变量 Welford 递推求得；任意 `covariate_window_end_ts > experiment_start_ts` 或 `covariate_window_end_ts > outcome_window_start_ts` 的样本视为未来特征穿越并被拦截。

## 2. 模块依赖拓扑（严格 DAG）

```text
M1 reader_bucket_assign
  └── M2 mutex_slot_allocator
        └── M3 campaign_version_ctl ──▶ core.push_wal_store
              ├── M4 complaint_rate_guard
              │     └── M5 cuped_lift_estimator
              ├── M6 kill_switch_executor (依赖 M2, M3, M4, core)
              └── M7 push_ab_audit_store (依赖 M3, M4, M5, M6, core)
```

跨模块导入严格限制在各子包公开门面（`__init__.py`、`contracts.py`、`service.py`），禁止跨子包直接导入内部算法引擎文件。

## 3. CLI 子命令契约

入口：`PYTHONPATH=src python3 -m news_ab_sentinel.cli <command>`

| 子命令 | 作用 | 主要参数 |
| --- | --- | --- |
| `demo` | 运行正常窗口端到端分流、护栏、CUPED 与审计流程并输出 JSON | `--db`, `--export`, `--policy` |
| `degraded` | 运行含零曝光、脏帧、高危投诉峰值与未来特征穿越的退化流程并验证自动熔断 | `--db`, `--export`, `--policy` |
| `allocate` | 读取实验提案 JSON，执行坐标冻结 + 粘性最小迁移裁决与验收，校验零重叠并以乐观锁提交至 SQLite WAL；返回 `EditionCommitReceipt`（含 `adjudication` 裁决/迁移/验收报告）；支持 `--dry-run` 只裁决不提交 | `--db`, `--input`, `--channel`, `--expected-edition`, `--reason`, `--dry-run` |
| `evaluate-guardrail` | 评估实时投诉帧流并输出各实验臂护栏状态与 Welford 统计 | `--db`, `--input`, `--channel` |
| `trip-kill-switch` | 评估护栏并在超限或 `--force` 下原子回切默认策略、签发止损单与导出审计 | `--db`, `--input`, `--channel`, `--force`, `--export` |

`allocate` 输入 JSON 在既有 `channel_id` / `proposals` / `total_slots` 之外支持以下可选裁决字段（缺省即启用粘性调权）：

| 字段 | 含义 |
| --- | --- |
| `layer_salt`（别名 `hash_salt` / `salt`） | 频道盐值；仅首版可定义，后续版本必须与 WAL 当前版本一致，否则 `ChannelCoordinateFrozenError` |
| `cutover_ts`（别名 `effective_ts`） | 扩量调权切换时刻，用于基线/新版生效槽段切片与迁移计量；缺省取 `min(proposals[*].start_ts)` |
| `sticky`（或 `rebalance_mode="sticky"`） | 是否启用粘性最小迁移排布；对已有基线且全权重型提案默认 `true`，`false` 回退经典顺序排布 |
| `reader_ids` | 读者队列；输出精确的跨版改臂读者测量 `migration.reader_migration` |
| `migration_budget` | 迁移验收阈值：整数（`max_slot_churn`）或对象 `{max_slot_churn, max_slot_churn_ratio, max_unaffected_evacuated}`；超限裁决 `REJECTED` 且不提交 |
| `anchor_campaign_ids` | 显式声明"未涉变动"、其原槽段迁出须最小化的活动 id 列表 |
| `legacy_samples`（别名 `migrated_samples` / `cross_edition_samples`） | 旧版样本行 `{reader_id, covariate_window_end_ts, outcome_window_start_ts, recorded_bucket_slot?, recorded_campaign_id?, route_ts?}` |
| `evaluation_window_start_ts` | 跨版协变量评估窗边界；缺省取 `cutover_ts`；越界样本隔离，`legacy_strict=true` 时拒绝切换 |
| `legacy_strict` | 协变量穿越或旧桶不兼容时是否直接拒绝整次切换（默认 `false`，隔离留痕） |
| `dry_run` | 仅返回 `{dry_run:true, adjudication}`，不写 WAL/缓存（等价 CLI `--dry-run`） |

裁决回执 `receipt.adjudication` 包含：`decision`（`ACCEPTED`/`REJECTED`）、`snapshot`（规划快照）、`acceptance`（零重叠/守恒/坐标冻结/最小迁移/预算/旧桶/穿越闸门逐项结论与 `violations`）、`migration`（逐活动 `CampaignMigrationChange`、`stable_campaign_ids`、`slot_churn`、`unaffected_evacuated_slots` 及最优性证明、`reader_migration`、预算结论）与 `legacy_migration`（旧桶重放与穿越隔离台账）。

## 4. HTTP 服务接口契约

入口：`PYTHONPATH=src python3 -m news_ab_sentinel.server --host 0.0.0.0 --port 8000`

| 方法 | 路径 | 说明 | 错误状态码 |
| --- | --- | --- | --- |
| `GET` | `/healthz` | 探活与 SQLite WAL 日志模式检查 | `200` |
| `GET` | `/routes` | 返回完整路由清单 | `200` |
| `GET` | `/api/channels/{channel_id}/edition` | 查询当前 WAL 生效版本及路由缓存统计 | `200` / `404` |
| `GET` | `/api/channels/{channel_id}/history` | 查询版本历史、止损单与审计台账 | `200` |
| `POST` | `/api/buckets/apportion` | M1 最大余额法或 Logit 稳定权重分摊 | `200` / `400` |
| `POST` | `/api/channels/allocate` | M2+M3 坐标冻结 + 粘性最小迁移裁决/验收与乐观锁升版提交（支持 `dry_run`、`reader_ids`、`migration_budget`、`legacy_samples`） | `200` / `400`（裁决拒绝/穿越严格模式）/ `409`（坐标冻结、零重叠冲突、乐观锁过期） |
| `POST` | `/api/channels/route` | M2 携带版本/摘要校验的读者确定性分桶路由 | `200` / `409` |
| `POST` | `/api/guardrails/evaluate` | M4 实时负向投诉护栏评估 | `200` / `400` |
| `POST` | `/api/cuped/estimate` | M5 严格实验前协变量 CUPED 评估 | `200` / `400` |
| `POST` | `/api/kill-switch/execute` | M6 投诉超限熔断与原子回切默认策略 | `200` / `404` / `409` |
| `POST` | `/api/audit/reconcile` | M7 零重叠与槽位守恒独立复核入库 | `200` / `404` |
