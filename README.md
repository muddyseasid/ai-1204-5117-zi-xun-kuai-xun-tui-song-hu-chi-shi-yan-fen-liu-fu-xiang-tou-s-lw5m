> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# news_ab_sentinel — 资讯快讯推送互斥实验分流与负向投诉熔断

面向资讯快讯推送频道的互斥实验分流、负向投诉实时护栏与自动熔断止损后端服务。全项目基于 Python 3.11 纯标准库实现，无任何第三方依赖，内置 SQLite WAL 乐观锁版本管理、严格实验前协变量 CUPED 评估与不可变审计台账。

## 核心能力

- **确定性分桶与配额守恒（M1 `reader_bucket_assign`）**：加盐 SHA-256 确定性哈希路由、汉密尔顿最大余额法整数槽位守恒分摊、Log-Sum-Exp 数值稳定对数概率归一化及 SRM 卡方检测。
- **互斥槽位零重叠排布（M2 `mutex_slot_allocator`）**：半开时间窗与槽位区间双重冲突检测、扫描线零重叠校验，以及按 `(edition, config_hash)` 绑定的防陈旧路由缓存。
- **中途扩量调权粘性最小迁移（M2 裁决引擎 + M3 分配入口）**：运行中频道的 `total_slots` 与加盐 `layer_salt` 沿版本谱系冻结，改版暗换坐标直接拒绝；调权时以基线槽段为锚，用子集动态规划最小化未涉变动活动的原槽段迁出（含最优性证明、槽位 churn 与读者队列精确改臂测量、迁移预算验收）；裁决与验收全部先于 WAL CAS，切换失败保留原版分桶；旧版样本按旧盐/旧槽重放兼容旧桶，并隔离穿越协变量评估窗的行（严格模式可中止切换）。
- **WAL 乐观锁升版控制（M3 `campaign_version_ctl`）**：基于 SQLite WAL `BEGIN IMMEDIATE` 实现 CAS 升版，防止并发覆盖；版本摘要变化后主动驱逐下游路由缓存。
- **负向投诉率护栏（M4 `complaint_rate_guard`）**：监测推送关闭、退订与举报率，采用 Welford 单遍稳定方差归约与 Wilson 置信上界；严格区分零曝光分母与健康零投诉，隔离脏帧。
- **抗穿越 CUPED 评估（M5 `cuped_lift_estimator`）**：强制校验协变量窗口截止时间早于实验开始时间，阻断实验期未来特征泄漏，输出方差缩减比与置信区间。
- **自动熔断止损执行（M6 `kill_switch_executor`）**：核验护栏报告与当前 WAL 版本一致性，在严重投诉超限时原子提交全量默认安全策略回切版本并签发止损单。
- **台账复核与原子导出（M7 `push_ab_audit_store`）**：独立复核零重叠与槽位整数守恒、校验版本链与止损单摘要一致，并通过临时文件 + `fsync` + `os.replace` 导出防损坏 JSON 审计包。

## 目录结构

```text
configs/push_mutex_policy.json          策略阈值与默认参数配置
docs/SPEC.md                            数据契约、WAL 表结构与 CLI/HTTP 接口规范
sample_data/                            正常窗口与高危退化/脏数据样本
src/news_ab_sentinel/
  core/push_wal_store.py                SQLite WAL 持久化与原子 JSON 写入
  reader_bucket_assign/                 M1 确定性分桶与最大余额法
  mutex_slot_allocator/                 M2 互斥槽位零重叠分配、粘性最小迁移裁决（sticky_engine.py / legacy_migration.py）与缓存
  campaign_version_ctl/                 M3 WAL 乐观锁升版、频道坐标冻结裁决与缓存失效
  complaint_rate_guard/                 M4 负向投诉护栏与 Welford 方差
  cuped_lift_estimator/                 M5 严格实验前协变量 CUPED 评估
  kill_switch_executor/                 M6 自动熔断止损与策略回切
  push_ab_audit_store/                  M7 审计台账与守恒复核
  cli.py                                命令行入口（allocate 支持粘性裁决、--dry-run、迁移预算与旧样本迁移）
  server.py                             标准库 ThreadingHTTPServer 诊断 API
tests/                                  8 个模块测试（含 test_sticky_rebalance 扩量调权契约）+ 端到端集成测试
```

## 快速运行

### 1. 运行完整单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI 场景演练

```bash
# 正常实验窗口：零重叠分流 + 健康护栏 + CUPED 方差缩减 + 审计通过
PYTHONPATH=src python3 -m news_ab_sentinel.cli demo

# 退化异常窗口：零曝光保护 + 脏帧隔离 + 严重投诉自动熔断回切 + 未来特征拦截
PYTHONPATH=src python3 -m news_ab_sentinel.cli degraded
```

### 2.1 中途扩量调权：坐标冻结 + 粘性最小迁移裁决

同一频道首次 `allocate` 定义 `total_slots` 与 `layer_salt` 后，后续调权版本必须沿用同一坐标（否则 CLI 退出码 `3` / HTTP `409` `ChannelCoordinateFrozenError`）。调权请求只需给出新权重与可选验收参数，分配入口会先完成粘性排布与验收，再做 WAL CAS 提交；任一步失败都保留原版分桶：

```bash
# 第一版：新策略 20%，对照 50%，稳定老臂 30%（仓库自带样例）
PYTHONPATH=src python3 -m news_ab_sentinel.cli allocate \
  --db /tmp/flash_ramp.db --input sample_data/flash_push_sticky_rebalance_v1.json
# 小步扩量：新策略 20% -> 30%，对照 50% -> 40%，稳定老臂槽段逐槽不动
PYTHONPATH=src python3 -m news_ab_sentinel.cli allocate \
  --db /tmp/flash_ramp.db --input sample_data/flash_push_sticky_rebalance_v2.json
# 只裁决不提交（输出 adjudication：迁移报告、最优性证明、预算结论、旧样本迁移台账）
PYTHONPATH=src python3 -m news_ab_sentinel.cli allocate \
  --db /tmp/flash_ramp.db --input sample_data/flash_push_sticky_rebalance_v2.json --dry-run
```

`rebalance_v2.json` 可携带 `reader_ids`（精确读者改臂测量）、`migration_budget`（如 `{"max_unaffected_evacuated": 0}`，超限裁决拒绝）、`cutover_ts` 与 `legacy_samples`（旧版样本按旧盐/旧桶重放，穿越协变量评估窗的行隔离，`legacy_strict=true` 时拒绝切换）。回执 `adjudication.migration` 给出逐活动槽段变化、`unaffected_evacuated_slots` 与 DP 最优性证明。

### 3. 启动本地 HTTP 服务

```bash
PYTHONPATH=src python3 -m news_ab_sentinel.server --host 127.0.0.1 --port 8000
curl http://127.0.0.1:8000/healthz
curl http://127.0.0.1:8000/routes
```

### 4. 容器部署（Compose）

```bash
docker compose up --build
curl http://127.0.0.1:18317/healthz
```

详细架构与契约请查阅 [docs/SPEC.md](docs/SPEC.md)。
