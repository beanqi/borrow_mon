# ARCHITECTURE.md — CEX 借贷池监控全局地图

## 1. 系统定位与边界
- **核心目标**：中心化交易所（Binance / OKX / Bybit 等）杠杆与 VIP 借贷池的纯观测监控，实时追踪可用借币额度、总池容量、小时/年化利率及限额，识别**额度释放、池子枯竭、利率跳变与数据失联**，触发通知并落盘时序数据。
- **明确非目标**：纯观测告警与数据采集系统，不承担自动抢单借币、撮合执行或账务清算。

## 2. 运行时单写者拓扑（Single-Writer Channel Pipeline）

```text
[CEX Collectors: 每交易所独立异步采集协程 (HTTP / WS)]
   │ 1. 独立限频退避与超时隔离
   │ 2. 解析边界净化: f64::is_finite()、非负校验、字段完整性检查
   ▼ tokio::sync::mpsc (有界队列投递标准化快照 / 采集故障事件)
[Single-Writer Engine: 唯一拥有全部借贷池状态与告警状态机]
   │ 输入显式时间戳 `now_ms: u64`，零共享锁，纯确定性状态演进：
   │ - 维护各 (Exchange, Asset, PoolKind) 最新快照与历史窗口
   │ - 追踪 `last_ok_ts_ms` 判定数据陈旧度 (Staleness)
   │ - 执行阈值触发、迟滞区间 (Hysteresis) 与冷却期 (Cooldown) 防抖
   ├──► mpsc ──► [Notifier Sink: TG / 飞书 / Webhook 异步推送与失败重试]
   └──► mpsc ──► [Storage Sink: 异步批量落盘历史借贷池时序数据]
```

## 3. 单 Crate 扁平模块槽位约定（按需创建，严禁预先建空壳目录）
整个项目保持单个 Cargo Package，随业务推进仅在 `src/` 下展开一层直观模块：
- `src/main.rs` / `src/config.rs`：进程启动、配置解析与边界校验、有界 Channel 组装与优雅退出。
- `src/types.rs`：核心领域数据类型（交易所/币种标识、标准化借贷池快照、告警事件与紧凑生命周期 `enum`）。
- `src/collectors/`：各交易所采集实现（一所一文件），负责协议请求、HTTP 429/网络退避及原始报文到干净领域类型的边界转换。
- `src/engine.rs`（必要时拆出 `src/rules.rs`）：单写者核心状态机，聚合快照、检测陈旧度与异动规则、输出告警与落盘指令。
- `src/notifier.rs` / `src/storage.rs`：下游异步副作用消费端，绝不反向持有或修改 `Engine` 内部状态。
- `tests/repo_hygiene.rs`：仓库静态自检门禁（文件生产代码行数、禁用锁关键字、规则文档防膨胀断言）。

## 4. 四大核心业务不变量（任何迭代不可违背）
1. **单所故障与限频隔离（Fault & Rate-Limit Isolation）**
   - 单个交易所遇到 HTTP 429、连接超时、维护断连或 JSON 结构变更时，必须在当前采集器内有界指数退避并上报采集异常事件，**绝不能 `panic` 或阻塞其他交易所的正常轮询**。
2. **数据陈旧度显式区分（Staleness != Unchanged Quota）**
   - 采集断流或连续失败绝不能静默沿用旧快照冒充“额度稳定充足”。每个监控池必须记录 `last_ok_ts_ms`，超时未刷新必须显式进入 `Stale` 状态并按策略发出失联告警。
3. **告警防抖、迟滞与冷却期确定性验证（Deterministic Debounce）**
   - 针对大户零碎借还导致额度在阈值附近反复横跳的场景，必须通过**迟滞恢复阈值（Hysteresis）**或**冷却窗口（Cooldown）**抑制刷屏风暴；所有时间演进逻辑通过显式 `now_ms` 参数注入，并配确定性时间序列单测覆盖。
4. **解析边界脏数据零泄漏（Parse, Don't Validate）**
   - CEX 接口偶发返回空串、负数、`NaN`/`Inf`、下架币种或总额度为 `0`（算利用率除零风险）时，必须在 `collectors` 解析入口拦截为显式 `Result::Err`，绝不允许脏 `f64` 流入 `Engine` 污染历史窗口。
