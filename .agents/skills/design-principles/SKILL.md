---
name: design-principles
description: Core architectural tradeoffs, single-writer state ownership, and minimalist Rust rules for borrow_mon. Read before designing or editing structs, enums, channels, or modules.
---

# Design Principles (Minimalist CEX Borrow Monitor)

1. **单写者消息驱动（Single-Writer over Shared Locks）**：
   - 先设计数据流与状态归属，再写函数。采集器与通知/落盘端一律通过有界 `mpsc` 通信，业务状态由单一 `Engine` 独占读写，严禁在业务层引入 `Arc<Mutex<_>>`、`RwLock` 或 `DashMap`。
2. **显式时间与确定性核心（Explicit Time Injection）**：
   - 异动评估、陈旧度（Staleness）判定、迟滞恢复与告警冷却期推进，一律将 `now_ms: u64` 作为显式输入参数，不在判断函数内部偷偷调用 `Instant::now()` / `SystemTime::now()`，确保跨小时的防抖序列可在单测中毫秒级回放。
3. **极端克制，拒绝预设立场抽象（No Speculative Abstraction）**：
   - 绝不为单一实现预先定义 `trait`，绝不堆砌 `Service` / `Manager` / `Builder` / `Adapter` 套娃包装。需要区分多交易所或多告警类型时，优先用闭合 `enum` 或平铺模块函数；100 行直白扁平的控制流永远优于 40 行绕弯泛型或宏。
4. **边界净化与非法状态不可表示（Parse, Don't Validate）**：
   - 所有外部 `f64` 额度与利率在采集解析入口完成 `is_finite()`、非负及除零前置校验。
   - 严禁往结构体里不断塞独立 `bool` 标志位或零散 `Option<T>` 打补丁；用精确的闭合 `enum` 表达状态机生命周期（如 `Healthy` / `Triggered` / `CoolingDown` / `Stale`）。
5. **减法优先，零历史债（Subtract Before You Add）**：
   - 单文件生产代码压在 `<= 350` 行、单函数 `<= 80` 行。结构调整与业务改动分步提交；迁移全部调用方后立刻删净旧代码，不留任何死分支。
