---
name: project-goals
description: Priority hierarchy and mandatory verification bars for every change in borrow_mon.
---

# Project Goals & Verification Bars

## 冲突取舍的严格优先级（从高到低）
1. **信号真实性与边界安全**（严禁把采集断流误报为额度充足、严禁 `NaN`/负值/除零污染计算、确保异动与恢复触发准确）
2. **7x24 故障与限频隔离**（单交易所 429/超时/报文异变绝不崩溃、绝不拖慢其他交易所采集或打挂通知通道）
3. **代码极简与低上下文体积**（单包扁平模块、生产代码 `<= 350` 行/文件、零冗余抽象与零死代码）
4. **交易所与指标覆盖广度**（绝不为了赶接入速度而牺牲前三条底线）

## 强制交付验收红线（Definition of Done）
- `cargo fmt --all -- --check` 零差异通过。
- `cargo clippy --all-targets --all-features -- -D warnings` 零警告通过。
- `cargo test --all-targets --all-features` 全绿（含 `repo_hygiene` 静态门禁）。
- 凡涉及告警阈值、迟滞区间、冷却防抖或陈旧度状态转换的修改，必须附带显式时间序列（含边界横跳、断流超时与恢复）的确定性单元测试。
- 凡涉及交易所接口解析的修改，必须包含异常报文（空字段、非法浮点、负值、零容量）的边界单测。
