# AGENTS.md — borrow_mon AI 编码约束入口

## 1. 会话上下文入口（严禁盲目全仓 grep）
- 新会话第一步先读 `ARCHITECTURE.md`，掌握单写者拓扑、模块槽位与四大业务不变量。
- 按任务类型按需加载 `.agents/skills/` 下的极简判断 Skill：
  - `design-principles`：设计或修改数据结构、枚举状态、Channel 消息或模块职责前必读。
  - `project-goals`：做架构取舍或检查交付验收红线时必读。
  - `empirical-research`：接入新交易所借贷接口、处理限频异常或设计新异动/防抖规则前必读。
  - `code-review`：在独立干净上下文执行交叉盲审挑刺时必读。

## 2. 机械化硬红线（由编译器与 `tests/repo_hygiene.rs` 强制拦截）
- **单包极简尺度**：保持单 Crate 扁平模块；`src/**/*.rs` 每个文件**生产代码 `<= 350` 行**（自动忽略文件内 `#[cfg(test)]` 测试块）；单函数 `<= 80` 行、认知复杂度 `<= 15`、参数 `<= 5` 个。
- **单写者状态模型**：各交易所采集协程通过 `mpsc` 向单一 `Engine` 投递事件；`src/` 生产代码严禁出现 `Mutex`、`RwLock`、`DashMap`、`parking_lot`。
- **显式时间与 `f64` 边界净化**：核心状态机与防抖/陈旧度判断必须通过显式时间参数（如 `now_ms: u64`）驱动，便于毫秒级确定性回放测试；外部 `f64` 额度/利率必须在解析边界校验 `is_finite()`、非负及除零保护。
- **生产代码零隐式崩溃**：禁止 `unwrap`、`expect`、`panic!`、`todo!`、`unimplemented!`、`dbg!`；除 `src/collectors/gate_soup.rs` 隔离 Linux `libsoup-3.0` FFI 外全仓严禁 `unsafe`（单测内放行 `unwrap`/`expect`/`panic!`）。

## 3. 反熵增日常迭代 SOP
1. **两步提交（Two-Step Commit）**：严禁边改结构边加业务功能。先在独立提交完成纯减法/结构重塑（行为不变、测试全绿），再在下一步干净上下文新增逻辑与单测。
2. **先减后加、零历史包袱**：废弃字段、旧分支与无用辅助函数立即连根删除，严禁遗留 `_v2`、`legacy_*` 或兼容垫片。
3. **纠错即 Shift Left**：人工指出的任何重复性坏味道，必须立即固化为 Clippy 规则或 `tests/repo_hygiene.rs` 静态断言。
4. **本地钩子激活**：首次克隆或初始化后确保已执行 `git config core.hooksPath .githooks`。

## 4. 强制验收红线（Definition of Done）
任何改动完成前必须本地跑通以下三条门禁且零警告：
```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
```
