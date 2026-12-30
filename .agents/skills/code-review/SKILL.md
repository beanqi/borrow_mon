---
name: code-review
description: Independent adversarial review checklist for CEX borrow pool monitoring (run in a fresh context or separate model, never self-review).
---

# Blinded Code Review Checklist (1–2 Rounds Max)

仅针对**具体、可复现的缺陷与熵增违规**给出拦截意见：

1. **静默假死与限频雪崩漏洞**：
   - 某个交易所返回 429、连接挂起、部分币种缺失或 JSON 字段改名时，是否会导致无限重试打满限频、阻塞其他交易所，或让过期额度继续伪装成正常数据？请给出具体故障触发路径。
2. **告警风暴与数值边界缺陷**：
   - 额度在阈值线上下微幅抖动时，迟滞区间与冷却期能否真正挡住刷屏？重启或从 `Stale` 恢复瞬间是否会误触发假异动？
   - 是否存在未校验 `is_finite()` 的 `f64`、负数额度、小时/年化利率单位混算、或分母为 `0.0` 的除零隐患？
3. **并发退化与熵增坏味道**：
   - 是否暗中引入了共享锁、在核心规则函数内直接读系统时钟、靠新增 `bool`/`Option` 字段糊状态机，或写了只有一个实现的预设 `trait`/包装层？
   - 这份 diff 能否删掉 30% 的代码而保持完全相同的行为与可读性？
