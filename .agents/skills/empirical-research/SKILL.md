---
name: empirical-research
description: Workflow for scoping new CEX lending APIs, rate-limit quirks, or anomaly detection rules before writing production code.
---

# Empirical Research & Prototyping

1. **先用自己的话复述边界（<= 8 条要点）**：
   - 写代码前先列清：目标交易所接口与权重限频规则、利率口径（小时/日/年化）、额度上下限字段含义、涉及的状态流转及异常退化行为，先把歧义摊在明面。
2. **核实真实报文与极端脏数据**：
   - 先确认该交易所真实返回样本与边缘情况（如币种暂停借币、VIP 等级限额、空字符串数字、`total == 0`、维护期错误码），再落笔设计解析层，严禁凭空猜测字段语义。
3. **类型草图先行（Sketch Types Before Logic）**：
   - 先给出核心 `struct` / `enum` 与函数签名。若发现实现需要跨任务加锁、到处拆 `Option` 或跨模块泄漏内部字段，直接推翻重画数据模型，不要硬写补丁。
4. **先写反例/时间序列测试再改引擎**：
   - 修 Bug 时：先把触发误报、漏报或解析失败的事件序列写成单测并亲眼看到它失败，再改业务代码。
   - 加异动/防抖规则时：先构造「阈值附近连续横跳 → 冷却期抑制 → 迟滞恢复 → 采集断流变 Stale」的显式时间戳序列测试，验证规则无刷屏漏洞。
