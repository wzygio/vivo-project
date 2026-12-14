# SPC 周度能力追溯

[趋势与批次关联](rules-trend-history.md) · [能力台账规则](../../inline_domain/spc/rules-spc-cpk&cpm-decoration.md)

查询某片是否参与了某站点和参数在 CPK 或 CPM 不达标周的统计。指定 `trend_history` 与 `SPC` 同查两项，使用 `factors` 可单独指定 `SPC-CPK` 或 `SPC-CPM`。

```json
{"product":"Z517","sheet_ids":["L3Z66900T19"],"factors":["SPC-CPK"]}
```

## 核对过程

1. 读取已完成 ISO 周的可见能力预警。CPK 与 CPM 分开处理，使用各自的指标值和同一能力下限 1.33。保留在台账中但已不触发的记录不作为有效预警。
2. 按产品、厂别、站点、参数和自然周查询周成员。核对策略签名、实际样本起止时间和对应指标值，防止同一自然周内不同版本的样本混用。
3. 在核实后的成员中匹配目标片。ARRAY 用完整 Sheet，OLED、TP 用实际命中的 Glass。返回 `period`、厂别、站点、参数、指标值及下限。

`history_start` 和 `history_end` 以该周周日判断事件是否入选。例如 2026-W50 对应 12 月 7 日至 13 日，若结束日为 12 月 12 日，则该周事件不入选。

## 如何解读缺口

某周缺少成员或校验失败时，该周进入 `gaps`，状态为 `partial`，原因是 `membership_unverified`。某些参数已核验并命中时仍可返回事件。未核实的参数不能用同周其他参数的成员补齐。

报告可写“该片属于该参数的 CPK 异常周样本”。如需证明单片越界，另核对 [SPC 单片历史](rules-spc-id.md)。实现见[能力关联](../../../../src/inline_domain/application/spc/trace_members.py)和[周成员核验](../../../../src/inline_domain/application/spc/sheet_membership.py)。
