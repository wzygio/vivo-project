# AOI_RS 日密度追溯

[趋势与批次关联](rules-trend-history.md) · [RS 图表点超规](rules-aoi-rs-id.md)

查询 `AOI_RS-TREND`，核实目标片在预警日是否有对应 RS 编码的实际明细。日趋势判定、正式发布优先级与回算范围见[AOI 共用规则](rules-trend-history.md#aoi-共用的日趋势规则)。

## 成员证据

1. 从 RS 最终明细中按产品及 `start_time` 的目标日期取数，要求 `code_qty` 为有限数值。
2. 按厂别、站点和 `rs_code` 组合提取非空的 `sheet_id`，在同一编码的有效预警组内去重匹配。分母中的过站记录不能单独提供成员证据。
3. 返回 RS 编码、厂别、站点、目标日、密度比较及命中的输入和 Glass。与同日其他编码的预警分开记录。

例如 OLED 某站点的 R1 编码触发，目标片仅尾号 2 的 Glass 有对应明细。此时 `matched_inputs` 引用原 Sheet，`glass_ids` 只列尾号 2。若只有该站过货记录，则不关联 R1。

核对入口见[日成员构建](../../../../src/inline_domain/core/shared/aoi_trace.py)及[RS 回算与过站记录区分测试](../../../../tests/unit/inline_domain/application/monitor/test_aoi_trace.py)。
