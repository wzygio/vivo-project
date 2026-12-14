# AOI_TT 图表点超规追溯

[ID 超规历史](rules-id-history.md) · [TT 日趋势关联](rules-aoi-tt-trend.md)

选择 `id_history` 与 `AOI_TT`。读取 TT 已发布的 OOS、OOC 图表点，按 `chart_kind` 决定使用哪一列输入，再用 `point_id` 匹配。

- Sheet 图只查该片。即使明细同时记有父批号，也不据此增加 Lot 事件。
- Lot 图使用批号匹配规则。返回完整批号，不将批次事件展开到每张片。

按 `factory`、`step_id`、`tt_name` 定位事件，日期取 `start_time`。`AOI_TT-OOS` 要求 `tt_qty > usl`，`AOI_TT-OOC` 要求 `tt_qty > ucl`。报告中应同时给出 TT 名称、数量及对应上限。

若一个批号没有命中，且来源只发布了 Sheet 图，应提供具体 Sheet 再查。日密度预警的样本归属另行判定。
