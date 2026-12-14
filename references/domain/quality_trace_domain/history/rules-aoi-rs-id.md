# AOI_RS 图表点超规追溯

[ID 超规历史](rules-id-history.md) · [RS 日趋势关联](rules-aoi-rs-trend.md)

选择 `id_history` 与 `AOI_RS`。在产品和厂别范围内按 `chart_kind`、`point_id` 对应 Lot 或 Sheet。站点取 `step_id`，参数取 `rs_code`，事件时间取 `sheet_start_time`。

| 因子 | 读取及判定 |
| --- | --- |
| `AOI_RS-OOS` | 从 `aoi_rs_oos_decoration.xlsx` 对应的规格超规发布记录核对 `value > spec` |
| `AOI_RS-OOC` | 从控制限记录核对 `value > ucl` 或 `value < lcl` |

当前读取器在 RS 的 OOC 发布结果可读但记录集为空时给出 `no_control_limit`。这与已有控制限记录、输入编号未命中的 `no_match` 有别。数据源读取失败属于 `unavailable`。遇到控制限缺口时应单独注明，不能借用规格限给出受控结论。

控制限缺口的上游口径见 [Inline 预警规则](../../inline_domain/shared/rules-inline-alert-decoration.md)。单个 RS 编码的图表点越界与同一编码的日密度上升属于两种事件，报告按项目分别列出。
