# SPC 单片超规追溯

[ID 超规历史](rules-id-history.md) · [SPC 单片发布规则](../../inline_domain/spc/rules-spc-point-decoration.md)

只查特定 Sheet 本身的越界记录。提交 `sheet_ids`，设置 `sections=["id_history"]`、`modules=["SPC"]`。也可提交 `lot_ids` 并启用[按批号查片](overview-quality-trace.md#报表按批号查片)。只有 Lot 且未取得 Sheet 时本项不适用。

| 因子 | 复核条件 | 报告应如何描述 |
| --- | --- | --- |
| `SPC-OOS` | `sheet_max > usl` 或 `sheet_min < lsl` | 指明该片最高点或最低点越过规格限 |
| `SPC-OOC` | `sheet_mean > ucl` 或 `sheet_mean < lcl` | 指明该片均值越过控制限 |

按发布行的 `sheet_id` 精确匹配，站点取 `step_id`，参数取 `param_name`，时间取 `sheet_start_time`。同一条记录上下两侧都越界时，`evidence` 保留两项比较。

例如一片的最高点超过 USL，均值仍在控制限内，前者支持 OOS 结论，后者不支持 OOC 结论。若只查到该参数所在周能力不足，请按 [SPC 周度关联](rules-spc-trend.md)解读。
