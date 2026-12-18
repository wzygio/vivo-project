# ID 超规历史

[整体框架](overview-quality-trace.md) · [接口参数](../../api/quality_trace/interaction-quality-trace.md)

查询项目为 `id_history`。目标是找到输入对象自身已发布的越界记录。各模块的对象、实测字段和上下限见分篇。

| 功能 | 接受的对象 | 查询因子 |
| --- | --- | --- |
| [SPC 单片](rules-spc-id.md) | Sheet | `SPC-OOS`、`SPC-OOC` |
| [AOI_TT 图表点](rules-aoi-tt-id.md) | 按图表类型取 Lot 或 Sheet | `AOI_TT-OOS`、`AOI_TT-OOC` |
| [AOI_RS 图表点](rules-aoi-rs-id.md) | 按图表类型取 Lot 或 Sheet | `AOI_RS-OOS`、`AOI_RS-OOC` |
| [Q-Time 等待时间](rules-qtime-id.md) | Lot | `Q-Time-ARRAY`、`Q-Time-OLED` |

## 匹配顺序

1. 限定同一产品、所选厂别与已选因子。按输入类型匹配，编号保留前导零。两列相同字符串代表两个不同的查询对象。
2. Lot 先查完整同号。9 位输入还可匹配前 9 位相同的 11 位 Lot。11 位输入只匹配完整批号。Sheet 始终精确匹配，不自动补 Glass 后缀，亦不按前 9 位反推父批。
3. 用发布记录内的实测值复核越界。高于上限或低于下限才成立，等于边界不算越界。缺失的限值不能作为证据。命中对象的记录若无法提供有效越界证据，该因子会报告不可用。
4. 返回 `entity_type`、完整 `entity_id`、原始 `matched_inputs`、厂别、站点、参数、事件时间和 `evidence`。日期按 `occurred_at` 的显示日筛选。

例如，输入 Lot `L3Z66900T` 可命中同产品的 Lot `L3Z66900T19`。如果同一串字符来自 Sheet 图，必须直接提交该 Sheet 或通过[按批号查片](overview-quality-trace.md#报表按批号查片)取得它。两种长度的 Lot 都提交且指向同一条记录时，该事件可同时引用两个输入。

## 覆盖边界

无适用对象时返回 `not_applicable`。Inline 已发布明细的发布时间不能推导出完整的历史起止日期。Q-Time 按厂别提供可核实的覆盖窗口。需要排查某片是否处在异常周期时，另查[趋势与批次关联](rules-trend-history.md)。

读取与重试见[发布物读取器](../../../../src/quality_trace_domain/infrastructure/history/publications.py)，匹配规则见 [ID 关联和证据复核](../../../../src/quality_trace_domain/application/history/id_history.py)。
