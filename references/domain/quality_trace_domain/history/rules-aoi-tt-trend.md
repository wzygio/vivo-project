# AOI_TT 日密度追溯

[趋势与批次关联](rules-trend-history.md) · [TT 图表点超规](rules-aoi-tt-id.md)

查询 `AOI_TT-TREND`，判断输入片是否出现在触发 TT 日密度预警的参数明细中。日趋势判定、正式发布优先级与回算范围见[AOI 共用规则](rules-trend-history.md#aoi-共用的日趋势规则)。

## 成员证据

- 从该产品 TT 最终明细中按 `start_time` 的日期选出目标日，限定 `particle_size = Total` 且 `tt_qty` 为有限数值。
- 按 `factory`、`step_id`、`tt_name` 分组，将该组非空的 `sheet_id` 去重。仅在可评价且触发的同一组内匹配输入 Sheet 或 Glass。
- 返回目标日、TT 名称、两段密度比较及真实匹配的输入对象。`source` 区分正式结果和回算结果。

例如当日同站点的参数 A 触发预警，目标片只有参数 B 的明细，不能将 A 的预警关联到该片。仅有非 Total 粒径记录也不满足本项条件。

核对入口见[日成员构建](../../../../src/inline_domain/core/shared/aoi_trace.py)和[同日同参数测试](../../../../tests/unit/inline_domain/application/monitor/test_aoi_trace.py)。
