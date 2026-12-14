# Q-Time 等待时间超规追溯

[ID 超规历史](rules-id-history.md) · [Q-Time 发布与判定规则](../../../design/indicator_domain/qtime/algorithm-qtime-data-decoration.md)

ARRAY 与 OLED 均只查 Lot。选择 `Q-Time` 后自动使用 `id_history`。可指定 `Q-Time-ARRAY` 或 `Q-Time-OLED` 单独核对某厂别。TP 和趋势关联未接入该模块。

```json
{"lot_ids":["L3Z66900T"],"modules":["Q-Time"],"history_factory":"OLED"}
```

1. 读取 `qtime_alerts.xlsx` 的厂别发布元数据，合并实际覆盖窗口，按窗口读取该产品的有效发布明细。缺少可核验的发布依据时不能用空表替代。
2. 用 `shop` 和 `lot_id` 匹配。等待时间 `wait_time` 必须严格大于正数规格 `q_spec`。零或无效规格不能支持超规结论。
3. 输出完整批号、站点 `f_step`、工序描述 `step_desc` 和等待时间对规格的比较。事件时间取 `timekey` 前 14 位所表示的年月日时分秒。

只提供 Sheet 时本项返回 `not_applicable`。即使某片属于已超规 Lot，也不能从这条批次记录推出该片的实际等待时间。核对历史范围时请分厂别查看 `coverage.windows`。
