# 入库不良率超规追溯 · 取号与来源回链

[整体框架](overview-quality-trace.md) · [入库 API 参数及维护](../../api/yield_trace/interaction-yield-trace-api.md)

## 何时取号

已知 Lot 或 Sheet 时，报表和 Skill 都可直接查前段历史。只有用户希望从入库预警开始时，才由 Skill 调用 `GET /api/v1/yield-traces`。取号需要 Yield 权限，后续统一追溯只校验 API Key。

例如排查 Z517 上一完整周的入库趋势预警，并将后续追溯限制到 SPC 和 AOI_TT。在 Skill 目录运行以下命令。

```powershell
python -X utf8 scripts/query.py --from-yield --product Z517 --kind trend --module SPC --module AOI_TT
```

## 从预警到目标 ID

1. 入库接口按产品、厂别、缺陷和入库周筛选。`kind=lot` 取得批次预警，`kind=trend` 取得周趋势预警下的批次清单。未给日期时取上一完整 ISO 周。入库周和入库厂别不自动限定前段历史。
2. 每个 `lots[]` 给出 `lot_id`、`selection` 和 `sheet_ids`。`concentrated` 表示全部集中片，未达到集中条件时 `positive` 取全部正良损片。`none` 表示有名册但无目标缺陷正良损片，仍保留 Lot。选片算法由 [Yield 规则](../../yield_domain/shared/rules-yield-alert-results.md#周趋势的-lot-清单与-sheet-追溯)维护。
3. [取号适配器](../../../../skills/trace-id-history/scripts/trace_id_history.py)按产品、类型和原编号去重，保留指向每条入库预警的引用。某预警没有 Lot 清单时保留该预警并标示不完整。全部预警均无可用 ID 时跳过统一追溯请求。
4. [Skill 查询入口](../../../../skills/trace-id-history/scripts/query.py)按产品分批，每批最多 1,000 个类型化 ID。`sections`、`modules` 只提交给统一追溯 POST。返回后将命中事件的所有输入编号映射回原预警。

## 如何核对

若同一片出现在两条入库预警中，该片只需查询一次，命中事件的 `source_refs` 可以同时包含 `[0, 1]`。JSON 引用顶层 `traces` 的下标，从 0 开始。桌面和 HTML 报告的显示序号从 1 开始。

先检查 `yield_complete` 和顶层 `failed_sources`，再核对各批 `queries[].meta.complete` 及 `coverage`。取号不完整时，前段查询即使完整也不能说明已排查全部入库预警。

Skill 的 `yield_filters` 保存实际提交的产品、预警类型、厂别、缺陷和日期条件。`period` 显示接口按完整 ISO 周调整后的实际范围，结束时刻不含在内。取号完整但返回零条时，只能确认本次筛选未查到已公开有效入库预警。工作簿仍可能有历史留档或未放行记录。具体核对方法见[入库接口的结果解释](../../api/yield_trace/interaction-yield-trace-api.md#结果解释)。
