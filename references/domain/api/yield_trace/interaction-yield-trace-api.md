# 入库不良率超规追溯 API

2026-12-14 · [需求 Task1／Step1 与 Task2／Step1](../../../../docs/dev_docs/dev_spec/api/feat-不良追溯AI.md) · [实体归周与集中性规则](../../yield_domain/shared/rules-yield-alert-results.md#周趋势的-lot-清单与-sheet-追溯)

## ID 超规历史查询

本接口只提供入库预警及其 ID。后续两步遵循[统一追溯 API 与报表约定](../quality_trace/interaction-quality-trace.md)。仅 Skill 的可选入库流程会调用本接口。直接查询与报表不要求 Yield 权限。

使用[项目 Skill](../../../../skills/trace-id-history/SKILL.md)或[本机调试窗口](../../../../skills/trace-id-history/debug.cmd)查询。入库预警模式从下方接口取得 Lot 与选片，手动模式直接指定产品和 ID。两种模式都只查已保留、可公开的异常。入库周不限定前段过货日期。Inline 的发布时间不能证明覆盖所有历史，Q-Time 按厂别展示实际发布覆盖区间。

同产品下，9 位 Lot 可匹配同号或前 9 位一致的 11 位 Lot，命中保留完整批号。11 位 Lot 及 Sheet 只按完整编号匹配。SPC 使用 Sheet，AOI_TT 和 AOI_RS 按各自图类型关联 Sheet 或 Lot，Q-Time ARRAY 和 OLED 均使用 Lot。旧版 TT 单片明细中的父批号不产生批次异常。没有选中 Sheet 时仍可查 Lot。

AOI_RS 的 OOS 使用项目登记的 `aoi_rs_oos_decoration.xlsx`，OOC 参照 [Inline 规则](../../inline_domain/shared/rules-inline-alert-decoration.md)标注控制限缺口。Q-Time 两厂别从 `qtime_alerts.xlsx` 读取发布明细，旧格式通过现有读取器合并决定，参见 [Q-Time 规则](../../../design/indicator_domain/qtime/algorithm-qtime-data-decoration.md)。没有命中、缺少控制限、范围不适用、来源不可用分别显示。历史命中只提供关联证据。

## 调用

`GET /api/v1/yield-traces` 与原异常 API 共用服务地址和 `X-API-Key` 请求头。调用方需有 Yield 权限。服务只返回启用且获授权的产品、厂别和可公开的异常。此接口独立于 `/api/v1/sheet-anomalies`，不会改变原查询或邮件中的事件范围。首次部署新路由须按[服务部署说明](../anomaly/interaction-sheet-anomaly-api-deployment.md)重启 API。

所有参数都可省略，已知字段的空白值视为省略。日期按上海时区解释。

| 参数 | 默认与筛选行为 |
|---|---|
| `product`、`factory` | 授权范围内的全部启用产品及全部厂别。指定单个值时精确匹配 |
| `kind` | 同时查 `lot` 和 `trend`。前者为 Lot 超规，后者为周趋势超规 |
| `defect_group`、`defect_desc` | 不限。按分组、缺陷名称精确匹配。指定名称时仅返回 Code 级记录 |
| `start_date`、`end_date` | 格式 `YYYY-MM-DD`，含首尾日。默认上一个完整 ISO 周。起日向前扩至周一，止日向后扩至周日，最晚取上周日。只给止日时取该日所在的完整周，只给起日时查到上周日。最多 53 周，实际可查范围还取决于发布覆盖和 Sheet 索引 |
| `lot_id`、`sheet_id` | 不限。指定 Lot 只保留该 Lot。Sheet 在已选中的片号中匹配，返回命中 Lot 的整组选片结果，不改变集中性判断 |
| `limit`、`cursor` | 默认一次返回全部预警。每页 1～500 条预警，同一条的 Lot 和 Sheet 不拆页。续页沿用原筛选参数和页长，附 `meta.next_cursor` |

以下 Python 示例使用调用进程已有的环境变量。省略 `params` 即可查询上周。

```python
import os
import requests

response = requests.get(
    "http://10.72.26.31:8890/api/v1/yield-traces",
    headers={"X-API-Key": os.environ["API_KEY"]},
    params={"product": "Z517", "kind": "trend",
            "start_date": "2026-11-16", "end_date": "2026-12-13"},
    timeout=120,
)
response.raise_for_status()
body = response.json()
if not body["meta"]["complete"] or body["meta"]["has_more"]:
    raise RuntimeError("请检查失败来源或继续分页")
sheet_ids = sorted({s for alert in body["data"] for lot in alert["lots"] for s in lot["sheet_ids"]})
```

## 结果解释

每个 `data` 元素对应一条已公开的预警。共同字段为 `product`、`factory`、`kind`、`iso_week`、`level`、`defect_group`、`defect_desc`、`rate`、`lots`。比率为小数，0.01 表示 1%。Lot 预警提供 `warehousing_date`、`spec_limit`，精度沿用工作簿。趋势预警提供 `previous_rate` 和 `rules`。Group 级的 `defect_desc` 为 null。

每个 Lot 的返回示例如下。编号按文本传递，保留前导零。

```json
{"lot_id":"000123","selection":"concentrated","sheet_ids":["00012301","00012307"]}
```

- `concentrated` 返回全部集中 Sheet。无集中时，`positive` 返回当前缺陷良损率大于零的全部 Sheet。
- `none` 表示该 Lot 有名册、目标缺陷没有正良损，`sheet_ids` 为空。周清单确认为空时 `lots` 为空。缺少发布或无法确认名册时不能据此推断零良损。
- `meta.period_start` 包含起点，`period_end_exclusive` 不含终点。`returned_count` 是本页预警数。跨预警统计片数时应按产品和 Sheet ID 去重。

## 故障与维护

单个产品的一类来源不可用时，该来源整组不返回，HTTP 200 同时给出 `meta.complete=false` 和 `failed_sources`。所选来源全部失败返回 503。成功空结果为 200、`complete=true`、`data=[]`。按既有规则，未建立的产品结果表按无异常处理。已存在但损坏、覆盖不足、缺清单或索引代次不符的发布按不可用处理。

401 检查凭证，403 检查授权范围，422 检查参数或游标，410 从首页重新查询，429 按 `Retry-After` 等待。503 时先核对发布范围、来源状态、索引代次和读取超时。反馈时提供 `X-Request-ID`，不要提供密钥。

常规巡检在 Yield 发布后生成 Sheet 索引。手动回填仅使用本机与当前策略匹配、覆盖报表窗口的 Panel 快照。先核对预览，再决定是否写入。命令从项目根目录运行。

```powershell
.\.venv\Scripts\python.exe -m api.yield_trace.backfill --weeks 4
.\.venv\Scripts\python.exe -m api.yield_trace.backfill --weeks 4 --apply
```

回填窗口为本周之前的连续完整周。执行时仅更新命中周的 `lot_ids`，按需重建相关产品的 Sheet 索引。工作簿变更前检查文件版本、加发布锁，沿用同目录备份及原子替换，写后回读。不重算预警、不修改放行决定、不延长发布时间。旧数据的当前批次范围可能已改变，回填不会绕过现行范围去找历史批次。

2026-12-14 对 W47～W50 的本地验证覆盖 51 行历史记录。26 行匹配到 Lot，Z622 的 25 行在当前范围内无对应入库，均已撤回。按当时授权和公开规则查询返回 Z517 的 18 条趋势预警，涉及 509 个不同 Sheet ID。这是一次验证结果，后续以实际发布为准。
