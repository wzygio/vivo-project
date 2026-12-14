# 统一追溯 API 与报表

适用于 ID 超规和趋势超规历史查询。追溯服务按产品和明确的目标 ID 工作，线上请求仅读取已发布结果和成员索引。入库预警、选片规则及来源回链均由可选的 Skill 入库流程处理。

## 使用入口

- 在现有报表门户“自动预警”下打开“不良追溯分析”。批量输入时选择产品，将 Lot 和 Sheet 分栏粘贴，使用换行、逗号或空白分隔。可以只查一种 ID。单产品每次最多 1,000 个不同的 ID。
- 文件入口支持不超过 2 MiB 的未加密 CSV 或单工作表 XLSX，最多 10,000 行、64 列。建议使用 `product,lot_id,sheet_id` 表头，编号用文本保存。可以指定文件首行是否为列名，映射已有列或在页面上指定产品。单列文件须指定类型。文件在 Streamlit 进程内解析，预览行号和重复项，先修正错误再提交。只有产品、类型化 ID 和查询条件会传给 API。
- 在[独立 Skill](../../../../skills/trace-id-history/SKILL.md)中直接输入 ID，或显式要求按入库超规追溯。后一种方式先调用[入库追溯 GET](../yield_trace/interaction-yield-trace-api.md)，按产品提取 Lot 和 Sheet，随后批量 POST。筛选日期及厂别只限定入库来源。无目标时不提交空查询。两段各自的覆盖、失败与原预警引用由 Skill 保留。任何直查路径都无需 Yield 权限。

## 部署与授权

[API 主机](../anomaly/interaction-sheet-anomaly-api-deployment.md)注册新路由。部署代码和重启现有 API 后路由才在该实例上生效。Streamlit 服务进程需设置 `VIVO_TRACE_API_URL`（主机根地址，不含 `/api/v1`）和 `VIVO_TRACE_API_KEY`。使用仅覆盖所有页面使用者共同授权范围的专用凭证。Skill 用各自的调用方凭证。远程连接使用 HTTPS 或受保护的内网通道。密钥不进入浏览器、命令行、业务配置或导出文件。

鉴权沿用 `X-API-Key`。按启用产品、调用方产品、厂别和子域限制读取。Step1 使用 `SPC`、`AOI_TT`、`AOI_RS`、`Q-Time`。Step2 使用前三者及显式分配的 `IQC_LIFETIME`、`IQC_MATERIAL`，两项 IQC 还要求 OLED 厂别，均未加入默认授权。每个请求的步骤至少须有一项获授权因子。未授权或来源失效不得回退到本地原始数据。

## HTTP 契约

`POST /api/v1/quality-traces/query` 使用 JSON 请求体和 Content-Length，最大 2 MiB。示例请求如下。

~~~json
{
  "product": "Z517",
  "sections": ["id_history", "trend_history"],
  "lot_ids": ["L3Z66900T"],
  "sheet_ids": ["L3Z66900T19", "L3Z66900T20"],
  "limit": 200
}
~~~

- `sections` 至少选择一项。两类 ID 的并集非空，值为字符串，保留前导零。两类数组不会建立父子关系。手动传入的 Lot 不自动补片。只传 Lot 时，趋势项标记 `not_applicable / sheet_required`。
- 可选 `factors` 指定因子。ID 项为 `SPC-OOS`、`SPC-OOC`、`AOI_TT-OOS`、`AOI_TT-OOC`、`AOI_RS-OOS`、`AOI_RS-OOC`、`Q-Time-ARRAY`、`Q-Time-OLED`。趋势项为 `SPC-CPK`、`SPC-CPM`、`AOI_TT-TREND`、`AOI_RS-TREND`、`IQC-LIFETIME`、`IQC-MATERIAL`。
- `history_factory`、`history_start`、`history_end` 限定前段厂别及显示日期闭区间。按事件日期、能力周周日、AOI 目标日、寿命批次日或材料检验日筛选。入库相关字段不属于此接口。
- `limit` 默认 200，范围 1 至 500。`meta.has_more` 为真时保留原请求，加入 `cursor` 为 `meta.next_cursor`。`meta.version` 是本次可见事件与覆盖的摘要，`query_id` 标识同条件、同结果的查询，`contract_version` 为 `1`。游标绑定权限、条件和结果，410 表示须重新查询。
- `summary` 针对完整查询。`event_count` 是事件明细数，包括线索，`matched_count` 为正式与回算命中的不同输入对象数，线索不计入命中对象。分步骤及因子查看 `official`、`replay`、`clue`。多批次不可直接累加为全局去重数。
- `matches` 每项的 `matched_inputs` 保留产品内输入类型和原 ID，`entity_id` 保留直接超规的完整编号，`glass_ids` 仅列命中的 Glass。`coverage` 提供各项状态、原因、可核验窗口和已知缺口。窗口为空不代表全部历史都已覆盖。`meta.complete=false` 时仍可查看有效命中，应同时报告缺口。无控制限、未提供适用对象、无预警均不可推断产品合格。
- 401 表示凭证无效，403 表示请求范围未获授权，413 表示请求或结果超限，422 表示请求或游标无效，429 表示限流，503 表示读取超时或全部适用来源不可用。

## 证据规则与维护

1. 同产品同对象类型关联。9 位 Lot 精确匹配同号或 11 位 Lot 的前 9 位，完整 11 位 Lot 与 Sheet 仅精确匹配。AOI 保留点类型，Q-Time 两厂均按 Lot。直接超规须有实测值和越界证据。
2. 周或日趋势使用 11 位 Sheet。ARRAY 精确查 Sheet，OLED、TP 分别查后缀 1、2 的 Glass。SPC 仅查完整 ISO 周的有效预警，并核对策略、指标与样本起止。AOI 只关联当日该站该参数的实际明细。属于异常周期或相关批次不能证明单片异常或缺陷原因。
3. AOI 正式成员由报表及巡检随趋势发布。`data/inline_domain/monitor/aoi_membership/` 下的 `official` 和 `replay` 分开保存，正式决定优先。离线执行 `python -m tools.replay_aoi_traces --end 2026-12-13` 回算截至该日的四周，可指定产品与模块。加 `--offline` 时只用本地可核验快照，旧规格、缺日及无规格厂别按部分覆盖展示。回算不改业务台账。
4. IQC 仅使用经核验的离线映射。`python -m tools.publish_iqc_trace --product Z517 --glass <glass.csv> --materials <materials.csv>` 按完整产品快照原子替换 `data/iqc_domain/trace/<product>.json`。Glass 表为 `product,glass_id,batch`，材料表为 `product,batch,material`，均为 UTF-8 CSV。省略材料表将只发布 Glass 关系。批次键允许 `YY/MM/DD`、`YYYY/M/D`、`YYYYMMDD` 或 ISO 日期，需先核实相同批次含义。不得用半片推另一半，多批冲突及未映射对象报告缺口。
5. 材料线索只证明该产品和周期涉及相同物料。确认实耗还需要可信的 `consumed_lot,wms_lot,inspection_id,inspection_time,loaded_at,request_date,factory`，实耗批等于来料批，日期关系可核实，且异常检验记录自身有同一检验单和来料批唯一键。当前公开表缺少这些唯一键，最多展示线索。未经核实的材料批号不能归入确认命中。寿命只展示批次、画面、指标和判定依据，保留匿名边界。

## 复核

在项目根目录分别运行 `python -m tests.e2e.run_quality_trace_browser`、`python -m tests.e2e.run_quality_trace_browser --published`、`python -m tests.e2e.run_quality_trace_skill`。后两项依赖本地 Z517 发布物。临时 API 与网页使用独立监听，执行结束验证清理。证据写入 `output/test-results/quality-trace/`。
