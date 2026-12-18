# 统一追溯 API 与报表

核对日期为 2026-12-18。本文维护调用契约、部署和故障处理。功能范围、数据来源和证据规则见[不良追溯整体框架](../../quality_trace_domain/history/overview-quality-trace.md)。

## 接口与启动变更

| 使用场景 | 当前行为 |
| --- | --- |
| 只知道 Lot 或 Sheet | 可直接提交编号，省略 `product` 时查询全部启用产品。报表已移除手工型号筛选 |
| 只排查部分来源 | 新增 `modules`，可单选或多选。先筛选再读数据，保留原有 `factors` 参数 |
| 默认查询 | 省略 `sections` 和 `modules`，由服务端选择全部适用项目与模块。返回实际查询范围 |
| 同号涉及多个产品 | `matches` 和 `coverage` 都带产品，事件按产品保留，命中输入按类型和原编号去重 |
| 只更新 API | 原 `start_anomaly_api.cmd` 已更名为 `start_api.cmd`，一次重启同一主机上的四条查询路由 |
| 同时更新 API 和页面 | `start_streamlit.bat` 调用统一入口后重启报表。同机部署支持核验已有项目凭证 |

## 使用入口

- 在报表门户“自动预警”下打开“不良追溯分析”。选择查询项目和追溯模块，模块留空或全选时查询全部适用模块。“查询对象”在 Lot ID 和 Sheet ID 之间单选，两种输入方式共用。切换对象后旧结果失效，上传文件需重新选择。批量输入支持换行、逗号或空白分隔，每次请求最多 1,000 个不同的输入 ID。仅点击查询后才取数，Lot 模式自动补片，Sheet 模式按片直查。
- 文件入口支持不超过 2 MiB 的未加密 CSV 或单工作表 XLSX，最多 10,000 行、64 列。按当前对象下载 `product,lot_id` 或 `product,sheet_id` 模板，编号用文本保存。旧双列文件仅读所选类型，所选列为空的行需修正。可指定首行是否为列名，映射自定义列。产品列可选，指定型号的行按型号分组，缺少型号的行合并查询全部启用产品。文件在 Streamlit 进程内解析，只有产品、类型化 ID 和查询条件会传给 API。
- 在[独立 Skill](../../../../skills/trace-id-history/SKILL.md)中直接输入 ID，或显式要求按入库超规追溯。后一种方式先调用[入库追溯 GET](../yield_trace/interaction-yield-trace-api.md)，按产品提取 Lot 和 Sheet，随后批量 POST。筛选日期及厂别只限定入库来源。无目标时不提交空查询。两段各自的覆盖、失败与原预警引用由 Skill 保留。任何直查路径都无需 Yield 权限。
- Agent 按 [Skill 报告交付规则](../../../../skills/trace-id-history/SKILL.md#agent-必须遵守的报告交付规则)原样交付单文件 HTML。命令行使用 `--report-file 报告.html` 保存报告，桌面导出复用同一模板。报告按批次汇总，保留覆盖缺口和判读说明。

## 部署与授权

[API 主机](../anomaly/interaction-sheet-anomaly-api-deployment.md)注册新路由。[start_api.cmd](../../../../start_api.cmd) 统一重启四个查询接口。[start_streamlit.bat](../../../../start_streamlit.bat) 先调用该入口，再重启报表。更新页面后如“不良追溯分析”仍显示旧的“产品型号”控件，应检查 8503 的进程启动时间并重新加载页面。“集中性分析”另提供可选的产品筛选。

### 重启和就绪检查

| 入口 | 执行过程 |
| --- | --- |
| `start_api.cmd --no-pause` | 调用[托管启动脚本](../../../../api/anomaly/start_anomaly_api.ps1)，验证部署、停止原受管进程、确认端口释放，启动并核对新实例。双击时可省略参数以保留窗口 |
| `start_streamlit.bat` | 先通过 `call` 复用上述命令，再运行 [Streamlit 重启脚本](../../../../tools/restart_streamlit.ps1)。两项都会尝试，任一失败返回非零，两项都失败时返回报表退出码 |

[API 就绪检查](../../../../api/anomaly/main.py)通过 `GET /health/ready` 核对凭证配置、启用产品和下列请求方法与路径。任一路由缺失时返回 503。`GET /health/live` 只表示进程仍可响应。巡检和邮件任务独立运行。

| 方法与路径 | 用途 |
| --- | --- |
| `GET /api/v1/sheet-anomalies` | 查询已发布的异常明细 |
| `GET /api/v1/yield-traces` | 可选的入库预警和选片来源 |
| `POST /api/v1/quality-traces/query` | 按 ID 统一追溯，直查不依赖前两个接口 |
| `POST /api/v1/quality-traces/concentration` | 按选片重新计算各组指标和集中性 |

API 重启会短暂中断请求，原分页游标失效。报表重启会清空原页面会话。就绪检查不读取业务数据，仍需实际提交查询核对接口和覆盖。完整流程见[部署与恢复](../anomaly/interaction-sheet-anomaly-api-deployment.md)。

### 报表和 Skill 的凭证

[报表客户端](../../../../app/sections/quality_trace_domain/history/client.py)支持两种连接方式。

1. 显式配置 `VIVO_TRACE_API_URL`（主机根地址，不含 `/api/v1`）和 `VIVO_TRACE_API_KEY`。任一变量存在时只能使用这对配置，缺项、空值、鉴权失败均不会改用项目凭证。
2. 两项都未设置时，同机报表使用页面初始化从项目 `.env` 加载的 `API_KEY`。先核对当前用户的部署配置、凭证摘要、本项目状态与监听进程归属，仅向 `127.0.0.1` 上已核验的端口提交。服务未运行、凭证不匹配或状态无效时不发送请求。可先查看 API 启动结果，再检查项目凭证或显式配置是否成对。

报表在服务端使用有效凭证，所有能使用该页面的用户均可查询全部启用产品的公开结果。Skill 用各自的调用方凭证。远程连接使用 HTTPS 或受保护的内网通道。密钥不进入浏览器、命令行、业务配置或导出文件。

**统一追溯只校验请求头 `X-API-Key`。** 任何已登记的有效密钥均可查询全部启用产品、厂别与六个追溯模块。该接口不再按密钥的产品、厂别或子域清单二次限制。异常明细与入库取号接口仍使用各自的授权规则。

厂别、项目和因子只限定业务范围。IQC 对应 OLED 蒸镀批次，两项均可直接查询。趋势因子使用直接输入或按批号查到的 Sheet。没有可核验的批次映射时标示覆盖缺口。保留公开数据范围、匿名要求、限流和分页校验，来源失效不触发数据库回查。

IQC 查询直接读取[离线蒸镀批次索引](../../quality_trace_domain/history/rules-trend-history.md#iqc-共用的批次映射)。`no_batch_evidence` 表示未查到可核实的批次，`batch_unverified` 表示部分半片映射不确定。已有批次时，`source_incomplete` 表示正式预警未覆盖所有相关 Glass，`material_unverified` 表示材料关联证据不足。这些状态均不能作为产品合格的依据。

[独立 Skill 的命令行和桌面工具](../../../../skills/trace-id-history/SKILL.md)仅从 `SKILL.md` 同目录下的 `.env` 读取 `API_URL` 和 `API_KEY`。分发包预设内网地址，密钥留空供使用者填写。Skill 不读取 Windows 用户环境变量或服务部署凭证。Streamlit 报表独立使用上面的服务端配置。

## HTTP 契约

### 集中性查询

[集中性接口](../../../../api/quality_trace/concentration.py)使用 `POST /api/v1/quality-traces/concentration` 和 `X-API-Key`。与历史查询相同，任何有效密钥可查启用产品范围。请求体为带 Content-Length 的 JSON，上限 2 MiB。只传 `sheet_ids` 即查全部适用范围。示例如下。

```json
{"product":"Z517","module":"SPC","factory":"ARRAY","sheet_ids":["L3Z66900T19","L3Z66900T20"]}
```

- `sheet_ids`（11 位片号）和 `lot_ids`（9 位入库批号）只能有一个非空，每次提交 1 至 1,000 个编号，保留前导零，合并重复项。`product`、`module`、`factory` 可省略。模块可选 `SPC`、`AOI_TT`、`AOI_RS`、`Q-Time`，厂别可选 ARRAY、OLED、TP。不接受入库缺陷筛选或自定义时间窗。
- 例如 `{"product":"Z517","module":"SPC","factory":"OLED","lot_ids":["L3Z66A006"]}`。服务端在所选产品内自动关联入库片号，按完整选片集合计算。无需传历史查询的 `expand_lots`。`input_count` 为去重后的输入批数或片数。Lot 模式的 `lot_summary.resolved_lots` 是查到片号的不同输入批数，`sheets_by_product` 按产品返回去重入库片数，0 为未找到，`null` 为批片来源不可用。响应及下载只含统计，不列出原始片号。
- `coverage` 按产品、模块、厂别列出窗口、过货匹配片数、可追溯腔室的载体数以及状态 `ok/no_match/partial/unavailable`。Q-Time 关联片数仅表示前 9 位相同。`complete=false` 提醒报告缺口，包括有输入批号未关联到片号的情况。全部来源不可用返回 503。参数无效返回 422，限流或并发繁忙返回 429，超时返回 503，超过 50,000 个分组返回 413，建议限定产品、模块和厂别，保持选片总体不变。
- `series` 每项对应一个产品、模块、厂别、站点、参数及维度。Q-Time 以起站和终站分别作为站点和参数。`dimension` 取 week、chamber 或 day，腔室对比另有 `period` 标记周。每个 `groups` 项包含分组名、过货数、占比、指标、CPK、CPM、其他组加权均值和判定。计数单位看 `unit`。返回全部分组，集中项优先，空指标不补零。详见[算法和阈值](../../quality_trace_domain/concentration/algorithm-concentration.md)。
- 打开“自动预警 → 集中性分析”，单选监控模块和厂别，默认查询 Sheet ID，可切换到 Lot ID。批量输入与 CSV、XLSX 上传沿用[同一套输入规则](#使用入口)。指定产品后文件中的空产品行使用该产品，冲突行需修正。选择全部产品时，空产品行适用于所有启用产品，与产品专属行合并去重后分别分析。多组结果可切换产品查看并下载当前组 JSON。切换图表复用结果，条件或凭证变化、会话结果满五分钟后需重新提交。
- [集中性 Skill](../../../../skills/trace-concentration/SKILL.md#独立分发和配置) 仅从自身 `SKILL.md` 同目录的 `.env` 读取 `API_URL` 和 `API_KEY`。分发包预设内网地址，密钥留空供使用者填写。直接选片和入库取号共用此配置，离线复绘不需凭证。Streamlit 报表沿用上面的独立配置。

首次使用前需要新版巡检发布[查询分片](../../quality_trace_domain/concentration/architecture-concentration.md)。就绪检查只核对路由和配置。

### 历史查询模型

[请求与响应模型](../../../../api/quality_trace/schemas.py) · [筛选与结果校验](../../../../api/quality_trace/router.py)

### 按需选择项目和模块

`POST /api/v1/quality-traces/query` 使用 JSON 请求体，需提供 `Content-Length`，最大 2 MiB。下面的请求同时查询 SPC 与 AOI_TT 的 ID 超规和趋势关联。

~~~json
{
  "modules": ["SPC", "AOI_TT"],
  "sections": ["id_history", "trend_history"],
  "lot_ids": ["L3Z66900T"],
  "sheet_ids": ["L3Z66900T19", "L3Z66900T20"],
  "limit": 200
}
~~~

- `product` 可选。指定时只查该产品，省略或为 `null` 时，服务端按启用顺序查询所有启用产品，无需先通过入库接口取号。响应中 `meta.product` 为请求型号或 `null`，`meta.products` 列出实际查询范围。命中和覆盖明细各自携带 `product`。同号在多产品命中时保留各自事件，未命中时不推定所属型号。
- `sections` 为查询项目，省略时自动选择适用项目，显式指定时至少一项。`modules` 为模块数组，省略或 `[]` 时查询项目下全部适用模块。两项与 `factors` 共同限定实际读取范围。`meta.sections`、`meta.modules` 给出有效选择。只查某一模块时可直接传入例如 `{"lot_ids":["L3Z66900T"],"modules":["Q-Time"]}`，自动限定为 ID 超规。只查趋势时指定 Q-Time 等不兼容组合返回 422。
- 两类 ID 均使用字符串，保留前导零。API 默认 `expand_lots=false`，允许分别或同时传入两类 ID，显式数组之间不推断父子关系。此时只传 Lot，趋势项标记 `not_applicable / sheet_required`。已有 Skill 调用保持此行为。
- 报表的 Lot 查询发送 `expand_lots=true`，此时只接受非空 `lot_ids`，同时提供非空 `sheet_ids` 返回 422。按产品查找入库明细中的全部实际片号，无需入库预警，跳过集中性筛选。补出的 Sheet 不计入输入限额。批号与片号分别参加适用因子的查询。
- `lot_sheets` 按产品返回批号到片号列表的映射。仅列出找到片号的批号。产品值为 `{}` 表示未找到，`null` 表示来源不可用，后者会使 `meta.complete=false`。未补出片号时，片级因子说明为 `lot_sheets_empty` 或 `lot_sheets_unavailable`，仍可核对直接批号事件。未启用补片时整个映射为空。分页版本包含批片关系。
- 每个请求按类型去重后合计 1 至 1,000 个 ID。Lot 和 Sheet 同号时分别计数。禁止混入入库缺陷筛选等未知字段。
- `factors` 可进一步限定具体因子。模块名称与因子名称区分大小写。IQC 模块用下划线，因子用连字符。

| `modules` | `id_history` 可选因子 | `trend_history` 可选因子 |
| --- | --- | --- |
| `SPC` | `SPC-OOS`、`SPC-OOC` | `SPC-CPK`、`SPC-CPM` |
| `AOI_TT` | `AOI_TT-OOS`、`AOI_TT-OOC` | `AOI_TT-TREND` |
| `AOI_RS` | `AOI_RS-OOS`、`AOI_RS-OOC` | `AOI_RS-TREND` |
| `Q-Time` | `Q-Time-ARRAY`、`Q-Time-OLED` | — |
| `IQC_LIFETIME` | — | `IQC-LIFETIME` |
| `IQC_MATERIAL` | — | `IQC-MATERIAL` |

例如只排查 SPC 周趋势，下面的请求不会读取其他模块及单片 OOS、OOC。

```json
{"sheet_ids":["L3Z66900T19"],"sections":["trend_history"],"modules":["SPC"]}
```

以下请求与报表选择 Lot ID 后查询全部模块一致。若只关心 ID 超规，可加 `"sections":["id_history"]`。补片命中时，`matched_inputs` 保留输入 Lot，`matched_sheet_ids` 列出本事件实际命中的片号。一个事件关联同批多片时，该批只计一次。报表与下载 JSON 同时保留原始输入行号。

```json
{"lot_ids":["L3Z66A006"],"expand_lots":true}
```

### 日期、分页与统计

- `history_factory`、`history_start`、`history_end` 限定前段厂别及显示日期闭区间。按事件日期、能力周周日、AOI 目标日、寿命批次日或材料检验日筛选。入库相关字段不属于此接口。
- `limit` 默认 200，范围 1 至 500。`meta.has_more` 为真时保留原请求，加入 `cursor` 为 `meta.next_cursor`。`meta.version` 是本次可见事件与覆盖的摘要，`query_id` 标识同条件、同结果的查询，`contract_version` 为 `1`。游标绑定调用方、条件和结果，410 表示须重新查询。
- `summary` 针对完整查询。`event_count` 是事件明细数，包括线索，`matched_count` 为正式与回算命中的不同输入对象数，按 ID 类型和编号跨产品去重，线索不计入命中对象。分步骤及因子查看 `official`、`replay`、`clue`。多批次不可直接累加为全局去重数。
- `matches` 每项的 `matched_inputs` 保留产品内输入类型和原 ID，`entity_id` 保留直接超规的完整编号，`glass_ids` 仅列命中的 Glass。`coverage` 按产品和因子提供各项状态、原因、可核验窗口和已知缺口。窗口为空不代表全部历史都已覆盖。`meta.complete=false` 时仍可查看有效命中，应同时报告缺口。无控制限、未提供适用对象、无预警均不可推断产品合格。
- 401 表示凭证无效，413 表示请求或结果超限，422 表示产品未启用、筛选不兼容或请求、游标无效，429 表示限流，503 表示读取超时或全部适用来源不可用。

## 结果与故障排查

每个产品、项目、因子的状态以 `coverage[]` 为准。`meta.failed_sources` 汇总出现部分覆盖或不可用的因子，同名因子只列一次。具体哪个产品受影响要看覆盖明细。若单个产品读取失败，其他可用产品的结果仍可返回。全部适用来源不可用时返回 503。

| 状态或现象 | 如何处理 |
| --- | --- |
| `hit`、`no_match` | 分别表示有命中、可查范围内未命中。结合已知窗口判断范围 |
| `not_applicable` | 核对输入类型及长度，例如 `sheet_required` 表示仅有 Lot，`sheet_length` 表示没有可用于趋势的 11 位 Sheet |
| `no_control_limit` | 查看 AOI_RS 的控制限覆盖，不能当成零异常 |
| `partial`、`unavailable` | 结合 `reason`、`windows`、`gaps` 核实缺口，保留其他已验证事件 |
| 页面仍有“产品型号”或缺少“追溯模块” | 核对报表所在端口与页面进程，确认报表重启后加载新代码。只重启 API 不会更新已运行的页面模块 |
| 页面提示无法确认地址或凭证 | 检查两项专用配置是否成对，或核对同机部署、受管进程与凭证摘要。此时客户端可能尚未发出 HTTP 请求 |
| 页面提示追溯服务暂不可用 | 先查监听、连接、超时和服务日志，再提交最小请求核实。不可将连接失败解释为零命中 |
| HTTP 200 且 `matches=[]` | 先核对 `meta.complete`、实际产品和各项覆盖。只有 Lot 时趋势不适用，不能据此判断该批全部片的趋势 |

证据解释与维护分别见 [ID 超规](../../quality_trace_domain/history/rules-id-history.md)、[趋势成员、AOI 离线回算和 IQC 映射发布](../../quality_trace_domain/history/rules-trend-history.md)、[入库取号与回链](../../quality_trace_domain/history/data-flow-yield-input.md)。

## 复核

在项目根目录分别运行 `python -m tests.e2e.run_quality_trace_browser`、`python -m tests.e2e.run_quality_trace_browser --published`、`python -m tests.e2e.run_quality_trace_skill`。后两项依赖本地 Z517 发布物。临时 API 与网页使用独立监听，执行结束验证清理。证据写入 `output/test-results/quality-trace/`。
