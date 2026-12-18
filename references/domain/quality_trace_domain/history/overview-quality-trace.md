# 不良追溯整体框架

核对日期为 2026-12-18。本文对应[不良追溯需求](../../../../docs/dev_docs/dev_spec/api/feat-不良追溯AI.md)中的入库预警取号、ID 超规历史和趋势超规历史。入库预警取号使用集中选片。手动按批号查片使用入库明细。Task2 Step3 在同一主机上提供独立的[选片集中性查询](../concentration/architecture-concentration.md)。

## 按问题选择功能

| 需要回答的问题 | 先看哪篇 | 输入 |
| --- | --- | --- |
| 已知入库缺陷，哪些批和片要排查？ | [入库预警取号与来源回链](data-flow-yield-input.md) | 已发布的 Lot 或周趋势预警 |
| 这个编号本身是否有越界记录？ | [ID 超规历史](rules-id-history.md) | Lot 或 Sheet，取决于图表对象 |
| 这片是否参加过异常周期的统计，或涉及异常批次？ | [趋势与批次关联](rules-trend-history.md) | 11 位 Sheet |
| 这批片有没有集中在特定周、腔室或过货日且表现较差？ | [选片集中性算法](../concentration/algorithm-concentration.md) | 同批提交的 11 位 Sheet |

| 模块 | ID 超规 | 趋势与批次关联 |
| --- | --- | --- |
| SPC | [单片 OOS、OOC](rules-spc-id.md) | [周度 CPK、CPM](rules-spc-trend.md) |
| AOI_TT | [TT 图表点](rules-aoi-tt-id.md) | [TT 日密度](rules-aoi-tt-trend.md) |
| AOI_RS | [RS 图表点](rules-aoi-rs-id.md) | [RS 日密度](rules-aoi-rs-trend.md) |
| Q-Time | [ARRAY、OLED 等待时间](rules-qtime-id.md) | 未接入 |
| IQC 寿命 | 未接入 | [蒸镀批次与寿命规格点](rules-iqc-lifetime.md) |
| IQC 蒸镀材料 | 未接入 | [物料 NG 与实耗证据](rules-iqc-material.md) |

## 一次历史查询经过哪些环节

```mermaid
flowchart TD
    A["报表 · 粘贴或上传文件，单选 Lot 或 Sheet"] --> C["按已知产品分组并标明输入类型"]
    B["Skill · 手动输入"] --> C
    Y["Skill · 可选的入库预警取号"] --> G["GET /api/v1/yield-traces"]
    G --> C
    C --> P["POST /api/v1/quality-traces/query"]
    P --> U["校验 API Key 并确定产品、项目、模块和因子"]
    U --> L["Lot 补片请求按产品读取入库批片关系，其余请求沿用原 ID"]
    L --> I["ID 超规 · 读取发布明细并核对越界值"]
    L --> T["趋势关联 · 核对周、日成员或批次关系"]
    I --> E["按产品保留事件和覆盖信息，汇总后分页"]
    T --> E
    E --> R["报表展示及导出 / Skill 生成报告"]
```

1. **入口**　[报表](../../../../app/sections/quality_trace_domain/history/dashboard.py)预览、校验并保留原行号。[Skill](../../../../skills/trace-id-history/SKILL.md)还可保存入库预警引用。两端直查均无需调用入库预警接口。
2. **鉴权与分派**　[统一追溯路由](../../../../api/quality_trace/router.py)先确定读取范围。已知型号只查指定产品，未知型号逐一检查所有启用产品。有效 API Key 可查询全部模块和厂别。匹配始终在单个产品内完成，跨产品同号的事件分开保留。
3. **业务计算**　[追溯服务](../../../../src/quality_trace_domain/application/history/service.py)按需调用[已发布数据读取器](../../../../src/quality_trace_domain/composition.py)。Inline 维护 SPC 和 AOI 发布物与成员索引，Indicator 提供 Q-Time 发布记录，IQC 提供批次映射和检验预警。在线请求不触发原始取数、巡检、回算或发布。
4. **交付**　[事件与计数](../../../../src/quality_trace_domain/core/history/events.py)在服务端生成。调用方取得命中明细、汇总和覆盖信息，无需下载整本台账或全量成员清单。参数、认证、分页、重启与故障处理见[统一追溯 API 与报表](../../api/quality_trace/interaction-quality-trace.md)。

## 报表按批号查片

报表提交 Lot 时启用 `expand_lots`。[良率读取入口](../../../../src/yield_domain/composition.py)按当前产品及工单策略选择与良率分析相同的 Panel 快照。[批片读取器](../../../../src/yield_domain/infrastructure/repositories/yield_repository.py)只读产品、批号、片号及两个入库时间字段，沿用良率报表的日期平移与当日截止规则。入库源从 Panel 编号前 9 位和前 11 位分别取得 Lot 和 Sheet。按同产品、完整入库批号取实际出现的去重片号，不能按固定裁切数推算，也不截短 11 位输入。没有入库明细的片无法靠这条路径找出。

这里不要求批次超规，不按缺陷组或缺陷代码筛选，不使用入库预警的集中选片索引，也不运行选片集中性分析。服务保留原 Lot 查批级事件，用查到的 Sheet 核对片级事件、趋势和批次。一个产品的片号不会带入其他产品。直接输入 Sheet 时无需读取良率快照。原有前段 Lot 的 9 位前缀匹配规则见 [ID 超规历史](rules-id-history.md)。

## 如何读一份报告

先看查询涵盖哪些产品和因子，再看每个来源的覆盖与缺口，最后解释事件。`official` 表示正式发布，`replay` 表示离线回算，`clue` 表示待核实线索。来源与证据强度要分开看。正式的周度关联能证明这片在统计样本内，不能单凭它认定单片超规。

例如输入 Lot `L3Z66A006` 后，在批片对照表核对各产品实际找到的片号。事件明细同时列出原批号、输入行号和命中 Sheet。未找到片号或批片来源不可用时，仍保留适用的 Lot 结果。此时片级追溯未完成，不能据此认定没有异常。可切换至 Sheet ID 直接核对。
