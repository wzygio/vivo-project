# ADR-0008：AOI_TT 报表的 TT 参数识别规则与趋势分母口径

- Status: Accepted
- Date: 2026-08-10
- Scope: `src/inline_domain/{infrastructure,application,core}/aoi_tt/`、`app/sections/aoi_tt/`、`app/pages/AOI_TT监控报表.py`

2026-12-04 变更：用户决定统一使用可配置的站点后缀判定 AOI_TT 归属，优先于目录类型。当前分类替代本文记录的历史名称与空规格类型规则。趋势分母继续取 AOI_TT 检测片数。见 [当前站点分类](../../references/domain/inline_domain/aoi_tt/data-flow-aoi-tt.md#43-tt-参数识别)。

2026-12-08 变更：用户要求 By Lot 和 By Sheet 使用近期图表窗口。现行口径见 [By Lot 和 By Sheet 的时间窗口](../../references/domain/inline_domain/aoi_tt/data-flow-aoi-tt.md#62-by-lot)。

## Context

任务 `docs/dev_docs/dev_prompt/feat-AOI_TT.md` 要求仿照 AOI_RS 报表（ADR-0007）制作 AOI Total Defect（TT）报表，样式与 AOI_RS 完全一致。开发前已对 Greenplum 实库三轮探查（证据：`.scratch/probe_aoi_tt*_result.md`，结论固化于 `references/domain/aoi_tt/spec-data_source.md`），发现两处无法照搬 RS 链路的事实：

1. **TT 明细混在 SPC 测量大表中**。`eda.spc_tzbjx_{array,oled,tsp}` 承载全部 SPC 参数（SE_L1T、CD1、OVL、PPA…），TT 参数（TDSUM / DSUM_L / DSUM_O）只是其中一小部分，必须有过滤规则。任务文档所称"param_name：RS Code代码"为笔误，TT 明细表与 RS Code 无关。
2. **过货视图不含 AOI 站点记录**。`eda.spot_eda_*_view_*` 中不存在 AOI 测量站点（ARRAY xx620、OLED 21320、TP 43620；视图中的 xx629/21329/43629 是 RS 站点），RS 报表的"过货视图 distinct sheet"分母口径对 TT 不可用。
3. 规格表 `mdw.dwd_imp_dv_param_spec`（SPC 同款）无 factory 列、无 type_flag 维度；TT 规格为 (prod_code, step_id, param_name) 唯一的 usl/ucl，且全部 TT 规格行的 `param_type` 恒为 NULL（72 行探查样本全为 TT 参数）。

## Decision

以下保留 2026-08-10 的原始决定。第 2 项的参数识别条件已由本文 2026-10-21 后续收紧说明补充；当前完整业务规则由 [TT 参数识别](../../references/domain/inline_domain/aoi_tt/data-flow-aoi-tt.md#43-tt-参数识别) 维护。

1. AOI_TT 镜像 AOI_RS 五层子模块链路：`infrastructure/aoi_tt/data_loader.py` → `application/aoi_tt/aoi_tt_service.py`（缓存 payload → ViewModel，ADR-0001）→ `core/aoi_tt/aoi_tt_calculator.py` → `app/sections/aoi_tt/aoi_tt_dashboard.py` → `app/pages/AOI_TT监控报表.py`。
2. **TT 参数识别规则**：以规格表 `mdw.dwd_imp_dv_param_spec` 中 `param_type IS NULL` 的 (step_id, param_name) 组合为 TT 参数全集，先查参数集、再按组合过滤明细查询。该规则与测量表实际出现的 `%SUM%` 参数交叉验证一致（探查 §1-A）。
3. 三厂明细以三元组 `(表名, ID列, 时间列)` 抹平 sheet/glass 差异后 UNION ALL，统一逻辑列为 `factory, prod_code, start_time, sheet_id, lot_id, step_id, tt_name, tt_qty`；产品过滤统一 `product_spec` JOIN `mdw.dwr_mes_productspec`（同 ADR-0007）。
4. **趋势分母 = TT 测量表自身按 (factory, step_id, period) 的 `COUNT(DISTINCT sheet_id)`（AOI 检测片数）**。依据：TDSUM/DSUM 为每片必测项，每 (step, sheet, param) 恰一行（探查验证每日 distinct sheet == 行数）。因此 TT 报表不加载过货视图，比 RS 少一路查询；趋势图柱状图语义为"检测片数"。
5. 月周天趋势值 = period 内 Σtt_qty ÷ 同 period 同站点检测 distinct sheet 数；分母 0 → NaN 不除零；period 轴复用 `build_available_period_axis`（跳过空值向前补全）。
6. 规格线取 `usl`/`ucl` 两条上限（越小越好型，不用 lsl/lcl），按 (step_id, tt_name) 匹配（规格表无 factory 列，step_id 全局唯一隐含厂别），三张图共用；无规格不画线（NaN 降级）。
7. 时间窗固定为上一自然月 1 日 ~ 当前日期，页面无时间筛选控件；筛选框（厂别/站点/Code名称=TT 参数名）与查询门控交互同 AOI_RS。

## 后续事实修正：重复检测记录

2026-09-22 确认源测量表允许同一片在相同站点、相同 TT 参数下多次检测，
此前“每 (step, sheet, param) 恰一行”的抽样结论不作为源表唯一性保证。
AOI_TT 的 infrastructure 投影现按产品、厂别、站点、TT 参数、Sheet 分组，
在有效报表窗口内保留检测时间最新的一条，再交由原有领域聚合计算。
检测片数仍使用 distinct Sheet，参数识别和分母来源保持本 ADR 的既有决定。
完整口径见 [AOI_TT 数据链路](../../references/domain/inline_domain/aoi_tt/data-flow-aoi-tt.md#44-tt-明细标准化)。

## 后续收紧：固定 TT 名称准入（2026-10-21）

用户发现 AOI_TT 报表的 Code 名称中混入 CD、OVL、SE、4PP 等参数。对照初始实现 `d1983354`，原规则只有当前产品的 `param_type IS NULL` 规格及站点/参数匹配；探查中记录的四个 TT 名称并非当时的代码白名单。因此，本 ADR 原先列出的“其它空类型参数可能混入报表”风险需要收紧处理。

此前针对 PPA 的修复增加了 PPA 排除，并未扩大来源集合，也没有限制其它非 TT 名称；重复函数清理亦未删除更严格的名称准入定义。本次未查询生产库中的实际参数类型，不能据此断言规格表何时、为何变化。

决定在原规格匹配条件上增加固定 TT 名称正向准入，名称按首尾空白和大小写归一后完整匹配。具体名称、匹配条件及历史结果消费规则统一由 [TT 参数识别](../../references/domain/inline_domain/aoi_tt/data-flow-aoi-tt.md#43-tt-参数识别) 维护。明细与规格采用同一规则，历史预警和周报读取也过滤不合格名称；派生数据分类签名升级为 v3，使旧分类缓存失效。

该补充改变原决定中“新增 TT 参数零代码接入”的适用范围：新参数名必须明确纳入业务集合；已有名称对应的新产品或站点仍由规格匹配确定。新增规格不会单独产生报表指标，实际测量明细仍是筛选项与图像的来源。原始数据快照与人工决策保留。

## Alternatives considered


- 按 `%SUM%` 命名模式识别 TT 参数：拒绝。命名规则是隐式约定（TOTAL_O_L 即反例），规格表 `param_type IS NULL` 是数据驱动的显式规则，且顺带提供规格。
- 按 AOI 站点清单（xx620/21320/43620）硬编码过滤：拒绝。站点清单同样需要硬编码且随产品/工艺变化，不如规格表驱动。
- 分母改用 RS 站点（xx629）过货视图计数：拒绝。RS 站点过货与 AOI 检测片数口径不同（探查显示同站点量级不一致），测量表自身分母数学口径干净（平均每片 TT 个数）。
- 复用 AOI_RS 模块加参数开关：拒绝。两个报表的数据源、规格结构、分母口径均不同，独立子模块避免语义耦合（同 ADR-0007 的决策逻辑）。

## Consequences

- 正面：TT 参数与规格同源（同一张规格表驱动），新增 TT 参数/站点/产品零代码接入；分母自洽无需跨表对齐；period 切分与 SPC/RS 同一实现。
- 负面/后续约束：
  - `param_type IS NULL` 作为 TT 识别规则依赖规格表维护惯例；若未来其它 param_type 为 NULL 的非 TT 参数入表会混入报表，届时需收紧规则（如增加参数名白名单）。
  - 规格表 `TOTAL_O_L` 无对应测量数据（疑 DSUM_L 旧名），当前由明细驱动指标列表自然不出现；若历史数据需要展示需另做映射。
  - 任务文档的字段描述笔误已在 `references/domain/aoi_tt/spec-data_source.md` §2 登记，后续以 spec 为准。

## Traceability

- Issue: `.scratch/aoi-tt-report/issues/01-create-aoi-tt-report.md`
- Plan: `.planning/2026-08-10-aoi-tt-report/`
- 数据源 spec: `references/domain/aoi_tt/spec-data_source.md`
- 关键代码: `src/inline_domain/infrastructure/aoi_tt/data_loader.py`、`src/inline_domain/core/aoi_tt/aoi_tt_calculator.py`、`src/inline_domain/application/aoi_tt/aoi_tt_service.py`、`app/sections/aoi_tt/aoi_tt_dashboard.py`、`app/pages/AOI_TT监控报表.py`、`app/static/config.js`（门户注册 AOI_TT_REPORT）
- 测试: `tests/unit/inline_domain/{infrastructure,application,core}/aoi_tt/`、`tests/unit/app/sections/aoi_tt/`、`tests/unit/app/pages/test_aoi_tt_page.py`（新增 31 项全绿；inline_domain+app 171 passed；全量 319 passed / 5 个既有跨域失败与 RS 交付登记一致）
- E2E: `tests/e2e/aoi_tt_report.js`（playwright-cli，localhost:8503，通过），截图 `output/screenshots/aoi_tt_e2e.png`
