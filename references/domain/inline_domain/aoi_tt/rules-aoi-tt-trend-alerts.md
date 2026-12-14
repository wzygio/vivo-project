# AOI_TT 趋势预警

AOI_TT 复用 [AOI_RS 趋势预警规则](../aoi_rs/rules-aoi-rs-trend-alerts.md)，使用同一纯计算程序和精简预警中心。TT 的测量来源、检测片数分母及 Particle Size 聚合继续遵循 ADR-0008、ADR-0024、ADR-0025。

## 日期与判定

- 报表结束日为 R，固定以昨天 `T=R−1` 为当日。昨天缺测时不回退到最新观测日。
- P 是 `[T−7,T)` 内最近有效记录，允许跨日；Q 为同一区间内再前一次有效记录，仅供 T-2 展示。真实零密度可参与比较，缺测不补零。
- 基线 M 是 `[T−6,T−2]` 五个自然日中正密度的算术平均，跳过缺测、无效值和零密度，不延长窗口凑数。
- 当日超规：`D(T)>1.2×D(P)` 且 `D(P)>1.2×M`；要求 T/P 有效、八天计算窗至少三个有效日、M 为正。均值仍为各有效日等权算术平均，不按检测片数加权。
- 独立的连续两日上升判定已删除；Q 不参与判定，输出不再含 `rising_evaluable` 或 `rising_alert`。基线缺失时数据不足，不再依赖另一规则单独报警，预警原因仅为“当日超规”。
- 严格大于，恰好 1.2 倍不预警；共享程序以 `1e-12` 相对容差处理浮点边界。有限非负密度且有限正检测片数才是有效记录。

## TT 适配口径

产品内部仅取 `particle_size == "Total"` 的趋势，按 `factory + step_id + tt_name` 独立评估。S、M、L、H 不参与预警，也不生成对应评估记录；仅某粒径上涨而 Total 稳定时不报警。Total 缺测时不使用其他粒径替代，不累加粒径重构 Total。

密度沿用报表当前 Total 投影：同厂别、站点、日期、TT 参数的 Total `SUM(tt_qty)`，除以同厂别、站点、日期的 TT 检测 `distinct sheet_id` 数。先按完整当前明细计算既有聚合，再选择 Total 序列进行判定，保留既有站点分母。使用 TT 测量自身分母，不接入 RS 过货视图。修饰、日期排除和粒径生成/来源选择均先于趋势计算，预警与报表采用同一份当前明细。

预警通过 `build_period_trend_df(daily_start_date=T−7, daily_end_date=T)` 构建八个自然日的显式日轴。缺失指标日期仍缺测；普通报表不传这两个参数，保留现有展示日轴和月周聚合截止日 R。

## 分层与缓存

- `src/inline_domain/core/shared/density_trend_alerts.py` 是 RS/TT 共用的判定实现，无 I/O。完整程序随 [RS 规则文档](../aoi_rs/rules-aoi-rs-trend-alerts.md#8-实现程序与接入位置) 同步维护。
- `src/inline_domain/core/aoi_tt/trend_alerts.py` 先筛选 Total，再绑定 TT 三个指标键和输出列；评估结果不含 `particle_size`。
- `application/aoi_tt/aoi_tt_service.py` 在现有明细修饰及粒径展开后，以 Total 指标集计算 `trend_evaluation_df`，缓存原生 DataFrame payload，在缓存外构建 ViewModel。策略版本、查询日期、产品 revision、决策签名、粒径配置及日期排除均参与现有缓存身份。TT 策略版本带 `tt-total-only-v1` 后缀，使原逐粒径预警缓存失效。
- 趋势台账与 Sheet／Lot 异常台账、周报警率及全指标矩阵分开维护。

## 日密度预警台账与 Flag

自 2026-12-14 起，报表和巡检共用一份按日累计的预警台账。**每行表示该指标在目标日曾经命中，`is_alert` 表示最近一次成功重算是否仍命中，`flag` 表示人工决定。** 同日多次重算只保留最新计算结果。

- [全局配置](../../../../config/global.yaml)中的 `resources.inline_domain.files.aoi_tt_trend_alerts` 指向 `resources/inline_domain/aoi_tt/aoi_tt_trend_alerts.xlsx`。每个产品使用同名工作表。
- 每行以 `prod_code + factory + step_id + tt_name + target_date` 唯一标识，日期取目标日 T。只有 Total 参与登记，`particle_size` 不属于业务键，各粒径不单独建行。
- 计算字段包括当日密度、P/Q 的实际日期和密度、五日基线、目标日检测片数、有效天数、基线天数及 `daily_evaluable`、`daily_alert`、`is_alert`。人工决定保存在同一行的 `flag` 列。

| 本次成功评估的结果 | 台账处理 |
|---|---|
| 该键首次命中 | 新增一行。仅新行读取 `decoration.default_flags.aoi_tt_trend`，当前为 `False`。 |
| 该键从未命中，本次正常或不可评估 | 不建行。 |
| 同日再次命中或恢复正常 | 更新计算字段，保留原 `flag`、备注等人工扩展列和行序。恢复正常时 `is_alert=False`，再次命中仍沿用原决定。 |
| 同日已有记录，本次不可评估 | 写入本次可用的计算值。完整重算中缺少该键时清空该行计算值。两种情况均保留原行和人工决定，可评估及命中状态均为 `False`。 |
| 其他日期或产品 | 历史行保持不变。同一 TT 指标在新目标日首次命中时另建一行。 |

发布结果通过有效性校验后，页面只展示目标日（`target_date=T`）仍命中（`is_alert=True`）且明确放行（`flag=False`）的预警项。`True` 抑制预警，`Delete` 从公开结果中隐藏该项并保留台账原行，空值不放行。Flag 不修改密度，也不套用 SPC 的能力值替换算法。

例如，某 TT 指标在 12 月 13 日仅单个粒径上涨，Total 未命中，不建行。当天 Total 首次命中后新增一行。若同日重算 Total 已恢复，则保留该行并将 `is_alert` 更新为 `False`，页面不再预警。

管理员在「预警中心 · 台账维护 → 密度趋势」下载当前产品的「预警台账」。上传时核对版本，只更新已有业务键的 `flag`。直接编辑工作簿时也以产品表同行的 `flag` 为准。修改决定不会刷新发布时间。

`__meta__` 中的 `row_count` 是该产品历史台账行数。`evaluation_count` 和 `evaluable_count` 分别记录本次评估项数和可评估项数，供页面区分无数据、数据不足和可评估项暂无预警。发布失败不能按空结果清除原记录。

旧版迁移仅导入评估快照中可确认的命中项，按键合并旧决定后移除对应的 `<产品>__flags` 表。仅有旧决定的日期无法推断历史命中情况。详见[共用发布规则](../../../design/shared_kernel/architecture-published-alert-display.md#aoi趋势预警台账)、[按日合并逻辑](../../../../src/inline_domain/core/shared/density_trend_ledger.py)、[发布与筛选](../../../../src/inline_domain/application/monitor/trend_alert_results.py)和[工作簿读写](../../../../src/inline_domain/infrastructure/monitor/trend_alert_workbook.py)。

## 页面与图像

提交产品查询后，趋势预警中心读取已发布的目标日结果。有放行的预警项时仅显示业务表格，不附规则说明、计数提示或解释横幅。表格共十一列：厂别、站点、TT名称、当日、当日密度、T-1有效日、T-1密度、T-2有效日、T-2密度、基线5日均值、预警原因。不向前端传入 Particle Size、检测片数、有效天数及内部评估字段。

当日标签指 T；T-1/T-2 标签表示实际选中的 P/Q，其日期可能不相邻。没有放行的预警项时保留简短的无数据、数据不足或可评估项无预警状态。

自动图像仅针对放行的预警项，按厂别、站点、TT名称精确过滤，保留该指标已有的 Total 及各粒径趋势、Lot、Sheet 图像；表格取消粒径判定不删除图像的粒径拆分。聚合仍使用完整当前报表明细，筛选仅控制绘图输出，避免不同 TT 的有效片集合不同时缩小站点分母或改变日轴。图表 key 使用 `aoi_tt_trend_alert`、`aoi_tt_oos_alert` 和 `aoi_tt_report` 的独立区域前缀，允许同指标同时出现于趋势、单片异常和手动报表。

## 验证入口

- [台账按日更新、历史迁移和预警筛选](../../../../tests/unit/inline_domain/application/monitor/test_trend_alert_results.py)
- [Flag 维护、台账上传下载及空结果展示](../../../../tests/e2e/test_inline_alert_decisions_apptest.py)
- 核心：`tests/unit/inline_domain/core/aoi_tt/test_aoi_tt_trend_alerts.py`；共享边界由原 RS 规则用例覆盖。
- 应用及缓存：`tests/unit/inline_domain/application/aoi_tt/test_aoi_tt_service.py`。
- 页面十一列、状态、忽略粒径单独上涨、保留粒径图像及图表 key：`tests/unit/app/sections/aoi_tt/test_aoi_tt_trend_warning_ui.py`。
- 自动展示门控：`tests/unit/app/pages/test_aoi_tt_page.py`。
- 无数据库浏览器夹具：`tests/e2e/fixtures/aoi_tt_trend_app.py`。
