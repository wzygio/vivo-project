# 工单类型筛选规则

新模块默认在读取数据时按工单类型筛选。允许的类型统一由 `config/global.yaml` 中的 `data_source.work_order_types` 管理。来源缺少相关字段且没有可验证的关联时，可以省略此筛选。影响数据范围的白名单应参与缓存或快照身份。 [全局配置](../../../config/global.yaml) · [项目规则](../../../CONTEXT.md#time-and-data-semantics)

| Domain | 模块或取数链路 | 当前筛选口径 |
|---|---|---|
| `yield_domain` | Mapping、Sheet/Lot、月周日趋势共用的 Panel 明细 | 按 `dwt_warehousing_pnl.sub_prod_type` 匹配全局白名单。Z622 与其他产品使用相同口径，适用于所有 Lot。 [Panel 取数](../yield_domain/shared/overview-yield.md) |
| `yield_domain` | 独立月度数据库汇总 | 同样按 `dwt_warehousing_pnl.sub_prod_type` 匹配全局白名单，适用于分母和缺陷数。 [月度取数](../../../src/yield_domain/infrastructure/period_trend_source.py) |
| `yield_domain` | ARRAY 投入时间补查 | 按已有 Lot ID 补查投入时间，无工单类型谓词。 [投入时间读取](../../../src/yield_domain/infrastructure/data_loader.py) |
| `indicator_domain` | IJP、IJP Hole | 按 `DWR_MES_PRODUCTREQUEST_V.sub_prod_type` 匹配全局白名单。 [IJP](../../../src/indicator_domain/infrastructure/ijp/repository.py) · [IJP Hole](../../../src/indicator_domain/infrastructure/ijp_hole/repository.py) |
| `indicator_domain` | 站点／Lot Q-Time、ARRAY 补充路径 | 无工单类型筛选。站点主路径返回 `sub_prod_type`，ARRAY 补充路径该字段为空。 [站点补充数据源](../indicator_domain/qtime/datasource-Q-Time数据源分析.md) |
| `indicator_domain` | 蒸镀腔室 Q-Time | 每次 LL1 进片按 `sub_prod_id` 关联 OLED 工单主数据，以主数据中的 `sub_prod_type` 匹配全局白名单。 [腔室取数](../indicator_domain/qtime/rules-chamber-database.md) |
| `indicator_domain` | 密集打点 | 明细按 `WORKORDER_TYPE` 匹配全局白名单，汇总按同产品的 Sheet ID 使用可确认的合格明细范围。无 `WORKORDER_TYPE` 的旧工作簿按原范围读取。 [打点取数](../indicator_domain/point_test/rules-point-test-report.md) |
| `iqc_domain` | 蒸镀 IQC | 用全局白名单筛选工单主数据的 `SUBPRODUCTIONTYPE`，确定物料批次与产品的关联。 [蒸镀 IQC](../iqc_domain/eva_materials/rules-evaporation-product-scope.md) |
| `iqc_domain` | 寿命测试 | 无工单类型筛选。M3 的 `wo_name` 用作报告字段。 [寿命测试](../../../src/iqc_domain/infrastructure/lifetime/lifetime_repository.py) |
| `inline_domain` | SPC、CTQ、AOI_TT、AOI_RS、Monitor | 无工单类型筛选。Z622 ARRAY PDS 按 Glass ID 前九位圈定批次。 [Z622 取数范围](../inline_domain/shared/data-source-z622-by-module-and-factory.md) |
| `equipment_domain` | 关键备件、CVD | 无工单类型筛选。关键备件查询量测源，CVD 读取工作簿。 [关键备件](../../../src/equipment_domain/infrastructure/data_loader.py) · [CVD](../../../src/equipment_domain/infrastructure/cvd_parts_loader.py) |
| `shared_kernel` | 配置读取 | `ConfigLoader.get_work_order_types()` 读取全局白名单，业务模块负责应用。 [配置入口](../../../src/shared_kernel/config.py) |
