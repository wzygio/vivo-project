# Python 程序路径迁移清单

2026-12-17，基于 `ce9d3709`。本清单记录一次迁移，长期规则由 [ARCHITECTURE.md](../../../../../ARCHITECTURE.md#source-and-test-naming) 维护。[架构审计评估](architecture-audit-20261217.md)记录依赖检查的覆盖范围与局限。

## 迁移方法

40 个模块在各自的原目录内改名，已有公开类名、函数名和参数保持不变。旧 Python 导入路径已移除。仓库外脚本、插件、序列化类引用和测试替换目标若使用旧路径，需要按下表更新。业务目录、配置键、工作簿、SQL、API 字段和定时入口没有随文件改名。

- 用仓库根作为 Python 包搜索起点。同一进程用 `src.yield_domain` 访问 Yield，避免同时加载 `yield_domain` 和 `src.yield_domain`。
- 导入对象时，如 `from src.inline_domain.application.spc.service import SpcReportService`，继续使用原类名。需要模块对象时可用 `from src.inline_domain.application.spc import service as spc_service`。
- 动态调用也要更新。例如 `import_module(f"src.inline_domain.application.{scope}.service")`。只有模块路径变化，`build_{scope}_repository` 等构造函数保留原名。
- 更新后在新进程验证。运行中的长驻进程可能保留旧模块对象。本次没有重启用户服务。

以下各表的两列都相对标题中的目录。点击新路径可打开源文件。

## `src/inline_domain/`（21）

| 旧路径 | 新路径 |
|---|---|
| `application/aoi_rs/aoi_rs_service.py` | [`application/aoi_rs/service.py`](../../../../../src/inline_domain/application/aoi_rs/service.py) |
| `application/aoi_tt/aoi_tt_service.py` | [`application/aoi_tt/service.py`](../../../../../src/inline_domain/application/aoi_tt/service.py) |
| `application/ctq/ctq_service.py` | [`application/ctq/service.py`](../../../../../src/inline_domain/application/ctq/service.py) |
| `application/monitor/cpk_monitor_service.py` | [`application/monitor/current_cpk_inputs.py`](../../../../../src/inline_domain/application/monitor/current_cpk_inputs.py) |
| `application/monitor/monitor_service.py` | [`application/monitor/service.py`](../../../../../src/inline_domain/application/monitor/service.py) |
| `application/spc/spc_service.py` | [`application/spc/service.py`](../../../../../src/inline_domain/application/spc/service.py) |
| `core/aoi_rs/aoi_rs_calculator.py` | [`core/aoi_rs/calculator.py`](../../../../../src/inline_domain/core/aoi_rs/calculator.py) |
| `core/aoi_rs/aoi_rs_decoration.py` | [`core/aoi_rs/decoration.py`](../../../../../src/inline_domain/core/aoi_rs/decoration.py) |
| `core/aoi_rs/aoi_rs_special_decoration.py` | [`core/aoi_rs/special_decoration.py`](../../../../../src/inline_domain/core/aoi_rs/special_decoration.py) |
| `core/aoi_tt/aoi_tt_calculator.py` | [`core/aoi_tt/calculator.py`](../../../../../src/inline_domain/core/aoi_tt/calculator.py) |
| `core/aoi_tt/aoi_tt_decoration.py` | [`core/aoi_tt/decoration.py`](../../../../../src/inline_domain/core/aoi_tt/decoration.py) |
| `core/aoi_tt/aoi_tt_special_decoration.py` | [`core/aoi_tt/special_decoration.py`](../../../../../src/inline_domain/core/aoi_tt/special_decoration.py) |
| `core/monitor/cpk_summary.py` | [`core/monitor/current_cpk_detail.py`](../../../../../src/inline_domain/core/monitor/current_cpk_detail.py) |
| `core/monitor/monitor_calculator.py` | [`core/monitor/calculator.py`](../../../../../src/inline_domain/core/monitor/calculator.py) |
| `core/spc/spc_calculator.py` | [`core/spc/calculator.py`](../../../../../src/inline_domain/core/spc/calculator.py) |
| `core/spc/spc_point_decoration.py` | [`core/spc/point_decoration.py`](../../../../../src/inline_domain/core/spc/point_decoration.py) |
| `infrastructure/aoi_rs/snapshot_repository.py` | [`infrastructure/aoi_rs/repository.py`](../../../../../src/inline_domain/infrastructure/aoi_rs/repository.py) |
| `infrastructure/aoi_tt/aoi_tt_repository.py` | [`infrastructure/aoi_tt/repository.py`](../../../../../src/inline_domain/infrastructure/aoi_tt/repository.py) |
| `infrastructure/ctq/ctq_repository.py` | [`infrastructure/ctq/repository.py`](../../../../../src/inline_domain/infrastructure/ctq/repository.py) |
| `infrastructure/monitor/monitor_repository.py` | [`infrastructure/monitor/repository.py`](../../../../../src/inline_domain/infrastructure/monitor/repository.py) |
| `infrastructure/spc/spc_repository.py` | [`infrastructure/spc/repository.py`](../../../../../src/inline_domain/infrastructure/spc/repository.py) |

## `src/iqc_domain/`（8）

| 旧路径 | 新路径 |
|---|---|
| `application/eva_materials/alerts.py` | [`application/eva_materials/alert_publication.py`](../../../../../src/iqc_domain/application/eva_materials/alert_publication.py) |
| `application/eva_materials/evaporation.py` | [`application/eva_materials/service.py`](../../../../../src/iqc_domain/application/eva_materials/service.py) |
| `application/lifetime/alerts.py` | [`application/lifetime/alert_publication.py`](../../../../../src/iqc_domain/application/lifetime/alert_publication.py) |
| `application/lifetime/lifetime.py` | [`application/lifetime/service.py`](../../../../../src/iqc_domain/application/lifetime/service.py) |
| `core/eva_materials/evaporation.py` | [`core/eva_materials/report.py`](../../../../../src/iqc_domain/core/eva_materials/report.py) |
| `core/lifetime/lifetime.py` | [`core/lifetime/report.py`](../../../../../src/iqc_domain/core/lifetime/report.py) |
| `infrastructure/eva_materials/evaporation_repository.py` | [`infrastructure/eva_materials/repository.py`](../../../../../src/iqc_domain/infrastructure/eva_materials/repository.py) |
| `infrastructure/lifetime/lifetime_repository.py` | [`infrastructure/lifetime/repository.py`](../../../../../src/iqc_domain/infrastructure/lifetime/repository.py) |

## `src/alert_domain/`（8）

| 旧路径 | 新路径 |
|---|---|
| `application/capability/capability_history_rebuild.py` | [`application/capability/history_rebuild.py`](../../../../../src/alert_domain/application/capability/history_rebuild.py) |
| `application/matrix/alert_matrix_service.py` | [`application/matrix/service.py`](../../../../../src/alert_domain/application/matrix/service.py) |
| `core/capability/capability_projects.py` | [`core/capability/projects.py`](../../../../../src/alert_domain/core/capability/projects.py) |
| `core/capability/capability_trend.py` | [`core/capability/trend.py`](../../../../../src/alert_domain/core/capability/trend.py) |
| `infrastructure/capability/capability_rebuild_provenance.py` | [`infrastructure/capability/rebuild_provenance.py`](../../../../../src/alert_domain/infrastructure/capability/rebuild_provenance.py) |
| `infrastructure/capability/capability_summary_store.py` | [`infrastructure/capability/summary_store.py`](../../../../../src/alert_domain/infrastructure/capability/summary_store.py) |
| `infrastructure/capability/capability_workbook_migration.py` | [`infrastructure/capability/workbook_migration.py`](../../../../../src/alert_domain/infrastructure/capability/workbook_migration.py) |
| `infrastructure/matrix/alert_matrix_snapshot.py` | [`infrastructure/matrix/snapshot.py`](../../../../../src/alert_domain/infrastructure/matrix/snapshot.py) |

## `src/yield_domain/`（3）

| 旧路径 | 新路径 |
|---|---|
| `core/mapping/mapping_processor.py` | [`core/mapping/processor.py`](../../../../../src/yield_domain/core/mapping/processor.py) |
| `core/mwd_trend/mwd_trend_processor.py` | [`core/mwd_trend/processor.py`](../../../../../src/yield_domain/core/mwd_trend/processor.py) |
| `core/sheet_lot/sheet_lot_processor.py` | [`core/sheet_lot/processor.py`](../../../../../src/yield_domain/core/sheet_lot/processor.py) |

## 容易混淆的名称

- Inline 的 `current_cpk_inputs.py` 与 `current_cpk_detail.py` 处理当前能力输入和明细。预警域的 [CPK 监控](../../../../../src/alert_domain/application/capability/cpk_monitor_service.py)与[历史汇总](../../../../../src/alert_domain/core/capability/cpk_summary.py)仍使用原名，不能批量替换所有同名文件。
- IQC 应用层 `alert_publication.py` 负责发布，Core 的 `alerts.py` 继续负责判定。`app/charts/iqc_domain/evaporation.py` 是图表模块，路径不变。
- [工作簿转换示例](../../../../../src/shared_kernel/utils/xlsx_to_csv.py)原先引用项目中不存在的 `src.config`。独立示例改用当前工作目录中的 `target-file.xlsx` 和 `OutputLayout`，输出至 `output/reports/xlsx_to_csv_sheet/`。直接调用转换函数时仍由调用者传入输入和输出路径。

## 验证范围

- 每个新模块均单独在全新解释器中导入，40 个目标与实际文件匹配，旧模块名不再解析。保留的路径都按包限定，静态对照检查了调用方的导入对象、本地别名和函数签名。
- 用临时双工作表 XLSX 验证了转换示例。9 个入口完成帮助命令检查，其中 AOI 追溯按[项目用法](../../../../../references/domain/quality_trace_domain/history/rules-trend-history.md)执行 `python -m tools.replay_aoi_traces --help`。这些检查不证明生产取数、发布或真实服务可用。
- 命名检查和原架构测试一共 24 项通过。另有 4 个测试文件按字符串拼接旧模块名，更新后 47 项通过。处理类似迁移时需同时验证运行时字符串和包属性。
- 隔离回归按测试标识逐项比较，迁移前后共有 4,198 项，4,190 项通过、2 项跳过、6 项失败，状态变化为 0。全量数据库、真实监听、Office 和生产数据链路不在这组结果内。迁移前另有一个真实网络用例被隔离策略阻止，后续排除该用例。

### 仍需单独处理的失败

| 场景 | 证据 | 本次处理 |
|---|---|---|
| Yield 数据健康，3 项 | [测试替身](../../../../../tests/unit/test_yield_data_health.py)没有接收[仓储](../../../../../src/yield_domain/infrastructure/repositories/yield_repository.py)第 229 行传递的 `lot_ids` 关键字参数 | 在临时副本验证补齐该参数 |
| Yield 趋势预警，1 项 | [矩阵测试](../../../../../tests/unit/app/sections/monitor/test_alert_matrix_service.py)第 518–533 行的样例缺少 `total_panels`，无法满足[相邻两周各至少 1,900 片](../../../../../references/domain/yield_domain/mwd_trend/algorithm-mwd-trend.md)的条件 | 在临时副本将两周样例量分别设为 2,000，连同上项共 14 项通过。仓库中未改这些数据与判定条件 |
| IJP 孔区页面，1 项 | [页面夹具](../../../../../tests/e2e/fixtures/ijp_hole_app.py)调用[内存 SQLite 建表夹具](../../../../../tests/e2e/fixtures/ijp_hole_data.py)，隔离下页面未生成 `ijp_region` 控件 | 复测禁用数据库连接，没有据此判断正常环境中的页面行为 |
| SPC 数据职责，1 项 | [旧断言](../../../../../tests/unit/inline_domain/test_measurement_data_boundaries.py)禁止全部 SPC SQL，[ADR-0045](../../../../ADR/0045-z622-spc-pds-source.md)明确授予 Z622 专用来源 | 保留原检查与专用来源，没有更新例外来消除失败 |
