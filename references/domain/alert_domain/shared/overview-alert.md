# 预警域与看板入口

核验日期为 2026-12-15。`alert_domain` 负责组合各业务域已发布的预警事实、计算跨周期汇总、提供统一的看板状态和公开事件。业务阈值、人工决定和原始数据归各生产域维护。详见[决策 0051](../../../../docs/ADR/0051-alert-domain.md)和[项目架构](../../../../ARCHITECTURE.md)。

## 从任务定位实现

| 任务 | 后端入口 | 页面或运行入口 |
|---|---|---|
| 单产品报表、矩阵状态与明细共用发布结果 | [PublishedAlertQuery](../../../../src/alert_domain/application/shared/query.py) | [Streamlit 读取与缓存](../../../../app/sections/shared/alert_results.py) |
| [14 行自动预警矩阵](../matrix/architecture-alert-dashboard.md) | [行定义](../../../../src/alert_domain/core/matrix/registry.py)、[单元格计算](../../../../src/alert_domain/application/matrix/alert_matrix_service.py) | [自动预警看板](../../../../app/pages/自动预警看板.py)、[按需图表](../../../../app/sections/alert_domain/matrix/detail_inputs.py) |
| 定时预计算与每日 JSON | [快照发布](../../../../src/alert_domain/application/matrix/warmup.py)、[原子存储](../../../../src/alert_domain/infrastructure/matrix/alert_matrix_snapshot.py) | [巡检命令](../../../../api/inspection/matrix_warmup.py) |
| [异常片汇总](../history/rules-abnormal-sheet-history.md) | [OosMonitorService](../../../../src/alert_domain/application/history/oos_monitor_service.py) | [历史预警看板](../../../../app/pages/历史预警看板.py)、[异常片区](../../../../app/sections/alert_domain/history/oos_monitor_panel.py) |
| [CPK、CPM 汇总与达标率](../capability/rules-cpk-summary-workbook.md) | [CpkWorkbookMonitorService](../../../../src/alert_domain/application/capability/cpk_workbook_service.py) | [查询区](../../../../app/sections/alert_domain/capability/)、[堆叠柱与达标率折线](../../../../app/charts/alert_domain/capability_trend_chart.py) |
| 授权调用方的公开异常事件 | [PublicEventQuery](../../../../src/alert_domain/application/shared/public_events.py)、[对象与证据](../../../../src/alert_domain/core/shared/events.py) | [HTTP 查询](../../../../api/anomaly/service.py)、[邮件规则](../../api/notification/rules-alert-notification.md) |

## 读写与依赖

- [组合根](../../../../src/alert_domain/composition.py)将源域接口和缓存注入用例。`core` 与 `application` 不导入其他业务域、页面或 API。跨域输入适配器集中在 [infrastructure/adapters](../../../../src/alert_domain/infrastructure/adapters/)。各生产域可以独立运行。
- [自动看板与报表](../../../design/shared_kernel/architecture-published-alert-display.md)通过同一选择器读取已发布结果。预警明细先取得已保存记录，红灯下钻按需取得图表输入。图表失败仍能显示已发布预警。页面不因缺少结果或缓存未命中而重新识别异常。
- [巡检](../../api/inspection/architecture-automatic-inspection.md)负责调用生产用例和维护生产回执。随后运行矩阵预计算，按现有规则维护显示台账中的新增格并更新每日快照。预计算的成功与否和来源是否生产完成分别记录。
- [异常 API](../../api/anomaly/architecture-sheet-anomaly-api.md)先授权并展开来源，再由预警域检查可见性、释放证据、厂别及成员范围。HTTP 只读已发布数据，不触发看板初始化、图像获取、历史汇总维护或源数据补算。周报邮件仍使用既有认证 HTTP 入口。
- 历史看板按各区域的查询按钮独立执行。异常片与能力汇总分别维护原有工作簿。AOI_RS 周期密度仍归 [Inline](../../inline_domain/monitor/rules-aoi-rs-period-monitor.md)，全产品良率仍归 [Yield](../../yield_domain/mwd_trend/rules-period-trend-history.md)。工作簿、台账和原始快照沿用各自配置的路径与保留策略。

## 验证

在仓库根目录执行以下命令。架构测试会在全新 Python 进程中装配各读取入口，检查间接依赖是否加载页面框架。浏览器入口仅使用隔离样例，临时服务绑定本机动态端口。进程身份和监听回收记录分别写入 `output/test-results/alert-domain/matrix-browser/` 和 `output/test-results/capability-trends/`。

```powershell
.venv/Scripts/python.exe -m pytest -q tests/architecture/test_alert_domain.py tests/unit/alert_domain tests/unit/app/sections/monitor tests/unit/app/sections/test_capability_trend_chart.py tests/unit/api/test_alert_matrix_warmup.py tests/unit/shared_kernel/infrastructure/test_alert_input_cache.py
.venv/Scripts/python.exe -m pytest -q tests/e2e/test_monitor_excel_apptest.py tests/e2e/test_inspection_e2e.py tests/e2e/test_anomaly_api_sheet_membership_e2e.py tests/e2e/test_notification_e2e.py
.venv/Scripts/python.exe tests/e2e/alert_board_browser.py
.venv/Scripts/python.exe tests/e2e/capability_trends_browser.py
```

原始输入回放仅保留在 [tests/helpers](../../../../tests/helpers/alert_matrix_replay.py)。正式看板、巡检和 HTTP 服务均不能将回放当作缺少发布结果时的备用来源。
