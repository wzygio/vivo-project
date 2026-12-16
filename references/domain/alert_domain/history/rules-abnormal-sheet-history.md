# 异常片预警历史与本周贡献替换

核验日期为 2026-12-15。本文适用于[历史预警看板](../../../../app/pages/历史预警看板.py)中的异常片查询。能力项目使用[独立的 CPK/CPM 汇总规则](../capability/rules-cpk-summary-workbook.md)。

## 查询和明细

页面在筛选区提交后读取历史。每次请求按产品、监控类型、厂别、日期和来源版本隔离，变更筛选后需重新提交。日期窗口覆盖当年年初至查询截止日。跨年 ISO 周包含上一年落在同一周的日期。输入截止日包含当天，内部比较使用左闭右开区间。日期排除见 [Inline 日期规则](../../inline_domain/shared/rules-inline-date-exclusion.md)。

[预警域组合根](../../../../src/alert_domain/composition.py)装配 Inline 的 [ExcelAlarmReader](../../../../src/inline_domain/application/monitor/excel_alarm_reader.py)。各模块从产品 Sheet 读取 OOS、OOC 明细，沿用源域的有效行与人工决定。只有 `flag=False` 进入报警结果。既有 AOI 决定仍由源域维护，历史查询不再次套用初始化豁免，也不重算测量或改变台账。

[OosMonitorService](../../../../src/alert_domain/application/history/oos_monitor_service.py)负责筛选、明细、趋势及汇总编排。报警片数只计 Sheet，排除 Lot 事件。各类按厂别、产品、`item_id` 去重。Total 对 OOS 与 OOC 的并集去重。同一片同时触发两类时，Total 只计一次。过货量和已维护的基线取自报警率工作簿。SOOS 当前为零。

## 按当前周替换

资源键 `resources.inline_domain.files.monitor_summary_workbook` 继续解析到独立的报警率工作簿。每个产品、监控类型和厂别组合分别维护。实现见[汇总编排](../../../../src/alert_domain/application/history/summary_workbook_service.py)、[周贡献计算](../../../../src/alert_domain/core/history/weekly_replacement.py)和[存储](../../../../src/alert_domain/infrastructure/history/summary_workbook_store.py)。

1. 缺失周期按零值补齐，覆盖已有最早周期至当前周期之间的年、季度、月和 ISO 周间断，以及展示范围。新增行初始化过货量、报警片数、报警率和已计入的本周贡献。展示当年、截至当前季度、最近三个月及最近四周。
2. 本周报警片数按有效明细重算。年、季、月各自计算与本周相交的时间段，应用 `新累计 = 原累计 − 已计入的本周贡献 + 新本周贡献`。重复查询相同输入不重复累加。
3. 对每类报警校验所选监控范围内的来源是否完整。Total 同时需要 OOS、OOC。来源不完整或无法确定旧贡献时保留受影响的基线并记录原因。日期排除命中当前周时，只将该组合的当前周数据和跟踪片数置零。现有年、季、月累计量、报警率、已计入的本周贡献和历史周均保持原值。
4. 补齐和替换由同一跨进程锁保护。未查询产品、其他筛选组合以及原有其他 Sheet 保留。缺失展示值与无法计算的报警率显示为零。

## 交互与验证

页头刷新按现有权限规则清理看板查询状态和读取缓存，分区刷新只影响本区域。OOC 决策入口和来源状态遵守管理员展示边界。自动矩阵的显示台账仅改变[矩阵展示与公开可见性](../matrix/architecture-alert-dashboard.md#显示与安全边界)。

回归入口包括[替换与跨期验证](../../../../tests/unit/alert_domain/core/history/test_weekly_replacement.py)、[汇总编排](../../../../tests/unit/alert_domain/application/history/test_summary_workbook_service.py)、[工作簿验证](../../../../tests/unit/alert_domain/infrastructure/history/test_summary_workbook_store.py)和[查询交互](../../../../tests/e2e/test_monitor_excel_apptest.py)。
