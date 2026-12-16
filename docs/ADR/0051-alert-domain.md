# 0051 — 将跨域预警查询和历史汇总归入 alert_domain

状态为已采纳，日期为 2026-12-15。

## 背景

自动看板和单产品报表复用已发布结果。定时任务为复用矩阵判定而导入页面代码，HTTP 服务也需要按授权范围筛选同一批业务事实。历史看板的两种汇总又有各自的基线、去重键和更新周期。把这些职责放在 Inline 或页面中会让独立进程依赖页面缓存，也会让数据生产和展示规则难以分辨。

## 决定

1. 在 `src/alert_domain/` 建立预警消费域。`shared` 维护已发布结果选择和公开事件投影，`matrix` 维护指标行、状态、单元格复用与预计算，`history` 维护异常片统计和周贡献替换，`capability` 维护 CPK/CPM 项目汇总与趋势。具体入口见[领域概览](../../references/domain/alert_domain/shared/overview-alert.md)。
2. 源域继续负责测量、判定、人工决定、发布、追溯成员及专用图表取数。通过 `composition.py` 和基础设施适配器接入。核心规则和应用用例只依赖本域及共享内核，源域无需反向引用预警域。
3. Streamlit 负责交互、原生载荷缓存和图表。巡检完成生产后直接调用后端预计算。HTTP 边界负责身份验证、授权、查询展开、契约序列化和分页。邮件继续通过认证 HTTP 调用消费公开事件。
4. 保持既有文件注册键、文件名、Sheet、JSON 格式及版本、定时入口和公开接口。看板缺少结果时的达标显示仅适用于展示。API 与巡检分别遵守原有的可见性和完整性检查。

## 与已有决策的关系

- [0022](0022-alert-matrix-board-and-qtime-cache.md) 第 1 项的矩阵组装归属由本决定更新。页面保留控件、渲染与原生载荷缓存。
- [0036](0036-shared-published-alert-display.md) 第 2 项中的服务装配位置由本决定更新。报表与矩阵继续共享 Streamlit 缓存，独立进程复用同一后端。
- [0046](0046-capability-summary-weekly-rollup.md) 的历史汇总实现迁入预警域。当前项目去重和年度累加口径见[能力汇总规则](../../references/domain/alert_domain/capability/rules-cpk-summary-workbook.md)。
- [0044](0044-unified-automatic-alert-inspection.md) 的巡检职责和[0049](0049-alert-ledger-decisions.md) 的源台账决定保持有效。

## 影响与验证

来源的统计规则仍有各自的维护入口。新增指标需同时核对发布协议、矩阵行、公开范围及相应消费场景。共享选择器隔离来源故障，按产品和指标计算版本。[预警输入缓存](../../src/shared_kernel/infrastructure/alert_input_cache.py)提供进程内版本复用与按键刷新。Streamlit 页面、巡检进程及 HTTP 读取器各自管理缓存生命周期。依赖方向由[架构检查](../../tests/architecture/test_alert_domain.py)约束，隔离回归入口见[验证说明](../../references/domain/alert_domain/shared/overview-alert.md#验证)。
