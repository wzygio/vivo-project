# Findings & Decisions

## Requirements
- 本地需求和验收事项见 .scratch/single-sheet-alert-histories/PRD.md。

## Research Findings
- 正式迁移前，三个辅助工作簿的候选和 Flag 均为空。Yield 趋势有 82 条完整事实和 19 条仅有业务键的历史记录。
- Inline 的文件只读展示使用时间范围和稳定键，Flag 決定放行。四类新键继续默认 False。
- 备件按巡检业务日。IJP、蒸镀 IQC 和 Yield 周度趋势按上一完整 ISO 周。IQC 按检验时间筛选。
- 参与者手工修改以管理员显式提交为准。未参与本轮有效期间的记录继续保留。
- start_streamlit.bat 同时重启 Streamlit 和异常 API。备份保存在 output/reports/alert-histories-rollout-2026-12-04/before。

## Technical Decisions
- 各来源保留发布元数据。统计和展示从带行内 Flag 的历史主表按时间获取。
- 工作簿原子替换并重启。API 部署配置哈希复核相同。
