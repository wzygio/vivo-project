---
name: refresh-cpm-warning-counts
description: 按产品刷新北极星 CPM 或 CPK 汇总表，在已有周记录范围内重算预警和达标率，按参数去重并估算缺少明细的历史期间。
---

# 刷新 CPM / CPK 项目数

在项目根目录运行。脚本使用项目配置定位两份工作簿，在 Windows 上通过 Excel 原生接口逐格写回。

```powershell
.venv/Scripts/python.exe tools/refresh-cpm-warning-counts/scripts/refresh.py
.venv/Scripts/python.exe tools/refresh-cpm-warning-counts/scripts/refresh.py --apply
```

第一条命令预览。用户已要求写回时，执行第二条命令。可用 `--as-of YYYY-MM-DD` 指定统计日，默认取上海日期。用 `--ledger` 和 `--summary` 指定测试副本。

默认处理 CPM。处理 CPK 时在预览和写回命令均追加 `--metric cpk`。

- 从已存在的完整周开始。补充新周请先使用看板查询。台账可读但缺产品 Sheet 表示无预警。
- 仅计入 `flag=False` 且状态仍为预警的项目。每个产品的厂别、站点、参数跨周去重。任一周预警即判该月预警。
- 有明细的月份取监控项目并集。历史月份采用当月最大周项目数且不低于已知项目数，缺少下级记录时保留原值。精确周的预警与监控明细不匹配时停止。
- 移除季度行，年度按自然年逐月累加总数、达标数和预警数，按年度计数重算达标率。同一参数跨月分别计数。
- 同步更新统计口径、总数、达标数、预警数和达标率。脚本在副本中验证数值及其余单元格，再替换正式文件并保留一份备份。核对 `changed_fields`、`weekly_after` 和 `applied`。

时间归属见 [CPK/CPM 汇总规则](../../references/domain/alert_domain/capability/rules-cpk-summary-workbook.md)。
