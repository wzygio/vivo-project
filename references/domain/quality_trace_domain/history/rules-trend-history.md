# 趋势超规历史与批次关联

[整体框架](overview-quality-trace.md) · [接口参数](../../api/quality_trace/interaction-quality-trace.md)

`trend_history` 要回答目标 Sheet 是否出现在异常周、异常日或相关蒸镀批次的可核验记录中。追溯服务从已发布预警查找相应成员，只向调用方返回与输入相交的对象。

| 功能 | 关联键 | 日期筛选依据 |
| --- | --- | --- |
| [SPC 周度能力](rules-spc-trend.md) | 产品、厂别、站点、参数、指标、周样本 | ISO 周的周日 |
| [AOI_TT 日密度](rules-aoi-tt-trend.md) | 产品、厂别、站点、TT 名称、当日明细 | 目标日 |
| [AOI_RS 日密度](rules-aoi-rs-trend.md) | 产品、厂别、站点、RS 编码、当日明细 | 目标日 |
| [IQC 寿命](rules-iqc-lifetime.md) | 产品、Glass、蒸镀批次、寿命规格点 | 蒸镀批次日 |
| [IQC 蒸镀材料](rules-iqc-material.md) | 产品、Glass、蒸镀批次、物料、检验依据 | 检验日 |

## 片号与厂别

输入为 11 位 Sheet。ARRAY 成员按原号精确匹配。OLED 和 TP 各自检查在 Sheet 后拼接 `1`、`2` 的两个 Glass。只返回真实命中的 `glass_ids`，原始 11 位编号保留在 `matched_inputs`。例如只找到尾号 2 时，不把尾号 1 计入命中。IQC 限 OLED。

报表选择 Lot 时先[按批号查片](overview-quality-trace.md#报表按批号查片)，用本产品查到的片号核对趋势。无对应片号或来源不可用分别提示 `lot_sheets_empty` 或 `lot_sheets_unavailable`。API 未启用补片且只有 Lot 时，趋势因子返回 `not_applicable / sheet_required`。所有 Sheet 长度都不符合时返回 `not_applicable / sheet_length`。有效与无效片号混合时，仅处理有效片号。可读取的趋势来源标记 `partial / sheet_length`。

## AOI 共用的日趋势规则

TT 和 RS 均使用[密度趋势判定](../../../../src/inline_domain/core/shared/density_trend_alerts.py)的已发布结果。目标日密度须超过前一有效日的 1.2 倍，前一有效日密度也须超过基线的 1.2 倍。恰好达到边界不触发。追溯返回这两项比较。样本必须在同日、同厂别、同站点、同参数有实际明细，单纯进入过货或检测分母不足以关联。

[在线读取](../../../../src/inline_domain/application/monitor/aoi_trace.py)覆盖前四个完整 ISO 周及本周截至昨天的日期。日期筛选只能缩小此范围。先核验正式发布状态、产品、策略、日版本与指标。已有正式版本的日期使用正式索引，缺失或不一致时记录缺口。其他日期可按发布规则读取回算索引，已撤销的预警不能借回算重新出现。

正式和回算成员分存于 `data/inline_domain/monitor/aoi_membership/` 下的 `official` 和 `replay`。如需离线补算，维护人员可运行以下示例。该命令写入回算索引，不修改正式台账。

```powershell
python -m tools.replay_aoi_traces --product Z517 --scope aoi_tt --end 2026-12-13 --days 28 --offline
```

`--offline` 只用本地可核验快照。索引缺日、厂别覆盖不足或采用历史规格快照时可返回部分覆盖。缺少可核实的成员记录时来源不可用。见[日成员构建](../../../../src/inline_domain/core/shared/aoi_trace.py)和[回算工具](../../../../tools/replay_aoi_traces.py)。

## IQC 共用的批次映射

两类 IQC 查询均使用统一 API Key。每个 Glass 必须在本产品索引中唯一对应蒸镀批次。缺失或多批冲突的半片不参与关联，另一半有独立证据时仍可使用。无索引或完全无法确认批次时为 `no_batch_evidence`，部分映射不确定时可见 `batch_unverified`。有映射但正式记录不足以覆盖相关 Glass 时可见 `source_incomplete`。

### 从 Sheet 取得蒸镀批次

[离线读取器](../../../../src/quality_trace_domain/infrastructure/history/evaporation.py)按启用产品读取 `mdw.spot_glass_batch_info`。与 [Yield 的批次查询](../../../../src/yield_domain/infrastructure/data_loader.py)使用同一规则，传入相同窗口时可逐片复核。

1. 按 `productcode` 和 `glass_id` 前 11 位组成的 `sheet_id` 分组。按 `timekey` 降序排列，同一时刻按完整 `lot` 降序，空值排在最后。
2. 取首行 `lot` 的前 8 位为 `batch_no`。例如 `26/11/01ABC` 对应 `26/11/01`，索引统一保存为 `2026-11-01`。最新记录缺少批次时不回退到旧记录。
3. [追溯匹配](../../../../src/quality_trace_domain/core/history/evaporation.py)只保留来源实际出现、且自身最新批次与 Sheet 批次一致的 12 位 Glass。两半批次冲突时保留可核实的一半。不能用入库 Lot、预警日期或另一半的批次代替缺失证据。

IQC 寿命巡检发布预警后刷新索引。默认覆盖截至参考日的 365 个自然日，`timekey` 从首日的 `YYYYMMDD` 起，到末日次日之前。此窗口决定能查到哪些批次，API 的历史日期参数只筛选事件。也可以[单独同步](../../../../tools/sync_iqc_batches.py)，省略产品时覆盖全部启用产品。

```powershell
python -m tools.sync_iqc_batches --product Z517
```

可用 `--start` 和 `--end` 指定包含两端的日期。每次按产品替换自动索引，缩短窗口会缩小覆盖范围。空结果保留该产品上次发布，禁止用更早的截止日覆盖新版。单次读取超过 50 万行会中止发布。自动同步只更新 Glass 到批次的关系，保留手工发布的整份产品索引。验证见[批次关联测试](../../../../tests/unit/test_quality_trace_batches.py)。

### 手工发布完整映射

维护人员用[发布工具](../../../../tools/publish_iqc_trace.py)读取已核验的 UTF-8 CSV。Glass 表必须包含 `product,glass_id,batch`，材料表包含 `product,batch,material`。批次支持 `YY/MM/DD`、`YYYY/M/D`、`YYYYMMDD` 或 ISO 日期。先核对业务批次含义，再统一成日期键。

```powershell
python -m tools.publish_iqc_trace --product Z517 --glass glass.csv --materials materials.csv
```

**该命令按产品原子替换完整索引** `data/iqc_domain/trace/<product>.json`。省略材料表将只发布 Glass 关系，原材料映射不会保留。查询不会自动补建索引。详见[索引与发布物读取](../../../../src/iqc_domain/infrastructure/trace/index.py)和[关联证据](../../../../src/iqc_domain/core/trace/evidence.py)。
