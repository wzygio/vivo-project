# IQC 蒸镀材料 NG 追溯

[趋势与批次关联](rules-trend-history.md) · [蒸镀材料来源约定](../../../../docs/ADR/0029-iqc-evaporation-source-contract.md)

查询输入片所在蒸镀批次涉及的物料是否有 NG 检验记录。模块为 `IQC_MATERIAL`，因子为 `IQC-MATERIAL`。按 OLED 蒸镀批次关联，使用统一 API Key 即可。

## 如何区分线索与实耗命中

先按[批次映射规则](rules-trend-history.md#iqc-共用的批次映射)核实 Glass 与蒸镀批次，再查批次的物料清单和该产品的公开检验记录。IQC 结果或 COA 结果至少一项为 NG 才会产生候选事件。

| 已有证据 | 返回与解释 |
| --- | --- |
| 缺少批次或材料映射 | 报告覆盖缺口，不凭日期接近补齐关系 |
| 批次涉及同一物料号，缺少一致的实耗及检验唯一键 | `clue` 线索，计入事件数，不计入命中 ID 数 |
| 实耗批、检验唯一键、时间、工厂全部对应 | `official` 正式关联，可计入命中 ID 数 |

**当前公开检验表缺少检验单和来料批唯一键，材料关联最多只能作为线索。** 相同料号可能有多个来料批，不能写成“该片使用了这批不合格材料”。

## 正式关联所需证据

实耗映射需要 `consumed_lot`、`wms_lot`、`inspection_id`、`inspection_time`、`loaded_at`、`request_date`、`factory`。实耗批必须等于来料批，报检时间不晚于检验时间，检验时间不晚于上料时间，且上料日期与蒸镀批次日一致。异常检验行自身也要有匹配的检验单、来料批、工厂、报检及检验时间。

日期窗口按检验时间 `occurred_at` 筛选。输出物料号、特性项目、具体 NG 项、匹配 Glass 和原 Sheet。`material_unverified` 表示实耗证据不完整。不得把线索并入正式关联统计。

实现见[材料证据核验](../../../../src/iqc_domain/core/trace/evidence.py)，验证见[线索与正式命中测试](../../../../tests/unit/test_quality_trace_history.py)。
