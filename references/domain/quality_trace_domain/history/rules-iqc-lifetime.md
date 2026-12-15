# IQC 寿命规格追溯

[趋势与批次关联](rules-trend-history.md) · [寿命规格点决定](../../../../docs/ADR/0048-iqc-lifetime-specification-alerts.md)

查询输入片所在蒸镀批次是否存在寿命规格预警。模块为 `IQC_LIFETIME`，因子为 `IQC-LIFETIME`。按 OLED 蒸镀批次关联，使用统一 API Key 即可。

## 关联链

1. 将 Sheet 拆为两个候选 Glass，按[批次映射规则](rules-trend-history.md#iqc-共用的批次映射)逐个核实所属蒸镀批次。
2. 核对寿命预警发布状态及产品范围。产品必须出现在该记录的产品清单中，标准化后的蒸镀批次必须与目标 Glass 一致。
3. 规格点数值严格低于判定阈值才归入正式事件。沿用发布物中各画面和指标的判定，不在查询时重新拟合寿命曲线。

## 输出边界

`period` 使用蒸镀批次日，`parameter` 标示测试画面和指标，`evidence` 给出规格小时数、取值方式、规格点数值与阈值。输出仅列有证据的 Glass 和原 Sheet。样品身份用于内部区分事件，不在追溯结果中公开。

同一批次的不同画面或指标可生成多条事件。命中说明该片与异常批次有关，不能推断该片本身做过对应寿命测试。当前寿命发布读取器不提供连续历史窗口，`windows=[]` 不代表期间完整。

实现见[寿命与材料关联](../../../../src/iqc_domain/core/trace/evidence.py)，验证见[批次冲突和匿名边界测试](../../../../tests/unit/test_quality_trace_history.py)。
