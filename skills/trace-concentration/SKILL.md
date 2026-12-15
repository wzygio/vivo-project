---
name: trace-concentration
description: 按指定 Sheet 或入库超规选片排查过货集中性，比较 SPC 周度及同周腔室能力、AOI_TT 与 AOI_RS 日均缺陷数、Q-Time 关联批次日度规格占用率，输出分组 JSON 和离线图文报告。用于寻找未触发常规预警的聚集线索。
---

# 过货集中性分析

使用 Python 3.11+ 标准库。从本目录运行。访问服务需要调用环境提供配套的 `VIVO_TRACE_API_URL` 和 `VIVO_TRACE_API_KEY`，地址为可信 API 根地址。不要把密钥放进命令、日志或报告。

- 用户给了片号时重复传入 `--sheet-id`。省略产品、模块或厂别时查询该维度的全部启用范围。建议先限定模块与厂别。
- 用户要求从入库超规追溯时用 `--from-yield`。可选 `--kind lot|trend`、`--start-date`、`--end-date`、`--defect-group` 只筛选入库来源。按产品合并入库分页中的选片，未取得选片时不发集中性请求。只有 Lot 时请先通过入库记录核对片号。
- 每个产品一次最多 1,000 个不同的 11 位 Sheet。不要拆批后合并结论，拆批会改变分组占比和比较基准。

```sh
python scripts/query.py --product Z517 --sheet-id L3Z66900T19 --sheet-id L3Z66900T20 --module SPC --factory ARRAY --output report-spc
python scripts/query.py --from-yield --kind trend --module AOI_RS --factory OLED --output report-rs
python scripts/draw_report.py report-rs/concentration.json redrawn.html
```

输出目录必须尚未使用。打开 `report.html` 查看双轴图与明细，`concentration.json` 可复绘。也可直接用报表下载的同格式 JSON 离线绘图。退出码 0 表示完成，2 表示已生成部分结果，1 表示执行失败。

汇报时先说明产品、厂别、查询覆盖和关联片数，再列出集中组的站点、参数、分组、过货占比、指标与其他组加权均值。区分覆盖不完整、无匹配、证据不足和未见集中。SPC 腔室按周分别比较，缺失腔室不参与。Q-Time 使用片号前 9 位关联所有子批，仅支持批次线索。集中性用于筛选核查对象，不能据此认定根因、单片超规或产品合格。
