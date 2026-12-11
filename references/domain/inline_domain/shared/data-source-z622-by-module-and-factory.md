# Z622 取数表（按模块与厂别）

| 模块 | ARRAY | OLED | TP |
|---|---|---|---|
| SPC | `eda.array_pds_result_t` | `eda.spc_tzbjx_oled` | `eda.spc_tzbjx_tsp` |
| CTQ | `eda.array_pds_result_t` | `eda.spc_tzbjx_oled` | `eda.spc_tzbjx_tsp` |
| AOI_TT | `eda.array_pds_result_t` | `eda.spc_tzbjx_oled` | `eda.spc_tzbjx_tsp` |
| AOI_RS | `eda.spc_tzbjx_rs_array`<br>`eda.spot_eda_array_view_sht_v` | `eda.spc_tzbjx_rs_oled`<br>`eda.spot_eda_oled_view_gls_v` | `eda.spc_tzbjx_rs_tsp`<br>`eda.spot_eda_tp_view_gls_v` |
| Monitor（实时取数） | `eda.array_pds_result_t`<br>`eda.spc_tzbjx_rs_array`<br>`eda.spot_eda_array_view_sht_v` | `eda.spc_tzbjx_oled`<br>`eda.spc_tzbjx_rs_oled`<br>`eda.spot_eda_oled_view_gls_v` | `eda.spc_tzbjx_tsp`<br>`eda.spc_tzbjx_rs_tsp`<br>`eda.spot_eda_tp_view_gls_v` |

## 取数条件

- **共享量测（SPC、CTQ、AOI_TT）**按厂别、站点和参数完整匹配 `Z622监控站点参数.xlsx` 的 `monitoring` 工作表。**在 Z622 的 Inline 取数链路中，`spc.z622_pds.lot_ids` 批次白名单仅用于 ARRAY 的 `eda.array_pds_result_t` 分支。** 该分支按 `glass_start_time` 从源时间 2026-10-01 起读取，以 Glass ID 前九位匹配 `L3ZB6BE03`、`L3ZB6BE04`，并用该前缀填入 Lot ID。OLED 和 TP 的标准量测按快照请求的源日期读取，保留源记录的 Lot ID。两厂常规站点通过 `mdw.dwr_mes_productspec` 将 `product_spec` 映射为 Z622，OLED `2120A` 通过 `eda.IMP_SPC_TZBJX_MQC` 按 PPID 确定产品。首次加载、增量更新和强刷共用该取数逻辑。 [三厂取数规则](../spc/data-flow-spc.md#21-获取三厂测量数据与共享快照) · [ARRAY 批次配置](../../../../config/domain/inline_domain/spc.yaml)
- **AOI_RS** 单元格内第一项为 RS 明细，第二项为过货视图。两者都通过 `mdw.dwr_mes_productspec` 将 `product_spec` 映射为 Z622。 [AOI_RS 数据源](../aoi_rs/data-source-aoi-rs.md)
- **规格**方面，SPC、CTQ、AOI_TT 共用 `mdw.dwd_imp_dv_param_spec` 的 Z622 规格。AOI_RS 使用 `mdw.dwd_imp_rs_code_xishu_fo_tzsbjx`。 [量测规格读取](../../../../src/inline_domain/infrastructure/shared/measurement_metadata_loader.py) · [RS 规格读取](../../../../src/inline_domain/infrastructure/aoi_rs/data_loader.py)
- **Monitor** 实时取数按 SPC、CTQ、AOI_TT 或 AOI_RS 的业务范围调用对应读取入口。周度 CPK/CPM 离线汇总读取本地量测及规格快照。 [实时取数入口](../../../../src/inline_domain/composition.py) · [本地快照](data-source-spc-snapshots.md)
