# Inline Domain · Infrastructure 架构规范

> **范围**: [`src/inline_domain/infrastructure/`](../../../../src/inline_domain/infrastructure/)
> **最后更新**: 2026-08-13（段1重构定稿）
> **边界补充**: 2026-10-10，日期排除迁移至基础设施输出，见 [日期排除规则](rules-inline-date-exclusion.md)。
> **关联**: [ADR-0012](../../../../docs/ADR/0012-shared-inline-measurement-snapshot.md) · [overview-inline.md](overview-inline.md)

---

## 1. 分层总览

```
┌────────────────────────────────────────────────────────────┐
│ Application（spc / ctq / monitor / aoi_tt / aoi_rs service）          │
│   各自持有本模块 port，repository↔service 1:1                 │
├────────────────────────────────────────────────────────────┤
│ Infrastructure                                              │
│  shared/             共享测量能力（唯一数据源入口，原 measurement/）            │
│  spc/                SPC 薄投影（data_type_filter="SPC"）     │
│  ctq/                CTQ 薄投影（data_type_filter="CTQ"）     │
│  aoi_tt/             AOI_TT 投影（站点后缀归类）             │
│  monitor/            monitor 门面 + 报废适配器                │
│  aoi_rs/             独立链路（不在共享体系内）                │
├────────────────────────────────────────────────────────────┤
│ 装配：src/inline_domain/composition.py（唯一组合根）          │
└────────────────────────────────────────────────────────────┘
```

**核心原则**：spc / ctq / aoi_tt / monitor 是**平行业务模块**。任何可复用的取数与
制备逻辑只允许归属 `shared/`；业务模块的 repository 只做投影与门面，不承载
跨模块共享逻辑。

---

## 2. shared/ —— 共享测量能力（原 `measurement/`）

| 文件 | 职责 | 对外接口 |
|---|---|---|
| `measurement_data_loader.py` | 三厂测量 DAO：一次参数化 UNION ALL（ARRAY/OLED/TP）+ 产品字典 join，产品/时间过滤下推 SQL | `load_raw_measurements(db, start, end, prod)` |
| `measurement_metadata_loader.py` | 参数元数据 DAO：白名单目录 `eda.IMP_SPC_TZBJX`、规格表 `mdw.dwd_imp_dv_param_spec` | `InlineMeasurementMetadataRepository`（实现 `MeasurementMetadataPort`） |
| `measurement_snapshot_repository.py` | 产品级原始 Parquet 快照：默认滚动窗口及可配置产品历史保留起点（§2.1）、TTL 统一配置于 `config/global.yaml` 的 `application.cache_ttl_hours`、策略版本、原子写、进程内锁、失败降级 | `InlineMeasurementSnapshotRepository`（实现 `MeasurementSnapshotPort`） |
| `main_process_history_repository.py` | 主制程 OUT 履历 DAO（6 条 factory×route SQL） | `InlineMainProcessHistoryRepository`（实现 `MainProcessHistoryPort`） |
| `main_process_trace.py` | 主制程追溯**纯函数**（路由 + 最近前序匹配，零 I/O） | `attach_main_process_spec` / `apply_main_process_history` |
| `measurement_preprocessor.py` | 排除参数关键字过滤（`LOSS`），纯函数 | `filter_excluded_param_names` |
| `measurement_preparation.py` | **共享制备管线**（见 §3）+ 规格线查询与 YAML 覆盖 | `InlineMeasurementPreparationRepository`（实现 `MeasurementPreparationPort`） |
| `date_exclusion.py` | 显示日期与厂别排除；仓储对外输出过滤副本，Particle Size 聚合前拆分允许窗口 | `apply_inline_date_exclusion` / `exclude_inline_factory_dates` / `inline_report_windows` |

快照稳定字段超集：`factory, prod_code, start_time, sheet_id, lot_id, step_id,
param_name, site_name, unit_id, param_value`。**任何派生规则不回写原始快照。**

### 2.1 共享测量快照保留起点

2026-11-13 确认：共享测量默认从请求结束日第三个前序自然月的月初保留；
`config/domain/inline_domain/shared.yaml` 的 `measurement_snapshots.retain_from` 可按产品
配置固定源日期（严格 `YYYY-MM-DD` 字符串）。当前 Z553 配置为 `2026-05-01`。
实际起点取默认滚动起点与配置日期的较早者，因此配置只扩展保留范围，不缩短历史请求窗口。
未配置的产品和独立 AOI_RS 快照继续使用默认滚动规则。

同一个起点用于 TTL 覆盖判断、全量查询、增量回读下界、合并裁剪、发布的
`covered_from` 和失败回退的覆盖检查。跨月、跨年不会前移固定保留日期；
覆盖缺失或强刷时从该起点重取。普通增量仍只替换回读区间，保留更早旧行；
强刷仍以数据库返回值替换完整保留窗口，不把旧事实当作新查询结果。

此规则作用于 SPC、CTQ、AOI_TT、Monitor 共享的原始测量文件，不改变报表显示窗口、
日期前推、排除规则或独立吞吐量快照。实现入口为
`snapshot_window.py::inline_measurement_snapshot_window_start`；验证见
`tests/unit/inline_domain/infrastructure/measurement/test_measurement_retention.py`。

---

## 3. 共享制备管线（measurement_preparation.py）

`InlineMeasurementPreparationRepository` 组合 snapshot / metadata / history 三 port，
对外两方法：

- `get_prepared_measurements(config: SpcQueryConfig, force_refresh=False)`
- `get_spec_limits(prod_code)`（DB 规格 + `config/domain/inline_domain/shared.yaml` 的
  `spec_overrides_by_product` 三重匹配覆盖）

### 3.1 管线顺序（行为契约，变更视为口径变更）

```
日期前推、报表截止和厂别日期排除（快照输出；原始落盘不排除）
  → 制备入口日期排除（先统一为 sheet_start_time，支持注入端口）
  → 清洗（类型 coercion、dropna）
  → 排除参数过滤（LOSS 关键字）
  → 按 sheet_start_time 稳定升序排序去重（prod/step/param/sheet/site 五键 keep="last"，同时间保留输入末条）
  → 按站点后缀识别 AOI_TT，其他站点匹配目录类型 → 按所请求的业务类型投影
  → 异常点过滤与保留点位偏移（resources/inline_domain/spc/spc_outlier_filters.xlsx）
  → 时间窗口 [start, end+1d) + factory/step_id/param_name 维度过滤
  → 主制程追溯（attach_main_process_spec → 履历查询 → apply_main_process_history）
```

**保序约束**：

1. 排除参数过滤在 data_type 过滤**之前** → 所有类型的数据都剔 LOSS。
2. 异常点过滤在 data_type 过滤**之后** → monitor 传 `ALL` 时规则作用于 AOI 行。
3. 目录为空时仅能识别 AOI_TT 站点。兼容调用方传入 `None` 时，其余站点标为 `UNKNOWN`。正式数据源读取失败时抛出错误。

### 3.2 异常值过滤规则

- `prod_col` 为空或 `ALL` 时适用于全部产品；填写产品编码时只作用于该产品。
- 同时填写 `step_col + param_col` 时为参数级规则，按
  `param_value <= lower_col` 或 `param_value >= upper_col` 剔除；至少一个边界必须是有效数值。
- 只填写 `step_col`、将 `param_col` 留空时为整站规则：无条件剔除该步骤下的全部参数，
  `lower_col` 与 `upper_col` 不需要填写。
- 配置文件为企业加密格式时先通过 `fr-file-decryption` 解密，再即时读取；临时明文写入
  `output/decrypted_files/` 并在读取后清理。文件缺失、解密失败、读取失败或必需表头缺失均
  抛出 `OutlierFilterConfigurationError`，不得跳过过滤继续生成报表。

### 3.3 data_type 分类

`core/aoi_tt/stations.aoi_tt_station_mask` 判定 AOI_TT 站点。共享制备层对其他站点使用参数目录类型，见 [分类规则](../spc/data-flow-spc.md#23-匹配参数白名单与-spc-分类)。

---

## 4. 业务模块（平行薄投影）

| 模块 | Repository | 投影口径 |
|---|---|---|
| spc | `spc/repository.py` | 通用测量委托制备 port，应用层固定 `data_type_filter="SPC"`。Z622 的 ARRAY 专用 PDS 来源见 [ADR-0045](../../../../docs/ADR/0045-z622-spc-pds-source.md) |
| ctq | `ctq/repository.py` | 委托制备 port，`data_type_filter="CTQ"` 在 repository 注入 |
| aoi_tt | `aoi_tt/repository.py` | 按站点后缀从共享快照投影量测，保留 Lot；规格 DAO 独立提供 USL/UCL |
| monitor | `monitor/repository.py`（门面）+ `monitor/scrap_repository.py`（报废） | 制备 port 传 `data_type_filter="ALL"`；报废读 `resources/inline_domain/scrap_sheets.xlsx`（全产品单文件）+ `config/domain/inline_domain.yaml → monitor.scrap_factory_mapping` 厂别推断，伪装为 OOC 行 |
| aoi_rs | `aoi_rs/repository.py`、`aoi_rs/data_loader.py` | 独立读取明细、过站量和规格，管理产品级快照 |

monitor 的量测类型 `AOI` 与 AOI_TT 共享站点归类。两者继续维护各自的去重粒度和统计口径。

---

## 5. 应用层共享缓存（application/shared/decorated_features.py）

修饰规则（`core/shared/oos_decoration.py`）与特征计算是共享领域逻辑；
模块间唯一差异是**修饰口径（scope）**。应用层统一入口为
`application/shared/decorated_data.py::prepare_decorated_data(scope=...)`
（scope → 工作簿文件名映射；spc/ctq 的独立 wrapper 已删除）：

```python
# ttl 统一由 config/global.yaml 的 application.cache_ttl_hours 配置
@st.cache_data(show_spinner=False, max_entries=32,
               ttl=ConfigLoader.get_cache_ttl_seconds())
def fetch_decorated_features(_features_source, prod_code, scope,
                             start_date, end_date, snapshot_signature="") -> dict
```

- scope：`spc` → `resources/inline_domain/spc/spc_oos_decoration.xlsx`；`ctq` →
  `resources/inline_domain/ctq/ctq_oos_decoration.xlsx`；`none` → 免修饰（monitor 的 AOI 行）。
- 缓存 key 含时间窗口：窗口一致时跨模块命中同一条目（一致性由此保证）。
- 审计文件落盘语义：缓存 miss 时写一次，命中不重写；
  **操作契约：手工编辑修饰工作簿后须在页面点「刷新缓存」生效**。
- 返回值只含原生结构（ADR-0001）；ViewModel 在缓存外组装；
  payload 不再透传修饰前数据（original_* 已随 CPK 单轨移除）。
- monitor 按 data_type 分组路由：SPC→spc、CTQ→ctq（D2）、AOI→none（D3）。
- 强刷链路：三个页面的 `funcs_to_clear` 均登记该函数。

修饰算法在 `core/shared/` 单一来源，工作簿读写则由
`infrastructure/shared/alert_ledger_repository.py` 负责，
`application/shared/oos_decoration_service.py` 编排两者：

- `oos_decoration.py`：纯三态引擎（Delete 删除 / True 截断 / False 释放），
  键列可参数化（`key_columns`，默认为 SPC/CTQ 的
  `[prod_code, step_id, param_name, sheet_id]`）；
- `auto_decoration.py`：无工作簿截断（`auto_clip_over_spec` /
  `clip_over_spec_column`）与三态应用（`apply_tri_state_decoration`），
  margin 与稳定哈希复用引擎常量。

aoi 模块的对齐（2026-08-14 起）：aoi_tt / aoi_rs 各有修饰工作簿
（`resources/inline_domain/aoi_tt/aoi_tt_oos_decoration.xlsx` /
`resources/inline_domain/aoi_rs/aoi_rs_oos_decoration.xlsx`，每产品一个 sheet），默认行为 = 自动截断
（向后兼容），用户可置 flag=False 释放真实值或 Delete 删除；
两个模块均以 `chart_kind`（lot/sheet）+ `point_id` 区分图点。OOS 和 OOC 的唯一决定来源是产品明细行的 `flag`。由 [AOI 明细合并](../../../../src/inline_domain/core/shared/aoi_ledger.py)保留历史决定，[刷新回执](../../../../src/inline_domain/infrastructure/shared/aoi_refresh.py)单独保存技术元数据。见 [AOI 明细页与行内决定](rules-inline-alert-decoration.md#inline-明细页与行内决定)。
修饰均在 service 层完成，section 层只消费修饰后数据渲染。

---

## 6. 装配（composition.py）

唯一组合根。构建链：
`build_raw_measurement_repository` → `build_measurement_preparation_repository`
→ `build_spc_repository` / `build_ctq_repository` / `build_monitor_repository`
（= spc 投影 + scrap 适配器）/ `build_aoi_tt_repository`（快照 + metadata，无 history）。
页面经工厂注入（如 `partial(build_monitor_repository, db_manager)`），
application 层不得 import infrastructure。

---

## 7. 测试边界

- 特征化安全网：`tests/unit/inline_domain/test_pipeline_characterization.py`
  （锁定制备顺序的可观察结果、规格覆盖、scrap 契约、monitor 聚合口径）。
- 全量基线：7 个与本域无关的既有失败（加密 xlsx 诊断 ×3、Yield 配置 ×2、
  Code selector ×2）。
