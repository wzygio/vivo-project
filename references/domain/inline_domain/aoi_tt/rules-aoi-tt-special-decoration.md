# AOI_TT 的 Sheet 专用修饰与 Sheet/Lot 预警

2026-12-14 核验。**Sheet 与 Lot 分别预警，专用数值修饰只作用于 Sheet。** 两类预警使用修饰前的 Total 明细。报表曲线使用修饰后的单片，因此 By Lot 图上的均值可能与预警明细不同。

## 1. 独立配置

`config/domain/inline_domain/aoi_tt.yaml`：

```yaml
aoi_tt:
  special_decoration:
    enabled: true
    factories:
      - "OLED"
    start_date: "2026-09-21"
    end_date: "today"
    sheet_threshold_ratio: 0.5
    sheet_replacement_ratio: 0.25
```

配置独立于 `aoi_rs.special_decoration`。未配置 `enabled` 时关闭；启用后省略厂别默认 OLED，空厂别列表也关闭。厂别去除首尾空白并忽略大小写。日期为报表显示日期，首尾包含，结束日覆盖全天；省略时默认 2026-09-21 至服务器当日。非法配置结构、非布尔开关、非法厂别列表、无效日期及反向日期区间报错。

`sheet_threshold_ratio` 默认 0.5，`sheet_replacement_ratio` 默认 0.25。两项必须是有限非负数，拒绝布尔值、字符串、空值、负数及非有限数。修改任一配置不影响 AOI_RS。

## 2. Sheet 与 Lot 的预警判定

日期排除和复测去重完成后，[预警点生成器](../../../../src/inline_domain/core/aoi_tt/alert_points.py)按下表构造两类对象。S/M/L/H 粒径明细不参与判定。

| 对象 | `chart_kind` | `point_id` | 判定值 `tt_qty` | 归期时间 `start_time` |
|---|---|---|---|---|
| By Sheet | `sheet` | `sheet_id`（含 Glass ID） | 该片 TT 数量 | 单片检测时间 |
| By Lot | `lot` | `lot_id` | 该批 TT 总数 ÷ 去重检测片数 | 该批首次检测时间 |

批均值按产品、厂别、站点、TT 名称和 Lot 分组计算，分母取 TT 测量明细中的去重 Sheet/Glass，包含零缺陷片。缺少有效 Lot ID 的单片仍可独立预警。两类对象使用同一产品、站点和 TT 名称的 USL/UCL，直接比较未取整的数值。

- [OOS 超规](../../../../src/inline_domain/core/aoi_tt/aoi_tt_decoration.py)要求数值严格大于 USL。缺少 USL 时不生成 OOS。
- [OOC 超控](../../../../src/inline_domain/core/shared/ooc_decoration.py)要求数值严格大于 UCL，并排除同一对象已超 USL 的情况。缺少 USL 时只比较 UCL，缺少 UCL 时不生成 OOC。

例如，同批两片的 TT 数量为 4 和 6，USL 为 5，UCL 为 3。两片分别进入 OOC 和 OOS。该批均值恰好为 5，进入 Lot OOC。单片超规不会自动使整批超规。

### 2.1 台账、人工决定与发布

[全局资源配置](../../../../config/global.yaml)中的 `aoi_tt_oos_decoration` 和 `aoi_tt_ooc_decoration` 分别指向 `aoi_tt_oos_decoration.xlsx` 和 `aoi_tt_ooc_decoration.xlsx`。每本工作簿内 Sheet 与 Lot 共用产品明细页，直接在对应行维护 `flag`。业务键为 `prod_code + step_id + tt_name + chart_kind + point_id`。

旧表缺少 `chart_kind` 和 `point_id` 时，按 `sheet_id` 还原 Sheet 身份。即使记录附带所属批次，也不生成 Lot 决策。下次刷新从原始测量计算批次点，沿用旧单片决定。仅首次建键时初始化，当前默认 `True`。重算和重新命中均保留行内决定。暂未命中的键保留在明细页，退出当期预警。详见 [AOI 明细页与行内决定](../shared/rules-inline-alert-decoration.md#aoi-明细页与行内决定)。

Lot 的 `False` 允许发布该批记录，`True` 和 `Delete` 均不发布。三者都不改变批内单片的数值或决定。单片 OOS 的修饰见下节。TT 沿用自己的检测片分母和 UCL 修饰规则，未引入 [AOI_RS 的 Lot 归零](../aoi_rs/rules-aoi-rs-special-decoration.md)。

报表及全指标看板的“AOI_TT Sheet/Lot 超规”行显示上一完整 ISO 周内有效 `flag=False` 的 OOS 记录。旧“AOI_TT 单片异常”显示配置继续生效。巡检分别发布 OOS 和 OOC，API 以 `sheet` 或 `lot` 返回对象类型和对应编号。历史预警明细可列出两类对象，报警片数只计 Sheet。完整链路见 [AOI_TT 数据流](data-flow-aoi-tt.md#52-sheet-与-lot-预警)。

## 3. Sheet 专用修饰顺序

1. 基础设施先完成显示日期映射、厂别日期排除与单片复测选择，不修改原始快照。
2. 应用层生成上述预警明细。对单片执行数值修饰时，只匹配 OOS 台账中 `chart_kind=sheet` 的决定。
3. 对命中厂别及 `start_time` 显示日期窗口的 Total 单片，以 `(step_id, tt_name)` 匹配 UCL。严格满足 `tt_qty > sheet_threshold_ratio × UCL` 时，将数量修饰为 `[0, sheet_replacement_ratio × UCL]` 内的稳定整数哈希值。等于阈值时保留原值。
4. 哈希种子为产品、厂别、站点、TT 名称、Sheet/Glass ID，不依赖行顺序、当前数量、查询窗口或缓存。SHA-256 的稳定比例乘以配置上限后向下取整，保证遵循 [ADR-0025](../../../../docs/ADR/0025-aoi-tt-stable-particle-size-generation.md) 的整数数量契约，同时不会因四舍五入越过小数上限。UCL 为 0 时，命中的正值归零；缺失、负数、无穷或无法解析的 UCL 不执行专用数值修饰，也不回退 USL。
5. `Delete` 删除单片，`False` 保留当前数量，`True` / 无决策允许自动修饰；参数名称豁免阻止数值修饰，Delete 仍优先。匹配单片时使用 `point_id` 对应的 Sheet/Glass ID。厂别参与哈希计算。
6. 关闭专用规则、未选厂别及窗口外记录沿用常规 UCL 三态修饰：超过 UCL 的数量稳定落在其 85%～95% 区间。
7. Total 修饰完成后才生成或组合 Particle Size；趋势、By Lot、By Sheet、周度报告及趋势预警消费同一份修饰后明细。默认生成粒径使用修饰后 Total；真实粒径模式继续使用其独立缺陷计数，不按 Total 比例缩放。检测片数继续采用 TT 测量自身的去重 Sheet 口径。

## 4. 调用与缓存

纯 Core 入口为 `aoi_tt_decoration.apply_aoi_tt_decoration()`，专用数值规则位于 `aoi_tt_special_decoration.py`，无数据库或配置读取。`prepare_aoi_tt_decoration()` 负责决策编排，`AoiTtReportService.get_aoi_tt_report_data()` 读取独立配置并传入缓存函数。

报表缓存键包含预警口径版本 `TT_ALERT_POLICY_VERSION`、修饰规则版本、生效厂别、解析后的日期元组和比例元组。配置变更或 `today` 跨天后无需等待 TTL 重建。缓存只存原生 DataFrame payload，ViewModel 在缓存外构建。页面继续通过现有应用服务入口加载，不在页面重复执行修饰或暴露内部配置。

## 5. 验证

- [预警点测试](../../../../tests/unit/inline_domain/core/aoi_tt/test_tt_alert_points.py)覆盖批均值、限值边界、粒径隔离及批次决定对单片的影响。
- [台账集成测试](../../../../tests/integration/test_tt_lot_alerts.py)覆盖旧表读取、同编号 Sheet/Lot 独立决策、发布筛选与报警片数。

- `tests/unit/test_aoi_tt_special_config.py`：独立配置、默认值、非法比例与日期解析。
- `tests/unit/inline_domain/core/aoi_tt/test_aoi_tt_special_decoration.py`：严格阈值、整数哈希范围、稳定性、厂别与日期首尾、三态与豁免、无效及零 UCL。
- `tests/unit/inline_domain/application/aoi_tt/test_aoi_tt_service.py`：配置文件变化使缓存失效，报表消费修饰后 Total。
- 既有 TT Core/Application/Page/Chart 测试继续覆盖常规 UCL 修饰、粒径、图表和空数据行为。
