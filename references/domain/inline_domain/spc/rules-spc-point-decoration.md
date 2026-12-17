# SPC 超规片与点位修饰规则

核验日期为 2026-12-11。本文负责 SPC 超规片判定、人工修饰决策、传统与专用点位修饰，以及它们与预警过滤的关系。能力公式见 [Cpk/Cpm 计算规则](rules-spc-cpk&cpm.md)，页面预警筛选见 [SPC 数据流](data-flow-spc.md#54-组装全产品能力与单片预警)。

## 1. 配置与执行顺序

配置入口为 `config/domain/inline_domain/spc.yaml`。核验时配置为 `central_fraction: 0.5`（中央50%），计算始终服从实际配置：

```yaml
spc:
  point_decoration:
    enabled: true
    central_fraction: 0.5
    start_date: "2026-10-05"
    end_date: "today"
    exempt_param_name_contains:
      - "PPA"
```

`enabled: false` 或旧配置没有该节时沿用传统 OOS 点位修饰。`central_fraction` 必须在 `(0, 1]` 内；日期必须为有效 `YYYY-MM-DD`，结束日期也支持 `today`。首尾日期均包含，结束日覆盖全天；`today` 按服务器当日解析。非法配置报错，不静默切回旧模式。

按点位的 `sheet_start_time`（报表显示时间）判定专用窗口。先执行基础设施[日期排除](../shared/rules-inline-date-exclusion.md)、清洗、去重和异常点规则，再计算修饰前特征与异常事实，随后串行执行两个修饰阶段：

```text
原始点位 → 传统 OOS 修饰 → SPC 专用中央区间修饰 → 重算 Sheet 特征 → CPK/CPM
```

第一阶段在全部允许参与报表的日期内，将符合修饰条件且越过原 USL/LSL 的点移入已有规格限内。第二阶段以第一阶段的输出为输入，只处理配置日期内仍越过目标限的点。双边规格使用中央区间，单边规格按第 2 节向规格内收缩已有的一侧。窗口外或专用规则关闭时只执行第一阶段。两个阶段共用自动修饰豁免和人工决策。

### 1.1 超规片判定与明细

先对修饰前点位计算 Sheet 特征，再按原规格判断超规。以下比较均为严格不等式，恰好等于规格限不算超规：

| 修饰前 Sheet 特征 | `oos_type` |
|---|---|
| 仅 `sheet_max > usl` | `USL` |
| 仅 `sheet_min < lsl` | `LSL` |
| 两者同时成立 | `USL/LSL` |

`sheet_mean` 不作为单片 OOS 的判定条件。缺失规格侧不触发对应超规。2026-11-03 起，单边规格也可参与修饰，但仍须满足第 2 节的有限、正跨度条件；缺失侧不会被补成实际规格线。

超规明细保留修饰前的 `sheet_max`、`sheet_min`、`sheet_mean`、规格和超规类型，并附上修饰决策。点位修饰完成后另行重算报表 Sheet 特征，不将异常明细改成修饰后的正常值。因此，明细仍记载超规与图表点位已修饰可以同时成立。

### 1.2 人工决策与工作簿

工作簿位置由 `config/global.yaml` 的 `resources.inline_domain.files.spc_oos_decoration` 配置，经现有资源解析器读取；核验时为 `resources/inline_domain/spc/spc_oos_decoration.xlsx`。工作簿内：

- 产品同名 sheet（如 `M678`）是自动生成的超规明细及有效 `flag`。
- 产品行内 `flag` 是唯一人工决定。旧版 `<产品>__flags` 在迁移时按业务键合并并移除，缺少当前明细的行以 `is_current=False` 留档。
- `__refresh_meta__` 保存刷新元数据。通用明细刷新与台账持久化规则见 [Sheet OOS 机制](../shared/rules-inline-alert-decoration.md)。

人工决策按 `prod_code + step_id + param_name + sheet_id` 四列匹配，该组合下全部点位共用一个决策；`factory`、时间和点位名称不参与决策键。决策直接关联点位，不要求该组合当前仍在超规明细中。规格则按 `prod_code + step_id + param_name` 关联。

SPC 的 `True` 允许自动修饰，`False` 保留进入修饰前的值，`Delete` 从报表点位中排除匹配的 Sheet。无匹配决策或空 flag 时默认允许修饰。同键旧决策重复时执行端取最后一条。

SPC 管理员控制台按预警类型下载整本工作簿，保留各产品的历史明细与行内决定。该下载操作不写回台账。人工决定是否允许修饰，替换值由下面的稳定哈希规则确定。

## 2. 修饰区间与动作

双边规格令 `span = USL - LSL`、`midpoint = (USL + LSL) / 2`、`r = central_fraction`，有效目标区间为：

```text
lower = midpoint - span × r / 2
upper = midpoint + span × r / 2
```

解析器省略比例时默认 `r=0.5`，保留规格跨度中间的50%，与“LSL、USL 各乘0.5”不同。例如 LSL=2、USL=10 时，`r=0.5` 目标为 `[4, 8]`；若配置为 `r=0.7` 则对应 `[3.2, 8.8]`。规格限本身仍是 2、10，不被改写。

| 条件 | 行为 |
|---|---|
| 窗口内，传统修饰后的点大于 upper | 第二阶段移入目标区间上侧：`upper - margin`。 |
| 窗口内，传统修饰后的点小于 lower | 第二阶段移入目标区间下侧：`lower + margin`。 |
| 窗口内，传统修饰后的点位于 `[lower, upper]`，含边界 | 第二阶段保留第一阶段输出。 |
| 窗口外或新规则关闭 | 只保留第一阶段传统修饰的输出。 |
| 显式 `Delete` | 排除匹配的报表点位，优先于自动修饰豁免。 |
| `flag=False` 或命中 SPC 自动修饰豁免 | 两阶段均保留点位值。 |
| `flag=True`、空值或无匹配决策，且未命中豁免 | 允许修饰。 |
| 没有有限正跨度（含双方缺失、单边零限、反向或相等双边限） | 保留原点位。 |

### 单边规格的跨度与方向

仅有 USL 时，`span = abs(USL - 0)`；仅有 LSL 时，`span = abs(LSL - 0)`。正规格限下即为该限减 0，负规格限取到零的距离，确保跨度为正。零仅用于计算跨度，不能成为缺失侧的实际边界。共享 Sheet OOS 与 SPC 传统阶段均使用该跨度，只修饰越过已有规格侧的点。

专用阶段沿用双边区间每侧的收缩量 `inset = span × (1-r) / 2`，但仅收缩实际存在的规格侧：

| 原规格 | 专用目标限 | 专用 margin 的跨度 |
|---|---|---|
| 只有 USL | `upper = USL - inset`，不设置 lower | `span × r` |
| 只有 LSL | `lower = LSL + inset`，不设置 upper | `span × r` |
| 双边 USL/LSL | 上述中央区间 | `span × r` |

例如 `r=0.5`：仅 USL=10 时，传统超上限点落入 8.5～9.5，专用阶段上侧目标为 7.5、margin 为 0.25～0.75，上侧修饰结果为 6.75～7.25；低值不会因为缺少 LSL 而被推高。仅 LSL=10 时，传统超下限点落入 10.5～11.5，专用下侧目标为 12.5，修饰结果为 12.75～13.25；高值不会被新增上限压低。原 USL/LSL 列保持原值或缺失。

此规则适用于所有走该共享修饰链路的单边参数，`2120A` 无独立豁免。双边规格跨度必须为正；单边规格限为 0、双方均缺失、含无穷限或反向双边规格时没有可用正跨度，保留原点位。

### margin 的计算

每个阶段独立计算 margin，跨度和哈希种子取该阶段的目标区间及输入测量值：

```text
span = 双边时为当前阶段目标上限 − 目标下限；单边时传统阶段为原规格到零的距离，专用阶段为该距离 × r
seed = prod_code | step_id | param_name | sheet_id | site_name | unit_id | 输入测量值 | side
digest = SHA256(seed 的 UTF-8 编码)
h = int(digest 前12位十六进制字符, 16) / 0xFFFFFFFFFFFF
margin = (0.05 + h × 0.10) × span
上侧输出 = 当前阶段的目标上限 − margin
下侧输出 = 当前阶段的目标下限 + margin
```

`seed` 各字段按代码的字符串表示以 `|` 拼接，缺失值用空字符串；`side` 为 `upper` 或 `lower`。`h` 在 `[0,1]` 内，因此 margin 为当前目标跨度的5%～15%，相同输入重复计算和打乱行顺序后结果一致。

第一阶段使用原规格跨度（单边为规格到零的距离）和原始点位值；第二阶段使用原跨度乘 `r` 和**第一阶段输出值**。若第一阶段改值，第二阶段的哈希也随之改变。margin 不取决于超规距离、标准差或 CPK/CPM；5%～15%的系数目前固定在代码中，未开放配置。

例如原规格 `[2,10]`：传统 margin 为0.4～1.2，上侧输出8.8～9.6、下侧输出2.4～3.2。中央50%为 `[4,8]`：专用 margin 为0.2～0.6，上侧输出7.4～7.8、下侧输出4.2～4.6。因此原值11先进入8.8～9.6，再以这一结果作为输入进入7.4～7.8；原值9在传统阶段保持9，只在专用阶段修饰。不改时间和原规格限，也不强制覆盖人工 False。

因此，目标区间外但原 USL/LSL 内的点也会被修饰，无须先进入 OOS 明细。只触发 OOC 的点同样可能因为越过中央区间而被修饰；这仍是按 USL/LSL 派生区间的规则，不消费 OOC 决策，也不按 UCL/LCL 截断。OOS/OOC 明细继续使用修饰前特征和原规格线判定。

## 3. Sheet 特征与能力输入

`apply_spc_point_decoration()` 返回完整修饰点位；`prepare_decorated_data()` 对同一批点位重算 `sheet_mean`、`sheet_max`、`sheet_min`。SPC 的 Sheet 特征时间窗仍为上周一至查询截止日，历史修饰点位保留用于分布图。

`SpcReportService` 使用这批修饰后特征及对应点位计算上一完整 ISO 周的 CPK/CPM。当前配置下 μ 来自重算后的 Sheet 均值等权平均，σ 来自修饰点位样本标准差；不再次按 OOS/OOC 分类筛点。能力豁免和后续能力台账替换继续执行，公式不改变，也不保证修饰后必然达标。单边点位允许修饰不改变 CPK/CPM 既有的双边规格准入条件。

## 4. 分层与缓存

ConfigLoader 解析为 `(central_fraction, start_date, resolved_end_date)` 的原生元组；Application 传给纯 Core 规则。该元组进入 SPC 报表、共享特征、Monitor SPC 计算及实时监控来源签名，避免比例、日期或 `today` 变化后复用旧数据。

规则入口：[core/spc/spc_point_decoration.py](../../../../src/inline_domain/core/spc/spc_point_decoration.py) 拥有 `SpcPointDecorationPolicy`、`apply_spc_point_decoration()` 和专用中央区间阶段，明确先执行传统截回再执行专用规则。`core/shared/oos_decoration.py` 提供通用点位规格与决策关联、布尔规范化、双边/单边跨度和稳定截回能力，不包含 SPC 日期或中央区间规则。共享和 SPC 点位规则版本进入报表、共享特征与 Monitor 来源缓存签名；更新规则触发派生结果重算，不要求改写原始测量快照。

Application 入口仍为 `application/shared/oos_decoration_service.py`、`application/shared/decorated_data.py`、`application/spc/spc_service.py`，SPC/Monitor 共用同一规则入口；`core/spc/spc_calculator.py` 继续只计算传入的最终修饰样本，不读取修饰配置。

验证入口：`test_spc_point_band.py` 覆盖传统输出作为专用 margin 哈希输入的执行顺序、中央区间、日期首尾、False/旧 Delete、无效规格、单边缺列、100%目标保留传统输出、稳定性、源数据不变，以及 Sheet 特征与 CPK/CPM 使用相同点位；`test_spc_single_sided_decoration.py` 覆盖 `2120A` 的共享与 SPC 两阶段修饰、USL/LSL 单边方向、负规格限、零跨度、人工决策、无匹配规格及特征重算；`test_spc_point_policy_cache.py` 覆盖比例、日期和规则版本变化穿透两级报表缓存及 Monitor 来源签名。

## 5. 修饰、能力豁免与预警过滤的边界

以下配置各自生效，不能用其中一项推导另一项的行为：

| 机制 | 配置或决策 | 作用 |
|---|---|---|
| SPC 点位修饰 | `spc.point_decoration` 与人工 Sheet `flag` | 决定点位是否改值，以及专用修饰的区间和日期。 |
| SPC 自动修饰参数豁免 | `spc.point_decoration.exempt_param_name_contains` | 当前为 `PPA`，按 `param_name` 不区分大小写、按普通文本包含匹配。跳过两阶段点位修饰和能力值替换。SPC OOS／OOC 继续生成异常事实，新键的 `flag` 初始化为 `False`，已有键保留行内决定，显式 `Delete` 优先。 |
| SPC 能力计算豁免 | `spc.spc_cpk.exempt_param_name_contains` | 命中参数不计算 CPK/CPM，仍保留点位、Sheet 特征和指标供查询。 |
| SPC 页面单片预警过滤 | `spc.sheet_oos_alerts.excluded_param_name_contains` | 从单片预警表及对应自动预警图排除命中参数，不修改 flag 或测量值。 |

SPC 页面先取上一 ISO 周且 `flag=False` 的异常明细，再执行独立参数预警过滤。核验时过滤项为 `PPA`，按参数名普通文本、不区分大小写匹配。因此，即使 PPA 明细的 flag=False，也不显示该单片预警；常规查询仍可查看其数据。具体页面规则见 [预警组装](data-flow-spc.md#54-组装全产品能力与单片预警)。

PPA 继续归入 SPC。自 2026-12-11 起，PPA 豁免从 Inline 共享配置迁入 SPC，关闭中央区间或窗口未生效时仍豁免传统修饰。豁免进入 SPC 派生缓存和台账刷新签名，匹配的点保留进入报表修饰之前的值。入快照前的 [测量偏差校正](data-flow-spc.md#31-校正源测量偏差) 有独立规则。CPK/CPM 计算豁免和单片预警过滤继续按各自配置执行。
