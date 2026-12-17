# Yield 预警结果发布与文件读取规则

更新日期：2026-11-17。适用：入库不良率分析看板、自动预警矩阵、矩阵预计算及异常片／Lot API。结果以文件发布并跨进程共享；同进程预警展示另复用共同的读取／筛选结果缓存。

## 1. 资源与所有权

全局资源注册表 `config/global.yaml → resources.yield_domain.files` 配置两份独立工作簿：

| 配置键 | 默认位置 | 内容 |
|---|---|---|
| `lot_oos_results` | `resources/yield_domain/sheet_lot/yield_lot_oos_results.xlsx` | Lot 超规记录 |
| `trend_alert_results` | `resources/yield_domain/mwd_trend/yield_trend_alert_results.xlsx` | Group/Code 周度趋势预警历史、判定标记及周 Lot 清单 |

路径通过 `ConfigLoader.get_domain_resource_path` 和 Yield composition 解析。迁移后的 Lot 工作簿只包含产品页，各页保存该产品的历史超规和同一行的 `flag`，以行内 `__publication` 列保存覆盖等信息。迁移后的趋势工作簿使用产品页保存历史和行内 `flag`，产品元数据页保留发布状态与覆盖区间。

`application/alert_publication.py` 调用原报表服务并协调独立发布；`application/alert_results.py` 拥有发布/读取契约、有效性和预警范围；`infrastructure/alert_result_workbooks.py` 拥有整本解析缓存和 Excel 持久化。`composition.py` 装配端口。它们是 Yield 通用预警结果职责，未新增独立计算引擎或源快照层。

## 2. 生产规则与时机

- Lot 复用 `core/sheet_lot/lot_alerts.compute_lot_oos_records`，使用报表已计算的 Lot 不良率与已读取警戒线。文件发布传入 `time_period=None`，保留所选期间内原 Lot 计算输出的全部超规；2026-11-02 起，页面、生产用例的当期返回及矩阵均只预警上一完整 ISO 周，即相对分析参考日的 `[上周一 00:00, 本周一 00:00)`。参考日通常为当前日；不能以数据最大入库日回溯或回退到更早有数据的周。当前周、上上周及未来日期不纳入当期 Lot 预警，跨年仍按周一至周日取完整七天。纯计算通过 `previous_week_as_of` 显式接收参考日；兼容的显式天数／全窗口查询保留，原 `app.components.alert_center` 保留同名导入兼容。
- 月度趋势预警暂停，历史发布仅启用 `TREND_ALERT_SCOPES=("weekly",)`。趋势用 `AlertService.get_dashboard_alert_history` 逐 ISO 周检查[相邻两周最低过货数和不良率判据](../mwd_trend/algorithm-mwd-trend.md#周度趋势预警的最低过货数)，保存各 Group／Code 的周期、当前值、前期值和命中规则。计算历史与公开时间窗口独立，迁移后默认只公开上一完整 ISO 周。外部基准报表的文本报警不进入结果。
- `monthly_full`、`weekly_full` 继续保留完整计算序列；历史趋势发布只消费 `weekly_full`。`monthly`、`weekly` 保持原最近 3 个图表周期，月度图表、修饰和图像月均门槛保持原业务口径。月标签保留原 `%Y-%m月`，兼容窗口解析不改写展示格式。仅重发某类结果时，生产用例的 `kinds` 参数限制对应分支，其他结果文件不变。
- 入库分析页先生成并发布两类预警，之后才加载 Sheet/Mapping 与图像筛选设置。Lot 和趋势分别捕获失败，一种失败不阻止另一种发布；两者所需的原有计算缓存与资源手动刷新参数保持不变。
- 来源状态正常且 Panel 输入确认为空时，Lot 发布无需读取规格表，发布为 `no_data`。有 Panel 输入时，巡检仍要求可用的 Lot 规格线。优先读显式配置的规格工作表，其次用产品型号定位。确认规格工作表缺失或为空时，Lot 发布保留失败状态并记录 `YIELD_LOT_WARNING_SHEET_MISSING`，趋势独立发布。周报用该原因标明 Lot 超规未判定。
- 发布在计算缓存外调用。计算命中内存但结果文件缺失时仍能落盘；指纹和记录内容相同则不重写，不延长旧来源的刷新时间。计算过程中配置版本变化时不发布为成功。
- Lot 发布按 `yield_domain/shared.yaml` 的 `defect_group_factory_mapping` 写入 `defect_group` 和 `factory`。三类 Array 分组归 ARRAY，OLED_Mura 归 OLED，两类 TP 分组归 TP。未知分组的厂别留空。映射纳入 Yield 策略签名，调整后由下一次成功发布更新结果。
- Yield 各子域共用 `shared.yaml` 中的 `product_overrides.<产品>.data_source.lot_ids`。预警发布记录批次范围，周报和 API 只使用当前范围对应的发布结果。范围变化后保留人工旗标，发布覆盖日期从新范围重新累计。
- 迁移后的 Lot 按「Lot + 异常 Code + 入库日期」合并。重算更新对应的明细，保留该键原有的 `flag`。超出本轮计算窗口或本轮未复现的记录继续保留。
- 管理员仍可主动提交 Flag 修改。新键首次写入时分别读取 [global.yaml](../../../../config/global.yaml) 的 `decoration.default_flags.yield_lot` 和 `decoration.default_flags.yield_trend`。自动重算保留已有决定。False 放行，True 屏蔽，Delete 排除出公开结果。
- 趋势产品页的 D 列为周次，E 列 `history_eligible` 由系统维护，F 列 `flag` 表示放行决定。筛选 E 列 TRUE、F 列 FALSE 可查看有效且已放行的记录。[产品页格式](../../../../src/yield_domain/infrastructure/trend_alert_history.py)将符合这两个条件的周趋势记录在 E、F 两列标绿。绿色只表示该行符合放行条件，实际返回还取决于查询日期、产品、厂别和公开范围。
- 迁移后的趋势发布按 `time_period` 取上一完整 ISO 周，限 `weekly`。本轮计算判定已撤回时，记录仍保存在产品页供追溯。仅剩业务键的旧记录保留原 Flag，缺少的明细留空，补齐后才纳入公开候选。
- Lot 每个产品只写一张记录表。直接编辑产品页的 `flag` 或通过预警控制台上传均可修改决定。控制台下载含一个可见的产品页及隐藏的版本页，上传按业务键只更新 `flag`，忽略对指标明细的编辑。旧版 `<产品>__flags` 模板仍可上传。
- 旧 Lot 工作簿可只读查询。发布、控制台保存或主动迁移时合并对应产品的旧页，移除独立决策页和元数据页。旧决定优先，缺少对应决定时保留明细行内的 Flag。仅有业务键和 Flag 的历史记录标记 `history_incomplete=TRUE`，缺失明细留空，仅供留档。补齐超规明细后沿用原决定。单独迁移不改变原发布时间或覆盖日期。
- Lot 和趋势下载均只提供一个可见的产品记录页，另附隐藏的决策版本。保存时在文件锁内核对该产品与该类台账的版本，其他会话已更新时要求重新下载。旧模板可以单键明确修改，多行上传只能初始化或保留已有决定。
- API从Lot发布记录取factory，发生站点与层别固定NULL，完全不依赖站点字典或旧Yield归属表。旧无厂别文件保持原报表读取兼容性，但已释放的缺厂别记录不能提供API完整结果；须正常重发。HTTP GET不迁移、不补算、不写工作簿。旧Yield归属工作表保留但不再使用。

### 周趋势的 Lot 清单与 Sheet 追溯

2026-12-14 起，趋势预警产品页增加 `lot_ids`。生成历史预警时复用同一代次的 Panel 入库记录，按产品、报表显示入库日的 ISO 年和周归组。每周所有入库 Lot 去重排序后以 JSON 字符串数组写入，每条 Group／Code 预警共用本产品同周清单。跨周入库的 Lot 可以在两周出现。保留前导零，空数组表示已核实无匹配批次，空白表示未提供清单。该列不参与预警业务键和放行决定。

Sheet 判定取[报表完整窗口的最终 Sheet 结果](../sheet_lot/algorithm-sheet-lot.md)。在同一产品、Lot、目标缺陷内，Code 用对应分组和名称的明细，Group 用报表从 Code 重聚合后的结果。每个 Lot 独立计算，包含名册中的零良损 Sheet，不因查询筛选重新分配。该规则只决定追溯片号，不新增超规。

1. 用有效 Sheet 的投入 Panel 数作为权重，计算该 Lot 的加权平均良损率，即各 Sheet 投入数乘以对应良损率之和除以总投入数。
2. 同时满足不良 Panel 数至少 3、良损率为正且达到加权均值的 2 倍时，认定为集中 Sheet。数量下限限制小样本偶发点，倍率用于区分局部异常与整批普遍偏高。保留全部命中项。
3. 没有集中 Sheet 时，返回所有目标良损率大于零的 Sheet，包括良损率为正但换算数量舍入为零的记录。没有正良损则返回空列表。

正常巡检在 Lot 和趋势发布后将选片结果按产品写入 `data/yield_domain/sheet_lot/trace_<产品>.json`，与工作簿的源刷新时间和批次范围对应。索引失败单独记录 `YIELD_TRACE_UNAVAILABLE`，不撤回已发布的报表预警。交互报表仍按需加载 Sheet。HTTP 仅消费已发布结果，复用原有产品、厂别、公开策略、放行和有效性判定。调用与维护见[入库追溯 API](../../api/yield_trace/interaction-yield-trace-api.md)。

## 3. 元数据、有效性与失败

成功元数据包括 schema、产品、类型、参考日、显示时间覆盖、`has_data`、记录数、发布时间、来源健康/刷新时间与源时间覆盖、策略签名、计算签名和指纹。显示时间覆盖与来源健康中的源时间覆盖具有不同语义。

Lot 新格式在每次成功发布时并入已验证的日期区间，保留区间之间的空档。默认读取按入库时间选取上一完整 ISO 周。指定日期查询时仍核对请求范围是否有发布覆盖。

策略签名采用 `yield-alert-policy-v2:<sha256>`，对解析后的Yield相关配置内容做确定性摘要：结果schema版本，全局数据源／日期转发／截止策略，Yield资源注册，当前产品的数据源／路径／处理配置，以及Yield域配置。不使用配置文件mtime／大小作为业务策略；其它域新增资源、UI改动、注释或仅touch文件不应使Yield结果失效。真实Yield配置变化仍会使旧结果不可用。计算签名跟踪实际传入报表的指标版本及cache context。报表采用的手动资源刷新语义继续保留：规格/修饰表如何进入报表由原流程控制，不在矩阵重新加载这些输入后另算一次。

2026-11-17 的 API 缺表约定：API 通过现有 store 的 `is_product_absent()` 将整个发布工作簿缺失、或该产品全部发布表缺失解释为正常无异常；不创建空表。已有发布的部分表缺失、损坏、过期或覆盖不足仍不可用。应用层 `read()` 继续保留 `missing` 以支持巡检完整性判断，此展示／API 解释不伪造成功生产证据，也不延长来源或发布 TTL。

旧的文件mtime策略签名不被读取器无条件接受。2026-10-27的修复核实全局配置仅新增AOI／Q-Time三个无关资源项，产品／Yield域配置均早于原发布；在其它有效性检查通过后，仅迁移既有Lot／趋势产品元数据，保留结果行、源刷新时间与原发布时间，并保存原签名、迁移原因和迁移时间。迁移前完整文件备份位于`output/tmp/published-alert-repair-20261027-145955/`。这不是重新分析或延长结果有效期；无法证明业务配置未变时应走正常生产重发。

读取要求参考日与策略版本一致，来源为 fresh，发布时间和来源刷新时间均处于全局 TTL 内。无时区时间按服务器本地 `Asia/Shanghai` 解释。迁移后的 Lot 和周趋势均要求覆盖上一完整 ISO 周，分别按入库时间和 `time_period` 取该周，再应用行级 Flag 与有效性条件。旧趋势格式在迁移前仍根据 `is_current` 读取原有周度结果。结果选择缓存签名包含启用的趋势周期。

| 读取状态 | 含义 | 矩阵行为 |
|---|---|---|
| ready + 有记录 | 有效结果存在预警 | alert |
| ready + 零记录 | 已完成分析，有业务数据且无报警 | ok |
| no_data | 已成功发布，来源正常但无可分析业务数据 | 保留既有 no_data 展示约定 |
| missing | 未发布或缺产品发布 | 正常缺文件／完整缺产品表显示 ok；不完整的产品发布仍为 error，见下文 |
| stale / uncovered / failed | 过期、覆盖不足或计算失败 | error，提示结果暂不可用，避免被当作达标 |
| 文件/元数据损坏 | 无法验证结果 | error，不返回空表冒充成功 |

2026-11-17 展示约定：工作簿缺失，或正常可读的结果工作簿中某产品的结果、元数据及决定 sheet 均不存在时，视为该产品没有异常，展示读取器返回空记录并显示“达标”（ok），适用于 Yield Lot 和趋势两行，包括 Z622。无法读取或该产品仅有部分 sheet 时仍显示加载失败；已有发布结果继续验证失败、过期与覆盖情况。此约定仅属于展示，不创建 sheet、不触发分析或数据库回退，不将 application 的 missing 状态改为已完成发布。展示载荷保留 `metadata.availability=missing`，生产巡检不会把展示达标当作发布完成；HTTP API继续使用只读 application 的完整性判断。展示签名包含此规则版本，旧矩阵快照不能继续复用此前的加载失败状态。

失败只更新该产品元数据中的安全错误码与尝试信息，保留最后成功的记录；成功零报警则发布合法的空结果 sheet。写入失败保留旧文件并向页面/CLI 报告失败；如果文件不可写，无法保证失败标记本身也可保存，不能宣称结果已经更新。

发布使用操作系统进程锁与原子工作簿替换；一个产品的结果和元数据同时提交。锁按文件路径隔离，进程退出后 OS 释放；稳定锁文件保留在系统临时目录，不删除仍可能被其他进程等待的锁 inode。成功更新沿用公共 Excel helper 的备份与原子替换规则，备份为相邻的 `.xlsx.bak`；默认备份路径同样列入全局资源注册表，实际备份位置随主文件路径派生。

## 4. 消费与缓存

矩阵生产上下文通过共享展示读取器调用公开 Yield 结果读取服务，并只读确认缺产品 sheet 的展示例外，不再调用 `get_data_health`、Panel、Lot、MWD 或阵列时间分析。缺文件、缺产品、失败或过期时也不回退数据库或原报表。显式注入的旧测试上下文可继续用于判据对照，不是生产缺失回退入口。

工作簿解析缓存按路径、mtime_ns、大小取键，最多 32 项，TTL 服从全局设置；标准 XLSX 直接解析，企业加密回退到既有 Excel COM 读取。文件读取不依赖任何完整报表 application payload 已经预热。

矩阵单元格签名包含结果文件版本、读取有效性、策略和参考日，因此来源 TTL 到期也能使先前成功状态失效。矩阵定向“刷新数据”仅清理对应结果工作簿解析缓存并推进该指标/产品 revision，不重新生成报表结果。`warm_alert_matrix.py` 保持现有 JSON 状态汇总机制；新的 Yield 来源让它在冷进程中也只读文件。

现有点击详情及下方全产品良率图像仍按需使用报表服务。本规则不改变 L1 更新、数据库生命周期、人工维护表或详情图像。

## 5. 全产品补齐与运维

页面一次发布当前产品。其他产品尚未生成时，矩阵按第 3 节的缺产品 sheet 展示约定处理，不在矩阵补算；该展示不证明生产已经完成。需要首次补齐或批量更新时，调用同一 application 生产用例的 CLI：

```powershell
# 只验证注册路径，不读写业务数据、不查询数据库
.venv/Scripts/python.exe tools/publish_yield_alert_results.py --check

# 生成所有启用产品的结果；执行原报表所需的数据读取/计算
.venv/Scripts/python.exe tools/publish_yield_alert_results.py

# 仅更新指定启用产品
.venv/Scripts/python.exe tools/publish_yield_alert_results.py --products M678 Z571

# 明确指定包含首尾日的分析窗口（2026-10-21 的补齐范围）
.venv/Scripts/python.exe tools/publish_yield_alert_results.py --start-date 2026-08-01 --end-date 2026-10-21
```

CLI 沿用页面配置装配、手动资源版本和原报表服务，不新增任务计划或常驻服务；日期参数必须成对且起日不晚于止日，不改写服务全局时间或持久配置。明确指定窗口时向前读取一个自然月作为月/周比较基线，例如发布 8 月 1 日起的记录时从 7 月 1 日开始计算；基线月记录不写入发布期间，跨起日的周按周期区间相交保留。输出含产品、窗口、基线起日、成功/部分失败、可读状态和安全错误类型，发布后再次验证读取状态，不能把过期/覆盖不足称为成功。某产品失败不阻止其他产品，任一失败退出 1；全部成功退出 0。`--check` 不能证明真实数据已经生成。

警戒线 XLSX 由 `infrastructure/warning_workbook_reader.py` 读取：普通文件沿用 `header=None` 解析；`BadZipFile` 时走现有只读 COM，恢复首行后继续同一业务解析。不能因读取失败返回空规格；不改写维护文件。写入测试数据前必须把真实配置派生出的绝对路径重绑定到临时目录，并核实路径归属。

2026-11-03 补充：上述单域 CLI 本身仍不注册任务。新增独立巡检命令 `tools/publish_dashboard_alert_results.py`，在所有启用产品范围内，仅对不可用的 Lot／趋势种类调用原 `publish_product(..., kinds=...)` 生产入口，并重新验证读取状态；有效结果不重算、不查询数据库。产品失败不阻断其他产品或 IJP 区域。此修复处理了 M673 两类结果仍停在 2026-10-27、来源／发布过期且策略不匹配的问题，通过正常生产重发恢复，不迁移日期或放宽有效性。独立计划任务、运行条件和日志见 [自动预警架构](../../alert_domain/matrix/architecture-alert-dashboard.md#独立结果生产巡检)。矩阵与报表展示读取边界保持不变。

## 6. 验证入口

2026-11-03 起，页面与 CLI 的生产用例在独立展示 revision 之外传入共享输入根版本，并结合实际来源健康绑定计算代次。同次生产局部复用原生中间结果；健康读取缓存小字典，不为取 attrs 反复反序列化整份 Panel。发布仍位于计算缓存之外，且先于任何用户请求的 Sheet／Mapping／图像。数据换代信号中止旧视图并触发一致的整页重跑，不写成普通生产失败。完整输入／缓存及详情数据流见 [报表数据流](data-flow-yield-report.md)。

- `tests/unit/yield_domain/application/test_alert_results.py`：空结果、覆盖/日期/TTL、失败保留、原子写失败、损坏恢复。
- `tests/unit/yield_domain/application/test_alert_publication.py`：既有判据、独立失败、空来源与无图像依赖。
- `tests/unit/app/pages/test_yield_alert_publication.py`：真实页面在 Sheet 失败前发布，并在普通 rerun 保持文件版本。
- `tests/unit/app/sections/monitor/test_file_only_alert_matrix.py`：默认生产上下文禁止 Yield 计算/SQL，以及 4 工作簿 × 7 产品只解析 4 次、单文件更新只多解析一次。
- `tests/integration/test_yield_alert_result_files.py`：并发进程保留不同产品、冷进程读灯、预计算入口。

相关决策：[ADR-0035](../../../../docs/ADR/0035-published-alert-results-for-matrix.md)。
