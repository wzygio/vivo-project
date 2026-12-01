# Yield 预警结果发布与文件读取规则

更新日期：2026-11-17。适用：入库不良率分析看板、自动预警矩阵、矩阵预计算及异常片／Lot API。结果以文件发布并跨进程共享；同进程预警展示另复用共同的读取／筛选结果缓存。

## 1. 资源与所有权

全局资源注册表 `config/global.yaml → resources.yield_domain.files` 配置两份独立工作簿：

| 配置键 | 默认位置 | 内容 |
|---|---|---|
| `lot_oos_results` | `resources/yield_domain/sheet_lot/yield_lot_oos_results.xlsx` | Lot 超规记录 |
| `trend_alert_results` | `resources/yield_domain/mwd_trend/yield_trend_alert_results.xlsx` | 分析期间全部 Group/Code 月度、周度结构化趋势报警及当前判定标记 |

路径通过 `ConfigLoader.get_domain_resource_path` 和 Yield composition 解析；不根据产品重新拼固定文件名。首次成功生成时才创建文件，不以空模板伪装已经计算。每份工作簿的 `<产品>` sheet 保存当前结果，`<产品>__meta` sheet 保存该产品的发布元数据。

`application/alert_publication.py` 调用原报表服务并协调独立发布；`application/alert_results.py` 拥有发布/读取契约、有效性和预警范围；`infrastructure/alert_result_workbooks.py` 拥有整本解析缓存和 Excel 持久化。`composition.py` 装配端口。它们是 Yield 通用预警结果职责，未新增独立计算引擎或源快照层。

## 2. 生产规则与时机

- Lot 复用 `core/sheet_lot/lot_alerts.compute_lot_oos_records`，使用报表已计算的 Lot 不良率与已读取警戒线。文件发布传入 `time_period=None`，保留所选期间内原 Lot 计算输出的全部超规；2026-11-02 起，页面、生产用例的当期返回及矩阵均只预警上一完整 ISO 周，即相对分析参考日的 `[上周一 00:00, 本周一 00:00)`。参考日通常为当前日；不能以数据最大入库日回溯或回退到更早有数据的周。当前周、上上周及未来日期不纳入当期 Lot 预警，跨年仍按周一至周日取完整七天。纯计算通过 `previous_week_as_of` 显式接收参考日；兼容的显式天数／全窗口查询保留，原 `app.components.alert_center` 保留同名导入兼容。
- 2026-11-02 起暂时禁用月度趋势预警，系统文本预警、最新结构化记录及历史发布统一仅启用 `TREND_ALERT_SCOPES=("weekly",)`。趋势使用 `AlertService.get_dashboard_alert_history`，逐 ISO 周复用原 `AbnormalDetector.detect_system_trend_records` 判定，保存分析期间全部 weekly、group/code、周期、当前/前期值及命中规则。周度趋势继续沿用原最新逐序列判定，并不改为只检测上周；“仅上周”限制属于 Lot 超规。没有两个有效观察点时不虚构前期基线。`is_current` 由 `get_dashboard_alert_records` 生成，是程序计算的当前状态标记，不是人工决策字段。外部基准报表比较的文本报警不进入这份结果。
- `monthly_full`、`weekly_full` 继续保留完整计算序列；历史趋势发布只消费 `weekly_full`。`monthly`、`weekly` 保持原最近 3 个图表周期，月度图表、修饰和图像月均门槛保持原业务口径。月标签保留原 `%Y-%m月`，兼容窗口解析不改写展示格式。仅重发某类结果时，生产用例的 `kinds` 参数限制对应分支，其他结果文件不变。
- 入库分析页先生成并发布两类预警，之后才加载 Sheet/Mapping 与图像筛选设置。Lot 和趋势分别捕获失败，一种失败不阻止另一种发布；两者所需的原有计算缓存与资源手动刷新参数保持不变。
- 来源状态正常且 Panel 输入确认为空时，Lot 发布无需读取规格表，发布为 `no_data`。有 Panel 输入时，巡检仍要求可用的 Lot 规格线。规格缺失影响 Lot 发布，趋势按自身计算结果独立发布。周报继续核验成功发布和整周覆盖。
- 发布在计算缓存外调用。计算命中内存但结果文件缺失时仍能落盘；指纹和记录内容相同则不重写，不延长旧来源的刷新时间。计算过程中配置版本变化时不发布为成功。
- Lot发布新增`defect_group`和`factory`。原计算已有分组事实，按`global.yaml → data_source.defect_group_factory_mapping`确定厂别；配置由既有ConfigLoader验证并在composition中注入，纯计算不读取YAML。初始规则为三类Array→ARRAY、OLED_Mura→OLED、两类TP→TP；可在全局配置中调整，无需改代码。未知分组保留超规记录但不猜厂别。该映射位于既有Yield策略签名覆盖的data_source中，修改后需正常重新发布，不延长旧结果的有效期。
- 每个产品在 Lot 和趋势各自的工作簿中都有 `<产品>__flags` 决策表。Lot 以 Lot、异常 Code、入库日期匹配，新键默认 True。趋势以层级、缺陷组、缺陷名称、周期、周期类型匹配，组级候选允许空缺陷名称，新键默认 False。业务结果、决策与元数据一起原子发布。自动生产仅补充新键，已达标或本期缺测的历史键仍保留决定。
- 在对应预警中心的管理员视图下载、上传台账。上传按业务键更新所提交的行，其他行保留。False 放行满足本期业务判据的候选，True 屏蔽，Delete 移出公开结果。报告和矩阵共享读取口径。Lot 的 API 还要求明确的 False 放行证据。趋势的 `is_current` 表示程序认定的当前记录。产品明细的 `flag` 显示巡检或管理员保存时同步的决定，人工维护以 `<产品>__flags` 为准。例如，本期记录的 `is_current=True`、`flag=True` 时，该预警暂停发布。
- 现存旧工作簿可按产品运行 `python tools/initialize_yield_alert_controls.py --product <产品> --kind trend` 补齐决定列和决定表，保留原发布时间。Lot 使用 `--kind lot`。
- 下载模板附带决策版本。保存时在文件锁内核对该产品与该类台账的版本，其他会话已更新时要求重新下载。旧模板可以单键明确修改，多行上传只能初始化或保留已有决定。
- API从Lot发布记录取factory，发生站点与层别固定NULL，完全不依赖站点字典或旧Yield归属表。旧无厂别文件保持原报表读取兼容性，但已释放的缺厂别记录不能提供API完整结果；须正常重发。HTTP GET不迁移、不补算、不写工作簿。旧Yield归属工作表保留但不再使用。

## 3. 元数据、有效性与失败

成功元数据包括 schema、产品、类型、参考日、显示时间覆盖、`has_data`、记录数、发布时间、来源健康/刷新时间与源时间覆盖、策略签名、计算签名和指纹。显示时间覆盖与来源健康中的源时间覆盖具有不同语义。

策略签名采用 `yield-alert-policy-v2:<sha256>`，对解析后的Yield相关配置内容做确定性摘要：结果schema版本，全局数据源／日期转发／截止策略，Yield资源注册，当前产品的数据源／路径／处理配置，以及Yield域配置。不使用配置文件mtime／大小作为业务策略；其它域新增资源、UI改动、注释或仅touch文件不应使Yield结果失效。真实Yield配置变化仍会使旧结果不可用。计算签名跟踪实际传入报表的指标版本及cache context。报表采用的手动资源刷新语义继续保留：规格/修饰表如何进入报表由原流程控制，不在矩阵重新加载这些输入后另算一次。

2026-11-17 的 API 缺表约定：API 通过现有 store 的 `is_product_absent()` 将整个发布工作簿缺失、或该产品全部发布表缺失解释为正常无异常；不创建空表。已有发布的部分表缺失、损坏、过期或覆盖不足仍不可用。应用层 `read()` 继续保留 `missing` 以支持巡检完整性判断，此展示／API 解释不伪造成功生产证据，也不延长来源或发布 TTL。

旧的文件mtime策略签名不被读取器无条件接受。2026-10-27的修复核实全局配置仅新增AOI／Q-Time三个无关资源项，产品／Yield域配置均早于原发布；在其它有效性检查通过后，仅迁移既有Lot／趋势产品元数据，保留结果行、源刷新时间与原发布时间，并保存原签名、迁移原因和迁移时间。迁移前完整文件备份位于`output/tmp/published-alert-repair-20261027-145955/`。这不是重新分析或延长结果有效期；无法证明业务配置未变时应走正常生产重发。

读取要求参考日一致，策略版本一致，来源为 fresh，发布时间和来源刷新时间均处于全局 TTL 内。源快照的无时区时间按服务器本地 `Asia/Shanghai` 解释，再与 UTC 比较；带时区时间保留其含义。重写结果不能让旧来源重新变 fresh。Lot 的扫描覆盖必须包含上一完整 ISO 周；趋势覆盖必须包含参考日。Lot 默认读取后筛选 `[上周一, 本周一)`，分析页不再传近 30 天参数；趋势读取先限定启用的 weekly 范围，再读取 `is_current=True` 的记录，历史预警不改变当前红绿灯。旧文件中的月度记录即使标记为当前也不返回；只读过滤不改写原工作簿，待正常发布替换本产品结果。旧格式没有 `is_current` 时按原“全部为最新结果”的契约读取，但仍只保留 weekly。结果选择缓存签名包含启用的趋势周期，防止复用禁用月度前的展示载荷。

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

2026-11-03 补充：上述单域 CLI 本身仍不注册任务。新增独立巡检命令 `tools/publish_dashboard_alert_results.py`，在所有启用产品范围内，仅对不可用的 Lot／趋势种类调用原 `publish_product(..., kinds=...)` 生产入口，并重新验证读取状态；有效结果不重算、不查询数据库。产品失败不阻断其他产品或 IJP 区域。此修复处理了 M673 两类结果仍停在 2026-10-27、来源／发布过期且策略不匹配的问题，通过正常生产重发恢复，不迁移日期或放宽有效性。独立计划任务、运行条件和日志见 [自动预警架构](../../inline_domain/monitor/architecture-alert-dashboard.md#独立结果生产巡检)。矩阵与报表展示读取边界保持不变。

## 6. 验证入口

2026-11-03 起，页面与 CLI 的生产用例在独立展示 revision 之外传入共享输入根版本，并结合实际来源健康绑定计算代次。同次生产局部复用原生中间结果；健康读取缓存小字典，不为取 attrs 反复反序列化整份 Panel。发布仍位于计算缓存之外，且先于任何用户请求的 Sheet／Mapping／图像。数据换代信号中止旧视图并触发一致的整页重跑，不写成普通生产失败。完整输入／缓存及详情数据流见 [报表数据流](data-flow-yield-report.md)。

- `tests/unit/yield_domain/application/test_alert_results.py`：空结果、覆盖/日期/TTL、失败保留、原子写失败、损坏恢复。
- `tests/unit/yield_domain/application/test_alert_publication.py`：既有判据、独立失败、空来源与无图像依赖。
- `tests/unit/app/pages/test_yield_alert_publication.py`：真实页面在 Sheet 失败前发布，并在普通 rerun 保持文件版本。
- `tests/unit/app/sections/monitor/test_file_only_alert_matrix.py`：默认生产上下文禁止 Yield 计算/SQL，以及 4 工作簿 × 7 产品只解析 4 次、单文件更新只多解析一次。
- `tests/integration/test_yield_alert_result_files.py`：并发进程保留不同产品、冷进程读灯、预计算入口。

相关决策：[ADR-0035](../../../../docs/ADR/0035-published-alert-results-for-matrix.md)。
