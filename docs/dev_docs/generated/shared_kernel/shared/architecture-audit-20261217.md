# 架构审计评估与试行建议

2026-12-17，`vivo-project`，`master`，基准 `ce9d3709`。评估对象是本地 Python 源码、五个历史截面和本轮命名迁移。本文给出试行建议。仓库没有因此增加 Import Linter 依赖、正式契约、CI、Skill 或豁免。

## 决定

**采用混合节奏。用已有的 `tests/architecture` 承担开发时检查，暂不把 Import Linter 设成门禁，也不新建项目 Skill。** 每次开发先确认变更的职责和入口。新包、跨层或跨域依赖、公共接口、发布读取、装配、入口和 ADR 变更在合并前跑完整架构检查。多票合并后在集成分支再跑一次。局部文案或单个纯函数的调整只需相应检查。每完成 5 次重要变更或到达下一个发布节点时复查例外和反复修改的职责，取较早的时点。

| 时机 | 人或 Agent 做什么 | 何时处理 |
|---|---|---|
| 开始开发 | 在[职责地图](../../../../../ARCHITECTURE.md#current-business-submodules)找归属，列出入口、允许的依赖和一条代表性行为测试 | 选用已有端口、装配和公开接口。无明确约束时保留实现自由 |
| 本地开发 | 只跑涉及的架构文件及行为测试。命名变化同时检查导入字符串、测试替换目标和启动方式 | 诊断要列出调用方、目标、规则来源、可走的路径 |
| 提交或集成前 | 用同一套规则对照基线与候选树，运行下方单一入口 | 已采纳、语义清楚、可复现的新增违规在本次任务内修复。未知、旧债和新工具告警先分诊 |
| 周期复核 | 维护者核对反复变更、跨入口分歧、已失效例外与规则缺口 | 涉及业务语义或多域迁移时单列改造，先补可复现的行为证据。设计变更先更新决定和消费者 |

最低成本的命令可在仓库根目录执行，沿用项目解释器。

```powershell
.\.venv\Scripts\python.exe -B -m pytest -p no:cacheprovider -q tests/architecture
```

隔离副本中迁移前有 22 项，迁移后有 24 项通过，其中 2 项来自单独授权的[程序命名规范](../../../../../ARCHITECTURE.md#source-and-test-naming)。后者一次实测 pytest 用时 15.75 秒，含进程启动 18.50 秒。该数字包含运行时组装测试，不能与纯静态扫描直接比较速度。没有执行提交、发布、安装 Skill 或修改项目依赖。

## 证据与约束

- [包配置](../../../../../pyproject.toml)第 6、39–47 行声明 Python 3.11 以上，pytest 搜索 `src` 与仓库根两处。此前业务包存在两种绝对导入写法。迁移后运行代码统一 `src.<domain>`，包内相对导入继续有效。`src` 和部分页面目录使用隐式命名空间。未找到版本控制中的 CI 工作流、预提交入口或 Import Linter 配置。检查时没有开放 PR，未查到相关开放 GitHub Issue。历史 CI、所有分支和实际合并耗时未知。
- [项目术语](../../../../../references/domain/GLOSSARY.md)和 [ADR-0051](../../../../ADR/0051-alert-domain.md)第 11–14 行区分了预警的生产、发布、消费与展示。[自动预警页](../../../../../app/pages/自动预警看板.py)第 24 行进入看板区块。[巡检](../../../../../api/inspection/__main__.py)与 [HTTP 工厂](../../../../../api/anomaly/main.py)第 33 行有各自入口。[预计算](../../../../../api/inspection/matrix_warmup.py)第 19、47 行经[预警域装配](../../../../../src/alert_domain/composition.py)第 72 行进入后端。调用装配层合法，巡检不能导入页面缓存。
- [后端依赖检查](../../../../../tests/architecture/test_backend_dependencies.py)第 17–39、68–93、119–127 行检测跨域、反向依赖、持久化包与失效例外。现有 9 对来源和目标保持原样，含类型注解、兼容装配、示例仓储等。它们不能整体解释为 9 个业务缺陷。当前新增 0、失效 0。[修饰检查](../../../../../tests/architecture/test_decoration_boundaries.py)还会拦截 `read_excel` 等调用。[预警域检查](../../../../../tests/architecture/test_alert_domain.py)第 22–97 行含反向依赖与冷启动检查。[巡检覆盖](../../../../../tests/architecture/test_inspection_scope.py)对齐 14 个矩阵行和生产模块。
- 检查也可能落后于决定。[旧测量测试](../../../../../tests/unit/inline_domain/test_measurement_data_boundaries.py)第 18–38 行禁止 SPC 目录内所有 SQL。[ADR-0045](../../../../ADR/0045-z622-spc-pds-source.md)第 19 行明确将 Z622 专用来源交给 SPC 基础设施，[实现](../../../../../src/inline_domain/infrastructure/spc/repository.py)第 102 行起包含读取逻辑。改名前后这个测试都失败。应由维护者核对如何精确约束专用入口和普通测量路径，本轮保留原断言。

## 五次历史回放

用 `git archive <提交> -- src app api` 在内存中读取 Python 文本，均按当前 `forbidden_edges` 和相同的 `LEGACY_EDGES` 回放。表中新增指超出这份固定清单的直接依赖，耗时含解包和 AST 遍历，不含 Git 归档、pytest 启动和业务测试。五个截面均没有失效条目。这些数据不能证明历史提交当时的测试状态。

| 截面（北京时间） | 代表变化 | src 文件 | 命中 / 新增 | 秒 |
|---|---|---:|---:|---:|
| `bcadb54a` 12-14 18:50 | 质量追溯跨域功能 | 371 | 15 / 6 | 0.528 |
| `344c151a` 12-15 15:33 | 追溯读取与装配调整 | 386 | 9 / 0 | 0.432 |
| `69c7ef12` 12-16 08:59 | 预警消费域重构 | 428 | 9 / 0 | 0.414 |
| `e32eb53b` 12-16 20:01 | 能力监控页局部调整 | 428 | 9 / 0 | 0.405 |
| `ce9d3709` 12-17 20:01 | 台账及发布读取变更 | 429 | 9 / 0 | 0.444 |

**选取一条可定位的偏离。** 在 `bcadb54a`，`src/quality_trace_domain/application/history/service.py:7,24` 从 `src.shared_kernel.infrastructure.api_workbook_cache` 导入并捕获 `WorkbookVersionError`。另 5 条来自同目录 `id_history.py`，涉及跨域错误类型、两个装配入口和两处共享基础设施依赖。公开的追溯结果即使正确，按输入输出断言的测试也无法证明异常由哪层捕获。现有后端 AST 检查可精确报出上述 6 对。下文三条 Import Linter 草案均不覆盖这个应用层案例。

`472376b0` 在约 71 分钟后仍有该导入，并修改了调用方 `api/quality_trace/router.py`。`344c151a` 已将重试移至[发布读取适配器](../../../../../src/quality_trace_domain/infrastructure/history/publications.py)第 111–118 行，通过[装配](../../../../../src/quality_trace_domain/composition.py)第 51–54、99–107 行传入 [trend_query](../../../../../src/quality_trace_domain/application/history/service.py) 第 25、73 行。从首次观察至已修复截面相隔 20 小时 43 分 53 秒，实际编码和排队耗时未知。直接引用该模块的外部入口至少有路由和装配两处。另一个例子是旧预计算在前两次回放的第 20、47 行导入页面代码，在 `4e9d0923` 移除，`69c7ef12` 后进入预警域。用今天的规则回放有助于判断检测能力，不能倒推当时违反了尚未生效的 ADR。

| 策略 | 对照同一组五次变更 | 对追溯案例的影响 |
|---|---|---|
| A 每次重要任务 | 若五次都跑，五次 AST 遍历共 2.223 秒，第一轮发现 6 条。交互与重跑成本未知 | 首轮可在两个应用文件处纠偏，并复测版本切换与追溯查询。若对未校准的传递路径也阻断，预计算等合法改造会受到影响 |
| B 集中检查 | 若只检查最后一个截面，0.444 秒，新增为 0。单看终态会漏掉首轮偏离 | 20 小时以上的观测间隔内已有一次路由修改。实际已由下一轮消除，不能把整个后续提交归因为修复成本 |
| C 混合 | 对新增功能、装配与重构、发布变更四次检查，跳过局部页文案一轮，示例合计 1.818 秒。周期审查另计 | 与 A 同轮定位。旧例外和设计争议单独处理，结合[历史用例](../../../../../tests/unit/test_quality_trace_history.py)与[路由用例](../../../../../tests/unit/api/test_quality_trace.py)复测 ID 匹配、版本重试、部分不可用、授权和分页 |

A 和 C 的静态时间差很小。选择 C 的依据是日常只拦明确回退，另设时机检查现有测试没有表达的语义分歧。样本无法估算误报率、修复轮次和真实交付节省。

## Import Linter 隔离实验

Windows，CPython 3.11.9，pytest 9.0.2，uv 0.9.21。Import Linter 2.18 和 Grimp 3.21 装在临时虚拟环境，使用独立源码副本。图只覆盖 `src`、`app`、`api`，不包括 `tools`、测试、外部包和任意运行时字符串。

| 规则来源 | 允许的路径 | 禁止的路径 | 验证和误报风险 |
|---|---|---|---|
| [依赖方向](../../../../../ARCHITECTURE.md#dependency-direction-and-composition)第 182–200 行 | 应用组织工作，Core 接收事实，适配器可调用纯规则 | 任意 `src.*.core` 直接依赖 `src.*.infrastructure` | 契约 core 加现有 AST。只查导入会遗漏在函数中直接执行的文件操作 |
| ADR-0051 第 11–14 行 | 预警域装配和适配器连接源域 | 预警 Core、Application 直接导入六个业务源域 | 契约 alert 加预警域测试。新增域时显式名单可能漏报，先核对领域清单 |
| ADR-0051 和看板入口测试 | 页调区块，预计算调后端装配 | 自动预警页面入口或预计算命令直接导入 Inline 基础设施 | 契约 page 只验证选定的两个入口。禁止所有传递路径会误伤合法装配 |

**先核对图覆盖。** 仅把 `src, app, api` 列为根时，工具报告 592 个节点，实际只覆盖 591 / 663 个 Python 文件，漏掉 `app.pages` 18 个、`app.sections` 下三个目录 47 个和 `src.shared_kernel.core` 7 个。显式增加五个隐式包根后，逐文件核对 `src` 429、`app` 191、`api` 43，漏扫 0。669 个图节点中 6 个是命名空间。命名迁移前后文件总数一致，识别到的依赖由 1,945 变为 1,979。规范化导入能改变解析结果，不能把差值当作新增耦合数。

各次禁用缓存。下表为独立进程的单次墙钟秒数，机器负载会影响数值。故意插入的导入只存在于副本，每次恢复原字节后复测。

| 样本 | 退出码与时间 | 观测 |
|---|---|---|
| 迁移前合法 → 越界 → 恢复 | 0 / 0.970，1 / 0.796，0 / 0.955 | 仅 core 失败，指向旧矩阵快照模块 |
| 迁移后合法 → 越界 → 恢复 | 0 / 0.916，1 / 0.747，0 / 0.858 | `src.alert_domain.core.matrix.registry:141 → src.alert_domain.infrastructure.matrix.snapshot`，仅 core 失败 |
| 跨域 → 恢复 | 1 / 0.792，0 / 0.816 | `src.alert_domain.application.shared.query:51 → src.inline_domain.application.spc.service`，仅 alert 失败 |
| 入口直连 → 恢复 | 1 / 0.750，0 / 0.714 | `api.inspection.matrix_warmup:73 → src.inline_domain.infrastructure.shared.resource_paths`，仅 page 失败 |
| 相对导入 → 恢复 | 1 / 0.816，0 / 0.736 | `from ...infrastructure.matrix import snapshot` 正确定位到同一 core 违规 |
| 省去 `src.` → 恢复 | 0 / 0.720，0 / 0.850 | `from alert_domain.infrastructure.matrix import snapshot` 在同一位置漏报。现有 AST 归一化后可识别，命名检查也会报告裸包 |

按 [Forbidden 文档](https://import-linter.readthedocs.io/en/stable/contract_types/forbidden/)，默认也检查间接路径。去掉 `allow_indirect_imports` 后前两条在当前副本仍通过，耗时 0.868 秒。第三条单跑耗时 0.766 秒，退出 1，出现两条链。

1. `api.inspection.matrix_warmup:19 → src.alert_domain.composition:10 → src.inline_domain.infrastructure.shared.resource_paths`。这是已批准的装配，按直接依赖要求计为误拦。
2. `app.pages.自动预警看板:24 → app.sections.alert_domain.matrix.alert_matrix:360 → src.inline_domain.infrastructure.shared.resource_paths`。中间层的[管理员刷新路径](../../../../../app/sections/alert_domain/matrix/alert_matrix.py)第 353–371 行直接接触缓存与资源路径。入口没有直连，应单独复核区块职责。

三条直接契约在干净样本均通过。若将页面契约改为传递阻断，会产生两项超出原规则的诊断，其中一项明确合法。最后复测三条直接契约退出 0，用时 0.841 秒。样本仅用于界定工具能力。

### 可复现实验草案

按[配置说明](https://import-linter.readthedocs.io/en/stable/get_started/configure/)，将下面内容以 UTF-8 保存为**一次性源码副本**根目录的 `.importlinter`。副本只需保留 `src`、`app` 和 `api` 的 Python 文件与相对路径。实验的配置与命令不属于项目运行依赖。

```ini
[importlinter]
root_packages =
    src
    app
    api
    src.shared_kernel.core
    app.pages
    app.sections.inline_domain
    app.sections.equipment_domain
    app.sections.yield_domain

[importlinter:contract:core]
name = Core imports no infrastructure directly
type = forbidden
source_modules =
    src.*.core
forbidden_modules =
    src.*.infrastructure
allow_indirect_imports = true
broken_contract_guidance =
    Keep IO in infrastructure. Pass pure facts to core through application.

[importlinter:contract:alert]
name = Alert consumption imports no producer directly
type = forbidden
source_modules =
    src.alert_domain.application
    src.alert_domain.core
forbidden_modules =
    src.equipment_domain
    src.indicator_domain
    src.inline_domain
    src.iqc_domain
    src.quality_trace_domain
    src.yield_domain
allow_indirect_imports = true
broken_contract_guidance =
    Use alert_domain.composition and infrastructure.adapters as in ADR 0051.

[importlinter:contract:page]
name = Board page and warmup delegate Inline reads
type = forbidden
source_modules =
    api.inspection.matrix_warmup
    app.pages.自动预警看板
forbidden_modules =
    src.inline_domain.infrastructure
allow_indirect_imports = true
broken_contract_guidance =
    Use the alert composition root. See ADR 0051.
```

在副本根目录执行以下 PowerShell 命令。实验使用独立解释器和 `--no-cache`，安装源按本机可用镜像选择。`--config .importlinter` 在补充探针中也已验证。

```powershell
uv venv --python 3.11 .audit-env
uv pip install --python .audit-env\Scripts\python.exe --only-binary :all: import-linter==2.18 grimp==3.21
$env:PYTHONUTF8 = '1'
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:PYTHONPATH = (Get-Location).Path
.\.audit-env\Scripts\lint-imports.exe --config .importlinter --no-cache --no-logo --show-timings
```

在该副本根目录用同一解释器运行以下代码，独立核对包根与文件集合。首先检查声明的包是否存在，新增隐式包也要纳入比对。

```python
from configparser import ConfigParser
from pathlib import Path
import grimp

config = ConfigParser()
config.read(".importlinter", encoding="utf-8")
roots = config["importlinter"]["root_packages"].split()
graph = grimp.build_graph(*roots, cache_dir=None)
files = {
    ".".join(p.with_suffix("").parts).removesuffix(".__init__")
    for root in ("src", "app", "api")
    for p in Path(root).rglob("*.py")
}
print(len(files), len(graph.modules), sorted(graph.modules - files))
assert not files - graph.modules, sorted(files - graph.modules)
```

在副本的 `src/alert_domain/core/matrix/registry.py` 末尾加一行 `from src.alert_domain.infrastructure.matrix import snapshot`，重跑相同命令。核对失败契约名、来源与目标，再恢复文件并确认退出码为 0。不能用语法错误、根包缺失或工具启动失败代替越界验证。完成后清理副本和实验环境。

## 静态检查之外

[周报需求](../../../dev_spec/yield_domain/shared/feat-weekly_report_generator-yield.md)、[周报口径](../../../../../references/domain/yield_domain/shared/rules-yield-weekly-report.md)与 [ADR-0050](../../../../ADR/0050-yield-weekly-powerpoint.md)要求核验上一完整 ISO 周。用临时工作簿分别发布 2025-12-29 至 12-31 和 2026-01-01 至 01-04 的 Lot 记录。[历史存储](../../../../../src/yield_domain/infrastructure/lot_alert_history.py)第 100–105 行合并出完整周，[普通读取](../../../../../src/yield_domain/application/alert_results.py)第 270–276 行返回 `ready`，[周报](../../../../../src/yield_domain/application/weekly_report.py)第 80–85 行仍报 `coverage`。将第二次发布推迟一天，两个入口均拒绝。现有[周报测试](../../../../../tests/unit/yield_domain/application/test_yield_weekly_report.py)第 130 行覆盖不足情形，尚需明确连续多次发布的验收口径。该分歧的引入提交未知，本次没有更改周报口径。

还应在触及时复核[巡检对 SPC 私有函数的调用](../../../../../api/inspection/producers_inline.py)第 433、444 行与[报表侧同类校验](../../../../../src/inline_domain/application/spc/service.py)第 474 行，以及[预警源版本和读取分派](../../../../../src/alert_domain/infrastructure/adapters/published.py)第 69、107 行。静态导入方向无法证明锚点、版本与读取使用相同业务条件。本轮还有 4 个测试文件按字符串拼接旧路径，静态导入分析没有发现，实际回归命中 16 个场景。迁移后相关 47 项通过。

## 最低成本的试行

1. 下 5 次重要开发直接使用现有 pytest 命令。记录基准提交、调用方与目标、命令耗时、真实违规、误报、漏报、修复轮次和复测结果。既有例外按来源文件和目标模块精确匹配，纯改名依据迁移映射复核。候选新增和消失的例外都要解释。
2. 只在试行复盘时对照导入图。命中后先定位源行与 ADR，应用层用消费者端口或注入，外部读取留在适配器，装配根接线。禁止用空转发模块、动态导入、复制规则或扩大豁免消除告警。实现者不能单方放宽检查或刷新基线。
3. 若连续 5 次文件覆盖完整、目标正反例和恢复都通过、没有误拦，且能找到现有检查未覆盖的真实违规，再由维护者决定是否把那一条升级为阻断。漏扫、合法装配被拦或缺少决定依据时退回提示。若只是重复已有检查，停止额外探针。在新域、命名空间或发布协议调整时重新评估。
4. 日常只保留一个规则来源和一个命令。只有跨域归因、选择 ADR 或汇总不同工具证据反复耗时，才考虑用项目 Skill 引导分诊。先验证无 Agent 时也能复现，再决定是否接入 CI。
