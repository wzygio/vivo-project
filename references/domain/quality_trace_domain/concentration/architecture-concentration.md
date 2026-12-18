# 选片集中性查询的架构和数据流

对应[不良追溯需求 Task2 Step3](../../../../docs/dev_docs/dev_spec/api/feat-不良追溯AI.md)。核对日期为 2026-12-18。判定条件见[集中性算法](algorithm-concentration.md)，鉴权、字段和使用入口见[统一追溯 API](../../api/quality_trace/interaction-quality-trace.md#集中性查询)。

## 解决的问题

入库集中选片决定排查哪些 Sheet。[超规历史](../history/overview-quality-trace.md)回答这些片是否出现过已发布异常或属于异常周期。集中性分析关心同一批选片在哪些过货周、腔室或日期数量多且表现较差，即使未发布任何预警也能比较。禁止把历史报警清单当作过货总体。

## 从报表到查询

```mermaid
flowchart LR
    A["Inline 巡检最终点位、检测及过站明细"] --> C["按产品、模块、厂别发布 Parquet"]
    B["Q-Time 刷新后的站间展示明细"] --> C
    D["入库追溯 GET 可选取号"] --> E["Skill 按产品合并选片"]
    E --> F["集中性 POST"]
    G["页面单选模块、厂别和 ID 类型，粘贴或上传文件"] --> F
    F --> H["验证凭证、产品与公开范围"]
    C --> I["按 ID 跳过无关行组，过滤匹配记录"]
    H --> N["Lot 模式按产品查找入库片号，Sheet 模式直接使用片号"]
    N --> I
    I --> J["按站点和参数分组，计算指标和对照"]
    J --> K["公开分组、判定和覆盖"]
    K --> L["Streamlit 按选择绘制一张图"]
    K --> M["Skill 在本机构建 HTML 和 SVG"]
    D --> M
```

1. [Inline 巡检](../../../../api/inspection/producers_inline.py)复用已经取得的报表对象。[Q-Time 巡检](../../../../api/inspection/composition.py)和[单独刷新入口](../../../../api/inspection/qtime_publication.py)向原有发布流程注入成功后的明细回调。只有全厂刷新成功、当厂报告健康且预警发布成功才投影。正常空源也刷新为空。普通页面重跑不发布。
2. [投影适配器](../../../../src/quality_trace_domain/infrastructure/concentration/publish.py)只抽取最终报表的必要字段。原报表负责工单、启用产品、时间前移、当日截点、排除日和复测选择，集中性不另取数据库、不改最终点位或回写台账。SPC 使用所有适用的最终点位，排除配置中不计算能力的参数。TT 仅保留 Total。RS 分开保存缺陷分子、同站过货载体和站点 Code 目录。Q-Time 只取展示明细。
3. [存储适配器](../../../../src/quality_trace_domain/infrastructure/concentration/store.py)在 `data/quality_trace_domain/concentration/<产品>/<模块>/<厂别>.parquet` 保存可重建的滚动窗口。各文件含格式版本、所属范围及首尾显示日。当前窗口从上月首日至参考日，SPC 再受本批来源实证覆盖限制。当前周、窗口首周及当日可能只覆盖部分时间。文件按查询键稳定排序，每 8,192 行一组，Zstandard 压缩。写入同目录临时文件后原子替换，失败清理临时文件。各文件独立更新，不保证跨产品同一秒发布。
4. [组合根](../../../../src/quality_trace_domain/composition.py)每次请求读取一次公开范围矩阵。SPC 同时核验 CPK、CPM 两行，其他模块按对应监控项。不可公开的项不读分片或返回数量线索，缺少范围依据时报告来源不可用。[应用服务](../../../../src/quality_trace_domain/application/concentration/service.py)逐分片读取。按已排序的请求键和每个行组的最小、最大值二分判断是否可能命中，缺统计的组保留。读入的批次再做精确集合过滤，避免长 ID 列表使过滤退化为全文件加载。元数据和数据共用一次文件打开。
5. [领域计算](../../../../src/quality_trace_domain/core/concentration/analysis.py)先按选片算分组，再在同一比较范围内判定。集中性 API 和页面下载只返回汇总，不含原始点位、子批号、输入片号及内部列。切换图表复用本次响应。Skill 只需标准库，不依赖项目文件或数据库。
6. 与 [API 主机](../../../../api/anomaly/main.py)共用鉴权、限流、并发、超时和就绪检查。全部查询来源不可用返回 503，部分失败保留其余来源。首轮巡检前不会由 HTTP 补算。日期落后、RS 缺分母或 Q-Time 规格不足的范围标为部分覆盖。分组自身的样本量和可比性另看判定字段。

## 入库来源和原始 ID

报表与历史查询共用[批量输入和文件上传控件](../../../../app/sections/quality_trace_domain/id_entry.py)。集中性接口接受 9 位入库 Lot 或 11 位 Sheet。提交 Lot 时，同一产品只读取一次[良率批片关系](../history/overview-quality-trace.md#报表按批号查片)，不按缺陷或预警筛片。每个产品将查到的全部片号合并去重后交给原集中性算法，批号数量不参与过货占比。查不到片号的批次提示缺口，不推算片号或执行空选片分析。关联片数和实际过货匹配片数分开显示。

[集中性 Skill](../../../../skills/trace-concentration/SKILL.md#查询与复绘) 通过[入库接口](../../api/yield_trace/interaction-yield-trace-api.md)取得授权范围内的预警。`--defect-desc` 精确匹配 Code 级缺陷名称，可叠加缺陷分组。筛选条件随入库分页传递。后续集中性请求仍只接收产品、选片、模块和厂别。

入库模式把预警、选片方式和原始 Lot、Sheet 编号保留在本地 HTML 和配套 JSON 的 `traces[].lots[]` 中。一个 Sheet 可以出现在多条预警下，同产品只提交一次。入库选片方式与后续过货集中性判定分开解释。明确未选片的 Lot 仍展示，预警缺少 Lot 清单或部分来源不可用时提示覆盖缺口。无选片时不调用集中性接口。手动选片和仅有汇总的旧版 JSON 不增加入库清单。

## 计算成本与部署

每次查询的主要成本是读取可能命中的压缩块和对选中事实分组。最坏情况下分散的 ID 仍可能命中全部行组。RS 在聚合后只展开命中站点的日期与 Code，不在每片上展开所有 Code。对照均值按组汇总一次，再扣除本组。API 限制一次最多 1,000 个输入、50,000 组，超限明确失败。缩小产品、模块或厂别仍保留整批选片；随意拆片会改变对照。

客户端不承担点位筛选和统计。发送全量点位会增加网络、终端内存和暴露面，也让各端难以统一规格、样本和权限。当前方案把一次性的投影放到巡检，将图像和离线报告放到消费端。更新 API 和报表后，需要新版巡检发布相应范围，既有历史告警和周成员文件无法代替这些明细。

## 复核

在项目根执行以下检查。最后一项依赖当前 Z517 本地输入，只在临时目录验证标准 RS 厂别和无腔室履历的 SPC。Q-Time 以已知批号加测试片号后缀验证路径。它不能证明真实单片等待时间、实际腔室归属或生产服务已部署。

```text
python -m pytest tests/unit/test_quality_concentration.py tests/unit/app/sections/quality_trace/test_concentration.py tests/unit/tools/test_concentration_skill.py
python -m tests.e2e.run_concentration_browser
python -m tests.e2e.run_concentration_snapshots
```
