# Task：不良追溯AI开发
- 身份背景：我是一家OLED显示屏制造公司的大数据分析工程师
- 项目背景：我们正在开发的是一款面向客户的企业级报表，客户要求基于现有报表开发一款能够查询异常的智能体

## References

### 各模块对应数据
| 模块 | 报表名称 | Domain |
| --- | --- | --- |
| Sheet/Lot不良率 | `app\pages\入库不良率分析看板.py` | yield_domain - sheet_lot |
| SPC | `app\pages\SPC监控报表.py` | inline_domain - spc |
| AOI_TT | `app\pages\AOI_TT监控报表.py` | inline_domain - aoi_tt |
| AOI_RS | `app\pages\AOI_RS监控报表.py` | inline_domain - aoi_rs |
| Q-Time | `app\pages\Q_Time监控报表.py` | indicator_domain - qtime |
| 寿命测试 | `app\pages\寿命测试报表.py` | iqc_domain - lifetime |
| 蒸镀材料 | `app\pages\IQC蒸镀材料报表.py` | iqc_domain - eva_materials |

---

# Task1：入库不良率超规项追溯
客户的需求是：当它发现不良率超规时，可以自动查询前段哪些监控指标也发生了超规，目前超规判定规则有“Lot超规”和“趋势超规”两种，对应记录表如下：
- Lot超规记录表：`resources\yield_domain\sheet_lot\yield_lot_oos_results.xlsx`
- 趋势超规记录表：`resources\yield_domain\mwd_trend\yield_trend_alert_results.xlsx`

## Step1：入库超规ID查询API
请帮我设计一个API，可以读取不良率的超规数据，并返回对应ID：
1. Lot超规：当一个Lot超规时，则返回该lot下所有集中的Sheet；如果没有集中sheet，则取出该超规lot所有良损大于0的id
    - Sheet集中性判定：请帮我设计一套集中性判定规则，能够判定出一个Lot中不良Panel集中在哪些Sheet上
2. 趋势超规：
    - 2.1 先根据入库时间，提取出该周对应的Lot_ID
        - 请先优化当前的“趋势超规”逻辑（`src\yield_domain\application\alert_service.py`）：“向趋势超规记录表中写入预警项时，同步写入对应周度的Lot_ID”（这样不需要重新计算，只需要读取记录表中的数据即可）
        - 完成后请顺带查询并写入前四周预警项对应的Lot_ID，方便后续测试
    - 2.2 然后沿用Lot超规的逻辑提取出对应的Sheet_id
3. API设计：请参考`api\anomaly`开发
    - 筛选参数：帮我设计可能需要筛选的参数，但所有筛选参数都设有默认值，支持不传任何参数也可返回数据
    - 业务逻辑：其它业务逻辑也请一并参考`api\anomaly`的设计（比如筛选时间段不包含完整的ISO周时，向前向后取整）
    - 错误处理：其它兜底逻辑也请一并参考`api\anomaly`的设计
    - 输出位置：在`api`下新建一个domain

---

# Task2：关联查询Skill
请帮我开发一些skill，可以调用step1开发的API获取的ID（lot_id/sheet_id），关联查询其它模块数据，并判定是否异常，关联与判定逻辑如下

## Step1：ID超规历史查询
请开发一个skill，可以查询对应的ID是否有超规记录：
- 输出至`skills`
- 同步开发调试界面

| 监控因子 | 关联因子 | 判定逻辑 | 数据源 |
| --- | --- | --- | --- |
| SPC-OOC | 产品型号、Sheet_id | OOC规格线 | `resources\inline_domain\spc\spc_ooc_decoration.xlsx` |
| SPC-OOS | 产品型号、Sheet_id | OOS规格线 | `resources\inline_domain\spc\spc_oos_decoration.xlsx` |
| AOI_TT-OOC | 产品型号、LOT_ID/sheet_ID | 规格线判定 | `resources\inline_domain\aoi_tt\aoi_tt_ooc_decoration.xlsx` |
| AOI_TT-OOS | 产品型号、LOT_ID/sheet_ID | 规格线判定 | `resources\inline_domain\aoi_tt\aoi_tt_oos_decoration.xlsx` |
| AOI_RS-OOC | 产品型号、LOT_ID/sheet_ID | 规格线判定 | `resources\inline_domain\aoi_rs\aoi_rs_ooc_decoration.xlsx` |
| AOI_RS-OOS | 产品型号、LOT_ID/sheet_ID | 规格线判定 | `resources\inline_domain\aoi_rs\aoi_rs_ooc_decoration.xlsx` |
| Q-Time-ARRAY | 产品型号、LOT_ID | 规格线判定 | `resources\indicator_domain\qtime\qtime_alerts.xlsx` |
| Q-Time-OLED | 产品型号、sheet_ID | 规格线判定 | `resources\indicator_domain\qtime\qtime_oos_decoration.xlsx` |

## Step2：趋势超规历史查询
请开发一个skill，查询对应ID所属的过货周期是否有趋势超规记录：
- 输出至`skills`
- 同步开发调试界面

### Design
| 监控因子 | 关联因子 | 判定逻辑 | 数据源 |
| --- | --- | --- | --- |
| SPC | 产品型号、Sheet_id、过货时间（周度） | 查询这些Sheet分布的周度，是否有任何一个参数的CPK/CPM超规 | `resources\inline_domain\spc\spc_cpk_cpm_decoration.xlsx` |
| AOI_TT  | 产品型号、Sheet_id、过货时间（日度） | 查询这些Sheet分布的日度，是否有任何一个参数日度超规 | `resources\inline_domain\aoi_tt\aoi_tt_trend_alerts.xlsx` |
| AOI_RS  | 产品型号、Sheet_id、过货时间（日度） | 查询这些Sheet分布的日度，是否有任何一个参数日度超规 | `resources\inline_domain\aoi_rs\aoi_rs_trend_alerts.xlsx` |
| 寿命测试 | 产品型号、glass_id(sheet_id后加1和2)、蒸镀批次 | 规格线判定 | `resources\iqc_domain\lifetime\lifetime_alerts.xlsx` |
| 蒸镀材料 | 产品型号、glass_id(sheet_id后加1和2)、蒸镀批次 | 结果判定（是否有NG结果）| `resources\iqc_domain\eva_materials\evaporation_alerts.xlsx` |

这一功能的难点在于：
- 我需要“By Domain-By厂别-By站点-By参数”计算出每个sheet_id的过货时间
- 然后再到对应的超规记录表中查询：该过货时间对应的周期是否有相应预警记录

所以我们可能需要仿照Step1：向超规记录表中写入预警项时，同步写入对应时间区间内的Sheet_ID
- 因为超规项较少，所以我认为“遍历所有超规项ID”的时间，要少于“遍历所有ID过货时间”的时间
- 此外，当前的异常告警的API（`api\anomaly`）本就在使用这项数据（`data\inline_domain\spc\sheet_membership`），创建该逻辑后可以复用

## Step3：集中性查询
但其实仅仅依赖“ID超规”和“趋势超规”预警，有时也并不能识别到异常：比如可能某些sheet_id对应的Inline数据明显恶化，但是其所属时间区间对应的数据被区间内其它ID拉低，导致最终并没有触发预警，抑或反之。

因此，我们还需要进行精细度最高的排查：集中性排查。

### References
Step1&Step已完成结果：
- 后端：`src\quality_trace_domain`
- 前端：`app\pages\不良追溯分析.py`
- API：`api\quality_trace`
- Skill：`skills\trace-id-history`
- 业务逻辑：`references\domain\quality_trace_domain`

### Design

| 监控因子 | 关联因子 | 判定维度 | 判定逻辑 |
| --- | --- | --- | --- |
| SPC-时间集中性 | 产品型号、Sheet_id、过货时间（周度） | 时间集中性（日度） | 详见下方“判定逻辑” |
| SPC-腔室集中性 | 产品型号、Sheet_id、过货腔室| 腔室集中性（周度） | 详见下方“判定逻辑”  |
| AOI_TT-时间集中性 | 产品型号、Sheet_id、过货时间（日度） | 时间集中性（日度） | 详见下方“判定逻辑” |
| AOI_RS-时间集中性  | 产品型号、Sheet_id、过货时间（日度）| 时间集中性（日度） | 详见下方“判定逻辑” |
| Q-Time-时间集中性 | 产品型号、Sheet_id、过货时间（日度） | 时间集中性（日度） | 详见下方“判定逻辑” |

判定逻辑：
- SPC-时间集中性：
    - 先列出这些sheet的过货周度
    - 每个周度统计过货数与cpk/cpm（仅根据筛选id对应的点位计算）
    - 综合考虑过货数和cpk/cpm，查看是否有一个周度过货数较多且cpk/cpm较差 
- SPC-腔室集中性：
    - 先列出这些sheet的过货腔室
    - 每个腔室统计过货数与cpk/cpm（仅根据筛选id对应的点位计算）
    - 综合考虑过货数和cpk/cpm，查看是否有一个腔室过货数较多且cpk/cpm较差 
- AOI_TT-时间集中性：
    - 先列出这些sheet的过货日度
    - 每个日度统计过货数与AOI_TT
    - 综合考虑过货数与AOI_TT，查看是否有一个日度过货数较多且AOI_TT较差
- AOI_RS-时间集中性：
    - 先列出这些sheet的过货日度
    - 每个日度统计过货数与AOI_RS
    - 综合考虑过货数与AOI_RS，查看是否有一个日度过货数较多且AOI_RS较差

难点：计算量极大，因为我们要“By Domain-By厂别-By站点-By参数”进行计算，所以我们必须限定查询范围，比如每次只能选择“一个Domain-一个厂别”

### Workflow
1. 请先分析上述设计，作为一名资深的数据分析师，给每种集中性设计一个算法
    - 首要因素：计算量毫无疑问是最先考虑的（因为计算资源是最大的限制），你可以为了优化计算速度而优化数据结构，必要时也可以优化业务逻辑
2. 请开发对应service及API，查询对应ID是否有某个维度的集中性：
    - 这里请你判断是否有必要将计算分配到用户端的设备上，本地只通过API返回相应数据，这样可以减少本机负荷
3. 请开发一个报表（输出至`app\pages`）：我建议新建一个“集中性分析”的界面
    - 筛选条件：我应该可以只能单选“Domain-厂别”进行查询（但是API本身支持全量查询）
    - 绘制图像：横坐标为分组（周度/腔室/日度），y1（柱体）为过货数，y2（折线）为衡量指标（cpk/cpm/AOI_TT/AOI_RS）
4. 请开发一个skill（输出至`skills`）：
    - 它可以获取用于绘制图像的数据，并内置一个图像绘制脚本来绘制图像，输出报告
5. 全部完成后，请将本次设计“集中性”查询相关的架构、算法、数据流写入：`references\domain\quality_trace_domain`