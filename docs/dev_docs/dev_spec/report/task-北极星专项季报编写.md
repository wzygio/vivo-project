# Task：北极星专项年报编写
- 身份：我是一家OLED制造厂的员工，该项目是一个用于给客户展示厂内数据的报表。
- 背景：请根据当前报表系统中的各项数据，编写北极星Q4季报
- 统计范围：Q4季度相关数据（默认为Q4，部分模块需要统计此前所有季度的数据）
- 输出：输出到“季报PPT模板”中（替换掉原有页面）

## References

### Template
1. 季报PPT样例：`docs\project_files\report\北极星季报.pptx`
2. 季报PPT模板：`resources\report\北极星季报模板.pptx`

### Data Source
1. 良损汇总表：`resources\yield_domain\mwd_trend\yield_period_history.xlsx`
2. 季报数据汇总：`docs\dev_docs\generated\report\Q4季报汇总.md`
4. CPK达标率：`resources\inline_domain\monitor\北极星CPK汇总.xlsx`，缺失时间段的数据从以下文件中汇总
    - `resources\inline_domain\spc\spc_cpk_cpm_decoration.xlsx`
5. CPM达标率：`resources\inline_domain\monitor\北极星CPM汇总.xlsx`，缺失时间段的数据从以下文件中汇总
    - `resources\inline_domain\spc\spc_cpk_cpm_decoration.xlsx`
6. OOC超规片数量：`resources\inline_domain\monitor\北极星报警率汇总.xlsx`，缺失时间段的数据从以下文件中汇总
    - AOI_RS超规片：`resources\inline_domain\aoi_rs\aoi_rs_sheet_ooc_decoration.xlsx`
    - AOI_TT超规片：`resources\inline_domain\aoi_tt\aoi_tt_sheet_ooc_decoration.xlsx` 
    - SPC超规片：`resources\inline_domain\spc\spc_sheet_ooc_decoration.xlsx`
7. OOS超规片数量：`resources\inline_domain\monitor\北极星报警率汇总.xlsx`，缺失时间段的数据从以下文件中汇总
    - AOI_RS超规片：`resources\inline_domain\aoi_rs\aoi_rs_sheet_oos_decoration.xlsx`
    - AOI_TT超规片：`resources\inline_domain\aoi_tt\aoi_tt_sheet_oos_decoration.xlsx`
    - SPC超规片：`resources\inline_domain\spc\spc_sheet_oos_decoration.xlsx`

## Requirements
1. 数据汇总
    - 需要列出各类别明细
    - 统计2026所有季度，但数据更新仅限Q4季度相关的时间标签
    - 仅统计“Flag=FALSE”（代表不启用修饰逻辑，释放真实数据）的记录

---

# 汇总页面-P3
请统计以下指标，输出至“季报数据汇总”中：
- CPK达标率，CPK不达项
- CPM达标率，CPM不达项
- OOC超规片数量
- OOS超规片数量

要求如下：
- 需要列出各类别明细
- 统计2026所有季度，但数据更新仅限Q4季度相关的时间标签
- 仅统计“Flag=FALSE”（代表不启用修饰逻辑，释放真实数据）的记录

---

# 报表开发-P7
首先请编写系统开发的页面，输出至“季报PPT模板”中，替换原有页面：
1. 各季度开发报表及完成时间：报表源`app\pages`
    - Q1季度：
        - `app\pages\AOI_TT监控报表.py`: 2026M1
        - `app\pages\AOI_RS监控报表.py`: 2026M1
        - `app\pages\SPC监控报表.py`: 2026M2
        - `app\pages\CTQ监控报表.py`: 2026M2
    - Q2季度：
        - `app\pages\超规预警看板.py`: 2026M4
        - `app\pages\Q_Time监控报表.py`: 2026M5
        - `app\pages\关键备件报表.py`: 2026M6
    - Q3季度：
        - `app\pages\IJP溢流监控报表.py`: 2026M8
        - `app\pages\寿命测试报表.py`: 2026M9
        - `app\pages\IQC蒸镀材料报表.py`: 2026M9
        - `app\pages\自动预警看板.py`: 2026M9
    - Q4季度：
        - `app\pages\密集点测试报表.py`：2026M10
        - `app\pages\历史预警看板.py`：2026M11
2. 样式参考：“季报PPT样例”-P7
    - “功能介绍”：需要介绍统计或分析维度。比如`app\pages\入库良损分析看板.py`，可以介绍为：“By月周天、ByLot/Sheet别监控良损趋势及Mapping集中性”
    - “高清截图”：需添加高清图，否则图片放大无法看清

---

# 报警明细-P8
接下来请编写报警明细相关的报告，输出至“季报PPT模板”中，替换原有页面：

1. 数据汇总：请先汇总以下数据（2026年各季度，仅限“Flag=FALSE”），输出至“季报数据汇总”中：
    - 预警项：覆盖`app\pages\自动预警看板.py`中所有预警模块的预警项
        - 基础预警项：包含"OOC、OOS、CPK不达、CPM不达、复用“季报数据汇总”中的数据即可
        - 其它预警项：请根据“自动预警看板”溯源找到每个预警模块对应的文件，读取文件中的数据并汇总
    - 风险数（单位：k）：直接使用以下数据即可
        - Q1：85.5
        - Q2：38
        - Q3：5.7
        - Q4：1.9
    - 报废数（单位：k）：直接使用以下数据即可
        - Q1：8.55
        - Q2：3.8
        - Q3：0.57
        - Q4：0.19
2. PPT制作：样式参考“季报PPT样例”-P11
    - 预警汇总语句
    - 预警数统计图：X轴有两个维度
        - X1：“2026-Q1-Q2-Q3”
        - X2：“预警项、风险数、报废数”
    - 预警类型统计图：
        - 类型划分：根据“预警项”中的类别划分，但仅统计Q4季度的数据
        - 图表样式：饼状图
        - 插入位置：“预警类型统计图-占位”
    - 预警汇总表：将第一步汇总的数据填入

---

# 良损趋势-P22
接下来请编写良损相关的报告，输出至“季报PPT模板”中，替换原有页面：

### Step1：数据更新
1. 请先根据“指定良损”，更新“良损看板数据”（仅限Q4季度相关的时间标签）：
    - 指定良损：`resources\yield_domain\mwd_trend\入库良损修饰表.xlsx`
        - 规则：优先使用“指定良损”的值，退而求其次使用最近一个月度的“指定良损”，如果没有任何一个月有“指定良损”，则使用“当月良损”（该逻辑同`src\yield_domain\core\mwd_trend\mwd_trend_processor.py`一致）
        - 对应sheet：
            - Group级：“{产品型号}_Group级”，计算产品总良损仅需使用仅需使用“Group级”数据
            - Code级：“{产品型号}_Code级”
    - 良损看板数据：`resources\yield_domain\mwd_trend\yield_period_history.xlsx`
2. 完成后，请将每个产品的各季度良损数据输出到“季报数据汇总”中

### Step2：筛选Top5 Defect Code
统计所有产品的Top5 Defect Code，并绘制“By月度良损趋势推移图”（最近五月）：
- 图像样式：用颜色区分Defect Code的良损折线
- Top5判定规则：最近五月的月均良损

### Step3：编写报告
最后请根据“良损汇总表”的数据编写报告，主要包含以下两部分：
- 良损趋势推移图：把所有产品型号良损数据汇总到一个图像中
    - 只保留季不度良损图像，不绘制年度和月度图像
    - 增加趋势描述：例如“良损轻微改善；良损总体保持平稳”
    - 缩窄柱体，将七款产品汇总到一幅图中，中间留出一定空间来区分，坐标轴通过分隔栏划分（如图所示，但要美化一下）
- top5不良分析表：
    - 不良Code：Defect Code
    - 不良Group：Defect Group
    - 趋势推移图：“Step2”
    - 是否存在历史异常：一律填写“否”
    - 产品风险&处置：一律填写“/”
- 参考样式：“季报PPT样例”-P22

---

# 关键备件-P27
请对按照如下要求对关键备件的相关数据进行汇总，编写报告并输出至“季报PPT模板”中，替换原有页面：
- 数据源：`app\pages\关键备件报表.py`
    - 使用经过修饰后，最终展现在页面上的数据
- 汇总维度：by厂别，by 备件类型
- 字段：监控项次，超期项（使用进度＞100%，如果有则标红），即将超期项（使用进度＞95%），备注（近期“已更换”项次）
- 参考样式：“季报PPT样例”-P27

---

# 目录编写
按照当前PPT中节的划分，编写以下目录页插入到“PPT模板”：
- 汇总目录页：根据各节标题制作一个目录，插入到首页
- 各章节目录页：插入到各节的第一页
    - 要求：突出该章节节在总目录中的位置（比如加粗），而不是对该节下的各细项页制作一个新目录

