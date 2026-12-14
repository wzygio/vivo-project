# Task1：M626黑屏履历调查
你好，请帮助我提取“M626”-“特定ID”-“特点参数”的数据，并绘制箱线图

## References
1. 筛选ID（Sheet ID）：
```
L3MY5C01919
L3MY5C00X20
L3MY5C02222
L3MY5C00812
L3MY5C01219
L3MY6200A07
L3MY5C00A03
L3MY5C01924
L3MY6300612
L3MY5C01901
L3MY5C01W12
L3MY6500212
L3MY5C02J01
L3MY5C00Q29
L3MY5C00G15
L3MY5C00W30
L3MY6200P25
L3MY5C00914
L3MY5C01210
L3MY5C00U01
L3MY5C00G18
L3MY6300C17
L3MY5C01J06
L3MY5C01B15
L3MY5C01Q09
L3MY5C01J10
L3MY5C00V10
```
2. 筛选条件：参考报表：`app\pages\SPC监控报表.py`
    - 产品型号：M626
    - 筛选厂别：ARRAY
    - 筛选站点（未监控站点可以跳过）：
        - 膜厚：`11140、12140、14140、17840`
        - CD：`14650、15650、18650、1J650`
    - 筛选参数：
        - 膜厚：“SE”开头的参数
        - CD：“CD”开头的参数
    - 时间范围：这些ID可能分布在“25年12月”到“26年2月”这三个月期间，因此数据快照中应该是没有数据的`data\inline_domain\spc`，需要从底层数据表（`eda.spc_tzbjx_array`）中捞取
3. 数据捞取：请参考`src\inline_domain\infrastructure\spc\spc_repository.py`，直接从数据库中捞取出“原始数据”即可，不需要进行当前项目中后续的修饰逻辑
4. 数据输出：输出格式包括以下两种
    - 原始数据：输出为xlsx文件
    - 图像绘制：根据当前绘图逻辑绘制By Sheet别箱线图分为“By时间趋势”和“By腔室”两种，分别输出到一个文件中（`app\pages\SPC监控报表.py`）
