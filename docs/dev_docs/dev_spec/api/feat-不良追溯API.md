# Task：不良追溯开发
- 身份背景：我是一家OLED显示屏制造公司的大数据分析工程师
- 项目背景：我们正在开发的是一款面向客户的企业级报表，现在想要开发一款API来提取异常数据

## References
- 不良率报表：`app\pages\入库不良率分析看板.py`
- Q-Time报表：`app\pages\Q_Time监控报表.py`
- SPC报表：`app\pages\SPC监控报表.py`
- 寿命测试报表：`app\pages\寿命测试报表.py`
- 蒸镀材料报表：`app\pages\IQC蒸镀材料报表.py`

## Task1：不良率反查API查询
当我发现某个Lot超规，我想查前段哪些因子可能也发生了超规，需求如下
1. Sheet集中性判定
    - 判定规则：请帮我设计
    - 返回内容：
        - 如果有集中sheet，则取出所有集中sheet_id；如果第一步没有集中sheet，则取出该超规lot所有良损大于0的id
        - 同步返回对应的lot_id
2. 追溯查询
    - 按照step1提取出的sheet_id
    

- 超规预警

| 监控因子 | 关联因子 | 超规预警 | 判定逻辑 |
| --- | --- | --- | --- | --- |
| SPC | Sheet_id |OOC/OOS | CPK/CPM | 按照现有规格 |
| Q-Time | lot_id/Sheet_id | 规格线判定 | / |

- 趋势预警

| 监控因子 | 关联因子 | 趋势预警 | 判定逻辑 |
| --- | --- | --- | --- | --- |
| SPC | Sheet_id |OOC/OOS | 按照现有规格 |
| Q-Time | lot_id/Sheet_id | 规格线判定 | / |

