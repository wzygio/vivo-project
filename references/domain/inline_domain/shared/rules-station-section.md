# 发生站点与科室映射

2026-12-17 根据站点编码表的“第三码：主工艺”整理。异常 API 的“科室”使用下表中的主工艺名称，保留英文大小写和空格。

| 站点第三码 | 科室 |
|---|---|
| `0` | Clean |
| `1` | CVD |
| `2` | PVD |
| `3` | ELA |
| `4` | PHT |
| `5` | Dry ETCH |
| `6` | Strip |
| `7` | I/I (DOP) |
| `8` | OVEN (Cure) |
| `9` | AT &Asher |
| `A` | Wet ETCH |
| `C` | PI coat |

## 取值规则

1. 以 API 的单个“发生站点”为准。按文本去掉首尾空白，保留前导零，从左向右取第三个字符。字母转大写后查表。例如 `00100` 对应 CVD，`1A450` 对应 PHT，`1G650` 对应 Strip。
2. SPC（含 CPK、CPM）、CTQ、AOI_TT、AOI_RS 使用记录的站点。Q-Time 使用路径起点 `f_step`。Yield 缺少可定位的站点，科室与层别均为 `null`。
3. 站点不足三位或第三码未收录时，科室返回 JSON `null`，CSV 留空。仍沿用各来源原有的站点和层别完整性校验。历史案例包含多个责任工序时，需先确认检出站点，不能直接截取组合文本。
4. “部门”来自厂别，“层别”来自站点描述首个下划线之前的文字。两者均不参与科室推导。

## 维护位置

[公共查询](../../../../src/alert_domain/application/shared/public_events.py)在读取已发布记录时调用[站点规则](../../../../src/shared_kernel/core/station.py)，为各来源统一补充科室。新旧记录共用当前规则，调整映射无需重写超规工作簿或重新发布。科室仅用于返回与导出，不参与事件身份、授权、筛选或 Flag 判定。字段及示例见[异常 API 调用说明](../../api/anomaly/interaction-sheet-anomaly-api-client.md)。
