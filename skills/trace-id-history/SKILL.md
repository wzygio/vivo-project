---
name: trace-id-history
description: 按产品与 Lot、Sheet 追溯 ID 超规、趋势超规和批次关联，生成可核对的报告。支持直接批量输入，或按入库不良率超规预警获取 ID 后继续追溯。
---

# ID 与趋势超规追溯

复制整个 Skill 文件夹即可使用。通过 Python 3.11+ 标准库访问已部署的 API，无需项目源码、数据库或报表工作簿。下列命令在 Skill 目录执行，其他目录使用脚本的绝对路径。

## 准备

确保进程环境已设置可信 API 根地址 `VIVO_TRACE_API_URL`（如 `https://quality.example.com`，不含 `/api/v1`）和专用查询凭证 `VIVO_TRACE_API_KEY`。未设专用凭证时依次读取 `VIVO_API_KEY`、`API_KEY`。只使用已授权的服务地址和该服务的密钥，远程优先 HTTPS 或受保护的内网连接。不要打印凭证、写入脚本或作为命令行参数传递。脚本不读任何环境文件，不跟随重定向。

## 选择输入方式

**已有 ID**　指定产品和一种或两种 ID，可重复传入。保留前导零，勿按长度猜测对象类型。此路径只调用 `POST /api/v1/quality-traces/query`，无需入库权限。

```powershell
python -X utf8 scripts/query.py --product Z517 --lot-id L3Z66900T --sheet-id L3Z66900T19 --sheet-id L3Z66900T20 --section both
```

**按入库预警追溯**　用户明确要求入库超规关联时使用 `--from-yield`，需要两个接口相应权限。脚本先调用 `GET /api/v1/yield-traces`，再按产品提取、去重和提交 Lot、Sheet。无可用 ID 时不发起第二次查询。

```powershell
python -X utf8 scripts/query.py --from-yield --product Z517 --start-date 2026-11-16 --end-date 2026-12-13 --section both
```

- 入库来源省略日期时查询上一完整 ISO 周，省略产品时限于调用方获授权的启用产品。入库周与入库厂别仅用于取得目标 ID，前段历史单独判断。
- `--kind lot|trend`、`--factory`、`--start-date`、`--end-date`、`--defect-group`、`--defect-desc`、`--limit` 是入库专用选项，单独使用也启用入库来源。`--limit` 设置入库每页条数，两接口均自动翻页。勿与直接输入 ID 混用。
- 两条路径均支持 `--section id_history`（默认）、`--section trend_history`、`--section both`。仅有 Lot 时趋势查询需要补充 Sheet。用户未给 ID 也未选择入库来源时，询问目标产品和 ID。
- 如需桌面调试，使用装有 Tk 的 Python 运行 `python -X utf8 scripts/debug_ui.py`，Windows 也可双击 [debug.cmd](debug.cmd)。

## 输出与核对

默认输出 Markdown。需要完整机器可读结果时加 `--format json`。退出码 0 表示查询完成，2 表示部分结果，1 表示查询失败。参数格式错误由命令行解析器提示并显示用法。

1. 先检查整体 `complete`、各批 `queries[].meta.complete`、`failed_sources` 和 `coverage`。入库来源还需检查 `yield_complete` 与顶层 `failed_sources`。未选片、未覆盖、来源不可用或缺少控制限时说明限制，不能解释为正常。
2. 使用每批 `summary` 的事件数、对象数和来源分类。单产品超过 1,000 个去重 ID 会自动分批，同一事件可能跨批出现，勿直接相加。把正式记录、回算和待核实线索分开陈述，注明查询标识、数据版本与覆盖期。
3. 以 `matches[].matched_inputs` 引用输入 ID，保留实际返回的完整批号和命中 Glass。入库路径另有 `source_refs` 指向顶层 `traces`，同一事件可关联多个预警。JSON 索引从 0 开始，报告和桌面序号从 1 开始。
4. 引用具体事件及判定证据，不在本地重算。区分单片超规与所属周期、批次的异常。统计关联不证明缺陷原因。
