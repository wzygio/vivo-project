---
name: trace-id-history
description: 按 Lot、Sheet 追溯 ID 超规、趋势超规和批次关联，生成可核对的报告。可指定查询项目、模块及产品，支持批量输入或从入库不良率超规预警获取 ID。
---

# ID 与趋势超规追溯

复制整个 Skill 文件夹即可使用。通过 Python 3.11+ 标准库访问已部署的 API，无需项目源码、数据库或报表工作簿。下列命令在 Skill 目录执行，其他目录使用脚本的绝对路径。

## 准备

解压后打开与 `SKILL.md` 同目录的 `.env`，在 `API_KEY=` 后填入自己的查询密钥，保存为 UTF-8。不要添加 `.txt` 后缀。从源码安装且没有该文件时，先将 `.env.example` 复制为 `.env`。

```dotenv
API_URL=http://10.72.26.31:8890
API_KEY=
```

命令行、Agent 和桌面窗口每次查询都读取这个文件，不使用 Windows 用户环境变量、服务部署文件或其他目录的 `.env`。无需重启。文件含密钥后请勿转发、提交或输出其内容。默认 HTTP 地址仅限已批准的内网，其他部署请填写可信的 API 根地址，优先使用 HTTPS，不含 `/api/v1`。客户端不跟随重定向。

## 选择输入方式

**已有 ID**　传入一种或两种 ID，可重复传入。保留前导零，勿按长度猜测对象类型。此路径只调用 `POST /api/v1/quality-traces/query`，无需入库权限。产品未知时省略 `--product`，每批一次提交给服务端，在获授权的启用产品中查询。已知产品可用 `--product Z517` 限定。

```powershell
python -X utf8 scripts/query.py --lot-id L3Z66900T --sheet-id L3Z66900T19 --sheet-id L3Z66900T20
```

**按入库预警追溯**　用户明确要求入库超规关联时使用 `--from-yield`，需要两个接口相应权限。脚本先调用 `GET /api/v1/yield-traces`，再按产品提取、去重和提交 Lot、Sheet。无可用 ID 时不发起第二次查询。

```powershell
python -X utf8 scripts/query.py --from-yield --product Z517 --start-date 2026-11-16 --end-date 2026-12-13 --module SPC --module AOI_TT
```

- 入库来源省略日期时查询上一完整 ISO 周，省略产品时限于调用方获授权的启用产品。入库周与入库厂别仅用于取得目标 ID，前段历史单独判断。
- `--kind lot|trend`、`--factory`、`--start-date`、`--end-date`、`--defect-group`、`--defect-desc`、`--limit` 是入库专用选项，单独使用也启用入库来源。`--limit` 设置入库每页条数，两接口均自动翻页。勿与直接输入 ID 混用。
- 用户未给 ID 也未选择入库来源时，询问 Lot 或 Sheet ID。

## 选择追溯范围

两种输入方式默认查询全部适用且已授权的项目和模块。筛选只作用于统一追溯 API。用 `--section id_history` 限定 ID 超规，`--section trend_history` 限定趋势与批次关联，`--section both` 恢复默认。用 `--module` 指定一个模块，重复使用可多选。

| 模块 | 适用项目 |
| --- | --- |
| `SPC`、`AOI_TT`、`AOI_RS` | ID 超规、趋势与批次关联 |
| `Q-Time` | 仅 ID 超规，需 Lot |
| `IQC_LIFETIME`、`IQC_MATERIAL` | 仅趋势与批次关联，需相应 IQC 和 OLED 权限 |

```powershell
python -X utf8 scripts/query.py --lot-id L3Z66900T --module Q-Time
python -X utf8 scripts/query.py --sheet-id L3Z66900T19 --section trend_history --module SPC --module AOI_RS
```

第二条命令对应以下追溯请求体。直接调用 `query.run` 时传 `section="trend_history", modules=["SPC", "AOI_RS"]`。默认全选时省略请求体中的 `sections` 和 `modules`，由 API 确定适用范围。仅有 Lot 时趋势查询需要补充 Sheet。

```json
{"sheet_ids":["L3Z66900T19"],"sections":["trend_history"],"modules":["SPC","AOI_RS"]}
```

如需桌面调试，使用装有 Tk 的 Python 运行 `python -X utf8 scripts/debug_ui.py`，Windows 也可双击 [debug.cmd](debug.cmd)。选择查询项目并勾选追溯模块，切换项目后不兼容的选项会禁用。

## 输出与核对

默认输出 Markdown。需要完整机器可读结果时加 `--format json`。退出码 0 表示查询完成，2 表示部分结果，1 表示查询失败。参数格式错误由命令行解析器提示并显示用法。

1. 先核对各批 `queries[].meta` 中实际查询的 `products`、`sections`、`modules`。直接输入未指定产品时，顶层 `ids["*"]` 表示原始输入，按 `coverage[].product` 和 `matches[].product` 区分产品。检查整体 `complete`、各批 `meta.complete`、`meta.failed_sources` 和 `coverage`。入库来源还需检查 `yield_complete` 与顶层 `failed_sources`。未选片、未覆盖、来源不可用或缺少控制限时说明限制，不能解释为正常。
2. 使用每批 `summary` 的事件数、对象数和来源分类。单产品超过 1,000 个去重 ID 会自动分批，同一事件可能跨批出现，勿直接相加。把正式记录、回算和待核实线索分开陈述，注明查询标识、数据版本与覆盖期。
3. 以 `matches[].matched_inputs` 引用输入 ID，保留实际返回的完整批号和命中 Glass。入库路径另有 `source_refs` 指向顶层 `traces`，同一事件可关联多个预警。JSON 索引从 0 开始，报告和桌面序号从 1 开始。
4. 引用具体事件及判定证据，不在本地重算。区分单片超规与所属周期、批次的异常。统计关联不证明缺陷原因。
