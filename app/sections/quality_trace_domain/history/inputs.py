"""Parse identifiers in memory. The HTTP API only receives explicit, typed IDs."""
from __future__ import annotations

import csv
from dataclasses import dataclass
from io import BytesIO, StringIO
from pathlib import Path
import re
from typing import Iterable
from zipfile import ZipFile

from openpyxl import load_workbook

MAX_BYTES = 2 * 1024 * 1024
MAX_ROWS = 10_000
MAX_COLUMNS = 64
MAX_IDS = 1_000
# line number, product, Lot, Sheet. Raw Excel values may be unsafe to stringify.
Row = tuple[int, object, object, object]


class InputError(ValueError):
    """A fixed, displayable correction for an input problem."""


@dataclass(frozen=True)
class Table:
    columns: list[str]
    rows: list[tuple[int, tuple]]

    def mapped(self, product: str | None, lot: str | None, sheet: str | None) -> list[Row]:
        selected = [label for label in (product, lot, sheet) if label]
        if not (lot or sheet):
            raise InputError("请选择 Lot 或 Sheet 所在的列。")
        if len(selected) != len(set(selected)) or not set(selected) <= set(self.columns):
            raise InputError("请为每个字段选择不同的有效列。")
        result = []
        for line, row in self.rows:
            record = dict(zip(self.columns, row))
            result.append((line, record.get(product),
                           record.get(lot), record.get(sheet)))
        return result


@dataclass(frozen=True)
class Preview:
    groups: dict[str | None, dict[str, list[str]]]
    lines: dict[tuple[str | None, str, str], list[int]]
    stats: list[dict]
    errors: list[dict]


def paste(product: str | None, lots: str, sheets: str) -> Iterable[Row]:
    for kind, block in (("lot", lots), ("sheet", sheets)):
        for number, line in enumerate(block.splitlines(), 1):
            for token in re.split(r"[\s,，]+", line):
                if token:
                    yield number, product, token if kind == "lot" else "", token if kind == "sheet" else ""


def _csv_rows(data: bytes) -> Iterable[tuple]:
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("gb18030")
    for row in csv.reader(StringIO(text, newline=""), strict=True):
        yield tuple(row)


def _xlsx_rows(data: bytes) -> Iterable[tuple]:
    with ZipFile(BytesIO(data)) as archive:
        items = archive.infolist()
        if len(items) > 512 or sum(item.file_size for item in items) > 16 * 1024 * 1024:
            raise InputError("工作簿展开后过大，请只保留查询所需的列和行。")
        if any(i.filename.lower().endswith("vbaproject.bin") for i in items):
            raise InputError("请上传不含宏的 XLSX 文件。")
    book = load_workbook(BytesIO(data), read_only=True, data_only=False, keep_links=False)
    try:
        if len(book.worksheets) != 1:
            raise InputError("请将需要查询的内容放在一个工作表中，并移除其他工作表。")
        page = book.worksheets[0]
        page.reset_dimensions()
        for row in page.iter_rows():
            # Only Excel text cells preserve ID spelling. Avoid formula caches and numeric coercion.
            yield tuple(c.value if c.value is None or c.data_type in ("s", "inlineStr") else False
                        for c in row)
    finally:
        book.close()


def read_file(name: str, data: bytes, header: bool = True) -> Table:
    """Reject ambiguous shapes instead of silently guessing or losing a column."""
    reader = {".csv": _csv_rows, ".xlsx": _xlsx_rows}.get(Path(name).suffix.lower())
    if not reader or not 0 < len(data) <= MAX_BYTES:
        raise InputError("请选择非空的 CSV 或 XLSX 文件，最大 2 MB。")
    columns = []
    values = []
    records = reader(data)
    try:
        for line, row in enumerate(records, 1):
            if line > MAX_ROWS + int(header) or len(row) > MAX_COLUMNS:
                raise InputError("文件最多支持 10,000 行数据和 64 列，请分批上传。")
            if not row or all(cell in (None, "") for cell in row):
                continue
            if not columns:
                if header:
                    columns = [c.strip() if isinstance(c, str) else "" for c in row]
                    if not all(columns) or len(set(c.lower() for c in columns)) != len(columns):
                        raise InputError("列名须为非空、唯一的文本，请检查表头。")
                    continue
                columns = [f"第 {n + 1} 列" for n in range(len(row))]
            if len(row) > len(columns):
                raise InputError(f"第 {line} 行超出首行列数，请检查数据。")
            values.append((line, row))
    except InputError:
        raise
    except Exception as exc:
        # Workbook and encoding exceptions may include raw cell contents.
        raise InputError("文件解析失败，请检查文件格式、编码及工作表内容。") from exc
    finally:
        records.close()
    if not values:
        raise InputError("文件中没有可供查询的数据行。")
    return Table(columns, values)


def _id(raw: object) -> str:
    if raw is None:
        return ""
    if not isinstance(raw, str) or raw.lstrip().startswith("="):
        raise InputError("请将 ID 以文本格式保存，不使用数字单元格或公式。")
    value = raw.strip()
    if len(value) > 128 or not value.isprintable() or re.search(r"[\s,，]", value):
        raise InputError("单个 ID 最多 128 位，不能包含空格、逗号或控制字符。")
    return value


def group(rows: Iterable[Row], enabled: list[str], *, selected_product: str | None = None) -> Preview:
    lines: dict[tuple[str | None, str, str], list[int]] = {}
    # None is an API-wide lookup. Never merge these rows into an explicitly scoped batch.
    groups = {p: {"lot_ids": [], "sheet_ids": []} for p in [None, *enabled]}
    duplicates = dict.fromkeys(groups, 0)
    errors = []
    for count, (number, product, lot, sheet) in enumerate(rows, 1):
        if count > MAX_ROWS:
            raise InputError("每次最多输入 10,000 行数据，请分批提交。")
        try:
            if product is not None and not isinstance(product, str):
                raise InputError("请将产品型号以文本格式保存。")
            code = (product or "").strip().upper() or selected_product
            if selected_product and code != selected_product:
                raise InputError("文件中的产品与所选产品不一致，请核对或选择全部启用产品。")
            if code not in groups:
                raise InputError("产品不在可选范围。")
            pair = {"lot": _id(lot), "sheet": _id(sheet)}
            if not any(pair.values()):
                raise InputError("所选 ID 列为空，请核对查询对象和列映射。")
        except InputError as exc:
            errors.append({"行号": number, "原因": str(exc)})
            continue
        for kind, value in pair.items():
            if not value:
                continue
            key = code, kind, value
            if key in lines:
                duplicates[code] += 1
            else:
                groups[code][f"{kind}_ids"].append(value)
                lines[key] = []
            lines[key].append(number)
    groups = {code: ids for code, ids in groups.items() if any(ids.values())}
    stats = []
    for code, ids in groups.items():
        lots, sheets = len(ids["lot_ids"]), len(ids["sheet_ids"])
        if lots + sheets > MAX_IDS:
            raise InputError("每组最多查询 1,000 个不同的 ID，请分批提交。")
        stats.append({"产品": code or "全部启用产品", "Lot": lots, "Sheet": sheets, "重复 ID": duplicates[code]})
    return Preview(groups, lines, stats, errors)
