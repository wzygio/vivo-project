"""Contract tests for the two local ID entry paths."""
from io import BytesIO

from openpyxl import Workbook
import pytest

from app.sections.quality_trace_domain.history import inputs

PRODUCTS = ["Z517", "M678"]


def _xlsx(*rows):
    out = BytesIO()
    book = Workbook()
    for row in rows:
        book.active.append(row)
    book.save(out)
    return out.getvalue()


def test_batch_preserves_input_lines_types_and_product_boundaries():
    pasted = inputs.paste("Z517", "001，001, B  \n001", "001\tX")
    preview = inputs.group(pasted, PRODUCTS)
    assert preview.groups == {"Z517": {"lot_ids": ["001", "B"], "sheet_ids": ["001", "X"]}}
    assert preview.lines["Z517", "lot", "001"] == [1, 1, 2]
    assert preview.stats[0]["重复 ID"] == 2


@pytest.mark.parametrize("name", ["target.csv", "target.xlsx"])
def test_file_aliases_resolve_without_sending_other_columns(name):
    cells = [("批号", "型号", "片号", "备注"), ("001", "M678", "X", "a"),
             ("001", "Z517", "X", "b"), ("001", "M678", "", "c")]
    data = (_xlsx(*cells) if name.endswith("xlsx")
            else "\n".join(",".join(r) for r in cells).encode("utf-8-sig"))
    file = inputs.read_file(name, data)
    preview = inputs.group(file.mapped("型号", "批号", "片号"), PRODUCTS)
    assert list(preview.groups) == PRODUCTS
    assert preview.groups["Z517"] == {"lot_ids": ["001"], "sheet_ids": ["X"]}
    assert preview.lines["M678", "lot", "001"] == [2, 4]
    assert preview.groups["M678"] == preview.groups["Z517"]
    assert not preview.errors


def test_single_column_no_header_requires_only_explicit_type():
    file = inputs.read_file("one.csv", b"001\n002", header=False)
    name = file.columns[0]
    assert inputs.group(file.mapped(None, None, name), PRODUCTS).groups == {
        None: {"lot_ids": [], "sheet_ids": ["001", "002"]},
    }
    for labels in [(None, name, name), (None, None, None)]:
        with pytest.raises(inputs.InputError):
            file.mapped(*labels)


@pytest.mark.parametrize("name, content", [
    ("test.csv", b""), ("test.csv", b"product,product\nZ517,Z517"), ("test.csv", b"lot_id\n"),
    ("test.xlsx", b"corrupt"), ("test.csv", b"lot_id\nbad,columns"),
    ("test.csv", b"a" * (inputs.MAX_BYTES + 1)), ("test.xls", b"lot_id\n001"),
    ("test.csv", b"lot_id\n" + b"L012\n" * (inputs.MAX_ROWS + 1)),
], ids=["empty", "duplicate", "header", "broken", "extra", "oversized", "legacy", "rows"])
def test_empty_malformed_or_large_file_is_rejected(name, content):
    with pytest.raises(inputs.InputError):
        inputs.read_file(name, content)


def test_bad_rows_never_partially_submit_or_expose_disabled_products():
    data = _xlsx(["product", "lot_id", "sheet_id"], ["Z517", 123, "OK"],
                 ["Z517", "=2+2", None], ["DISABLED", "ABC", None],
                 ["Z517", None, None], ["M678", "001", None])
    file = inputs.read_file("ids.xlsx", data)
    preview = inputs.group(file.mapped("product", "lot_id", "sheet_id"), PRODUCTS)
    assert preview.groups == {"M678": {"lot_ids": ["001"], "sheet_ids": []}}
    assert [e["行号"] for e in preview.errors] == [2, 3, 4, 5]
    assert "DISABLED" not in str(preview.errors)


def test_per_product_request_limit_is_never_truncated():
    pasted = inputs.paste("Z517", " ".join(str(i) for i in range(1001)), "")
    with pytest.raises(inputs.InputError, match="1,000"):
        inputs.group(pasted, PRODUCTS)


def test_empty_product_is_an_independent_scope_and_invalid_cells_cannot_widen_it():
    data = _xlsx(["product", "sheet_id"], ["Z517", "001"], [None, "001"],
                 ["  ", "001"], [23, "002"], ["=2+2", "002"])
    table = inputs.read_file("ids.xlsx", data)
    preview = inputs.group(table.mapped("product", None, "sheet_id"), PRODUCTS)
    assert preview.groups[None] == preview.groups["Z517"] == {"sheet_ids": ["001"], "lot_ids": []}
    assert preview.lines[None, "sheet", "001"] == [3, 4]
    assert preview.lines["Z517", "sheet", "001"] == [2]
    assert [entry["行号"] for entry in preview.errors] == [5, 6]
