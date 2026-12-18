"""Export the submitted Yield chart data as an Excel workbook."""

from collections.abc import Callable, Iterator, Sequence
from datetime import date
from io import BytesIO

import pandas as pd
import streamlit as st

from app.charts.report_pdf import MAX_REPORT_BYTES, ReportExportError
from app.components.report_export import render_report_export_actions
from app.sections.yield_domain.chart_data import build_chart_data_signature, prepare_mapping_chart_matrices
from app.sections.yield_domain.yield_dashboard import (
    _get_code_trend_slices,
    _prepare_lot_code_dataframe,
    _prepare_sheet_chart_dataframe,
    _state_key_fragment,
)
from src.yield_domain.application.report_cache import YieldSourceGenerationChanged
from src.yield_domain.core.mapping.layout import MappingLayout, resolve_mapping_layout

YIELD_PAYLOAD_EXPORT_KEY = "yield_report_payload"
_XLSX_MIME_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
_MAX_WORKSHEET_ROWS = 1_048_576
_SCOPE_HEADERS = ("产品", "Defect Group", "Defect Code")
_RATE_FIELDS = {
    "total_panels": "过货数",
    "defect_panel_count": "不良 Panel 数",
    "defect_rate": "不良率",
}
_SHEET_FIELDS = {
    "月周天": {"period_type": "粒度", "time_period": "期间", **_RATE_FIELDS},
    "Mapping": {
        "batch_no": "批次", "row_label": "行", "column_label": "列",
        "batch_total_input": "批次投入数", "defect_panel_count": "不良 Panel 数",
    },
    "Lot": {"lot_id": "Lot ID", "warehousing_time": "入库日期", "week_label": "周别", **_RATE_FIELDS},
    "Sheet": {
        "lot_id": "Lot ID", "sheet_id": "Sheet ID", "warehousing_time": "入库日期",
        "array_input_time": "阵列投入时间", **_RATE_FIELDS,
    },
}


def _mapping_rows(
    mapping: pd.DataFrame, *, group: str, code: str, product_code: str,
    hotspot_scripts: list, layout: MappingLayout, data_signature: str,
) -> Iterator[pd.DataFrame]:
    batches, matrices, _, _ = prepare_mapping_chart_matrices(
        mapping, group, code, hotspot_scripts, product_code,
        {"row_labels": layout.row_labels, "column_labels": layout.column_labels}, data_signature,
    )
    if not batches:
        return

    coordinates = pd.MultiIndex.from_product(
        (layout.row_labels, layout.column_labels), names=("row_label", "column_label"),
    ).to_frame(index=False)
    batch_inputs = {}
    if "batch_total_input" in mapping.columns:
        scoped = mapping.loc[
            (mapping["defect_group"] == group) & (mapping["defect_desc"] == code),
            ["batch_no", "batch_total_input"],
        ]
        batch_inputs = scoped.drop_duplicates("batch_no").set_index("batch_no")["batch_total_input"].to_dict()
    for batch in batches:
        yield coordinates.assign(
            batch_no=batch, batch_total_input=batch_inputs.get(batch),
            defect_panel_count=matrices[batch].to_numpy().ravel(),
        )


def _iter_chart_rows(
    *, pairs: Sequence[tuple[str, str]], selected_lots: Sequence[str],
    mwd_code_data: dict, lot_data: dict, details: dict, hotspot_scripts: list,
    product_code: str, mapping_layout: dict | None, data_signature: str,
) -> Iterator[tuple[str, tuple[str, str, str], pd.DataFrame]]:
    mapping = details.get("mapping_data")
    layout = resolve_mapping_layout(mapping_layout)
    lots_by_group = (lot_data or {}).get("code_level_details", {})
    for (group, code), selected_lot in zip(pairs, selected_lots, strict=True):
        scope = (product_code, group, code)
        monthly, weekly, daily, _ = _get_code_trend_slices(mwd_code_data, code)
        for label, trend in (("月", monthly), ("周", weekly), ("天", daily)):
            if trend is not None and not trend.empty:
                if "defect_group" in trend.columns:
                    trend = trend.loc[trend["defect_group"] == group]
                yield "月周天", scope, trend.assign(period_type=label)

        if mapping is not None and not mapping.empty:
            for rows in _mapping_rows(
                mapping, group=group, code=code, product_code=product_code,
                hotspot_scripts=hotspot_scripts, layout=layout, data_signature=data_signature,
            ):
                yield "Mapping", scope, rows

        group_lots = {"code_level_details": {group: lots_by_group.get(group)}}
        yield "Lot", scope, _prepare_lot_code_dataframe(group_lots, code)
        if selected_lot:
            yield "Sheet", scope, _prepare_sheet_chart_dataframe(details.get("sheet_data"), selected_lot, group, code)


def _write_workbook(rows: Iterator[tuple[str, tuple[str, str, str], pd.DataFrame]]) -> bytes:
    with BytesIO() as output:
        with pd.ExcelWriter(
            output, engine="xlsxwriter", datetime_format="yyyy-mm-dd hh:mm:ss",
            engine_kwargs={"options": {"strings_to_formulas": False, "strings_to_urls": False}},
        ) as writer:
            next_row = dict.fromkeys(_SHEET_FIELDS, 1)
            percent_format = writer.book.add_format({"num_format": "0.0000%"})
            for sheet, fields in _SHEET_FIELDS.items():
                headers = [*_SCOPE_HEADERS, *fields.values()]
                pd.DataFrame(columns=headers).to_excel(writer, sheet_name=sheet, index=False)
                worksheet = writer.sheets[sheet]
                worksheet.freeze_panes(1, 0)
                worksheet.set_column(0, len(headers) - 1, 18)
                if "defect_rate" in fields:
                    rate_index = headers.index("不良率")
                    worksheet.set_column(rate_index, rate_index, 14, percent_format)

            for sheet, scope, frame in rows:
                if frame.empty:
                    continue
                start = next_row[sheet]
                next_row[sheet] += len(frame)
                if next_row[sheet] > _MAX_WORKSHEET_ROWS:
                    raise ReportExportError(f"{sheet} 的数据超出 Excel 行数上限，请缩小筛选范围后重试。")
                fields = _SHEET_FIELDS[sheet]
                values = frame.reindex(columns=fields).rename(columns=fields)
                for header, value in reversed(list(zip(_SCOPE_HEADERS, scope, strict=True))):
                    values.insert(0, header, value)
                values.to_excel(writer, sheet_name=sheet, startrow=start, index=False, header=False)

            for sheet, fields in _SHEET_FIELDS.items():
                writer.sheets[sheet].autofilter(0, 0, next_row[sheet] - 1, len(_SCOPE_HEADERS) + len(fields) - 1)

        if output.tell() > MAX_REPORT_BYTES:
            raise ReportExportError("图表数据过大，请缩小筛选范围后重试。")
        return output.getvalue()


def render_yield_data_export(
    *, period: tuple[date, date], pairs: list[tuple[str, str]], warning_lines: dict,
    mwd_code_data: dict, lot_data: dict, detail_loader: Callable[[], dict], hotspot_scripts: list,
    product_code: str, mapping_layout: dict | None, data_signature: str,
) -> None:
    prefix = f"yield_manual:{product_code}"
    selected_lots = tuple(
        str(st.session_state.get(f"compact_sheet_lot_{_state_key_fragment(prefix, group, code)}") or "")
        for group, code in pairs
    )
    start_date, end_date = period
    chart_signature = build_chart_data_signature(data_signature, warning_lines, hotspot_scripts, mapping_layout)
    filename = f"Yield_{product_code}_{start_date}_{end_date}.xlsx"

    def build() -> bytes:
        try:
            details = detail_loader()
        except YieldSourceGenerationChanged as error:
            raise ReportExportError("报表数据版本已变化，请刷新报表后重新导出。") from error
        if details.get("errors"):
            raise ReportExportError("部分报表明细暂不可用，请稍后重新导出。")

        return _write_workbook(_iter_chart_rows(
            pairs=pairs, selected_lots=selected_lots, mwd_code_data=mwd_code_data, lot_data=lot_data, details=details,
            hotspot_scripts=hotspot_scripts, product_code=product_code, mapping_layout=mapping_layout,
            data_signature=data_signature,
        ))

    with st.expander("图表数据导出（XLSX）", expanded=False):
        render_report_export_actions(
            key=YIELD_PAYLOAD_EXPORT_KEY, item_label="图表数据", format_label="XLSX", mime=_XLSX_MIME_TYPE,
            filename=filename, build=build, selection=(filename, chart_signature, tuple(pairs), selected_lots),
        )
