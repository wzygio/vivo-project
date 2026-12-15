from contextlib import nullcontext

import pandas as pd
import pytest

from app.sections.equipment_domain import parts_filters
from app.sections.equipment_domain import parts_dashboard


def test_measurement_time_is_displayed_as_date_without_mutating_source(monkeypatch):
    frames = []
    monkeypatch.setattr(parts_dashboard.st, "dataframe", lambda df, **kwargs: frames.append(df))
    source = pd.DataFrame({"测量时间": ["2026-09-10 14:37:07", None]})
    original = source.copy()
    parts_dashboard.render_parts_table(source)
    assert frames[0]["测量时间"].tolist() == ["2026-09-10", ""]
    pd.testing.assert_frame_equal(source, original)


def _report_df() -> pd.DataFrame:
    return pd.DataFrame({
        "厂别": ["Array", "Array", "Array", "TP"],
        "设备类型": ["PVD", "PVD", "ETCH", "CVD"],
        "备件类型": ["Target", "Mask", "Shield", "Target"],
        "膜层": ["MO", "TI", "ITO", "ITO"],
    })


def test_parts_filters_are_multi_select_and_empty_by_default(monkeypatch) -> None:
    calls: list[dict[str, object]] = []
    selections = {
        "厂别": ["Array"],
        "设备类型": ["PVD"],
        "备件类型": ["Target"],
    }

    def fake_multiselect(label, options, **kwargs):
        calls.append({"label": label, "options": options, **kwargs})
        return selections[label]

    monkeypatch.setattr(parts_filters.st, "columns", lambda *_args, **_kwargs: [
        nullcontext(),
        nullcontext(),
        nullcontext(),
    ])
    monkeypatch.setattr(parts_filters.st, "multiselect", fake_multiselect)

    selected = parts_filters.render_parts_filters(_report_df())

    assert selected == (["Array"], ["PVD"], ["Target"])
    assert [call["label"] for call in calls] == ["厂别", "设备类型", "备件类型"]
    assert all(call["default"] == [] for call in calls)
    assert calls[0]["options"] == ["ARRAY", "TP"]
    assert calls[1]["options"] == ["ETCH", "PVD"]
    assert calls[2]["options"] == ["Mask", "Target"]


def test_cascading_filter_options_follow_factory_then_equipment() -> None:
    factories, equipment_types, part_types = (
        parts_filters.build_cascading_filter_options(
            _report_df(),
            selected_factories=["Array"],
            selected_equipment_types=["PVD"],
        )
    )

    assert factories == ["ARRAY", "TP"]
    assert equipment_types == ["ETCH", "PVD"]
    assert part_types == ["Mask", "Target"]


def test_parts_filters_apply_all_selected_dimensions() -> None:
    filtered = parts_filters.apply_parts_filters(
        _report_df(),
        selected_factories=["Array"],
        selected_equipment_types=["PVD"],
        selected_part_types=["Target"],
    )

    assert filtered.index.tolist() == [0]


def test_empty_parts_filter_selection_keeps_all_rows() -> None:
    report_df = _report_df()

    filtered = parts_filters.apply_parts_filters(
        report_df,
        selected_factories=[],
        selected_equipment_types=[],
        selected_part_types=[],
    )

    pd.testing.assert_frame_equal(filtered, report_df)
    assert filtered is not report_df


def test_array_factory_casing_does_not_split_cvd_from_existing_parts():
    source = pd.DataFrame({
        "厂别": ["Array", "ARRAY", "OLED"],
        "设备类型": ["PVD", "CVD", "CVD"],
        "备件类型": ["Target", "Backplate", "Mask"],
    })
    original = source.copy(deep=True)
    factories, equipment, parts = parts_filters.build_cascading_filter_options(
        source, selected_factories=["ARRAY"], selected_equipment_types=[],
    )
    assert factories == ["ARRAY", "OLED"]
    assert equipment == ["CVD", "PVD"]
    assert parts == ["Backplate", "Target"]
    for selected in (["ARRAY"], ["Array"]):
        filtered = parts_filters.apply_parts_filters(
            source, selected_factories=selected, selected_equipment_types=[],
            selected_part_types=[],
        )
        assert filtered.index.tolist() == [0, 1]
    assert parts_dashboard._prepare_parts_table(source)["厂别"].tolist() == ["ARRAY", "ARRAY", "OLED"]
    pd.testing.assert_frame_equal(source, original)


def test_trend_row_requires_an_explicit_table_selection() -> None:
    report_df = _report_df()

    assert parts_filters.get_selected_parts_row(
        report_df,
        {"selection": {"rows": []}},
    ) is None

    selected = parts_filters.get_selected_parts_row(
        report_df,
        {"selection": {"rows": [1]}},
    )
    assert selected is not None
    assert selected["备件类型"] == "Mask"


def test_parts_tables_never_expose_parameter_columns(monkeypatch) -> None:
    captured_column_orders: list[list[str]] = []
    captured_frames: list[pd.DataFrame] = []

    def fake_dataframe(_df, **kwargs):
        captured_frames.append(_df.copy())
        captured_column_orders.append(list(kwargs["column_order"]))
        return {"selection": {"rows": []}}

    monkeypatch.setattr(parts_dashboard.st, "dataframe", fake_dataframe)
    report_df = pd.DataFrame({
        "厂别": ["Array"],
        "备件类型": ["Target"],
        "设备类型": ["PVD"],
        "膜层": ["MO"],
        "制程": ["DEPO"],
        "寿命规格": [41000.0],
        "站点": ["1K200"],
        "机台号-腔室": ["3AFS01-SPU-PM5"],
        "参数名称": ["%TRGTLIFE%_G_MAX"],
        "匹配参数名": ["P5_TRGTLIFE_G_MAX"],
        "测量值": [30000.0],
        "原始测量值": [45000.0],
        "数据修饰": ["超规修饰"],
        "使用进度": [73.17],
        "预警状态": ["正常"],
        "测量时间": ["2026-07-15 08:30:00"],
        "时间类型": ["实测"],
    })

    parts_dashboard.render_parts_table(report_df)
    parts_dashboard.render_parts_table_selectable(report_df)

    assert "参数名称" not in parts_dashboard.PARTS_TABLE_COLUMN_ORDER
    assert "匹配参数名" not in parts_dashboard.PARTS_TABLE_COLUMN_ORDER
    assert len(captured_column_orders) == 2
    for column_order in captured_column_orders:
        assert "参数名称" not in column_order
        assert "匹配参数名" not in column_order
        assert all(not column.startswith("__FABRICATED_PART__") for column in column_order)
    for frame in captured_frames:
        assert set(frame.columns) == set(parts_dashboard.PARTS_TABLE_COLUMN_ORDER)
        assert frame["测量值"].tolist() == [30000.0]
        assert "时间类型" not in frame.columns
    assert report_df["原始测量值"].tolist() == [45000.0]
    assert report_df["数据修饰"].tolist() == ["超规修饰"]


def test_station_display_preserves_codes_and_removes_excel_decimal_suffix(monkeypatch) -> None:
    captured = []
    monkeypatch.setattr(
        parts_dashboard.st, "dataframe", lambda frame, **kwargs: captured.append(frame)
    )
    source = pd.DataFrame({"站点": [12200.0, "18200.0", "00120.00", "1K500", "13500.0 43500.0", None]})
    original = source.copy(deep=True)

    parts_dashboard.render_parts_table(source)

    assert captured[0]["站点"].iloc[:5].tolist() == [
        "12200", "18200", "00120", "1K500", "13500 43500",
    ]
    assert pd.isna(captured[0]["站点"].iloc[5])
    pd.testing.assert_frame_equal(source, original)


def test_mixed_date_and_numeric_values_support_arrow_and_exclude_progress(monkeypatch):
    import pyarrow as pa

    captured = []
    monkeypatch.setattr(parts_dashboard.st, "dataframe", lambda frame, **kwargs: captured.append((frame, kwargs)))
    source = pd.DataFrame({
        "测量值": [pd.Timestamp("2026-02-01"), 2477 + 352 / 30],
        "寿命规格": ["2年", 6500], "进度": [None, 352],
        "原始测量值": [46054, 2477], "预警": ["", ""],
    })
    parts_dashboard.render_parts_table(source)
    parts_dashboard.render_parts_table_selectable(source)
    for frame, kwargs in captured:
        assert frame["测量值"].tolist() == ["2026-02-01", "2489"]
        assert frame["寿命规格"].tolist() == ["2年", "6500"]
        assert set(frame.columns) == {"测量值", "寿命规格"}
        assert kwargs["column_config"]["测量值"]["type_config"]["type"] == "text"
        pa.Table.from_pandas(frame)


def test_empty_table_shows_business_message_without_data(monkeypatch):
    messages = []
    monkeypatch.setattr(parts_dashboard.st, "info", messages.append)
    monkeypatch.setattr(parts_dashboard.st, "dataframe", lambda *args, **kwargs: pytest.fail("empty table sent"))
    parts_dashboard.render_parts_table(pd.DataFrame())
    assert messages == ["当前筛选条件下没有数据。"]


def test_numeric_only_selection_retains_numeric_sorting(monkeypatch):
    captured = []
    monkeypatch.setattr(parts_dashboard.st, "dataframe", lambda frame, **kwargs: captured.append(frame))
    source = pd.DataFrame({"测量值": pd.Series([12257.71, 2524.31, None], dtype=object)})
    original = source.copy(deep=True)
    parts_dashboard.render_parts_table(source)
    assert pd.api.types.is_integer_dtype(captured[0]["测量值"])
    assert captured[0]["测量值"].iloc[:2].tolist() == [12258, 2524]
    assert pd.isna(captured[0]["测量值"].iloc[2])
    pd.testing.assert_frame_equal(source, original)
