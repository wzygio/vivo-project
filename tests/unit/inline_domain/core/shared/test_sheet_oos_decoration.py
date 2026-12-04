from pathlib import Path
from zipfile import BadZipFile

import pandas as pd
import pytest

from src.inline_domain.core.shared.sheet_oos_decoration import (
    OOS_DECORATION_FILE_NAME,
    OOS_KEY_COLUMNS,
    _exclude_delete_flagged_measurements,
    apply_sheet_oos_decoration,
    build_sheet_oos_detail,
    merge_detail_with_decoration_flags,
)
from src.inline_domain.infrastructure.shared import (
    sheet_oos_decoration_repository as sheet_oos_decoration,
)
from src.inline_domain.infrastructure.shared.sheet_oos_decoration_repository import (
    load_sheet_oos_decoration,
    persist_sheet_oos_decoration,
)
from src.shared_kernel.utils.excel_tools import replace_workbook_sheets
from src.shared_kernel.config import ConfigLoader


def _sheet_features() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "factory": "OLED",
                "prod_code": "Z571",
                "step_id": "21200",
                "param_name": "PPA_B_X",
                "sheet_id": "S1",
                "sheet_start_time": "2026-07-01 08:00:00",
                "sheet_max": 7.5,
                "sheet_min": -1.0,
                "sheet_mean": 0.5,
                "usl": 6.0,
                "lsl": -6.0,
            },
            {
                "factory": "OLED",
                "prod_code": "Z571",
                "step_id": "21200",
                "param_name": "PPA_B_X",
                "sheet_id": "S2",
                "sheet_start_time": "2026-07-01 09:00:00",
                "sheet_max": 2.0,
                "sheet_min": -7.5,
                "sheet_mean": -0.5,
                "usl": 6.0,
                "lsl": -6.0,
            },
            {
                "factory": "OLED",
                "prod_code": "Z571",
                "step_id": "21200",
                "param_name": "PPA_B_X",
                "sheet_id": "S3",
                "sheet_start_time": "2026-07-01 10:00:00",
                "sheet_max": 2.0,
                "sheet_min": -1.0,
                "sheet_mean": 0.2,
                "usl": 6.0,
                "lsl": -6.0,
            },
        ]
    )


def _raw_measurements() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "factory": "OLED",
                "prod_code": "Z571",
                "step_id": "21200",
                "param_name": "PPA_B_X",
                "sheet_id": "S1",
                "sheet_start_time": "2026-07-01 08:00:00",
                "site_name": "P1",
                "unit_id": "3CEE01-PPA",
                "param_value": 7.5,
            },
            {
                "factory": "OLED",
                "prod_code": "Z571",
                "step_id": "21200",
                "param_name": "PPA_B_X",
                "sheet_id": "S1",
                "sheet_start_time": "2026-07-01 08:00:00",
                "site_name": "P2",
                "unit_id": "3CEE01-PPA",
                "param_value": 1.0,
            },
            {
                "factory": "OLED",
                "prod_code": "Z571",
                "step_id": "21200",
                "param_name": "PPA_B_X",
                "sheet_id": "S2",
                "sheet_start_time": "2026-07-01 09:00:00",
                "site_name": "P1",
                "unit_id": "3CEE02-PPA",
                "param_value": -7.5,
            },
        ]
    )


def test_build_sheet_oos_detail_detects_sheet_extreme_oos() -> None:
    detail = build_sheet_oos_detail(_sheet_features())

    assert detail["sheet_id"].tolist() == ["S1", "S2"]
    assert detail["oos_type"].tolist() == ["USL", "LSL"]
    assert set(["factory", "prod_code", "step_id", "param_name", "sheet_id", "sheet_max", "sheet_min", "sheet_mean"]).issubset(
        detail.columns
    )


def test_oos_and_ooc_defaults_are_independent_and_previews_match(tmp_path, monkeypatch):
    from src.inline_domain.application.shared.sheet_oos_decoration_service import prepare_sheet_oos_decoration

    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    path = tmp_path / "config" / "global.yaml"
    path.parent.mkdir()
    path.write_text("decoration:\n  default_flags:\n    spc_oos: false\n", encoding="utf-8")
    measurements, features = _raw_measurements(), _sheet_features()
    preview = prepare_sheet_oos_decoration(measurements, features, tmp_path, persist_files=False, scope="spc")
    assert preview.decoration_df["flag"].tolist() == [False, False]
    assert preview.raw_measurements_df["param_value"].tolist() == measurements["param_value"].tolist()

    initial = prepare_sheet_oos_decoration(measurements, features, tmp_path, scope="spc")
    assert initial.decoration_df["flag"].tolist() == [False, False]
    ooc = persist_sheet_oos_decoration(
        tmp_path, build_sheet_oos_detail(features), "ooc.xlsx", scope="spc", alarm_type="ooc",
    )
    assert ooc["flag"].tolist() == [True, True]
    path.write_text("decoration:\n  default_flags:\n    spc_oos: true\n", encoding="utf-8")
    refreshed = prepare_sheet_oos_decoration(measurements, features, tmp_path, scope="spc")
    assert refreshed.decoration_df["flag"].tolist() == [False, False]


def test_apply_sheet_oos_decoration_clips_flagged_points_inside_specs_deterministically() -> None:
    decorated_a = apply_sheet_oos_decoration(_raw_measurements(), _sheet_features())
    decorated_b = apply_sheet_oos_decoration(_raw_measurements(), _sheet_features())

    s1_value = decorated_a.loc[decorated_a["sheet_id"] == "S1", "param_value"].iloc[0]
    s2_value = decorated_a.loc[decorated_a["sheet_id"] == "S2", "param_value"].iloc[0]

    assert s1_value < 6.0
    assert s1_value > -6.0
    assert s2_value > -6.0
    assert s2_value < 6.0
    assert decorated_a["param_value"].tolist() == decorated_b["param_value"].tolist()


def test_apply_sheet_oos_decoration_keeps_real_values_when_flag_false() -> None:
    decoration_df = build_sheet_oos_detail(_sheet_features())
    decoration_df["flag"] = [False, True]

    decorated = apply_sheet_oos_decoration(_raw_measurements(), _sheet_features(), decoration_df)

    assert decorated.loc[decorated["sheet_id"] == "S1", "param_value"].iloc[0] == 7.5
    assert decorated.loc[decorated["sheet_id"] == "S2", "param_value"].iloc[0] > -6.0


def test_apply_sheet_oos_decoration_excludes_delete_flagged_sheet_points() -> None:
    decoration_df = build_sheet_oos_detail(_sheet_features())
    decoration_df["flag"] = [" Delete ", True]
    s1_point = _raw_measurements().iloc[[0]]
    raw_measurements = pd.concat(
        [
            _raw_measurements(),
            s1_point.assign(param_name="OTHER_PARAM"),
            s1_point.assign(step_id="OTHER_STEP"),
            s1_point.assign(prod_code="OTHER_PRODUCT"),
        ],
        ignore_index=True,
    )

    decorated = apply_sheet_oos_decoration(
        raw_measurements,
        _sheet_features(),
        decoration_df,
    )

    assert set(decorated["sheet_id"]) == {"S1", "S2"}
    s1_rows = decorated.loc[decorated["sheet_id"] == "S1"]
    assert len(s1_rows) == 3
    assert "OTHER_PARAM" in set(s1_rows["param_name"])
    assert "OTHER_STEP" in set(s1_rows["step_id"])
    assert "OTHER_PRODUCT" in set(s1_rows["prod_code"])
    assert decorated.loc[decorated["sheet_id"] == "S2", "param_value"].iloc[0] > -6.0


def test_merge_detail_preserves_delete_action_but_ignores_edited_statistics() -> None:
    detail = build_sheet_oos_detail(_sheet_features())
    existing = detail.copy()
    existing["flag"] = [" delete ", False]
    existing.loc[existing["sheet_id"] == "S1", ["sheet_min", "sheet_max", "sheet_mean"]] = [
        -999.0,
        999.0,
        123.0,
    ]

    merged = merge_detail_with_decoration_flags(
        detail,
        existing,
    )
    s1 = merged.loc[merged["sheet_id"] == "S1"].iloc[0]
    original_s1 = detail.loc[detail["sheet_id"] == "S1"].iloc[0]

    assert s1["flag"] == "Delete"
    assert s1[["sheet_min", "sheet_max", "sheet_mean"]].to_dict() == original_s1[
        ["sheet_min", "sheet_max", "sheet_mean"]
    ].to_dict()


def test_load_sheet_oos_decoration_falls_back_to_excel_com_for_encrypted_file(
    monkeypatch,
    tmp_path: Path,
) -> None:
    product_dir = tmp_path / "resources"
    product_dir.mkdir(parents=True)
    decoration_path = product_dir / OOS_DECORATION_FILE_NAME
    decoration_path.write_bytes(b"\x00\x00\x00\x00enterprise-encrypted")
    expected = build_sheet_oos_detail(_sheet_features()).assign(flag=["Delete", False])

    monkeypatch.setattr(
        sheet_oos_decoration.pd,
        "read_excel",
        lambda *args, **kwargs: (_ for _ in ()).throw(BadZipFile("not a zip file")),
    )
    monkeypatch.setattr(
        sheet_oos_decoration,
        "_read_encrypted_xlsx_via_com",
        lambda path, sheet_name=None: expected if path == decoration_path else pd.DataFrame(),
        raising=False,
    )

    loaded = load_sheet_oos_decoration(product_dir, sheet_name="M678")

    assert loaded["flag"].tolist() == ["Delete", False]


def test_persist_sheet_oos_decoration_does_not_overwrite_unreadable_existing_file(
    monkeypatch,
    tmp_path: Path,
) -> None:
    product_dir = tmp_path / "resources"
    product_dir.mkdir(parents=True)
    decoration_path = product_dir / OOS_DECORATION_FILE_NAME
    original_bytes = b"\x00\x00\x00\x00enterprise-encrypted"
    decoration_path.write_bytes(original_bytes)

    # Enumeration has its own COM fallback; isolate it as well as content reads.
    monkeypatch.setattr(sheet_oos_decoration, "list_workbook_sheet_names", lambda _path: None)

    monkeypatch.setattr(
        sheet_oos_decoration.pd,
        "read_excel",
        lambda *args, **kwargs: (_ for _ in ()).throw(BadZipFile("not a zip file")),
    )
    monkeypatch.setattr(
        sheet_oos_decoration,
        "_read_encrypted_xlsx_via_com",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("Excel unavailable")),
    )

    with pytest.raises(sheet_oos_decoration.SheetOosDecorationReadError):
        persist_sheet_oos_decoration(
            product_dir,
            build_sheet_oos_detail(_sheet_features()),
            sheet_name="M678",
        )

    assert decoration_path.read_bytes() == original_bytes


def test_persist_sheet_oos_decoration_writes_only_decoration_and_preserves_flags(tmp_path: Path) -> None:
    product_dir = tmp_path / "resources"
    detail = build_sheet_oos_detail(_sheet_features())

    decoration = persist_sheet_oos_decoration(product_dir, detail, sheet_name="Z571")
    assert not (product_dir / "spc_sheet_oos_detail.xlsx").exists()
    assert (product_dir / OOS_DECORATION_FILE_NAME).exists()
    assert decoration["flag"].tolist() == [True, True]

    # 用户在决策 sheet（Z571__flags）中把 S1 改为 False；同时验证其他 sheet 不受影响
    decisions = decoration[[*OOS_KEY_COLUMNS, "flag"]].copy()
    decisions.loc[decisions["sheet_id"] == "S1", "flag"] = False
    other_sheet_df = pd.DataFrame([{"prod_code": "OTHER", "note": "keep-me"}])
    write_result = replace_workbook_sheets(
        product_dir / OOS_DECORATION_FILE_NAME,
        {"Z571__flags": decisions, "OTHER": other_sheet_df},
    )
    assert write_result.written, write_result.error

    updated = persist_sheet_oos_decoration(product_dir, detail, sheet_name="Z571")
    loaded = load_sheet_oos_decoration(product_dir, sheet_name="Z571")

    assert bool(updated.loc[updated["sheet_id"] == "S1", "flag"].iloc[0]) is False
    assert bool(loaded.loc[loaded["sheet_id"] == "S1", "flag"].iloc[0]) is False
    # 共享工作簿中的其他 sheet 不受影响
    other_loaded = pd.read_excel(product_dir / OOS_DECORATION_FILE_NAME, sheet_name="OTHER")
    assert other_loaded["note"].tolist() == ["keep-me"]


def test_generic_key_columns_round_trip_for_non_spc_modules(tmp_path: Path) -> None:
    """Non-SPC modules (e.g. aoi) reuse the same workbook machinery with their own key columns."""
    key_columns = ["prod_code", "step_id", "tt_name", "sheet_id"]
    detail_df = pd.DataFrame(
        [
            {"prod_code": "Z571", "step_id": "1A250", "tt_name": "TT1", "sheet_id": "S1",
             "factory": "OLED", "start_time": "2026-07-01", "tt_qty": 12.0, "usl": 10.0},
            {"prod_code": "Z571", "step_id": "1A250", "tt_name": "TT1", "sheet_id": "S2",
             "factory": "OLED", "start_time": "2026-07-02", "tt_qty": 15.0, "usl": 10.0},
        ]
    )

    decoration_df = sheet_oos_decoration.persist_sheet_oos_decoration(
        tmp_path, detail_df, "aoi_tt_sheet_oos_decoration.xlsx", "Z571",
        key_columns=key_columns,
    )

    assert decoration_df["flag"].tolist() == [True, True]
    assert list(decoration_df.columns) == [*detail_df.columns, "flag"]

    # 用户把 S2 行改成 Delete、S1 行改成 False 后重新 merge，flag 被保留
    user_df = decoration_df.assign(flag=["False", "Delete"])
    merged = merge_detail_with_decoration_flags(
        detail_df, user_df, key_columns=key_columns
    )
    assert merged["flag"].tolist() == [False, "Delete"]

    # 自定义键列的 Delete 行能从明细中剔除
    excluded = _exclude_delete_flagged_measurements(
        detail_df, merged, key_columns=key_columns
    )
    assert excluded["sheet_id"].tolist() == ["S1"]

    # 读回工作簿与写入一致
    loaded = sheet_oos_decoration.load_sheet_oos_decoration(
        tmp_path, "aoi_tt_sheet_oos_decoration.xlsx", "Z571", key_columns=key_columns
    )
    assert loaded["flag"].tolist() == [True, True]
