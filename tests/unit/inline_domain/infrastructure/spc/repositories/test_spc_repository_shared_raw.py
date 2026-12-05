from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest

from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.application.aoi_tt.dtos import AoiTtQueryConfig
from src.inline_domain.infrastructure.aoi_tt.aoi_tt_repository import AoiTtRepository
from src.inline_domain.infrastructure.ctq.ctq_repository import CtqRepository
from src.inline_domain.infrastructure.shared.measurement_preparation import (
    InlineMeasurementPreparationRepository,
)
from inline_domain.infrastructure.spc.spc_repository import SpcRepository
from src.inline_domain.infrastructure.spc.spc_repository import spc_input_signature
from src.shared_kernel.config import ConfigLoader


class FakeRawMeasurements:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, bool]] = []

    def get_measurements(
        self, prod_code: str, end_date: str, force_refresh: bool = False
    ) -> pd.DataFrame:
        self.calls.append((prod_code, end_date, force_refresh))
        return pd.DataFrame(
            [
                {
                    "factory": "ARRAY",
                    "prod_code": prod_code,
                    "start_time": "2026-08-02 10:00:00",
                    "sheet_id": "S1",
                    "lot_id": "L1",
                    "step_id": "100",
                    "param_name": "SPC_PARAM",
                    "site_name": "P1",
                    "unit_id": "EQ1",
                    "param_value": 4.2,
                },
                {
                    "factory": "ARRAY",
                    "prod_code": prod_code,
                    "start_time": "2026-08-02 10:00:00",
                    "sheet_id": "S1",
                    "lot_id": "L1",
                    "step_id": "100",
                    "param_name": "CTQ_PARAM",
                    "site_name": "P1",
                    "unit_id": "EQ1",
                    "param_value": 5.1,
                },
            ]
        )


def test_spc_source_signature_tracks_only_selected_product_snapshot(tmp_path):
    directory = tmp_path / "data" / "inline_domain" / "shared"
    directory.mkdir(parents=True)
    path = directory / "inline_measurements_M626.parquet"
    empty = spc_input_signature(tmp_path, "M626")
    path.write_bytes(b"v1")
    first = spc_input_signature(tmp_path, "M626")
    assert first != empty
    (directory / "inline_measurements_M678.parquet").write_bytes(b"other")
    assert spc_input_signature(tmp_path, "M626") == first
    path.write_bytes(b"v2-new-data")
    second = spc_input_signature(tmp_path, "M626")
    assert second != first
    path.with_suffix(".policy").write_text("updated coverage", encoding="utf-8")
    assert spc_input_signature(tmp_path, "M626") != second


def test_spc_source_signature_changes_when_measurement_policy_changes(tmp_path, monkeypatch):
    from src.inline_domain.infrastructure.shared.measurement_snapshot_repository import (
        InlineMeasurementSnapshotRepository,
    )

    previous = spc_input_signature(tmp_path, "M626")
    monkeypatch.setattr(InlineMeasurementSnapshotRepository, "SNAPSHOT_POLICY_VERSION", "new-product-mapping")
    assert spc_input_signature(tmp_path, "M626") != previous


def test_spc_source_signature_includes_step_exclusion_policy(tmp_path, monkeypatch):
    import src.inline_domain.infrastructure.spc.spc_repository as repository_module

    previous = spc_input_signature(tmp_path, "M626")
    monkeypatch.setattr(repository_module, "EXCLUDED_MEASUREMENT_STEP_ID", "another-step")

    assert spc_input_signature(tmp_path, "M626") != previous


class FakeMetadata:
    def get_parameter_catalog(self, prod_code: str) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {"ref_param_name": "SPC_PARAM", "data_type": "SPC"},
                {"ref_param_name": "CTQ_PARAM", "data_type": "CTQ"},
            ]
        )

    def get_parameter_specs(self, prod_code: str) -> pd.DataFrame:
        return pd.DataFrame()


class FakeMainProcessHistory:
    def get_main_process_history(self, routed, history_start, history_end) -> pd.DataFrame:
        return pd.DataFrame()


def test_spc_repository_derives_spc_view_from_shared_raw_port(monkeypatch) -> None:
    raw = FakeRawMeasurements()
    monkeypatch.setattr(
        InlineMeasurementPreparationRepository,
        "_apply_outlier_filters",
        lambda _self, measurements, _prod: measurements,
    )
    repository = SpcRepository(
        InlineMeasurementPreparationRepository(
            raw_measurements=raw,
            metadata=FakeMetadata(),
            main_process_history=FakeMainProcessHistory(),
        )
    )

    result = repository.get_spc_measurements(
        SpcQueryConfig(
            prod_code="M678",
            start_date="2026-08-01",
            end_date="2026-08-10",
            data_type_filter="SPC",
        ),
        force_refresh=True,
    )

    assert raw.calls == [("M678", "2026-08-10", True)]
    assert result["param_name"].tolist() == ["SPC_PARAM"]
    assert result["data_type"].tolist() == ["SPC"]
    assert "sheet_start_time" in result.columns


@pytest.mark.parametrize("suffix, aoi_station, spc_station", [
    ("20", "21320", "21329"), ("29", "21329", "21320"),
])
def test_station_classification_is_exclusive_even_for_the_same_parameter(
    monkeypatch, suffix: str, aoi_station: str, spc_station: str,
) -> None:
    load_config = ConfigLoader.load_domain_config
    monkeypatch.setattr(ConfigLoader, "load_domain_config", lambda domain, *modules:
        {"aoi_tt": {"station_suffixes": [suffix]}}
        if (domain, modules) == ("inline_domain", ("aoi_tt",))
        else load_config(domain, *modules))
    point = FakeRawMeasurements().get_measurements("M678", "2026-08-10").iloc[:1]
    raw = pd.concat([
        point.assign(factory="OLED", step_id=step_id, param_name=name)
        for step_id in ("21320", "21329")
        for name in ("DSUM_L", "DSUM_O", "PPA_X", "NEW_PARAM")
    ], ignore_index=True)
    catalog = pd.DataFrame([
        {"ref_param_name": "DSUM_L", "data_type": "SPC"},
        {"ref_param_name": "DSUM_O", "data_type": "SPC"},
        {"ref_param_name": "PPA_X", "data_type": "CTQ"},
    ])
    specs = pd.DataFrame([
        {"prod_code": "M678", "step_id": aoi_station, "param_name": "PPA_X",
         "param_type": "SPC", "usl": 10.0, "ucl": 8.0},
        {"prod_code": "M678", "step_id": spc_station, "param_name": "DSUM_L",
         "param_type": None, "usl": 10.0, "ucl": 8.0},
    ]).assign(main_step_id=lambda frame: frame.step_id, main_eqp_type="EQP")
    monkeypatch.setattr(
        InlineMeasurementPreparationRepository, "_apply_outlier_filters",
        lambda _self, frame, _product: frame,
    )
    facts = SimpleNamespace(get_measurements=lambda *_args: raw)
    metadata = SimpleNamespace(
        get_parameter_catalog=lambda _product: catalog,
        get_parameter_specs=lambda _product: specs,
    )
    spc = SpcRepository(InlineMeasurementPreparationRepository(facts, metadata, FakeMainProcessHistory()))
    tt = AoiTtRepository(facts, metadata)
    window = dict(prod_code="M678", start_date="2026-08-01", end_date="2026-08-10")

    spc_details = spc.get_spc_measurements(SpcQueryConfig(**window, data_type_filter="SPC"))
    assert set(zip(spc_details.step_id, spc_details.param_name)) == {
        (spc_station, "DSUM_L"), (spc_station, "DSUM_O"),
    }
    ctq_details = spc.get_spc_measurements(SpcQueryConfig(**window, data_type_filter="CTQ"))
    assert list(zip(ctq_details.step_id, ctq_details.param_name)) == [(spc_station, "PPA_X")]
    tt_details = tt.get_tt_details(AoiTtQueryConfig(**window))
    assert set(zip(tt_details.step_id, tt_details.tt_name)) == {
        (aoi_station, "DSUM_L"), (aoi_station, "DSUM_O"),
        (aoi_station, "PPA_X"), (aoi_station, "NEW_PARAM"),
    }
    tt_specs = tt.get_tt_spec_limits("M678")
    assert list(zip(tt_specs.step_id, tt_specs.tt_name)) == [(aoi_station, "PPA_X")]


@pytest.mark.parametrize("scope", ["SPC", "CTQ"])
@pytest.mark.parametrize("time_column", ["start_time", "sheet_start_time"])
def test_shared_projection_keeps_latest_point_by_five_keys(
    monkeypatch, scope: str, time_column: str,
) -> None:
    base = {
        "factory": "ARRAY", "prod_code": "M678", "sheet_id": "S1",
        "lot_id": "L1", "step_id": "100", "param_name": f"{scope}_PARAM",
        "site_name": "P1", "unit_id": "EQ1", "param_value": 1.0,
        time_column: "2026-08-02 09:00:00",
    }
    # Deliberately unordered, including duplicates across factories/devices.
    rows = [
        {**base, time_column: "2026-08-02 11:00:00", "param_value": 3.0},
        base,
        {**base, "factory": "OLED", time_column: "2026-08-02 10:00:00", "param_value": 2.0},
        {**base, "factory": "TP", "unit_id": "EQ2",
         time_column: "2026-08-02 11:00:00", "param_value": 4.0},
    ]
    # Each component of the requested identity must keep distinct points apart.
    for key, value in [("prod_code", "M626"), ("step_id", "200"),
                       ("sheet_id", "S2"), ("site_name", "P2"),
                       ("param_name", f"{scope}_OTHER")]:
        rows.append({**base, key: value})
    source = pd.DataFrame(rows)
    original = source.copy(deep=True)
    raw = FakeRawMeasurements()
    monkeypatch.setattr(raw, "get_measurements", lambda *args: source)
    metadata = FakeMetadata()
    monkeypatch.setattr(metadata, "get_parameter_catalog", lambda prod_code: pd.DataFrame([
        {"ref_param_name": f"{scope}_PARAM", "data_type": scope},
        {"ref_param_name": f"{scope}_OTHER", "data_type": scope},
    ]))
    filtered_inputs = []

    def capture_filter(_self, measurements, _prod):
        filtered_inputs.append(measurements.copy())
        return measurements

    monkeypatch.setattr(InlineMeasurementPreparationRepository, "_apply_outlier_filters", capture_filter)
    repository = SpcRepository(InlineMeasurementPreparationRepository(
        raw_measurements=raw, metadata=metadata,
        main_process_history=FakeMainProcessHistory(),
    ))
    if scope == "CTQ":
        repository = CtqRepository(repository)

    result = repository.get_spc_measurements(SpcQueryConfig(
        prod_code="M678", start_date="2026-08-01", end_date="2026-08-10",
        data_type_filter="SPC",
    ))

    keys = ["prod_code", "step_id", "param_name", "sheet_id", "site_name"]
    for frame in [filtered_inputs[0], result]:
        assert len(frame) == 6
        assert not frame.duplicated(keys).any()
        winner = frame.loc[frame[keys].eq(pd.Series(base)[keys]).all(axis=1)].iloc[0]
        assert winner["sheet_start_time"] == pd.Timestamp("2026-08-02 11:00:00")
        assert winner["param_value"] == 4.0
        assert winner["factory"] == "TP"
        assert winner["unit_id"] == "EQ2"
    assert result["data_type"].eq(scope).all()
    pd.testing.assert_frame_equal(source, original)
