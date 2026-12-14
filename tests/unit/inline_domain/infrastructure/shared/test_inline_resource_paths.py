from __future__ import annotations

from src.inline_domain.infrastructure.shared.resource_paths import (
    monitor_summary_workbook_path,
    capability_summary_workbook_path,
    scope_decoration_path,
)
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.infrastructure.shared import resource_paths


def test_all_alarm_workbooks_resolve_to_module_subdirectories() -> None:
    from src.inline_domain.application.shared.decorated_data import resolve_scope_decoration_path
    from src.inline_domain.infrastructure.shared.resource_paths import SCOPE_RESOURCE_KEYS

    root = ConfigLoader.get_project_root()
    for scope in ("spc", "ctq", "aoi_tt", "aoi_rs"):
        for alarm_type in ("oos", "ooc"):
            path = scope_decoration_path(scope, alarm_type)
            key = f"{scope}_{alarm_type}_decoration"
            assert SCOPE_RESOURCE_KEYS[scope][alarm_type] == key
            assert path == ConfigLoader.get_domain_resource_path("inline_domain", key)
            assert path == resolve_scope_decoration_path(scope, alarm_type=alarm_type)
            assert path.parent == root / "resources" / "inline_domain" / scope
            assert path.name == f"{scope}_{alarm_type}_decoration.xlsx"


def test_non_alarm_inline_resources_resolve_to_owned_subdirectories() -> None:
    expected = {
        "spc_cpk_cpm_decoration": "spc",
        "spc_outlier_filters": "spc",
        "aoi_tt_particle_size_ratio_spec": "aoi_tt",
        "compliance_config": "monitor",
        "scrap_sheets": "monitor",
        "monitor_summary_workbook": "monitor",
        "cpk_summary_workbook": "monitor",
        "cpm_summary_workbook": "monitor",
    }
    for key, folder in expected.items():
        path = ConfigLoader.get_domain_resource_path("inline_domain", key)
        assert path.parent.name == folder


def test_custom_resources_configuration_is_not_forced_back_to_flat_layout(
    monkeypatch, tmp_path
) -> None:
    configured = tmp_path / "custom" / "spc" / "spc_oos_decoration.xlsx"
    monkeypatch.setattr(
        resource_paths.ConfigLoader,
        "get_domain_resource_path",
        classmethod(lambda _cls, _domain, _key, default_name=None: configured),
    )

    assert scope_decoration_path("spc", "oos") == configured


def test_monitor_summary_workbook_uses_configured_resource_path(
    monkeypatch, tmp_path
) -> None:
    configured = tmp_path / "custom" / "warning-summary.xlsx"
    monkeypatch.setattr(
        resource_paths.ConfigLoader,
        "get_domain_resource_path",
        classmethod(lambda _cls, domain, key, default_name=None: configured),
    )

    assert monitor_summary_workbook_path() == configured


def test_capability_summary_workbooks_follow_independent_configured_paths(monkeypatch, tmp_path):
    paths = {"cpk_summary_workbook": tmp_path / "custom" / "cpk.xlsx",
             "cpm_summary_workbook": tmp_path / "elsewhere" / "cpm.xlsx"}
    calls = []
    def configured(_cls, domain, key, default_name=None):
        calls.append((domain, key))
        return paths[key]
    monkeypatch.setattr(resource_paths.ConfigLoader, "get_domain_resource_path", classmethod(configured))
    assert capability_summary_workbook_path("cpk") == paths["cpk_summary_workbook"]
    assert capability_summary_workbook_path("cpm") == paths["cpm_summary_workbook"]
    assert calls == [("inline_domain", "cpk_summary_workbook"), ("inline_domain", "cpm_summary_workbook")]


def test_explicit_resource_root_keeps_three_summary_files_independent(tmp_path):
    paths = [monitor_summary_workbook_path(tmp_path), capability_summary_workbook_path("cpk", tmp_path),
             capability_summary_workbook_path("cpm", tmp_path)]
    assert len(set(paths)) == 3
    assert all(path.parent == tmp_path / "monitor" for path in paths)
