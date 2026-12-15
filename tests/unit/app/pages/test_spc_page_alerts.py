from src.shared_kernel.infrastructure import indicator_cache
from contextlib import nullcontext
import importlib
from pathlib import Path
import runpy
from types import SimpleNamespace

import pandas as pd
import pytest
from src.inline_domain.core.monitor.cpk_latest import normalize_latest_cpk
from src.inline_domain import composition

from app.components import page_header
from app.sections.inline_domain.spc import spc_dashboard
from app.utils.app_setup import AppSetup
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure import db_handler


@pytest.mark.parametrize("saved_value", [.9, 1.6, None, "unreadable"])
def test_spc_page_renders_filters_below_header_and_before_auto_warning(monkeypatch, saved_value) -> None:
    # Bare runpy execution has no Streamlit context; exercise the real section.
    monkeypatch.setattr(spc_dashboard, "render_spc_report_interaction",
                        spc_dashboard.render_spc_report_interaction.__wrapped__)
    from app.sections.shared import alert_results
    signature_module = importlib.import_module("src.inline_domain.application.shared.decision_signature")
    monkeypatch.setattr(signature_module, "get_scope_decision_signature", lambda *_args: "test-decisions")
    current_spc_service = importlib.import_module(
        "src.inline_domain.application.spc.spc_service"
    )
    current_spc_package = importlib.import_module("src.inline_domain.application.spc")
    monkeypatch.setattr(current_spc_package, "spc_service", current_spc_service)
    monkeypatch.delattr(current_spc_service, "SpcDecorationFileError")
    events: list[str] = []
    load_count = 0
    loaded_signatures: list[str] = []
    header_kwargs: dict[str, object] = {}
    rendered_alerts: list[pd.DataFrame] = []
    rendered_cpm_alerts: list[pd.DataFrame] = []
    period_capability_df = pd.DataFrame(
        [
            {
                "factory": "TP",
                "step_id": "41260",
                "param_name": "4PP_Rs",
                "period_type": "month",
                "period_label": "2026-07",
                "cpk": 1.536,
            },
            {
                "factory": "TP",
                "step_id": "41260",
                "param_name": "4PP_Rs",
                "period_type": "week",
                "period_label": "2026-W30",
                "cpk": 1.278,
            },
        ]
    )
    indicator_df = pd.DataFrame(
        [{"prod_code": "M673", "factory": "TP", "step_id": "41260", "param_name": "4PP_Rs"}]
    )
    sheet_features_df = pd.DataFrame(
        [{"factory": "TP", "step_id": "41260", "param_name": "4PP_Rs", "sheet_id": "S1"}]
    )
    report = SimpleNamespace(
        period_capability_df=period_capability_df,
        indicators_df=indicator_df,
        sheet_features_df=sheet_features_df,
        raw_measurements_df=sheet_features_df.copy(),
        oos_decoration_result=None,
    )
    saved = normalize_latest_cpk(pd.DataFrame([dict(
        prod_code="M673", factory="TP", step_id="41260", param_name="4PP_Rs",
        period_type="week", period_label="2026-W30", cpk_corrected=(
            .9 if saved_value == "unreadable" else saved_value
        ),
        period_start="2026-07-20", period_end="2026-07-22", flag=False,
    )]), "M673")
    reads = []

    def read_product(metric, product):
        reads.append(metric)
        assert load_count == 1 and product == "M673"
        if saved_value == "unreadable":
            raise OSError("private file diagnostic")
        return saved if metric == "cpk" else None

    monkeypatch.setattr(composition, "build_capability_latest_reader", lambda metric: SimpleNamespace(
        read_product=lambda product: read_product(metric, product),
    ))
    def read_saved_result(key, product, reference_date):
        if key == "spc_oos":
            return {"state": "no_data", "alerts": pd.DataFrame(columns=spc_dashboard.SPC_OOS_ALERT_COLUMNS)}
        metric = "cpk" if key == "spc_cpk_trend" else "cpm"
        try:
            frame = read_product(metric, product)
        except OSError:
            return {"state": "error", "alerts": pd.DataFrame()}
        builder = spc_dashboard.build_weekly_cpk_alerts if metric == "cpk" else spc_dashboard.build_weekly_cpm_alerts
        alerts = builder(frame, reference_date=reference_date)
        return {"state": "no_data" if frame is None else "alert" if len(alerts) else "ok", "alerts": alerts}

    monkeypatch.setattr(alert_results, "read_alert_result", read_saved_result)
    monkeypatch.setattr(composition, "build_spc_repository", lambda *args: object())
    monkeypatch.setattr(composition, "build_spc_sheet_membership_store", lambda: pytest.fail("SPC page accessed API membership"))
    monkeypatch.setattr(composition, "build_spc_sheet_membership_policy_signature", lambda _: "test-policy")
    monkeypatch.setattr(composition, "build_spc_sheet_membership_coverage", lambda *args: None)
    monkeypatch.setattr(composition, "build_spc_input_signature", lambda product: "snapshot-v1")

    monkeypatch.setattr(spc_dashboard.st, "set_page_config", lambda **_kwargs: None)
    monkeypatch.setattr(spc_dashboard.st, "spinner", lambda *_args, **_kwargs: nullcontext())
    monkeypatch.setattr(spc_dashboard.st, "query_params", {})
    from app.utils import step_labels
    monkeypatch.setattr(step_labels, "get_cached_step_description_map", lambda _db: {})
    monkeypatch.setattr(AppSetup, "initialize_app", staticmethod(lambda: None))
    monkeypatch.setattr(db_handler, "DatabaseManager", lambda: object())
    from src.shared_kernel.report_cutoff import ReportCutoffPolicy
    monkeypatch.setattr(ReportCutoffPolicy, "boundary", lambda self, now=None: pd.Timestamp("2026-07-28 12:00"))
    monkeypatch.setattr(page_header, "extract_cached_funcs", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        indicator_cache,
        "build_indicator_product_cache_signature",
        lambda base_signature, product_code, indicator_keys: f"{base_signature}|scoped={product_code}",
    )
    def submit_product(**kwargs):
        header_kwargs.update(kwargs)
        events.append("header")
        return "M673"

    monkeypatch.setattr(page_header, "render_page_header", submit_product)
    monkeypatch.setattr(ConfigLoader, "get_spc_period_sigma_source", staticmethod(lambda: "point_value"))
    monkeypatch.setattr(ConfigLoader, "get_spc_period_box_source", staticmethod(lambda: "point_value"))

    def fake_load_report(**kwargs):
        nonlocal load_count
        load_count += 1
        loaded_signatures.append(kwargs["snapshot_signature"])
        return report

    monkeypatch.setattr(
        current_spc_service.SpcReportService,
        "get_spc_report_data",
        staticmethod(fake_load_report),
    )
    monkeypatch.setattr(
        spc_dashboard,
        "render_cpk_alert_section",
        lambda alerts_df, **_kwargs: (
            rendered_alerts.append(alerts_df.copy()),
            events.append("alerts"),
        ),
    )
    monkeypatch.setattr(
        spc_dashboard,
        "render_cpm_alert_section",
        lambda alerts_df, **_kwargs: (
            rendered_cpm_alerts.append(alerts_df.copy()),
            events.append("cpm_alerts"),
        ),
    )
    monkeypatch.setattr(
        spc_dashboard,
        "render_spc_filters",
        lambda **_kwargs: events.append("filters") or ("TP", ["4PP_Rs"], ["41260"], True),
    )
    monkeypatch.setattr(
        spc_dashboard,
        "render_spc_indicator_sections",
        lambda **_kwargs: events.append("charts"),
    )

    page_path = Path(__file__).parents[4] / "app" / "pages" / "SPC监控报表.py"
    if saved_value == "unreadable":
        errors = []
        monkeypatch.setattr(spc_dashboard.st, "error", errors.append)
        runpy.run_path(str(page_path), run_name="__main__")
        assert errors == ["CPK 预警数据暂不可用，请稍后重试。", "CPM 预警数据暂不可用，请稍后重试。"]
        assert not rendered_alerts and not rendered_cpm_alerts
        assert events == ["header", "filters", "charts"]
        return
    runpy.run_path(str(page_path), run_name="__main__")

    assert load_count == 1
    assert loaded_signatures == [
        "spc_saved_capability_alerts_v5|scoped=M673:snapshot-v1"
    ]
    assert callable(header_kwargs["product_refresh_handler"])
    assert rendered_alerts[0].to_dict("records") == ([
        {
            "厂别": "TP",
            "站点": "41260",
            "参数名称": "4PP_Rs",
            "超规周次": "2026-W30",
            "CPK值": .9,
        }
    ] if saved_value == .9 else [])
    assert reads == ["cpk", "cpm"]
    assert events == ["header", "filters", "alerts", "cpm_alerts", "charts"]
    assert rendered_cpm_alerts[0].empty
