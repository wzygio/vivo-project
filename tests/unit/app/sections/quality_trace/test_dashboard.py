"""Session isolation, failure projection and ID-only submission checks."""
import pytest
from streamlit.testing.v1 import AppTest

from app.sections.quality_trace_domain.history import client, dashboard


APP = """
from app.sections.quality_trace_domain.history.dashboard import render_report
render_report()
"""


def _submit(monkeypatch):
    def query(product, ids, sections, modules):
        assert product is None and not sections and not modules
        assert ids == {"lot_ids": ["009"], "sheet_ids": []}
        return {
            "meta": {"product": product, "query_id": "T1", "sections": ["trend_history"], "version": "V1",
                     "products": ["Z517", "M678"], "modules": ["SPC"],
                     "complete": False, "failed_sources": ["SPC-CPK"], "elapsed_ms": 1, "pages": 1},
            "lot_sheets": {"Z517": {}, "M678": {}},
            "matches": [], "coverage": [
                {"product": "Z517", "section": "trend_history", "status": "partial", "factor": "SPC-CPK",
                 "reason": "membership_unverified", "gaps": [["2026-01-01", "2026-01-07"]]},
                {"product": "Z517", "section": "trend_history", "status": "unavailable", "factor": "SPC-CPM",
                 "reason": "internal error details", "windows": [["2026-02-01", "2026-02-07"]]},
            ],
            "summary": {"input_count": 1, "event_count": 0, "matched_count": 0,
                        "by_section": {"trend_history": {"matched_count": 0, "official": 0,
                                                         "replay": 0, "clue": 0}}},
        }

    monkeypatch.setattr(client, "query", query)
    monkeypatch.setattr(dashboard.ConfigLoader, "get_enabled_products", lambda **_: ["Z517", "M678"])
    page = AppTest.from_string(APP).run()
    page.text_area(key="quality_trace_lots").set_value("009").run()
    page.button(key="quality_trace_submit").click().run()
    assert not page.exception
    assert len(page.get("download_button")) == 1
    return page


def test_coverage_gaps_and_hidden_error_details(monkeypatch):
    page = _submit(monkeypatch)
    coverage = page.dataframe[-1].value
    assert list(coverage["说明"]) == ["周期成员未能核实", "证据不足，需核实来源"]
    assert list(coverage["覆盖缺口"])[0] == "2026-01-01 至 2026-01-07"
    assert any("未找到片号" in note.value for note in page.warning)
    assert list(coverage["产品"]) == ["Z517", "Z517"]
    assert all(box.label != "产品型号" for box in page.selectbox)
    page.multiselect(key="quality_trace_modules").select("Q-Time").run()
    assert not page.get("download_button")
    page.selectbox(key="quality_trace_steps").select("趋势关联").run()
    modules = page.multiselect(key="quality_trace_modules")
    assert not modules.value and "Q-Time" not in modules.options
    page.selectbox(key="quality_trace_steps").select("ID 超规").run()
    assert "IQC 寿命" not in page.multiselect(key="quality_trace_modules").options
    assert not page.get("download_button")


def test_changed_access_or_expired_result_clears_old_data(monkeypatch):
    page = _submit(monkeypatch)
    monkeypatch.setenv("VIVO_TRACE_API_KEY", "rotated-test-identity")
    page.run()
    assert not page.get("download_button")
    page = _submit(monkeypatch)
    monkeypatch.setattr(dashboard, "monotonic", lambda: 10 ** 12)
    page.run()
    assert not page.get("download_button")


def test_query_failure_or_config_unavailable_drops_previous_result(monkeypatch):
    page = _submit(monkeypatch)

    def denied(*args):
        raise client.QueryError("查询范围未获授权。")

    monkeypatch.setattr(client, "query", denied)
    page.button(key="quality_trace_submit").click().run()
    assert "未获授权" in page.error[0].value
    assert not page.get("download_button")
    monkeypatch.setattr(dashboard.ConfigLoader, "get_enabled_products", lambda **_: [])
    page.run()
    assert "产品清单" in page.error[0].value
    assert not page.get("download_button")


def test_upload_maps_selected_columns_and_links_events_to_every_row(monkeypatch):
    calls = []

    def query(product, ids, sections, modules):
        calls.append((product, ids, sections, modules))
        return {
            "meta": {"product": product, "query_id": "T2", "sections": sections, "version": "V2",
                     "products": [product], "modules": modules,
                     "complete": True, "failed_sources": [], "elapsed_ms": 1, "pages": 1},
            "matches": [{"product": product, "section": "trend_history", "source": "replay",
                         "factor": "AOI_RS-TREND", "event_id": "public-event", "step_id": "site",
                         "matched_inputs": [{"type": "sheet", "id": "00000000001"}],
                         "glass_ids": ["000000000012"], "parameter": "code",
                         "evidence": [{"measure": "x", "value": 2, "boundary": "upper", "limit": 1}]}],
            "coverage": [{"product": "Z517", "section": "trend_history", "status": "hit", "factor": "AOI_RS-TREND"}],
            "summary": {"input_count": 1, "event_count": 1, "matched_count": 1,
                        "by_section": {"trend_history": {"matched_count": 1, "official": 0,
                                                         "replay": 1, "clue": 0}}},
        }

    monkeypatch.setattr(client, "query", query)
    monkeypatch.setattr(dashboard.ConfigLoader, "get_enabled_products", lambda **_: ["Z517"])
    page = AppTest.from_string(APP).run()
    page.radio(key="quality_trace_id_type").set_value("Sheet ID").run()
    page.radio(key="quality_trace_mode").set_value("上传文件").run()
    page.selectbox(key="quality_trace_steps").select("趋势关联").run()
    page.multiselect(key="quality_trace_modules").select("SPC").select("AOI_RS").run()
    data = b"product,sheet_id,note\nZ517,00000000001,hidden\nZ517,00000000001,other"
    page.file_uploader[0].set_value(("batch.csv", data, "text/csv")).run()
    assert not calls
    page.button(key="quality_trace_submit").click().run()
    assert not page.exception
    assert calls == [("Z517", {"lot_ids": [], "sheet_ids": ["00000000001"]}, ["trend_history"], ["SPC", "AOI_RS"])]
    record = page.dataframe[-1].value.iloc[0]
    assert record["产品"] == "Z517"
    assert "2, 3" in record["输入 ID 与行号"]
    assert record["Glass"] == "000000000012"
    assert record["判定依据"] == "x 2 / upper 1"
    page.text_input[0].set_value("no-match").run()
    assert page.info[0].value == "当前筛选未找到匹配明细。"
    assert len(calls) == 1


def test_switch_type_clears_submission_and_upload_reads_only_selected_id(monkeypatch):
    page = _submit(monkeypatch)
    assert [box.label for box in page.text_area] == ["Lot ID"]
    page.radio(key="quality_trace_id_type").set_value("Sheet ID").run()
    assert [box.label for box in page.text_area] == ["Sheet ID"]
    assert not page.get("download_button") and page.button(key="quality_trace_submit").disabled
    page.radio(key="quality_trace_mode").set_value("上传文件").run()
    data = b"lot_id,sheet_id\n009,00000000001\n009,00000000002"
    page.file_uploader[0].set_value(("ids.csv", data, "text/csv")).run()
    assert "lot_id" not in page.selectbox[-1].options
    assert page.dataframe[0].value.iloc[0]["Sheet"] == 2
    page.radio(key="quality_trace_id_type").set_value("Lot ID").run()
    assert page.button(key="quality_trace_submit").disabled
    page.file_uploader[0].set_value(("ids.csv", data, "text/csv")).run()
    assert "sheet_id" not in page.selectbox[-1].options
    page.button(key="quality_trace_submit").click().run()
    assert not page.exception and len(page.get("download_button")) == 2


@pytest.mark.parametrize("label,expected", [
    ("全部", []), ("ID 超规", ["id_history"]), ("趋势关联", ["trend_history"]),
])
def test_select_every_visible_module_sends_all_choices(monkeypatch, label, expected):
    page = _submit(monkeypatch)
    original = client.query
    calls = []

    def query(product, ids, sections, modules):
        calls.append((sections, modules))
        result = original(product, ids, [], [])
        result["meta"]["sections"] = sections or ["id_history", "trend_history"]
        result["meta"]["modules"] = modules
        return result

    monkeypatch.setattr(client, "query", query)
    page.selectbox(key="quality_trace_steps").select(label).run()
    picker = page.multiselect(key="quality_trace_modules")
    labels = {v: k for k, v in dashboard._MODULE_LABELS.items()}
    selected = [labels.get(name, name) for name in reversed(picker.options)]
    picker.set_value(selected).run()
    assert not calls and not page.get("download_button")
    page.button(key="quality_trace_submit").click().run()
    assert calls == [(expected, selected)]
    assert not page.exception and not page.error
    assert ("IQC_LIFETIME" in selected) == (label != "ID 超规")
    assert ("Q-Time" in selected) == (label != "趋势关联")
    assert page.get("download_button")


def test_explicit_subset_failure_never_widens_scope(monkeypatch):
    page = _submit(monkeypatch)
    calls = []

    def denied(product, ids, sections, modules):
        calls.append(modules)
        raise client.QueryError("查询凭证无效。")

    monkeypatch.setattr(client, "query", denied)
    page.multiselect(key="quality_trace_modules").set_value(["SPC", "IQC_LIFETIME"]).run()
    page.button(key="quality_trace_submit").click().run()
    assert not page.exception and "凭证无效" in page.error[0].value
    assert calls == [["SPC", "IQC_LIFETIME"]]
    assert not page.get("download_button")
