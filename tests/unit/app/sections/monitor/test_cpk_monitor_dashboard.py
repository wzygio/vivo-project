from streamlit.testing.v1 import AppTest


def test_cpk_section_computes_only_after_own_query_and_filter_changes_hide_results():
    app = AppTest.from_string('''
import pandas as pd
import streamlit as st
from app.sections.alert_domain.capability.cpk_monitor_dashboard import render_cpk_monitor_section
from src.alert_domain.application.capability.views import CpkMonitorViewModel
class Service:
    def build_dashboard(self, **kwargs):
        st.session_state["calls"] = st.session_state.get("calls", 0) + 1
        return CpkMonitorViewModel(
            pd.DataFrame({"指标": ["CPK总项目数"], "Y26": [2]}),
            pd.DataFrame({"period_type": ["month"], "cpk": [2.0], "flag": [True], "status": ["已修饰或达标"]}),
        )
render_cpk_monitor_section(Service(), ["M626", "M673"], ["ARRAY", "OLED"])
''', default_timeout=15)
    app.run()
    assert not app.exception
    assert len(app.dataframe) == 0
    app.button(key="cpk_monitor_query_submit").click().run()
    assert not app.exception
    assert app.session_state["calls"] == 1
    assert len(app.dataframe) == 1
    assert len(app.get("plotly_chart")) == 1
    assert not any(item.key == "cpk_monitor_factories" for item in app.multiselect)
    app.multiselect(key="cpk_monitor_products").set_value(["M626"]).run()
    assert not app.exception
    assert len(app.dataframe) == 0
    assert not app.warning
    assert app.session_state["calls"] == 1
    app.button(key="cpk_monitor_query_submit").click().run()
    assert len(app.dataframe) == 1
    assert app.session_state["calls"] == 2
    app.multiselect(key="cpk_monitor_products").set_value(["M673"]).run()
    assert not app.exception
    assert app.session_state["calls"] == 2
    assert len(app.dataframe) == 0
