"""Independent report tools are accessible before the header product is submitted."""
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from app.utils.app_setup import AppSetup
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure import db_handler


@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.parametrize(("page", "weekly", "admin_panel"), [
    ("入库不良率分析看板", "良率周报导出（PPT）", "开发者后台：Yield 配置与数据管理"),
    ("AOI_RS监控报表", "RS 周报导出（PPT）", "RS 报告导出"),
    ("AOI_TT监控报表", "TT 周报导出（PPT）", "TT 报告导出（PDF）"),
])
def test_tools_before_query(monkeypatch, page, weekly, admin_panel, admin):
    monkeypatch.setattr(AppSetup, "initialize_app", lambda: None)
    monkeypatch.setattr(ConfigLoader, "get_enabled_products", lambda **_: ["M626", "M678"])
    calls = []
    monkeypatch.setattr(db_handler, "DatabaseManager", lambda: calls.append("database"))
    path = Path(__file__).resolve().parents[4] / "app/pages" / f"{page}.py"
    app = AppTest.from_file(str(path), default_timeout=15)
    if admin:
        app.query_params["admin"] = "true"
    app.run()
    assert not app.exception and not app.error
    labels = [item.label for item in app.expander]
    assert labels.count(weekly) == 1
    assert labels.count(admin_panel) == int(admin)
    assert not calls
    assert any(button.label == "生成上周报告（PPT）" for button in app.button)
    scope = next(widget for widget in app.multiselect if widget.label.startswith("周报产品"))
    scope.set_value(["M678"]).run()
    assert not app.exception and not calls
    assert app.multiselect(key=scope.key).value == ["M678"]
    assert not any(item.value.startswith("当前报表产品") for item in app.caption)


def test_yield_tools_survive_main_query_failure(monkeypatch):
    from app.sections.yield_domain import published_alert_center

    def unavailable(product):
        raise ValueError("fixture configuration unavailable")

    monkeypatch.setattr(AppSetup, "initialize_app", lambda: None)
    monkeypatch.setattr(ConfigLoader, "get_enabled_products", lambda **_: ["M626", "M678"])
    monkeypatch.setattr(ConfigLoader, "load_config", unavailable)
    monkeypatch.setattr(published_alert_center, "render_saved_yield_alerts", lambda *_: None)
    path = Path(__file__).resolve().parents[4] / "app/pages/入库不良率分析看板.py"
    app = AppTest.from_file(str(path), default_timeout=15)
    app.query_params["admin"] = "true"
    app.run()
    scope = next(widget for widget in app.multiselect if widget.label == "周报产品型号")
    scope.set_value(["M678"]).run()
    next(button for button in app.button if button.label == "查询").click().run()
    assert not app.exception
    assert [item.value for item in app.error] == ["Yield 报表配置或资源读取失败，请稍后重试。"]
    assert [item.label for item in app.expander] == ["开发者后台：Yield 配置与数据管理", "良率周报导出（PPT）"]
    assert app.multiselect(key=scope.key).value == ["M678"]
