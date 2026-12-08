import os
from types import SimpleNamespace

import yaml

from app.manager import session_manager
from app.manager.session_manager import SessionManager
from src.shared_kernel.config import ConfigLoader


def test_active_config_reloads_global_work_orders_and_yield_target_groups(
    tmp_path, monkeypatch
) -> None:
    config_dir = tmp_path / "config"
    product_dir = config_dir / "domain/yield_domain"
    product_dir.mkdir(parents=True)
    global_path = config_dir / "global.yaml"
    product_path = product_dir / "shared.yaml"
    product_dir.with_suffix(".yaml").write_text("submodules: [shared]", encoding="utf-8")

    def write_global(work_orders: list[str]) -> None:
        global_path.write_text(
            yaml.safe_dump(
                {
                    "application": {"cache_ttl_hours": 4},
                    "data_source": {"work_order_types": work_orders},
                    "ui": {"icons": {}},
                },
                allow_unicode=True,
            ),
            encoding="utf-8",
        )

    write_global(["ESLC", "P"])
    product_path.write_text("target_defect_groups: [Array_Line]\n", encoding="utf-8")
    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    fake_streamlit = SimpleNamespace(
        session_state={SessionManager.KEY_PRODUCT: "M678"}
    )
    monkeypatch.setattr(session_manager, "st", fake_streamlit)

    first = SessionManager.get_active_config()
    assert first.data_source.target_defect_groups == ["Array_Line"]

    previous_version = fake_streamlit.session_state[SessionManager.KEY_CONFIG_VERSION]
    write_global(["LCFG"])
    newer_mtime = previous_version[0] + 10_000_000_000
    os.utime(global_path, ns=(newer_mtime, newer_mtime))

    assert SessionManager.get_active_config().data_source.work_order_types == ["LCFG"]

    product_path.write_text(
        "target_defect_groups: [OLED_Mura]\n"
        "product_overrides: {M626: {data_source: {target_defect_groups: [Array_Mura]}}}\n",
        encoding="utf-8",
    )
    assert SessionManager.get_active_config().data_source.target_defect_groups == ["OLED_Mura"]
    assert ConfigLoader.load_config("M626").data_source.target_defect_groups == ["Array_Mura"]
