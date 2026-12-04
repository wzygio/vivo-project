import pytest

from src.shared_kernel.config import ConfigLoader


def test_flag_defaults_are_independent_and_reload_when_yaml_changes(tmp_path, monkeypatch):
    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    path = tmp_path / "config" / "global.yaml"
    path.parent.mkdir()
    path.write_text("decoration:\n  default_flags:\n    yield_lot: false\n", encoding="utf-8")

    assert ConfigLoader.get_default_decoration_flag("yield_lot") is False
    assert ConfigLoader.get_default_decoration_flag("qtime_oos") is True
    assert ConfigLoader.get_default_decoration_flag("yield_trend") is False

    path.write_text("decoration:\n  default_flags:\n    yield_trend: true\n", encoding="utf-8")
    assert ConfigLoader.get_default_decoration_flag("yield_lot") is True
    assert ConfigLoader.get_default_decoration_flag("yield_trend") is True


@pytest.mark.parametrize("value", ['"TRUE"', "1", "null"])
def test_flag_defaults_require_yaml_booleans(tmp_path, monkeypatch, value):
    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    path = tmp_path / "config" / "global.yaml"
    path.parent.mkdir()
    path.write_text(f"decoration:\n  default_flags:\n    parts: {value}\n", encoding="utf-8")

    with pytest.raises(ValueError, match=r"decoration\.default_flags\.parts"):
        ConfigLoader.get_default_decoration_flag("parts")
