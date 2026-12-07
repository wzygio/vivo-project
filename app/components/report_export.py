"""Shared generation and download controls for a report fragment."""

from collections.abc import Callable, Iterable
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import date
import logging
from threading import Lock

import streamlit as st

from app.charts.report_pdf import ReportChartRow, ReportExportError, build_chart_report_pdf
from src.shared_kernel.config import ConfigLoader

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PreparedExport:
    data: bytes
    filename: str
    scope_label: str


@dataclass
class ReportExportStatus:
    selection: object
    _value: tuple[str, str] = ("idle", "")
    _lock: Lock = field(default_factory=Lock, repr=False)
    _prepared: PreparedExport | None = field(default=None, repr=False)

    def get(self) -> tuple[str, str]:
        with self._lock:
            return self._value

    def get_export(self) -> PreparedExport | None:
        with self._lock:
            return self._prepared

    def start(self, message: str) -> bool:
        with self._lock:
            if self._value[0] == "busy":
                return False
            self._value = ("busy", message)
            return True

    def publish(self, prepared: PreparedExport, message: str) -> None:
        with self._lock:
            self._prepared = prepared
            self._value = ("success", message)

    def fail(self, message: str) -> None:
        with self._lock:
            self._value = ("error", message)


def clear_report_export(key: str) -> None:
    st.session_state.pop(f"{key}_generation_status", None)


def render_report_export_actions(
    *, key: str, selection: object, filename: str, build: Callable[[], bytes],
    format_label: str = "PDF", mime: str = "application/pdf", scope_label: str = "",
    changed_selection_message: str = "", item_label: str = "报告",
) -> None:
    """Offer a completed file until the owning fragment's export scope changes."""
    state_key = f"{key}_generation_status"
    status = st.session_state.get(state_key)
    if not isinstance(status, ReportExportStatus) or status.selection != selection:
        previous = status
        status = ReportExportStatus(selection)
        if (changed_selection_message and isinstance(previous, ReportExportStatus)
                and previous.get_export() is not None):
            status.fail(changed_selection_message)
        st.session_state[state_key] = status

    def generate() -> None:
        message = f"正在生成{item_label}，请稍候。"
        if not status.start(message):
            return
        try:
            with st.spinner(message):
                data = build()
            status.publish(PreparedExport(data, filename, scope_label), f"{item_label}已生成，请点击下载。")
        except ReportExportError as error:
            status.fail(str(error))
        except Exception:
            logger.exception("Report export generation failed for %s", key)
            status.fail(f"{item_label}生成失败，请稍后重试。")
        except BaseException:
            # Interrupted callbacks must release the generation guard.
            status.fail(f"{item_label}生成已中断，请重新生成。")
            raise

    kind, message = status.get()
    st.button(f"生成{item_label}", key=f"{key}_generate", on_click=generate,
              disabled=kind == "busy", icon=":material/description:")
    ready = status.get_export()
    if ready is not None:
        if ready.scope_label:
            st.caption(ready.scope_label)
        st.download_button(
            f"下载{item_label}（{format_label}）", data=ready.data, file_name=ready.filename, mime=mime,
            key=f"{key}_ready_download", on_click="ignore", icon=":material/download:",
        )
    if kind == "error":
        st.error(message)
    elif message:
        st.caption(message)


def render_report_pdf_export(
    *, key: str, title: str, filename: str, selection: object, start_date: date,
    end_date: date, build_rows: Callable[[], Iterable[ReportChartRow]],
    show_expander: bool = True, scope_label: str = "",
) -> None:
    """Generate a PDF from the calling page's chart rows."""

    def build() -> bytes:
        return build_chart_report_pdf(
            build_rows(), title=title, start_date=start_date, end_date=end_date,
            temp_root=ConfigLoader.get_project_root() / "output" / "tmp",
        )

    with st.expander("报告导出（PDF）", expanded=False) if show_expander else nullcontext():
        render_report_export_actions(
            key=key, selection=(selection, start_date, end_date, filename), filename=filename, build=build,
            scope_label=scope_label,
        )
