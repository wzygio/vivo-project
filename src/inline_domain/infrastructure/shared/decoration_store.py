"""Workbook adapter implementing the Inline consumer-owned decoration ports."""

from pathlib import Path

from src.inline_domain.infrastructure.shared import alert_ledger_repository as ledger
from src.inline_domain.infrastructure.shared.resource_paths import scope_resource_dir, scope_decoration_path
from src.inline_domain.infrastructure.spc import capability_decoration_repository as capability


class ExcelDecorationStore:
    load_alert_decisions = staticmethod(ledger.load_alert_decisions)
    persist_alert_ledger_outcome = staticmethod(ledger.persist_alert_ledger_outcome)
    load_capability_decoration = staticmethod(capability.load_capability_decoration)
    persist_capability_decoration = staticmethod(capability.persist_capability_decoration)
    get_capability_decoration_signature = staticmethod(capability.get_capability_decoration_signature)
    scope_resource_dir = staticmethod(scope_resource_dir)
    scope_decoration_path = staticmethod(scope_decoration_path)

    @staticmethod
    def get_decision_file_stat(workbook_path: Path) -> tuple[int, int] | None:
        try:
            stat = Path(workbook_path).stat()
        except OSError:
            return None
        return int(stat.st_mtime_ns), int(stat.st_size)
