"""Run the project point exporter outside the Streamlit database process."""
from datetime import datetime
from io import BytesIO
import json
import logging
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from app.charts.report_pdf import ReportExportError
from src.shared_kernel.config import ConfigLoader

logger = logging.getLogger(__name__)


def _export_failure(directory: Path, products: tuple[str, ...], exit_code: int) -> ReportExportError:
    """Identify the first unfinished product without sending CLI diagnostics to the UI."""
    failed = None
    try:
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        completed = {row["product"] for row in manifest["rows"]}
        failed = next((code for code in products if code not in completed), None)
    except FileNotFoundError:
        # Invalid display windows are rejected before the CLI creates an export.
        pass
    except (OSError, ValueError, KeyError, TypeError):
        logger.warning("Could not read the failed SPC export manifest", exc_info=True)
    logger.error("SPC point export exited with %s, first unfinished product %s", exit_code, failed)
    prefix = f"{failed} " if failed else ""
    return ReportExportError(f"{prefix}点位明细生成失败，请检查所选时段的数据是否可用，或稍后重试。")


def _archive_workbooks(directory: Path, products: tuple[str, ...]) -> bytes:
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    rows = manifest["rows"]
    if manifest["status"] != "success" or tuple(row["product"] for row in rows) != products:
        raise ReportExportError("点位明细未全部生成，请重试。")
    with BytesIO() as buffer:
        with ZipFile(buffer, "w") as archive:
            for row in rows:
                files = row["files"]
                if not files or sum(part["row_count"] for part in files) != row["row_count"]:
                    raise ReportExportError("点位分卷不完整，请重新生成。")
                for part in files:
                    name = part["file"]
                    path = (directory / name).resolve()
                    if path.parent != directory or path.name != name or path.suffix != ".xlsx":
                        raise ReportExportError("点位文件校验失败，请重新生成。")
                    archive.write(path, name)
        return buffer.getvalue()


def build_point_archive(products: tuple[str, ...], start: datetime, end: datetime) -> bytes:
    """Keep the CLI's engine event hooks and disposal local to its own process."""
    enabled = ConfigLoader.get_enabled_products()
    if not products or any(product not in enabled for product in products):
        raise ReportExportError("产品范围已变化，请重新选择。")
    root = ConfigLoader.get_project_root()
    temp_root = root / "output" / "tmp" / "spc_point_export"
    temp_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=temp_root, prefix="console-") as working:
        output = Path(working).resolve() / "export"
        command = [
            sys.executable, "-X", "utf8", "-m", "tools.spc_point_export",
            "--start-time", start.isoformat(), "--end-time", end.isoformat(),
            "--include-forwarded-future", "--output-dir", str(output),
            *(f"--product={product}" for product in products),
        ]
        # The skill enables future mode only when the requested end exceeds the cutoff.
        result = subprocess.run(
            command, cwd=root, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), check=False,
        )
        if result.returncode:
            raise _export_failure(output, products, result.returncode)
        return _archive_workbooks(output, products)
