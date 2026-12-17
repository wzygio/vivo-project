# src/vivo_project/utils/utils.py
import logging
import os
import shutil
import tempfile
import threading
from dataclasses import dataclass
from datetime import datetime
from io import BytesIO
from pathlib import Path
from typing import Callable, Mapping, Optional
from zipfile import BadZipFile

import pandas as pd

from src.shared_kernel.config import ConfigLoader


def read_uploaded_excel_sheet(file_bytes: bytes | memoryview, *, sheet_name: str | None = None, preserve_text: bool = False) -> pd.DataFrame:
    """Read the requested sheet (default: first), including enterprise-encrypted XLSX.

    Ordinary XLSX stays in memory. Excel COM needs a real, closed file, so its
    fallback uses a unique temporary directory that is removed on either outcome.
    No user-provided filename is used for local paths.
    """
    try:
        if sheet_name is None:
            if preserve_text:
                return pd.read_excel(BytesIO(file_bytes), engine="openpyxl", dtype=object, keep_default_na=False)
            return pd.read_excel(BytesIO(file_bytes), engine="openpyxl")
        return pd.read_excel(BytesIO(file_bytes), engine="openpyxl", sheet_name=sheet_name,
                             dtype=object, keep_default_na=False)
    except (BadZipFile, ValueError) as exc:
        if _is_missing_sheet_error(exc):
            return pd.DataFrame()
        logging.info("[excel_tools] Uploaded workbook requires Excel COM reading")

    staging_root = ConfigLoader.get_project_root() / "output" / "tmp"
    staging_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="excel-upload-", dir=staging_root) as directory:
        upload_path = Path(directory) / "upload.xlsx"
        upload_path.write_bytes(file_bytes)
        if sheet_name is None:
            return _read_encrypted_xlsx_via_com(upload_path)
        return _read_encrypted_xlsx_via_com(upload_path, sheet_name)


def _normalize_excel_com_value(value: object) -> object:
    """Convert COM datetime subclasses to plain naive datetimes for pandas/openpyxl."""
    if isinstance(value, datetime):
        return datetime(
            value.year,
            value.month,
            value.day,
            value.hour,
            value.minute,
            value.second,
            value.microsecond,
        )
    return value


def read_workbook_sheet(xlsx_path: Path, sheet_name: str, *, preserve_text: bool = False) -> pd.DataFrame:
    """读取共享工作簿中的指定 sheet。

    文件不存在或 sheet 不存在时返回空 DataFrame（与“文件缺失”语义一致）；
    企业加密等 openpyxl 无法读取的工作簿自动回退到 Excel COM 透明解密读取，
    COM 也失败时抛出异常交由调用方决定（告警或包装为业务异常）。

    Args:
        xlsx_path: 共享工作簿路径
        sheet_name: 目标 sheet 名（通常为产品号或 <产品号>_<原sheet名>）

    Returns:
        该 sheet 的数据；文件/sheet 缺失时为空 DataFrame
    """
    if not xlsx_path.exists():
        return pd.DataFrame()
    try:
        options = {"dtype": object, "keep_default_na": False} if preserve_text else {}
        return pd.read_excel(xlsx_path, sheet_name=sheet_name, **options)
    except ValueError as openpyxl_error:
        if _is_missing_sheet_error(openpyxl_error):
            return pd.DataFrame()
        logging.warning(
            "[excel_tools] 标准读取 %s [%s] 发生格式错误，尝试 Excel COM: %s",
            xlsx_path.name,
            sheet_name,
            openpyxl_error,
        )
        return _read_encrypted_xlsx_via_com(xlsx_path, sheet_name)
    except Exception as openpyxl_error:
        logging.warning(
            "[excel_tools] 标准读取 %s [%s] 失败，尝试 Excel COM: %s",
            xlsx_path.name, sheet_name, openpyxl_error,
        )
        return _read_encrypted_xlsx_via_com(xlsx_path, sheet_name)


def _is_missing_sheet_error(error: ValueError) -> bool:
    """仅识别 pandas 对目标 Sheet 不存在给出的 ValueError。"""
    message = str(error).strip()
    return message.startswith("Worksheet named ") and message.endswith(" not found")


def list_workbook_sheet_names(xlsx_path: Path) -> list[str] | None:
    """枚举工作簿的 sheet 名列表。

    openpyxl 可打开时直接返回；企业加密等打不开时回退 Excel COM 枚举；
    两者都失败返回 None——调用方必须据此区分"文件不可读"与"sheet 不存在"，
    不得把 None 当作空清单继续后续读写流程。
    文件不存在返回空列表（与"文件缺失"语义一致）。

    Args:
        xlsx_path: 共享工作簿路径

    Returns:
        sheet 名列表；文件不存在为 []；无法枚举（加密且 COM 也不可用）为 None
    """
    if not xlsx_path.exists():
        return []
    try:
        import openpyxl

        wb = openpyxl.load_workbook(xlsx_path, read_only=True)
    except Exception as openpyxl_error:
        logging.warning(
            "[excel_tools] openpyxl 无法枚举 %s 的 sheet，尝试 Excel COM: %s",
            xlsx_path.name,
            openpyxl_error,
        )
        try:
            return _list_sheet_names_via_com(xlsx_path)
        except Exception as com_error:
            logging.error(
                "[excel_tools] Excel COM 枚举 %s 的 sheet 也失败: %s",
                xlsx_path.name,
                com_error,
            )
            return None
    try:
        return list(wb.sheetnames)
    finally:
        wb.close()


def _read_all_sheets_via_com(xlsx_path: Path) -> dict[str, pd.DataFrame]:
    """通过 Excel COM 读出工作簿的全部 sheets（用于加密工作簿的整体重写回退）。"""
    try:
        import win32com.client
        import pythoncom
    except ImportError:
        raise ImportError("win32com 未安装，无法读取加密工作簿。")

    com_initialized = False
    try:
        pythoncom.CoInitialize()
        com_initialized = True
    except Exception:
        pass

    excel = None
    wb = None
    try:
        excel = win32com.client.DispatchEx("Excel.Application")
        excel.Visible = False
        excel.DisplayAlerts = False
        excel.AutomationSecurity = 3
        wb = excel.Workbooks.Open(str(xlsx_path.resolve()), UpdateLinks=0, ReadOnly=True)
        sheets: dict[str, pd.DataFrame] = {}
        for ws in wb.Worksheets:
            data = ws.UsedRange.Value
            if data is None or len(data) < 1:
                sheets[ws.Name] = pd.DataFrame()
                continue
            headers = [_normalize_excel_com_value(value) for value in data[0]]
            rows = [
                [_normalize_excel_com_value(value) for value in row]
                for row in data[1:]
            ]
            sheets[ws.Name] = pd.DataFrame(rows, columns=headers)
        return sheets
    finally:
        if wb is not None:
            try:
                wb.Close(SaveChanges=False)
            except Exception:
                pass
        wb = None
        try:
            if excel is not None:
                excel.Quit()
        except Exception:
            pass
        excel = None
        if com_initialized:
            try:
                pythoncom.CoUninitialize()
            except Exception:
                pass


@dataclass(frozen=True)
class WorkbookWriteResult:
    """工作簿写入结果契约（PRD §5.10）。

    - written: 是否真正完成了正式文件的原子替换；
    - path: 目标工作簿路径；
    - updated_sheets: 本次提交中更新（替换/新建）的 sheet 名，按传入顺序；
    - error: 失败时的可操作错误信息，成功时为 None。
    """

    written: bool
    path: Path
    updated_sheets: tuple[str, ...]
    error: str | None = None


# 同一工作簿的写入在进程内互斥，避免并发写产生部分更新
_workbook_write_lock = threading.Lock()


def read_workbook_sheets(xlsx_path: Path, *, preserve_text: bool = False) -> dict[str, pd.DataFrame]:
    """Read a complete bounded local workbook, including enterprise protection."""
    if not xlsx_path.exists():
        return {}
    try:
        options = {'dtype': object, 'keep_default_na': False} if preserve_text else {}
        return pd.read_excel(xlsx_path, sheet_name=None, engine="openpyxl", **options)
    except (BadZipFile, OSError, ValueError):
        return _read_all_sheets_via_com(xlsx_path)


def replace_workbook_sheets(
    xlsx_path: Path,
    sheets: Mapping[str, pd.DataFrame],
    *,
    remove_sheets: tuple[str, ...] = (),
    format_sheet: Callable | None = None,
) -> WorkbookWriteResult:
    """在一次工作簿提交中原子替换（或新建）多个 sheet，保留其他 sheet。

    事务语义：所有目标 sheet 要么全部生效，要么全部不生效——
    先在同目录临时文件中完成保存并用 openpyxl 回读验证
    （目标 sheet 存在且表头/行列数符合预期），再 os.replace 原子替换正式文件；
    任一环节失败均返回 written=False，正式文件保持不变。

    - 企业加密等 openpyxl 无法打开的文件回退为：COM 读出全部 sheets，
      合并更新后整体重写为明文 xlsx（logger.warning 明确记录）；
    - 文件被占用（PermissionError，如 Excel 打开中）返回 written=False，
      error 含“请关闭 Excel 后重试”提示，不抛错；
    - 正式文件不存在时按同样流程新建；
    - 正式文件存在时，原子替换前先备份为 `<文件名>.bak`（同目录），供失败恢复。

    Args:
        xlsx_path: 共享工作簿路径
        sheets: {目标 sheet 名: 写入数据}，顺序即 updated_sheets 顺序
        format_sheet: 对本次重建的工作表应用格式，在校验和原子替换前执行

    Returns:
        WorkbookWriteResult，调用方必须显式检查 written
    """
    with _workbook_write_lock:
        return _replace_workbook_sheets_locked(
            xlsx_path, sheets, remove_sheets=remove_sheets, format_sheet=format_sheet
        )


def _replace_workbook_sheets_locked(
    xlsx_path: Path,
    sheets: Mapping[str, pd.DataFrame],
    *,
    remove_sheets: tuple[str, ...] = (),
    format_sheet: Callable | None = None,
) -> WorkbookWriteResult:
    """replace_workbook_sheets 的实际实现（调用方需已持有 _workbook_write_lock）。"""
    import openpyxl
    from openpyxl.utils.dataframe import dataframe_to_rows

    target_sheets = tuple(sheets.keys())
    if set(remove_sheets).intersection(target_sheets):
        raise ValueError("Cannot replace and remove the same workbook sheet")
    if not target_sheets:
        return WorkbookWriteResult(
            written=False, path=xlsx_path, updated_sheets=(), error="未提供需要写入的 sheet"
        )

    xlsx_path.parent.mkdir(parents=True, exist_ok=True)

    # 同目录临时文件：保证 os.replace 为同卷原子替换
    tmp_handle = tempfile.NamedTemporaryFile(
        prefix=f".{xlsx_path.stem}-", suffix=".tmp.xlsx", dir=xlsx_path.parent, delete=False
    )
    tmp_path = Path(tmp_handle.name)
    tmp_handle.close()
    backup_staged_path: Path | None = None

    try:
        wb = None
        if xlsx_path.exists():
            try:
                wb = openpyxl.load_workbook(xlsx_path)
            except Exception:
                wb = None

        if wb is None and xlsx_path.exists():
            # openpyxl 无法打开（企业加密等）：COM 读出全部 sheets 后整体重写为明文
            logging.warning(
                "[excel_tools] openpyxl 无法打开 %s，企业加密工作簿整体重写为明文 xlsx。",
                xlsx_path.name,
            )
            try:
                all_sheets = _read_all_sheets_via_com(xlsx_path)
            except Exception as exc:
                return WorkbookWriteResult(
                    written=False,
                    path=xlsx_path,
                    updated_sheets=(),
                    error=f"COM 读取加密工作簿失败: {exc}",
                )
            for name, df in sheets.items():
                all_sheets[name] = df
            for name in remove_sheets:
                all_sheets.pop(name, None)
            with pd.ExcelWriter(tmp_path, engine="openpyxl") as writer:
                for name, sheet_df in all_sheets.items():
                    sheet_df.to_excel(writer, index=False, sheet_name=name)
                    if format_sheet is not None:
                        format_sheet(writer.sheets[name])
        else:
            if wb is None:
                # 正式文件不存在：新建工作簿
                wb = openpyxl.Workbook()
                wb.remove(wb.active)
            for name in remove_sheets:
                if name in wb.sheetnames:
                    del wb[name]
            for name, df in sheets.items():
                # Formatted ledgers keep each product tab beside its metadata tab.
                position = None
                if name in wb.sheetnames:
                    if format_sheet is not None:
                        position = wb.index(wb[name])
                    del wb[name]
                ws = wb.create_sheet(name, index=position)
                for row in dataframe_to_rows(df, index=False, header=True):
                    ws.append(row)
                if format_sheet is not None:
                    format_sheet(ws)
            wb.save(tmp_path)

        # 回读临时文件验证：目标 sheet 存在且表头/行列数符合预期
        verify_error = _verify_temp_workbook(tmp_path, sheets, remove_sheets=remove_sheets)
        if verify_error is not None:
            return WorkbookWriteResult(
                written=False, path=xlsx_path, updated_sheets=(), error=verify_error
            )

        if xlsx_path.exists():
            # 替换前将正式文件备份为 <文件名>.bak（同目录临时文件 + os.replace 原子落位）
            backup_path = xlsx_path.with_suffix(f"{xlsx_path.suffix}.bak")
            backup_handle = tempfile.NamedTemporaryFile(
                prefix=f".{xlsx_path.stem}-backup-",
                suffix=".tmp",
                dir=xlsx_path.parent,
                delete=False,
            )
            backup_staged_path = Path(backup_handle.name)
            backup_handle.close()
            shutil.copy2(xlsx_path, backup_staged_path)
            os.replace(backup_staged_path, backup_path)
            backup_staged_path = None

        os.replace(tmp_path, xlsx_path)
        return WorkbookWriteResult(
            written=True, path=xlsx_path, updated_sheets=target_sheets
        )
    except PermissionError as exc:
        return WorkbookWriteResult(
            written=False,
            path=xlsx_path,
            updated_sheets=(),
            error=f"工作簿被占用（可能被 Excel 打开），请关闭 Excel 后重试: {exc}",
        )
    except Exception as exc:
        return WorkbookWriteResult(
            written=False,
            path=xlsx_path,
            updated_sheets=(),
            error=f"写入工作簿失败: {exc}",
        )
    finally:
        # 无论成败都清理临时文件；已原子替换成功时 tmp_path 已不存在
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass
        if backup_staged_path is not None:
            try:
                backup_staged_path.unlink(missing_ok=True)
            except OSError:
                pass


def _verify_temp_workbook(
    tmp_path: Path, sheets: Mapping[str, pd.DataFrame], *, remove_sheets: tuple[str, ...] = ()
) -> str | None:
    """回读临时工作簿验证目标 sheet 存在且表头/行列数符合预期；失败返回错误信息。"""
    import openpyxl

    try:
        wb = openpyxl.load_workbook(tmp_path, read_only=True)
    except Exception as exc:
        return f"临时工作簿回读验证失败: {exc}"
    try:
        if set(remove_sheets).intersection(wb.sheetnames):
            return "临时工作簿验证失败：仍包含已移除的工作表"
        for name, df in sheets.items():
            if name not in wb.sheetnames:
                return f"临时工作簿验证失败: 目标 sheet [{name}] 缺失"
            worksheet = wb[name]
            if len(df.columns) > 0:
                header_rows = list(worksheet.iter_rows(max_row=1, values_only=True))
                headers = list(header_rows[0]) if header_rows else []
                if headers[: len(df.columns)] != list(df.columns):
                    return f"临时工作簿验证失败: sheet [{name}] 表头与预期不一致"
                if (worksheet.max_column or 0) != len(df.columns):
                    return (
                        f"临时工作簿验证失败: sheet [{name}] 列数 "
                        f"{worksheet.max_column}，预期 {len(df.columns)}"
                    )
            expected_rows = len(df) + 1  # 含表头行
            actual_rows = worksheet.max_row or 0
            if actual_rows != expected_rows:
                return (
                    f"临时工作簿验证失败: sheet [{name}] 行数 {actual_rows}，"
                    f"预期 {expected_rows}"
                )
    finally:
        wb.close()
    return None


def replace_workbook_sheet(xlsx_path: Path, sheet_name: str, df: pd.DataFrame) -> bool:
    """在共享工作簿中替换（或新建）指定 sheet，保留其他 sheet 的内容与格式。

    [兼容包装] 内部委托 replace_workbook_sheets；新代码请直接使用
    replace_workbook_sheets 并显式检查 WorkbookWriteResult.written。

    兼容语义：返回明确成功状态；失败（如文件被 Excel 占用）时仅记录告警
    并返回 False，不抛错，源文件保持不变。

    Args:
        xlsx_path: 共享工作簿路径（不存在则新建单 sheet 工作簿）
        sheet_name: 目标 sheet 名
        df: 写入的数据

    Returns:
        目标 Sheet 已持久化时为 True；文件占用导致未写入时为 False。
    """
    result = replace_workbook_sheets(xlsx_path, {sheet_name: df})
    if not result.written:
        logging.warning(
            "[excel_tools] 写入工作簿 %s [%s] 失败: %s",
            xlsx_path, sheet_name, result.error,
        )
    return result.written


def _read_encrypted_xlsx_via_com(xlsx_path: Path, sheet_name: Optional[str] = None) -> pd.DataFrame:
    """
    [COM fallback] 通过 Windows Excel.Application COM 接口读取加密/受保护 xlsx 文件。
    
    企业加密软件会锁定 xlsx 文件使 openpyxl/xlrd 无法直接读取，
    但 Windows 本地 Excel 应用程序能够透明解密并打开这些文件。
    
    Args:
        xlsx_path: 加密的 xlsx 文件路径
        sheet_name: 可选的 sheet 名称（默认读取第一个 sheet）
    
    Returns:
        包含解密后数据的 DataFrame
    
    Raises:
        ImportError: win32com 未安装
        Exception: Excel 打开或读取失败
    """
    try:
        import win32com.client
        import pythoncom
    except ImportError:
        raise ImportError(
            "win32com 未安装。请执行 `pip install pywin32` 后重试，"
            "或确保在解密环境中运行 xlsx_to_csv。"
        )
    
    com_initialized = False
    try:
        pythoncom.CoInitialize()
        com_initialized = True
    except Exception:
        pass

    excel = None
    wb = None
    ws = None
    used_range = None
    try:
        excel = win32com.client.DispatchEx("Excel.Application")
        excel.Visible = False
        excel.DisplayAlerts = False
        excel.AutomationSecurity = 3  # Disable macros in uploaded workbooks.
        wb = excel.Workbooks.Open(str(xlsx_path.resolve()), UpdateLinks=0, ReadOnly=True)
        if sheet_name:
            # sheet 缺失与明文读取语义一致：返回空 DataFrame 而非抛错
            if sheet_name not in [worksheet.Name for worksheet in wb.Worksheets]:
                return pd.DataFrame()
            ws = wb.Worksheets(sheet_name)
        else:
            ws = wb.Worksheets(1)
        
        used_range = ws.UsedRange
        data = used_range.Value

        if data is None or len(data) < 1:
            return pd.DataFrame()

        # COM 返回 tuple of tuples，首行为表头
        headers = [_normalize_excel_com_value(value) for value in data[0]]
        rows = [
            [_normalize_excel_com_value(value) for value in row]
            for row in data[1:]
        ]
        df = pd.DataFrame(rows, columns=headers)

        logging.info(f"[xlsx_to_csv] 使用 COM (Excel.Application) 读取加密文件 {xlsx_path.name} 成功, shape={df.shape}")
        return df

    except Exception as e:
        logging.error(f"[xlsx_to_csv] COM 读取加密文件失败: {e}")
        raise
    finally:
        if wb is not None:
            try:
                wb.Close(SaveChanges=False)
            except Exception:
                pass
        used_range = None
        ws = None
        wb = None
        try:
            if excel is not None:
                excel.Quit()
        except Exception:
            pass
        excel = None
        if com_initialized:
            try:
                pythoncom.CoUninitialize()
            except Exception:
                pass


def _list_sheet_names_via_com(xlsx_path: Path) -> list[str]:
    """[COM fallback] 通过 Excel COM 枚举加密工作簿的 sheet 名（透明解密）。

    与 _read_encrypted_xlsx_via_com 共用 COM 启动/清理模式；
    失败时抛异常交由 list_workbook_sheet_names 决定降级语义。
    """
    try:
        import win32com.client
        import pythoncom
    except ImportError:
        raise ImportError("win32com 未安装，无法枚举加密工作簿的 sheet 名。")

    com_initialized = False
    try:
        pythoncom.CoInitialize()
        com_initialized = True
    except Exception:
        pass

    excel = None
    wb = None
    try:
        excel = win32com.client.DispatchEx("Excel.Application")
        excel.Visible = False
        excel.DisplayAlerts = False
        wb = excel.Workbooks.Open(str(xlsx_path.resolve()), ReadOnly=True)
        return [worksheet.Name for worksheet in wb.Worksheets]
    finally:
        if wb is not None:
            try:
                wb.Close(SaveChanges=False)
            except Exception:
                pass
        wb = None
        try:
            if excel is not None:
                excel.Quit()
        except Exception:
            pass
        excel = None
        if com_initialized:
            try:
                pythoncom.CoUninitialize()
            except Exception:
                pass


def xlsx_to_csv(
    xlsx_path: Path,
    csv_dir: Path,
    sheet_name: Optional[str] = None,
    encoding: str = "utf-8-sig",
    **read_excel_kwargs,
) -> Path:
    """
    [通用工具] 将 xlsx 文件转换为 csv 格式。

    用途：在企业加密环境中，xlsx 可能被加密导致 openpyxl 无法读取，
          提前在解密环境中将其转为 csv，供生产代码作为 fallback 读取。
          
          [增强] 当 openpyxl/xlrd 均无法读取时（如企业加密软件锁定），
          自动尝试 Windows COM (Excel.Application) 接口进行透明解密读取。

    Args:
        xlsx_path: 源 xlsx 文件路径
        csv_dir:   输出 csv 目录
        sheet_name: 指定 sheet 名（单 sheet 文件可留空）
        encoding:  csv 编码，默认 utf-8-sig（Excel 兼容）
        **read_excel_kwargs: 透传给 pd.read_excel 的额外参数

    Returns:
        生成的 csv 文件路径
    """
    if not xlsx_path.exists():
        raise FileNotFoundError(f"源文件不存在: {xlsx_path}")

    csv_dir.mkdir(parents=True, exist_ok=True)
    csv_path = csv_dir / xlsx_path.with_suffix(".csv").name

    # 读取 xlsx：优先用 openpyxl，失败时尝试 xlrd
    df = pd.DataFrame()
    engines = ["openpyxl", "xlrd"]
    last_err = None
    for engine in engines:
        try:
            kwargs = dict(read_excel_kwargs)
            if sheet_name is not None:
                kwargs["sheet_name"] = sheet_name
            df = pd.read_excel(xlsx_path, engine=engine, **kwargs)
            logging.info(f"[xlsx_to_csv] 使用引擎 {engine} 读取 {xlsx_path.name} 成功, shape={df.shape}")
            break
        except Exception as e:
            last_err = e
            logging.warning(f"[xlsx_to_csv] 引擎 {engine} 读取失败: {e}")
            continue

    # [增强] 引擎全部失败时，尝试 COM fallback（应对企业加密软件锁定）
    if df.empty and last_err is not None:
        try:
            df = _read_encrypted_xlsx_via_com(xlsx_path, sheet_name)
            logging.info(f"[xlsx_to_csv] COM fallback 读取成功, shape={df.shape}")
        except Exception as com_err:
            logging.error(f"[xlsx_to_csv] COM fallback 也失败: {com_err}")
            raise last_err from com_err

    if df.empty:
        raise ValueError(f"无法从 {xlsx_path.name} 读取到任何数据")

    # 写入 csv（不写入 index，保留原始表头）
    df.to_csv(csv_path, index=False, encoding=encoding)
    logging.info(f"[xlsx_to_csv] 成功导出: {csv_path}")
    return csv_path


def batch_export_spc_rules_to_csv(
    resource_dir: Optional[Path] = None,
    csv_subdir: str = "xlsx_to_csv",
) -> list[Path]:
    """
    [批量导出] 将 SPC 相关的加密 xlsx 规则文件批量导出为 csv。
    目标文件：spc_outlier_filters.xlsx

    应在能透明解密企业加密文件的环境中执行一次，
    之后生产代码即可通过 csv fallback 读取规则。

    Returns:
        生成的 csv 文件路径列表
    """
    if resource_dir is None:
        resource_dir = ConfigLoader.get_domain_resource_path(
            "inline_domain", "spc_outlier_filters", "spc_outlier_filters.xlsx"
        ).parent

    target_files = ["spc_outlier_filters.xlsx"]
    csv_dir = resource_dir / csv_subdir
    exported: list[Path] = []

    for fname in target_files:
        xlsx_path = resource_dir / fname
        if not xlsx_path.exists():
            logging.warning(f"[batch_export_spc_rules_to_csv] 跳过不存在的文件: {xlsx_path}")
            continue
        try:
            csv_path = xlsx_to_csv(xlsx_path, csv_dir)
            exported.append(csv_path)
        except Exception as e:
            logging.error(f"[batch_export_spc_rules_to_csv] 导出 {fname} 失败: {e}")

    return exported


def save_dict_to_excel(data_dict: dict, output_dir: Path, filename: str):
    """
    [通用工具] 将包含 DataFrame 的字典保存到 Excel。
    (此函数保持原样，无需修改)
    """
    if not isinstance(data_dict, dict) or not data_dict:
        logging.error(f"[调试] 无法保存 {filename}：输入不是有效的字典或字典为空！")
        return

    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        file_path = output_dir / filename

        with pd.ExcelWriter(file_path, engine='openpyxl') as writer:
            logging.info(f"[调试探针] 正在将数据写入 {file_path}...")
            saved_sheets_count = 0

            for key, value in data_dict.items():
                if isinstance(value, pd.DataFrame) and not value.empty:
                    sheet_name = str(key)
                    clean_sheet_name = sheet_name.replace(':', '_').replace('/', '_').replace('?', '_').replace('*', '_').replace('[', '_').replace(']', '_')
                    if len(clean_sheet_name) > 31: clean_sheet_name = clean_sheet_name[:31]

                    try:
                        value.to_excel(writer, sheet_name=clean_sheet_name, index=False)
                        saved_sheets_count += 1
                        logging.debug(f"Saved top-level DataFrame '{key}' to sheet '{clean_sheet_name}'.")
                    except Exception as sheet_error:
                        logging.error(f"[调试] 写入 Sheet 页 '{clean_sheet_name}' (来自顶层键 '{key}') 时出错: {sheet_error}")

                elif key == 'code_level_details' and isinstance(value, dict):
                    logging.debug("Found 'code_level_details', iterating inner dictionary...")
                    for group_name, group_df in value.items():
                        if isinstance(group_df, pd.DataFrame) and not group_df.empty:
                            sheet_name = str(group_name)
                            clean_sheet_name = sheet_name.replace(':', '_').replace('/', '_').replace('?', '_').replace('*', '_').replace('[', '_').replace(']', '_')
                            if len(clean_sheet_name) > 31: clean_sheet_name = clean_sheet_name[:31]

                            try:
                                group_df.to_excel(writer, sheet_name=clean_sheet_name, index=False)
                                saved_sheets_count += 1
                                logging.debug(f"Saved inner DataFrame '{group_name}' to sheet '{clean_sheet_name}'.")
                            except Exception as sheet_error:
                                logging.error(f"[调试] 写入 Sheet 页 '{clean_sheet_name}' (来自 code_level_details['{group_name}']) 时出错: {sheet_error}")

            if saved_sheets_count > 0:
                logging.info(f"[调试探针] 成功将 {saved_sheets_count} 个 DataFrame 保存到: {file_path}")
            else:
                logging.warning(f"[调试] 未能在字典中找到有效的 DataFrame 以保存到 {filename}。")

    except Exception as e:
        logging.error(f"[调试] 保存调试 Excel 文件 '{filename}' 时发生错误: {e}", exc_info=True)
