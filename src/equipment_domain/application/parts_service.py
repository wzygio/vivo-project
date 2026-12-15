# src/equipment_domain/application/parts_service.py
"""
[应用服务层] 关键备件报表服务。

职责:
1. 加载 CSV 规格基线 + 数据库快照数据
2. 委托 core 层进行批量匹配、进度计算、预警判定
3. 通过 @st.cache_data 实现 L2 缓存
"""

import hashlib
import json
import logging
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd
import streamlit as st

from src.equipment_domain.application.ports import PartsDataPort
from src.equipment_domain.core.cvd_parts import build_cvd_report
from src.equipment_domain.core.parts_matcher import build_and_match_all
from src.equipment_domain.core.parts_calculator import (
    apply_lifetime_replacement,
    apply_replacement_measurement_dates,
    batch_calculate_progress_and_status,
)
from src.equipment_domain.config import get_equipment_runtime_config
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.report_cutoff_config import load_report_cutoff_policy
from src.shared_kernel.cache_ports import cache_default_port

if TYPE_CHECKING:
    from src.shared_kernel.infrastructure.db_handler import DatabaseManager

logger = logging.getLogger(__name__)


def _resolve_data_port(db_manager, data_port: PartsDataPort | None = None) -> PartsDataPort:
    """Resolve legacy static callers through the default composition root."""
    if data_port is not None:
        return data_port
    from src.equipment_domain.composition import create_parts_data_port
    return create_parts_data_port(db_manager)


def _file_signature(path: Path) -> str:
    try:
        stat = path.stat()
    except OSError:
        return "NOT_EXISTS"
    raw = f"{path.resolve()}:{stat.st_mtime_ns}:{stat.st_size}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def build_parts_report_cache_context(
    baseline_path: str | Path, cvd_path: str | Path = "",
) -> dict[str, str]:
    """Build global cache-key components from the report's actual inputs."""
    runtime_payload = json.dumps(
        asdict(get_equipment_runtime_config()),
        ensure_ascii=False,
        sort_keys=True,
        default=str,
    )
    return {
        "as_of_date": date.today().isoformat(),
        "baseline_signature": _file_signature(Path(baseline_path)),
        "cvd_signature": _file_signature(Path(cvd_path)) if cvd_path else "",
        "runtime_config_signature": hashlib.sha256(
            (runtime_payload + load_report_cutoff_policy().signature).encode("utf-8")
        ).hexdigest()[:16],
    }


# ==============================================================================
#  视图模型
# ==============================================================================


@dataclass
class PartsReportViewModel:
    """关键备件报表视图模型"""

    report_df: pd.DataFrame  # 最终报表 DataFrame
    total_count: int         # 总备件条数
    over_count: int          # 超规条数 (>100%)
    warning_count: int       # 预警条数 (>90%)
    normal_count: int        # 正常条数
    last_update: str         # 数据最后更新时间


# ==============================================================================
#  主服务
# ==============================================================================


class PartsReportService:
    """关键备件报表服务"""

    @staticmethod
    def safe_refresh_snapshots(
        _db_manager: "DatabaseManager",
        baseline_path: str,
        _data_port: PartsDataPort | None = None,
        *,
        refresh_days: int | None = None,
    ) -> bool:
        """刷新关键备件 L1 Parquet 快照，不触碰 Streamlit L2 缓存。"""
        try:
            snapshot_df = _resolve_data_port(_db_manager, _data_port).refresh(
                baseline_path, **({"refresh_days": refresh_days} if refresh_days is not None else {}),
            )
            return not snapshot_df.empty or (
                refresh_days is not None
                and snapshot_df.attrs.get("parts_source_read", {}).get("status") == "success"
            )
        except Exception as e:
            logger.error(f"关键备件快照刷新失败: {e}", exc_info=True)
            return False

    @staticmethod
    @cache_default_port
    @st.cache_data(
        ttl=ConfigLoader.get_cache_ttl_seconds(),
        max_entries=8,
    )
    def fetch_report_payload(
        _db_manager,
        baseline_path: str,
        snapshot_signature: str,
        as_of_date: str = "",
        baseline_signature: str = "",
        runtime_config_signature: str = "",
        _data_port: PartsDataPort | None = None,
        cvd_path: str = "",
        cvd_signature: str = "",
    ) -> dict[str, object]:
        """
        获取可安全跨模块重载缓存的关键备件报表载荷。

        输出列（13 + 1 调试列）:
        厂别, 备件类型, 设备类型, 膜层, 制程, 寿命规格,
        站点, 机台号-腔室, 参数名称, 测量值, 测量时间,
        使用进度, 预警状态, [匹配参数名]

        Args:
            _db_manager: 数据库管理器实例（不参与缓存哈希）
            baseline_path: CSV 基线配置文件路径
            snapshot_signature: 缓存键失效信号

        Returns:
            仅包含 DataFrame 和原生标量的缓存载荷。
        """
        del baseline_signature, runtime_config_signature, cvd_signature

        # 1. 加载基线 CSV
        data_port = _resolve_data_port(_db_manager, _data_port)
        spec_df = data_port.load_baseline(baseline_path)

        # 2. 查询数据库快照数据
        runtime_config = get_equipment_runtime_config()
        snapshot_df, fabricated_snapshot_df = data_port.load_snapshots(
            spec_df,
            as_of=(
                min(
                    pd.Timestamp(as_of_date) + pd.Timedelta(days=1) - pd.Timedelta(microseconds=1),
                    pd.Timestamp.now().floor("s"),
                )
                if as_of_date
                else pd.Timestamp.now().floor("s")
            ),
            max_age_days=runtime_config.measurement_max_age_days,
        )

        # 3. 真实记录优先；仅真实缺失时使用独立仿造快照。
        report_df = build_and_match_all(
            spec_df,
            snapshot_df,
            fallback_snapshot_df=fabricated_snapshot_df,
        )
        alert_policy = runtime_config.alert_policy

        # 4. 保留源值；严格超过98%时计算用值归零并标记更换。
        report_df = apply_lifetime_replacement(report_df)

        # 5. 计算使用进度和预警状态
        report_df = batch_calculate_progress_and_status(report_df, policy=alert_policy)
        report_date = as_of_date or date.today().isoformat()
        report_df = apply_replacement_measurement_dates(report_df, as_of_date=report_date)

        # CVD 使用自身日龄/月增量，独立回绕及判定更换，不参与来源匹配。
        if cvd_path:
            cvd_report = build_cvd_report(
                data_port.load_cvd(cvd_path, as_of_date=report_date),
                as_of_date=report_date,
                baseline_date=runtime_config.cvd_baseline_date or report_date,
                policy=alert_policy,
            )
            report_df = pd.concat([report_df, cvd_report], ignore_index=True)

        # 6. 统计信息
        over_count = int((report_df["预警状态"] == "超规").sum())
        warning_count = int((report_df["预警状态"] == "预警").sum())
        normal_count = int((report_df["预警状态"] == "正常").sum())

        # 最后更新时间
        expires = []
        anchor = fabricated_snapshot_df.attrs.get("last_advanced_at")
        if anchor:
            period = runtime_config.fabrication_policy.growth_period_hours
            expires.append(pd.Timestamp(anchor) + pd.Timedelta(hours=period))
        valid_times = report_df["测量时间"].dropna()
        if not valid_times.empty:
            parsed_times = pd.to_datetime(valid_times, errors="coerce")
            valid_parsed = parsed_times.dropna()
            if not valid_parsed.empty:
                # as_of is second-precision and the lower bound is inclusive.
                expires.append(valid_parsed.min().floor("s") + pd.Timedelta(
                    days=runtime_config.measurement_max_age_days, seconds=1,
                ))
            last_update = valid_parsed.max().strftime("%Y-%m-%d") if not valid_parsed.empty else ""
        else:
            last_update = ""

        return {
            "report_df": report_df,
            "expires_at": min(expires).isoformat() if expires else "",
            "total_count": len(report_df),
            "over_count": over_count,
            "warning_count": warning_count,
            "normal_count": normal_count,
            "last_update": last_update,
        }

    @staticmethod
    def get_report_data(
        _db_manager,
        baseline_path: str,
        snapshot_signature: str,
        as_of_date: str = "",
        baseline_signature: str = "",
        runtime_config_signature: str = "",
        _data_port: PartsDataPort | None = None,
        cvd_path: str = "",
        cvd_signature: str = "",
    ) -> PartsReportViewModel:
        """读取缓存载荷，并在 pickle 边界之外构造当前模块的 ViewModel。"""
        inputs = dict(
            _db_manager=_db_manager,
            baseline_path=baseline_path,
            snapshot_signature=snapshot_signature,
            as_of_date=as_of_date,
            baseline_signature=baseline_signature,
            runtime_config_signature=runtime_config_signature,
            _data_port=_data_port,
            cvd_path=cvd_path,
            cvd_signature=cvd_signature,
        )
        fetch = PartsReportService.fetch_report_payload
        payload = fetch(**inputs)
        deadline = payload.get("expires_at")
        if (_data_port is None and deadline
                and (not as_of_date or as_of_date == date.today().isoformat())
                and pd.Timestamp.now() >= pd.Timestamp(deadline)):
            # Invalidate only this report key, even if the global TTL is longer.
            fetch.clear(**inputs)
            payload = fetch(**inputs)
        report_df = payload.get("report_df")
        report_df = report_df if isinstance(report_df, pd.DataFrame) else pd.DataFrame()
        return PartsReportViewModel(
            report_df=report_df,
            total_count=int(payload.get("total_count", len(report_df))),
            over_count=int(payload.get("over_count", 0)),
            warning_count=int(payload.get("warning_count", 0)),
            normal_count=int(payload.get("normal_count", 0)),
            last_update=str(payload.get("last_update", "")),
        )
