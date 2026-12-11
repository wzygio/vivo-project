"""Shared inline measurement preparation pipeline.

Owns the cross-module preparation logic previously hosted by ``SpcRepository``:
clean/coercion/dedup, LOSS exclusion, whitelist merge + data_type classification,
outlier filtering, time/dimension filters, main-process trace, and spec-limit
YAML overrides. SPC/CTQ/monitor consume this through thin projection adapters.
"""

from __future__ import annotations

import logging

import pandas as pd
from dateutil.relativedelta import relativedelta

from src.inline_domain.core.aoi_tt.stations import aoi_tt_station_mask, spc_ppa_mask
from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.application.ports.measurement_snapshot import (
    MainProcessHistoryPort,
    MeasurementMetadataPort,
    MeasurementSnapshotPort,
)
from src.inline_domain.infrastructure.shared.main_process_trace import (
    apply_main_process_history,
    attach_main_process_spec,
)
from src.inline_domain.infrastructure.shared.measurement_preprocessor import (
    filter_excluded_param_names,
    filter_invalid_measurement_values,
    keep_latest_measurements,
)
from src.inline_domain.infrastructure.shared.outlier_filter_rules import (
    apply_outlier_filter_rules,
    load_outlier_filter_rules,
    outlier_filter_workbook_path,
)
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.infrastructure.shared.date_exclusion import apply_inline_date_exclusion


class InlineMeasurementPreparationRepository:
    """Prepare the shared inline measurement projection from the three data ports."""

    def __init__(
        self,
        raw_measurements: MeasurementSnapshotPort,
        metadata: MeasurementMetadataPort,
        main_process_history: MainProcessHistoryPort,
    ) -> None:
        if raw_measurements is None or metadata is None or main_process_history is None:
            raise ValueError(
                "Measurement preparation repository requires raw measurement, "
                "metadata, and history ports"
            )
        self.raw_measurements = raw_measurements
        self.metadata = metadata
        self.main_process_history = main_process_history

    # ==========================================
    # 规格线数据拉取代理
    # ==========================================
    def get_spec_limits(self, prod_code: str) -> pd.DataFrame:
        """
        提取产品管控规格线，并应用 YAML 配置覆盖。
        职责代理：让 Service 层彻底与 data_loader 解耦。
        （由于规格表数据量极小且变动不频繁，此处可选择直接透传或后期加入轻量级缓存）
        """
        logging.info(f"[SpcRepo] 代理拉取 {prod_code} 规格基准线...")
        # 1. 从数据库获取原始规格
        spec_df = self.metadata.get_parameter_specs(prod_code)

        # 2. 从 YAML 配置读取规格覆盖项
        spec_overrides = self._load_spec_overrides_from_yaml(prod_code)

        # 3. 应用覆盖
        if spec_overrides and not spec_df.empty:
            spec_df = self._apply_spec_overrides(spec_df, spec_overrides, prod_code)

        return spec_df

    def _load_spec_overrides_from_yaml(self, prod_code: str) -> list:
        """Read product-specific overrides shared by Inline measurement consumers."""
        policy = ConfigLoader.load_domain_config("inline_domain", "shared")
        overrides = policy.get("spec_overrides_by_product", {}).get(prod_code, [])
        if not isinstance(overrides, list):
            raise ValueError(f"spec_overrides_by_product.{prod_code} must be a list")
        return overrides

    def _apply_spec_overrides(
        self,
        spec_df: pd.DataFrame,
        overrides: list,
        prod_code: str
    ) -> pd.DataFrame:
        """
        将 YAML 中的规格覆盖应用到数据库规格数据框。
        匹配条件：prod_code + step_id + param_name 三者必须完全匹配

        Args:
            spec_df: 原始规格数据框
            overrides: YAML 中的覆盖配置列表
            prod_code: 产品代码

        Returns:
            pd.DataFrame: 应用覆盖后的规格数据框
        """
        df = spec_df.copy()
        applied_count = 0

        for override in overrides:
            # 三重匹配条件：prod_code + step_id + param_name
            override_prod = override.get('prod_code')
            step_id = override.get('step_id')
            param_name = override.get('param_name')

            # 1. 检查 prod_code 是否匹配（如果配置了的话）
            if override_prod and override_prod != prod_code:
                continue

            # 2. 构建精确匹配条件（step_id 和 param_name 必须同时指定）
            if not step_id or not param_name:
                logging.warning(
                    f"[SpcRepo] 规格覆盖配置不完整，跳过: prod_code={override_prod or prod_code}, "
                    f"step_id={step_id}, param_name={param_name}"
                )
                continue

            # 3. 三重匹配：prod_code（已验证）+ step_id + param_name
            mask = (df['step_id'] == step_id) & (df['param_name'] == param_name)

            # 4. 应用覆盖值
            if mask.any():
                for col in ['ucl', 'lcl', 'usl', 'lsl', 'target']:
                    if col in override and override[col] is not None:
                        old_val = df.loc[mask, col].iloc[0] if mask.sum() > 0 else None
                        df.loc[mask, col] = override[col]
                        logging.info(
                            f"[SpcRepo] 规格覆盖: {prod_code}-{step_id}-{param_name} {col}: "
                            f"{old_val} → {override[col]}"
                        )
                applied_count += 1
            else:
                logging.warning(
                    f"[SpcRepo] 未找到匹配规格: {prod_code}-{step_id}-{param_name}，跳过覆盖"
                )

        if applied_count > 0:
            logging.info(f"[SpcRepo] 共成功应用 {applied_count} 条规格覆盖配置")

        return df

    # ==========================================
    # 量测明细制备 (强制 3 个月看板逻辑)
    # ==========================================
    def get_prepared_measurements(
        self, config: SpcQueryConfig, force_refresh: bool = False
    ) -> pd.DataFrame:
        """Return the prepared measurement projection derived from the shared ports."""
        raw = self.raw_measurements.get_measurements(
            config.prod_code,
            config.end_date,
            force_refresh,
        )
        prepared = self._prepare_shared_measurements(raw, config)
        # Merges/empty projections need not retain pandas attrs. Carry the exact
        # source generation separately from the observed point population.
        prepared.attrs["spc_source_coverage"] = raw.attrs.get("spc_source_coverage")
        return prepared

    def _prepare_shared_measurements(
        self, raw: pd.DataFrame, config: SpcQueryConfig
    ) -> pd.DataFrame:
        if raw.empty:
            return raw.copy()
        prepared = apply_inline_date_exclusion(
            raw.rename(columns={"start_time": "sheet_start_time"}),
            time_column="sheet_start_time",
        )
        if prepared.empty:
            return prepared
        prepared["sheet_start_time"] = pd.to_datetime(
            prepared["sheet_start_time"], errors="coerce"
        )
        prepared["param_value"] = pd.to_numeric(
            prepared["param_value"], errors="coerce"
        )
        prepared = prepared.dropna(subset=["sheet_start_time", "param_value"])
        prepared = filter_invalid_measurement_values(prepared)
        prepared = filter_excluded_param_names(prepared)
        # Factory/equipment are attributes of the winning measurement, not its identity.
        # SPC ended-week facts must survive a reinspection of the same Sheet/site
        # in a later ISO week. Other domains retain their global-latest contract.
        dedup_keys = ["prod_code", "step_id", "param_name", "sheet_id", "site_name"]
        partition_spc_weeks = (config.data_type_filter or "ALL").upper() == "SPC"
        if partition_spc_weeks:
            iso = prepared["sheet_start_time"].dt.isocalendar()
            prepared = prepared.assign(_spc_dedup_week=iso.year.astype(str) + "-" + iso.week.astype(str))
            dedup_keys.append("_spc_dedup_week")
        prepared = keep_latest_measurements(
            prepared,
            dedup_keys,
            "sheet_start_time",
        )
        if partition_spc_weeks:
            prepared = prepared.drop(columns="_spc_dedup_week")
        prepared = self._classify_measurements(prepared, config)
        prepared = self._apply_outlier_filters(prepared, config.prod_code)
        start = pd.Timestamp(config.start_date)
        end = pd.Timestamp(config.end_date) + pd.Timedelta(days=1)
        prepared = prepared[
            prepared["sheet_start_time"].ge(start) & prepared["sheet_start_time"].lt(end)
        ].copy()
        if config.factory:
            prepared = prepared[prepared["factory"].eq(config.factory.upper())]
        if config.step_id:
            prepared = prepared[prepared["step_id"].eq(config.step_id)]
        if config.param_name:
            prepared = prepared[prepared["param_name"].eq(config.param_name)]
        if prepared.empty:
            return prepared.reset_index(drop=True)
        specs = self.metadata.get_parameter_specs(config.prod_code)
        routed = attach_main_process_spec(prepared.reset_index(drop=True), specs)
        history = self.main_process_history.get_main_process_history(
            routed,
            history_start=start - relativedelta(months=1),
            history_end=pd.Timestamp(config.end_date),
        )
        return apply_main_process_history(routed, history)

    def _classify_measurements(
        self, measurements: pd.DataFrame, config: SpcQueryConfig,
    ) -> pd.DataFrame:
        target = (config.data_type_filter or "ALL").upper()
        ppa = spc_ppa_mask(measurements["param_name"])
        tt_station = aoi_tt_station_mask(
            measurements["step_id"], ConfigLoader.get_aoi_tt_station_suffixes(),
        ) & ~ppa
        if target in {"AOI", "AOI_TT"}:
            return measurements.loc[tt_station].assign(data_type="AOI")

        non_tt = measurements.loc[~tt_station & ~ppa]
        if non_tt.empty:
            classified = non_tt.assign(data_type="UNKNOWN")
        else:
            classified = self._classify_catalog_measurements(non_tt, config.prod_code, target)
        groups = [classified]
        if target in {"ALL", "SPC"} and ppa.any():
            groups.append(measurements.loc[ppa].assign(data_type="SPC"))
        if target == "ALL" and tt_station.any():
            groups.append(measurements.loc[tt_station].assign(data_type="AOI"))
        return pd.concat(groups, ignore_index=True) if len(groups) > 1 else classified

    def _classify_catalog_measurements(
        self, measurements: pd.DataFrame, product: str, target: str,
    ) -> pd.DataFrame:
        catalog = self.metadata.get_parameter_catalog(product)
        if catalog is None:
            return measurements.assign(data_type="UNKNOWN")
        if catalog.empty:
            return measurements.iloc[0:0].assign(data_type="UNKNOWN")
        types = catalog["data_type"].astype("string").str.strip().str.upper().fillna("")
        types = types.mask(types.isin(["", "AOI", "AOI_TT"]), "UNKNOWN")
        typed = catalog.assign(data_type=types).drop_duplicates()
        if target != "ALL":
            typed = typed.loc[typed["data_type"].eq(target)]
        return measurements.assign(
            param_name_upper=measurements["param_name"].astype(str).str.upper(),
        ).merge(
            typed, left_on="param_name_upper", right_on="ref_param_name", how="inner",
        ).drop(columns=["param_name_upper", "ref_param_name"])

    def _apply_outlier_filters(self, df: pd.DataFrame, prod_code: str) -> pd.DataFrame:
        """Load workbook rules for exclusions and offsets before Sheet aggregation."""
        if df.empty:
            return df.copy()
        project_root = ConfigLoader.get_project_root()
        rules = load_outlier_filter_rules(
            outlier_filter_workbook_path(),
            project_root / "output" / "decrypted_files",
        )
        return apply_outlier_filter_rules(df, prod_code, rules)
