# 🎯 Target File: src/inline_domain/application/monitor/monitor_service.py
# 🛠️ Action: 全文件替换 (修复 Pydantic 赋值 Bug 与 ALL 扫描逻辑)

import logging
import pandas as pd

# [Phase 1] 调试追踪专用 Logger
trace_logger = logging.getLogger("trace")
import numpy as np
import streamlit as st
from typing import Tuple, Optional, List
from datetime import datetime
from pathlib import Path
from dateutil.relativedelta import relativedelta
from dataclasses import dataclass

# 引入底层配置与仓储层
from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.application.monitor.ports import MonitorSpcRepositoryFactory
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.shared.date_exclusion import InlineDateExclusion
from src.inline_domain.core.shared.sheet_oos_decoration import SHEET_POINT_DECORATION_SIGNATURE
from src.inline_domain.core.spc.spc_point_decoration import SPC_POINT_DECORATION_SIGNATURE, SpcPointDecorationPolicy
from src.inline_domain.application.shared.decorated_features import (
    InMemoryFeaturesSource,
    fetch_decorated_features,
)

# 引入核心计算引擎
from src.inline_domain.core.monitor.monitor_calculator import (
    apply_spc_rules, 
    aggregate_spc_metrics,
    sanitize_to_compliant
)

# =========================================================================
# [核心修复] 将 Pydantic 的 BaseModel 替换为标准库的 @dataclass
# =========================================================================
@dataclass
class MonitorDashboardViewModel:
    """SPC 看板视图模型 (支持 st.cache_data 原生序列化)"""
    global_summary_df: pd.DataFrame
    detail_df: pd.DataFrame
    station_detail_df: pd.DataFrame = None  # type: ignore

class MonitorAnalysisService:
    _custom_end_date: Optional[datetime] = None
    SPC_DATA_IGNORE_DIRS: set[str] = {
        'doc_cache',
        'equipment',
        'processed',
        'raw',
        'spc_cache',
        'yield_cache',
    }

    # [D2/D3] monitor 按 data_type 路由修饰口径：
    # SPC 组 -> spc_sheet_oos_decoration.xlsx；CTQ 组 -> ctq_sheet_oos_decoration.xlsx；
    # AOI 组 -> 免修饰（与 aoi_tt 一致，AOI 报警数可能变化，属预期）。
    # 其余类型（UNKNOWN/NaN 等）保持既有 spc 修饰口径。
    _DECORATION_SCOPE_BY_DATA_TYPE: dict[str, str] = {
        'SPC': 'spc',
        'CTQ': 'ctq',
        'AOI': 'none',
    }

    @staticmethod
    def _decoration_scope_for_data_type(data_type: object) -> str:
        return MonitorAnalysisService._DECORATION_SCOPE_BY_DATA_TYPE.get(
            str(data_type).upper(), 'spc'
        )

    @staticmethod
    def _fetch_grouped_features(
        prod: str,
        measurements_df: pd.DataFrame,
        spec_df: pd.DataFrame,
        start_dt: datetime,
        end_dt: datetime,
        snapshot_signature: str = "",
        product_revision: str = "",
        decision_signatures: Optional[dict] = None,
        date_exclusion: InlineDateExclusion | None = None,
        spc_point_policy: SpcPointDecorationPolicy | None = None,
        spc_decoration_exemptions: tuple[str, ...] | None = None,
    ) -> pd.DataFrame:
        """
        [D2/D3] 按 data_type 分组路由到共享修饰+特征管线，各组特征 concat 后返回。
        每行组以 InMemoryFeaturesSource 喂给共享缓存函数，避免重复取数；
        缓存 key 含 (prod, scope, start, end, snapshot_signature,
        product_revision, decision_signature)，
        与 SPC/CTQ 报表 service 在窗口一致时命中同一条目。
        注意：共享函数内部 persist_files=True —— 缓存 miss 时修饰工作簿落盘一次，
        命中时不重写（含下钻路径，替代原 persist_files=False 的内联副本）。

        ``decision_signatures`` 为 scope -> 决策签名映射（由页面逐产品逐 scope
        预算后传入）；缺失的 scope 以空字符串进入缓存 key（core 门控会自行从
        决策台账计算签名，判定仍然正确）。
        """
        if 'data_type' in measurements_df.columns:
            grouped_measurements = measurements_df.groupby('data_type', dropna=False)
        else:
            grouped_measurements = [(None, measurements_df)]

        frames = []
        for data_type, group_df in grouped_measurements:
            scope = MonitorAnalysisService._decoration_scope_for_data_type(data_type)
            resolved_point_policy = (
                spc_point_policy or ConfigLoader.get_spc_point_decoration_policy()
            ) if scope == "spc" else None
            features_payload = fetch_decorated_features(
                _features_source=InMemoryFeaturesSource(group_df, spec_df),
                prod_code=prod,
                scope=scope,
                start_date=start_dt.strftime("%Y-%m-%d"),
                end_date=end_dt.strftime("%Y-%m-%d"),
                snapshot_signature=snapshot_signature,
                product_revision=product_revision,
                decision_signature=(decision_signatures or {}).get(scope, ""),
                date_exclusion=date_exclusion,
                spc_point_policy=resolved_point_policy,
                point_decoration_signature=(
                    SPC_POINT_DECORATION_SIGNATURE if scope == "spc"
                    else SHEET_POINT_DECORATION_SIGNATURE if scope == "ctq" else ""
                ),
                **({"spc_decoration_exemptions": (
                    ConfigLoader.get_spc_decoration_param_exemptions()
                    if spc_decoration_exemptions is None else spc_decoration_exemptions
                )} if scope == "spc" else {}),
            )
            features = features_payload["sheet_features_df"]
            if not features.empty:
                frames.append(features)

        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    @classmethod
    def set_analysis_end_date(cls, end_date: Optional[datetime] = None):
        cls._custom_end_date = end_date

    @classmethod
    def get_time_window(cls) -> Tuple[datetime, datetime]:
        current_end = cls._custom_end_date or datetime.now()
        # 1. 往前推3个月
        three_months_ago = current_end - relativedelta(months=2)
        # 2. [核心修复]：强制将起始日期对齐到该月的 1 号的 0点0分0秒，确保自然月的完整性
        current_start = three_months_ago.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        return current_start, current_end

    @staticmethod
    def _apply_time_bucket_mapping(df: pd.DataFrame, time_type: str, end_dt: datetime) -> pd.DataFrame:
        """
        [内部辅助] 极速时间桶映射引擎
        V4.6 终极版：重叠数据魔方 + 强力防呆补0基座 + 自定义工厂自然周(周三至周三)
        """
        if not df.empty and 'sheet_start_time' in df.columns:
            df['sheet_start_time'] = pd.to_datetime(df['sheet_start_time'], errors='coerce') 

        # 非混合模式的快速降级兜底
        if time_type != 'MIXED':
            if df.empty or 'sheet_start_time' not in df.columns:
                return df
            day_str = df['sheet_start_time'].dt.strftime('%Y%m%d')
            day_sort = "3_" + day_str
            df['time_group'], df['sort_index'] = day_str, day_sort
            return df

        if time_type == 'MIXED':
            # 绝对锚点：永远以请求看板的 end_dt(今天) 为准
            end_dt_ts = pd.to_datetime(end_dt).normalize()
            
            # =======================================================
            # 步骤 1：定义目标时间桶的绝对标签 (即前端 X 轴必然显示的坐标)
            # =======================================================
            # 1.1 天级 (今日及往前6天，共7天)
            target_days = [(end_dt_ts - pd.Timedelta(days=i)) for i in range(7)]
            target_days_strs = [d.strftime('%Y%m%d') for d in target_days]
            target_days_sorts = ["3_" + d for d in target_days_strs]

            # 1.2 周级 (工厂自定义：加一天使得周日变为周一，从而完美借用 iso 标准提取3周)
            shifted_end = end_dt_ts + pd.Timedelta(days=1)
            w0_iso = shifted_end.isocalendar()
            w1_iso = (shifted_end - pd.Timedelta(days=7)).isocalendar()
            w2_iso = (shifted_end - pd.Timedelta(days=14)).isocalendar()

            def format_factory_week(iso):
                return f"{iso[0]}W{str(iso[1]).zfill(2)}"

            target_weeks_strs = [format_factory_week(w0_iso), format_factory_week(w1_iso), format_factory_week(w2_iso)]
            target_weeks_sorts = ["2_" + w for w in target_weeks_strs]

            # 1.3 月级 (最近3个月)
            m0 = end_dt_ts
            m1 = m0 - pd.DateOffset(months=1)
            m2 = m0 - pd.DateOffset(months=2)
            target_months_strs = [m0.strftime('%YM%m'), m1.strftime('%YM%m'), m2.strftime('%YM%m')]
            target_months_sorts = ["1_" + m for m in target_months_strs]

            all_time_groups = target_months_strs + target_weeks_strs + target_days_strs
            all_sort_indices = target_months_sorts + target_weeks_sorts + target_days_sorts

            # =======================================================
            # 步骤 2：切分真实的业务数据 (如果数据库有数据的话)
            # =======================================================
            df_real = pd.DataFrame()
            if not df.empty and 'sheet_start_time' in df.columns:
                # 真实天级
                day_bound = target_days[-1]
                mask_day = df['sheet_start_time'] >= day_bound
                df_day = df[mask_day].copy()
                df_day['time_group'] = df_day['sheet_start_time'].dt.strftime('%Y%m%d')
                df_day['sort_index'] = "3_" + df_day['time_group']

                # 真实周级 (对齐工厂自定义周，全量减2天以匹配前方的 target_weeks)
                df_shifted = df['sheet_start_time'] + pd.Timedelta(days=1)
                df_iso = df_shifted.dt.isocalendar()
                df_week_str = df_iso.year.astype(str) + "W" + df_iso.week.astype(str).str.zfill(2)
                mask_week = df_week_str.isin(target_weeks_strs)
                df_week = df[mask_week].copy()
                df_week['time_group'] = df_week_str[mask_week]
                df_week['sort_index'] = "2_" + df_week['time_group']

                # 真实月级
                df_month_str = df['sheet_start_time'].dt.strftime('%Y') + 'M' + df['sheet_start_time'].dt.strftime('%m')
                mask_month = df_month_str.isin(target_months_strs)
                df_month = df[mask_month].copy()
                df_month['time_group'] = df_month_str[mask_month]
                df_month['sort_index'] = "1_" + df_month['time_group']

                df_real = pd.concat([df_month, df_week, df_day], ignore_index=True)

            # =======================================================
            # 步骤 3：构建强力防呆补 0 基座 (Scaffolding)
            # =======================================================
            if not df.empty and 'prod_code' in df.columns and 'factory' in df.columns:
                unique_dims = df[['prod_code', 'factory']].drop_duplicates()
            else:
                unique_dims = pd.DataFrame([{'prod_code': 'UNKNOWN', 'factory': 'UNKNOWN'}])

            dummy_dfs = []
            for tg, si in zip(all_time_groups, all_sort_indices):
                temp_dummy = unique_dims.copy()
                temp_dummy['time_group'] = tg
                temp_dummy['sort_index'] = si
                
                temp_dummy['sheet_id'] = None 
                # [遵照 UI 指示]：移除 param_value = np.nan，替换为 data_type
                temp_dummy['data_type'] = None
                temp_dummy['spc_status'] = None
                dummy_dfs.append(temp_dummy)

            df_dummy = pd.concat(dummy_dfs, ignore_index=True)

            # 虚实结合：真实的明细 + 用于占位的空壳维度
            df_final = pd.concat([df_real, df_dummy], ignore_index=True)
            return df_final
            
        return df

    # =========================================================================
    # 1. 内部缓存引擎 (绝对安全地缓存原生数据)
    # [架构亮点] 去掉了下划线前缀，确保能被前端的 extract_cached_funcs 工具自动抓取清空
    # =========================================================================
    @staticmethod
    def discover_monitor_products(data_root: Path) -> List[str]:
        """
        Discover SPC product data directories for ALL-mode scans.

        The shared data root also contains sibling domain folders such as
        equipment snapshots; those must never be treated as SPC product codes.
        """
        try:
            if not data_root.exists():
                return []

            products: List[str] = []
            for data_dir in sorted(data_root.iterdir(), key=lambda x: x.name):
                if not data_dir.is_dir():
                    continue
                if data_dir.name.startswith(('.', '__')):
                    continue
                if data_dir.name in MonitorAnalysisService.SPC_DATA_IGNORE_DIRS:
                    continue
                products.append(data_dir.name)
            return products
        except Exception as e:
            logging.warning(f"[SPC] 扫描产品快照目录失败: {data_root}, error={e}")
            return []

    @staticmethod
    @st.cache_data(
        show_spinner=False,
        max_entries=1,
        ttl=ConfigLoader.get_cache_ttl_seconds(),
    )
    def fetch_dashboard_data_dict(
        _repository_factory: MonitorSpcRepositoryFactory,
        query_config_json: str, 
        time_type: str = 'MIXED',
        force_compliant: bool = False,
        data_type_filter: str = 'SPC',
        snapshot_signature: str = "",
        product_revisions: Optional[dict] = None,
        decision_signatures: Optional[dict] = None,
        date_exclusion: InlineDateExclusion | None = None,
        spc_point_policy: SpcPointDecorationPolicy | None = None,
        spc_decoration_exemptions: tuple[str, ...] | None = None,
    ) -> dict:
        """
        [内部缓存层] 负责所有重负载的查询与计算，返回原生字典以完美规避 Pickle 序列化陷阱。

        SPC 使用传统 OOS 修饰之后再执行中央区间修饰的同一批点位。
        ``product_revisions``/``decision_signatures`` 由页面按产品（及 scope）预算后
        传入：prod -> revision 字符串；prod -> {scope -> 决策签名}。二者进入缓存 key，
        用户编辑 __flags 或刷新缓存换 revision 时触发 L2 miss 与明细重建。
        """
        try:
            config_instance = SpcQueryConfig.model_validate_json(query_config_json)
            config_instance.data_type_filter = "ALL"
        except Exception as e:
            logging.error(f"Config 解析失败: {e}")
            return {"global_summary_df": pd.DataFrame(), "detail_df": pd.DataFrame(), "station_detail_df": pd.DataFrame()}
        
        target_prod = config_instance.prod_code
        start_dt, end_dt = MonitorAnalysisService.get_time_window()
        
        search_prods: List[str] = []
        data_root = Path("data")
        
        if target_prod.upper() == "ALL":
            search_prods = MonitorAnalysisService.discover_monitor_products(data_root)
        else:
            search_prods = [target_prod]

        all_status_dfs = []

        for prod in search_prods:
            repo = _repository_factory(prod)
            
            data_type_upper = data_type_filter.upper() if data_type_filter else 'ALL'

            # =========================================================================
            # 🆕 [报废数据分支] 当监控类型为"报废"或"ALL"时，读取报废数据。
            # ALL 模式保留 data_type 维度，前端切换监控类型时可直接从同一份缓存切片。
            # =========================================================================
            if data_type_upper in ('报废', 'ALL'):
                trace_logger.info(f"🚧 [ScrapTrace][L1-Service] 开始处理产品 {prod} 的报废数据")
                scrap_df = repo.get_scrap_data(prod)
                trace_logger.info(f"🚧 [ScrapTrace][L2-Repo] 产品 {prod} get_scrap_data 返回: {len(scrap_df)} 条, 列: {scrap_df.columns.tolist() if not scrap_df.empty else 'N/A'}")
                
                if not scrap_df.empty:
                    # 应用时间窗口过滤
                    scrap_df['sheet_start_time'] = pd.to_datetime(scrap_df['sheet_start_time'], errors='coerce')
                    trace_logger.info(f"🚧 [ScrapTrace][L3-TimeFilter] 时间范围: {start_dt} ~ {end_dt}, sheet_start_time 样本: {scrap_df['sheet_start_time'].head(3).tolist()}")
                    
                    mask = (scrap_df['sheet_start_time'] >= start_dt) & (scrap_df['sheet_start_time'] <= end_dt)
                    trace_logger.info(f"🚧 [ScrapTrace][L3-TimeFilter] mask 结果: {mask.tolist()}, 通过数: {mask.sum()}")
                    
                    scrap_df = scrap_df[mask].copy()
                    trace_logger.info(f"🚧 [ScrapTrace][L3-TimeFilter] 过滤后: {len(scrap_df)} 条")
                    
                    if not scrap_df.empty:
                        all_status_dfs.append(scrap_df)
                        trace_logger.info(f"🚧 [ScrapTrace][L5-Append] 产品 {prod} 报废数据已加入 all_status_dfs")
                    else:
                        trace_logger.info(f"🚧 [ScrapTrace][L5-Append] 产品 {prod} 过滤后为空，未加入")
                else:
                    trace_logger.info(f"🚧 [ScrapTrace][L2-Repo] 产品 {prod} get_scrap_data 返回空")

                if data_type_upper == '报废':
                    continue
            
            current_fetch_config = config_instance.model_copy()
            current_fetch_config.prod_code = prod
            current_fetch_config.start_date = start_dt.strftime("%Y-%m-%d")
            current_fetch_config.end_date = end_dt.strftime("%Y-%m-%d")
            current_fetch_config.data_type_filter = "ALL"

            m_df = repo.get_spc_measurements(current_fetch_config)
            s_df = repo.get_spc_spec_limits(prod)
            
            if not m_df.empty:
                # [D2/D3] 按 data_type 分组路由修饰口径（SPC/CTQ/AOI），特征 concat
                features_df = MonitorAnalysisService._fetch_grouped_features(
                    prod, m_df, s_df, start_dt, end_dt, snapshot_signature,
                    product_revision=(product_revisions or {}).get(prod, ""),
                    decision_signatures=(decision_signatures or {}).get(prod),
                    date_exclusion=date_exclusion,
                    spc_point_policy=spc_point_policy,
                    spc_decoration_exemptions=spc_decoration_exemptions,
                )
                if features_df.empty:
                    continue

                if 'data_type' in features_df.columns:
                    grouped_features = features_df.groupby('data_type', dropna=False)
                else:
                    grouped_features = [(data_type_upper, features_df)]

                for current_data_type, features in grouped_features:
                    current_type_upper = str(current_data_type).upper()
                    enable_soos = current_type_upper != 'AOI'
                    status = apply_spc_rules(sheet_features=features, enable_soos=enable_soos)
                    
                    all_status_dfs.append(status)

        if not all_status_dfs:
            trace_logger.info("🚧 [ScrapTrace][L6-Concat] all_status_dfs 为空，直接返回空结果")
            return {"global_summary_df": pd.DataFrame(), "detail_df": pd.DataFrame(), "station_detail_df": pd.DataFrame()}

        # 合并所有工厂/产品原始状态
        raw_status_df = pd.concat(all_status_dfs, ignore_index=True)
        trace_logger.info(f"🚧 [ScrapTrace][L6-Concat] pd.concat 后 raw_status_df: {len(raw_status_df)} 条, 列: {raw_status_df.columns.tolist()}")
        
        # 在全维度物理事实表上只执行一次修饰，确保厂别、产品、类型和月份均可匹配。
        if force_compliant:
            raw_status_df = sanitize_to_compliant(raw_status_df, add_tag=True)
            trace_logger.info(f"🚧 [ScrapTrace][L7-Sanitize] 洗白后: {len(raw_status_df)} 条, is_ooc=1 数: {(raw_status_df['is_ooc'] == 1).sum() if 'is_ooc' in raw_status_df.columns else 0}")

        # 记录进入聚合阶段的有效报警数（启用修饰时为修饰后口径）。
        ooc_count_raw = raw_status_df[raw_status_df['is_ooc'] == 1].shape[0] if 'is_ooc' in raw_status_df.columns else 0
        logging.info(f"📊 [Service] 聚合前有效 OOC 总数: {ooc_count_raw}")

        # =========================================================================
        # 🛡️ [核心修复] 对齐站点维度数据边界到近 3 个自然月，与趋势图保持一致
        # 趋势图通过 _apply_time_bucket_mapping 只保留 end_dt、end_dt-1月、end_dt-2月 的数据
        # 此处对 raw_status_df 做同样的前置过滤，避免上上个月尾气的残余数据进入 station_detail_df
        # =========================================================================
        if 'sheet_start_time' in raw_status_df.columns:
            raw_status_df['sheet_start_time'] = pd.to_datetime(raw_status_df['sheet_start_time'], errors='coerce')
            three_month_start = (end_dt - relativedelta(months=2)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            mask = raw_status_df['sheet_start_time'] >= three_month_start
            trimmed_count = (~mask).sum()
            if trimmed_count > 0:
                logging.info(f"🛡️ [Service] 站点聚合前置过滤：剔除 {trimmed_count} 条上上个月尾气数据 (<{three_month_start.date()})")
            raw_status_df = raw_status_df[mask].copy()
            trace_logger.info(f"🚧 [ScrapTrace][L8-TimeTrim] 时间边界过滤后: {len(raw_status_df)} 条, three_month_start={three_month_start}")

        # =========================================================================
        # 🛑 [核心修复 1]：在“三倍扩充”之前，先进行站点聚合！
        # 此时 raw_status_df 是 1:1 的真实物理数据，绝无重复
        # =========================================================================
        aggregate_group_cols = ['prod_code', 'factory', 'step_id']
        if 'data_type' in raw_status_df.columns:
            aggregate_group_cols.append('data_type')

        enable_soos = data_type_filter.upper() != 'AOI'
        station_detail_df = aggregate_spc_metrics(
            spc_status_df=raw_status_df, 
            group_cols=aggregate_group_cols, 
            time_group_col='step_id', # 站点维度不需要时间组
            enable_soos=enable_soos
        )
        trace_logger.info(f"🚧 [ScrapTrace][L9-StationAgg] station_detail_df: {len(station_detail_df)} 条, 列: {station_detail_df.columns.tolist()}")

        # 🚨 [关键探针 B] 记录聚合后的站点报警数
        ooc_count_station = station_detail_df['OOC片数'].sum() if 'OOC片数' in station_detail_df.columns else 0
        logging.info(f"📊 [Service] 站点维度 OOC 汇总数: {ooc_count_station}")

        # =========================================================================
        # [执行扩充]：此处开始，数据将变为 3 份副本，仅用于趋势展示
        # =========================================================================
        full_status_df = MonitorAnalysisService._apply_time_bucket_mapping(raw_status_df, time_type.upper(), end_dt)
        trace_logger.info(f"🚧 [ScrapTrace][L10-TimeBucket] _apply_time_bucket_mapping 后: {len(full_status_df)} 条")
        
        global_summary_df = aggregate_spc_metrics(
            spc_status_df=full_status_df, 
            group_cols=['sort_index', 'time_group'],
            time_group_col='time_group',
            enable_soos=enable_soos
        ) 
        trace_logger.info(f"🚧 [ScrapTrace][L11-GlobalAgg] global_summary_df: {len(global_summary_df)} 条")
        
        detail_group_cols = ['sort_index', 'time_group', 'prod_code', 'factory']
        if 'data_type' in full_status_df.columns:
            detail_group_cols.append('data_type')

        detail_df = aggregate_spc_metrics(
            spc_status_df=full_status_df, 
            group_cols=detail_group_cols,
            time_group_col='time_group',
            enable_soos=enable_soos
        )
        trace_logger.info(f"🚧 [ScrapTrace][L11-DetailAgg] detail_df: {len(detail_df)} 条") 
        
        if not global_summary_df.empty:
            global_summary_df = global_summary_df.sort_values('sort_index').drop(columns=['sort_index'])
        if not detail_df.empty:
            detail_df = detail_df.sort_values(['sort_index', 'factory']).drop(columns=['sort_index'])

        if not station_detail_df.empty:
            check_cols = ['OOS片数', 'OOC片数', 'SOOS片数']
            check_cols = [c for c in check_cols if c in station_detail_df.columns]
            if check_cols:
                station_detail_df['total_err'] = station_detail_df[check_cols].sum(axis=1)
                station_detail_df = station_detail_df[station_detail_df['total_err'] > 0].drop(columns=['total_err'])

        # 返回绝对安全的字典
        return {
            "global_summary_df": global_summary_df,
            "detail_df": detail_df,
            "station_detail_df": station_detail_df
        }

    # =========================================================================
    # 2. 对外标准契约 (无缓存装饰器，实时组装强模型)
    # =========================================================================
    @staticmethod
    def get_monitor_dashboard_data(
        _repository_factory: MonitorSpcRepositoryFactory,
        query_config_json: str,
        time_type: str = 'MIXED',
        force_compliant: bool = False,
        data_type_filter: str = 'SPC',
        snapshot_signature: str = "",
        product_revisions: Optional[dict] = None,
        decision_signatures: Optional[dict] = None,
    ) -> MonitorDashboardViewModel:
        """
        [企业级标准接口] 实时从底层缓存引擎拉取字典，安全组装为 MonitorDashboardViewModel 对象。
        """
        # 1. 穿透调用内部缓存引擎，获取字典
        raw_data = MonitorAnalysisService.fetch_dashboard_data_dict(
            _repository_factory,
            query_config_json,
            time_type,
            force_compliant,
            data_type_filter,
            f"{SPC_POINT_DECORATION_SIGNATURE}:{snapshot_signature}",
            product_revisions,
            decision_signatures,
            date_exclusion=ConfigLoader.get_inline_data_exclusion(),
            spc_point_policy=ConfigLoader.get_spc_point_decoration_policy(),
            spc_decoration_exemptions=ConfigLoader.get_spc_decoration_param_exemptions(),
        )
        
        # 2. 实时实例化数据类，彻底消灭热重载时的序列化报错！
        return MonitorDashboardViewModel(
            global_summary_df=raw_data.get("global_summary_df", pd.DataFrame()),
            detail_df=raw_data.get("detail_df", pd.DataFrame()),
            station_detail_df=raw_data.get("station_detail_df", pd.DataFrame())
        )

    @staticmethod
    def get_monitor_defect_details(
        _repository_factory: MonitorSpcRepositoryFactory,
        query_config_json: str, 
        time_group: str, 
        defect_type: str,
        time_type: str = 'MIXED',
        force_compliant: bool = False,
        data_type_filter: str = 'SPC',
        product_revisions: Optional[dict] = None,
        decision_signatures: Optional[dict] = None,
    ) -> pd.DataFrame:
        """
        [企业级下钻 API] 针对前端大盘数字点击事件，提供精准的明细级数据下钻。
        利用 Parquet 缓存极速响应，避免回表查询导致的性能损耗。
        
        :param time_group: 目标时间组 (如 '2026M01', '2026W11', '20260319')
        :param defect_type: 报警类型 (如 'OOS', 'SOOS', 'OOC')
        """
        logging.info(f"==> [Drill-down API] 开始钻取明细 | 时间节点: {time_group} | 类型: {defect_type} <==")
        date_exclusion = ConfigLoader.get_inline_data_exclusion()
        
        try:
            config_instance = SpcQueryConfig.model_validate_json(query_config_json)
            # [新增] 注入 data_type_filter 参数
            config_instance.data_type_filter = "ALL"
        except Exception as e:
            logging.error(f"Config 解析失败: {e}")
            return pd.DataFrame()

        target_prod = config_instance.prod_code
        start_dt, end_dt = MonitorAnalysisService.get_time_window()
        
        # 1. 智能探测产品目录 (复用 ALL 模式的探测逻辑)
        search_prods: List[str] = []
        data_root = Path("data")
        
        if target_prod.upper() == "ALL":
            search_prods = MonitorAnalysisService.discover_monitor_products(data_root)
        else:
            search_prods = [target_prod]

        all_status_dfs = []

        # 2. 从本地缓存极速加载数据并还原状态
        for prod in search_prods:
            repo = _repository_factory(prod)
            data_type_upper = data_type_filter.upper() if data_type_filter else 'ALL'

            if data_type_upper in ('报废', 'ALL'):
                scrap_df = repo.get_scrap_data(prod)
                if not scrap_df.empty:
                    scrap_df['sheet_start_time'] = pd.to_datetime(scrap_df['sheet_start_time'], errors='coerce')
                    mask = (scrap_df['sheet_start_time'] >= start_dt) & (scrap_df['sheet_start_time'] <= end_dt)
                    scrap_df = scrap_df[mask].copy()

                    if force_compliant:
                        scrap_df = sanitize_to_compliant(scrap_df)
                    all_status_dfs.append(scrap_df)

                if data_type_upper == '报废':
                    continue
            
            current_fetch_config = config_instance.model_copy()
            current_fetch_config.prod_code = prod
            current_fetch_config.start_date = start_dt.strftime("%Y-%m-%d")
            current_fetch_config.end_date = end_dt.strftime("%Y-%m-%d")
            current_fetch_config.data_type_filter = "ALL"

            m_df = repo.get_spc_measurements(current_fetch_config)
            s_df = repo.get_spc_spec_limits(prod)
            
            if not m_df.empty:
                # [D2/D3] 与大盘同一路由：共享缓存管线替代原内联取数/修饰副本
                features_df = MonitorAnalysisService._fetch_grouped_features(
                    prod, m_df, s_df, start_dt, end_dt,
                    product_revision=(product_revisions or {}).get(prod, ""),
                    decision_signatures=(decision_signatures or {}).get(prod),
                    date_exclusion=date_exclusion,
                )
                if features_df.empty:
                    continue

                if 'data_type' in features_df.columns:
                    grouped_features = features_df.groupby('data_type', dropna=False)
                else:
                    grouped_features = [(data_type_filter.upper(), features_df)]

                for current_data_type, features in grouped_features:
                    # [企业级优化] 根据数据类型决定是否启用 SOOS 判定
                    enable_soos = str(current_data_type).upper() != 'AOI'
                    status = apply_spc_rules(sheet_features=features, enable_soos=enable_soos)

                    # [可选] 合规修饰
                    if force_compliant:
                        status = sanitize_to_compliant(status)
                    all_status_dfs.append(status)

        if not all_status_dfs:
            logging.warning("下钻查询未命中任何底层数据。")
            return pd.DataFrame()

        # 3. 合并全量数据并应用相同的重叠魔方时间切割规则
        raw_status_df = pd.concat(all_status_dfs, ignore_index=True)
        if time_group == "ALL":
            # 直接使用最底层的 1:1 物理真实数据
            filtered_df = raw_status_df.copy()
        else:
            # 兼容旧逻辑：应用重叠魔方时间切割规则，并精确过滤
            full_status_df = MonitorAnalysisService._apply_time_bucket_mapping(raw_status_df, time_type.upper(), end_dt)
            filtered_df = full_status_df[full_status_df['time_group'] == time_group].copy()

        if filtered_df.empty:
            return pd.DataFrame()

        # 4. 精准拦截过滤
        # 过滤缺陷类型 (兼容 Core 层状态字段可能的不同命名体系)
        # 这里假设您的规则引擎核心层输出的状态列名叫 'spc_status' 或 'status'
        if 'spc_status' in filtered_df.columns:
            filtered_df = filtered_df[filtered_df['spc_status'] == defect_type]
        elif 'status' in filtered_df.columns:
            filtered_df = filtered_df[filtered_df['status'] == defect_type]
        else:
            # 兼容布尔值标记的情况 (如 is_oos == True)
            bool_col = f"is_{defect_type.lower()}"
            if bool_col in filtered_df.columns:
                filtered_df = filtered_df[filtered_df[bool_col] == True]
            else:
                logging.warning(f"无法在数据集中找到与 {defect_type} 对应的状态列，返回全量时间片数据。")

        # 5. [核心修改] 清理内部计算列，保持明细表纯净
        columns_to_drop = ['sort_index', 'time_group', 'param_value']
        filtered_df = filtered_df.drop(columns=[c for c in columns_to_drop if c in filtered_df.columns])

        logging.info(f"钻取成功，共捕获 {len(filtered_df)} 条明细数据。")
        return filtered_df
    

    @staticmethod
    def safe_refresh_snapshots(
        _repository_factory: MonitorSpcRepositoryFactory,
        query_config_json: str,
    ) -> bool:
        """
        [生命周期钩子] 代理 UI 的强刷指令，触发底层的安全覆写 (Safe Overwrite)。
        返回 True 表示所有产品快照均真实从数据库刷新成功；
        任一产品抛异常或降级到旧快照（数据库失败）时返回 False，
        上层据此保留 revision 与 L2 缓存（PRD 11.1）。
        """
        try:
            config_instance = SpcQueryConfig.model_validate_json(query_config_json)
            target_prod = config_instance.prod_code
            data_root = Path("data")

            search_prods = []
            
            if target_prod.upper() == "ALL":
                search_prods = MonitorAnalysisService.discover_monitor_products(data_root)
            else:
                search_prods = [target_prod]

            start_dt, end_dt = MonitorAnalysisService.get_time_window()
            success_flag = True

            for prod in search_prods:
                current_fetch_config = config_instance.model_copy()
                current_fetch_config.prod_code = prod
                current_fetch_config.start_date = start_dt.strftime("%Y-%m-%d")
                current_fetch_config.end_date = end_dt.strftime("%Y-%m-%d")
                current_fetch_config.data_type_filter = "ALL"

                logging.info(f"🔄 [Service] 向底层下发 {prod} 强刷指令 (Force Refresh)...")

                try:
                    repo = _repository_factory(prod)

                    # [核心联动] 强刷指令穿透！Repository 内部会安全地尝试覆盖；
                    # 返回的 df 可能是降级后的旧快照，不能作为成功依据，
                    # 真实刷新状态经 _resolve_raw_refresh_status 读取。
                    repo.get_spc_measurements(current_fetch_config, force_refresh=True)
                except Exception as exc:
                    logging.error(f"❌ [Service] 产品 {prod} 强刷调度失败: {exc}")
                    success_flag = False
                    continue

                if MonitorAnalysisService._resolve_raw_refresh_status(repo) is False:
                    logging.error(
                        f"❌ [Service] 产品 {prod} 强刷未命中数据库，已降级为旧快照。"
                    )
                    success_flag = False

            return success_flag
            
        except Exception as e:
            logging.error(f"❌ 安全覆写代理调度失败: {e}")
            return False

    @staticmethod
    def _resolve_raw_refresh_status(repo: object) -> Optional[bool]:
        """Best-effort 读取底层量测快照仓储的真实刷新状态。

        组合根中 InlineMonitorRepository -> SpcRepository -> preparation -> raw
        为纯代理链，中间层不透传刷新状态；这里沿链防御性查找
        ``last_refresh_from_db``。任一节点的状态为 False 都说明该产品的强制
        刷新降级到了旧快照。测试替身等不含该结构时返回 None（不判罚）。
        """
        status = getattr(repo, "last_refresh_from_db", None)
        if status is not None:
            return bool(status)
        spc_source = getattr(repo, "_spc_source", None)
        preparation = getattr(spc_source, "_preparation", None)
        raw = getattr(preparation, "raw_measurements", None)
        status = getattr(raw, "last_refresh_from_db", None)
        if status is None:
            return None
        return bool(status)
