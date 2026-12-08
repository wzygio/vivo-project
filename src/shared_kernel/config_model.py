# src/vivo_project/config_model.py
from typing import Annotated, Dict, Any, List, Optional
from pydantic import BaseModel, Field, ConfigDict, StringConstraints

# ==============================================================================
# 1. 基础原子模型 (Building Blocks)
# ==============================================================================

class FileResource(BaseModel):
    """
    通用的文件资源描述。
    不管是 warning_lines 还是 override_config，本质上都是指向一个文件。
    """
    file_name: str = Field(..., description="运行时资源路径；ConfigLoader 从全局资源注册表注入，直接构造时允许显式文件名")
    sheet_name: Optional[str] = Field(None, description="Excel Sheet名称，可选")
    
# ==============================================================================
# 2. 核心严格模型 (Core Strict Sections)
#    这些配置是所有产品都必须有的，否则程序无法启动。
# ==============================================================================

class ApplicationConfig(BaseModel):
    cache_ttl_hours: int = Field(..., gt=0, description="缓存有效期必须为正整数")
    incremental_refresh_days: int = Field(
        default=7, gt=0, strict=True, description="源快照增量回刷天数必须为正整数"
    )
    manual_refresh_days: int = Field(
        default=14, gt=0, strict=True, description="页头数据回刷天数必须为正整数"
    )

YieldLotId = Annotated[str, StringConstraints(strip_whitespace=True, pattern=r"^[A-Z0-9]{9}$")]


class LotWorkOrderScope(BaseModel):
    """Additional Yield work-order types restricted to specific Lot IDs."""

    work_order_types: tuple[
        Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)], ...
    ] = Field(min_length=1)
    lot_ids: tuple[
        Annotated[str, StringConstraints(strip_whitespace=True, min_length=9, max_length=9)], ...
    ] = Field(min_length=1)

    model_config = ConfigDict(extra="forbid", frozen=True)


class DataSourceConfig(BaseModel):
    product_code: str = Field(..., min_length=1)
    # 虽然 target_defect_groups 是列表，但我们允许它为空（某些产品可能不按 Group 过滤）
    target_defect_groups: List[str] = Field(default_factory=list)
    work_order_types: List[str] = Field(default_factory=list)
    lot_ids: tuple[YieldLotId, ...] | None = Field(default=None, min_length=1)
    additional_work_orders_by_lot: LotWorkOrderScope | None = None
    
    model_config = ConfigDict(extra="allow")

class UIConfig(BaseModel):
    icons: Dict[str, str] = Field(default_factory=dict)

# ==============================================================================
# 3. 弹性主模型 (Flexible Root Config)
# ==============================================================================

class AppConfig(BaseModel):
    """
    应用主配置。
    特点：Processing 和 Paths 极其灵活，适应不同产品的差异化配置。
    """
    # 1. 核心部分 (Strict)
    application: ApplicationConfig
    data_source: DataSourceConfig
    ui: UIConfig = Field(default_factory=UIConfig)

    # 2. 弹性扩展部分 (Flexible)
    
    # paths: 只要 Value 符合 FileResource 结构，Key 可以叫 'warning_lines', 'thresholds' 等任意名字
    paths: Dict[str, FileResource] = Field(default_factory=dict)
    
    # processing: 这是一个完全自由的字典。
    # M678 可以有 'defect_capping'，M626 可以有 'ai_adjustment'，互不冲突。
    # 只要符合 JSON/YAML 结构即可。
    processing: Dict[str, Any] = Field(default_factory=dict)

    model_config = ConfigDict(extra="ignore")
