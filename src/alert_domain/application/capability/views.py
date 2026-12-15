"""Native capability results, including per-product and monthly project detail."""
from dataclasses import dataclass, field

import pandas as pd


@dataclass(frozen=True)
class CpkMonitorViewModel:
    summary_df: pd.DataFrame
    detail_df: pd.DataFrame
    refresh_status_df: pd.DataFrame = field(default_factory=pd.DataFrame)
    product_summary_dfs: dict[str, pd.DataFrame] = field(default_factory=dict)
    project_df: pd.DataFrame = field(default_factory=pd.DataFrame)
    period_methods_df: pd.DataFrame = field(default_factory=pd.DataFrame)

    @property
    def monthly_projects_df(self) -> pd.DataFrame:
        keys = ["产品", "所属月份", "厂别", "站点", "参数"]
        if self.project_df.empty:
            return pd.DataFrame(columns=[*keys, "监控周", "预警周", "月判定"])
        projects = self.project_df.sort_values("周度", ascending=False)
        projects["预警周"] = projects["周度"].where(projects["周判定"].eq("预警"))
        result = projects.groupby(keys, as_index=False).agg(
            监控周=("周度", "、".join), 预警周=("预警周", lambda values: "、".join(values.dropna())),
        )
        result["月判定"] = result["预警周"].ne("").map({True: "预警", False: "达标"})
        return result.sort_values("所属月份", ascending=False, kind="stable")
