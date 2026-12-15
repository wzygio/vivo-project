"""Stable published SPC project identity and detail columns shared with alert consumers."""
CPK_KEY_COLUMNS = [
    "prod_code",
    "factory",
    "step_id",
    "param_name",
    "period_type",
    "period_label",
]

CPK_DETAIL_COLUMNS = [
    *CPK_KEY_COLUMNS, "period_sort", "period_start", "period_end",
    "sample_count", "mean_value", "std_value", "usl", "lsl", "cpk",
]
