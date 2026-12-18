"""Project source measurements to anonymous, numerically ordered public facts."""

from decimal import Decimal
from collections.abc import Callable

import numpy as np
import pandas as pd

BATCH_COLUMN = '蒸镀批次'
REPORT_FIELDS = {
    'product_group': '产品型号', 'product_id': '产品状态', 'wo_name': '量产',
    'date_key': BATCH_COLUMN, 'panel_id': '样品编号', 'test_time': '测试时间',
    'bu': '测试画面', 'luminance': '亮度', 'lumi_decay': '亮度衰减',
    'cie_x': 'CIEx', 'cie_xy': 'CIEy', 'iss': 'Iss',
    'curr_decay': '电流衰减', 'efficiency': '效率', 'eff_decay': '效率衰减',
    'jncd': 'JNCD',
}
GROUP_COLUMNS = ['产品型号', BATCH_COLUMN, '测试画面']
MEASUREMENT_COLUMNS = list(REPORT_FIELDS.values())[7:]
SOURCE_GROUP = ['product_group', 'date_key', 'bu']
FORECAST_ANCHOR_HOURS = (100, 200, 300, 400)
FORECAST_TARGET_HOURS = 1200


def normalize_batch_header(frame: pd.DataFrame) -> pd.DataFrame:
    """Accept historical lifetime workbooks without changing batch values."""
    if '批次号' in frame:
        return frame.rename(columns={'批次号': BATCH_COLUMN})
    return frame


class LifetimeDataInvalid(ValueError):
    """Measurements cannot be assigned to unambiguous lifetime curves."""


def predict_lifetime_value(
    points: pd.DataFrame, *, metric: str, target_hour: float = FORECAST_TARGET_HOURS,
) -> float | None:
    """Extend the measured 400H value with the four-point least-squares slope."""
    anchors = points.loc[points['测试时间'].isin(FORECAST_ANCHOR_HOURS)]
    if len(anchors) != len(FORECAST_ANCHOR_HOURS) or anchors['测试时间'].duplicated().any():
        return None
    values = anchors.sort_values('测试时间')[metric].to_numpy(dtype=float)
    if not np.isfinite(values).all():
        return None
    # Decimal arithmetic preserves equality at decimal decision limits such as 0.95.
    mean_hour = Decimal(sum(FORECAST_ANCHOR_HOURS)) / len(FORECAST_ANCHOR_HOURS)
    centered_hours = [hour - mean_hour for hour in FORECAST_ANCHOR_HOURS]
    measurements = [Decimal(str(value)) for value in values]
    # For ordinary least squares, sum(x - mean_x) = 0 cancels the mean_y term.
    slope = sum(x * y for x, y in zip(centered_hours, measurements)) / sum(x * x for x in centered_hours)
    elapsed = Decimal(str(target_hour)) - FORECAST_ANCHOR_HOURS[-1]
    prediction = float(measurements[-1] + slope * elapsed)
    return prediction if np.isfinite(prediction) else None


def project_report(
    source: pd.DataFrame, *, enabled_products: tuple[str, ...] | None = None,
    sample_numberer: Callable[[pd.DataFrame], pd.Series] | None = None,
) -> pd.DataFrame:
    if not set(REPORT_FIELDS).issubset(source.columns):
        raise LifetimeDataInvalid('LIFETIME_COLUMNS_MISSING')
    frame = source.loc[:, list(REPORT_FIELDS)].copy()
    frame.attrs = {}
    if enabled_products is not None:
        frame = frame.loc[frame['product_group'].isin(enabled_products)].copy()
    for column in [*SOURCE_GROUP, 'panel_id', 'product_id', 'wo_name']:
        frame[column] = frame[column].astype('string')
    # Normalize absent batches before grouping, deduplication and sample numbering.
    missing_batch = frame['date_key'].isna() | frame['date_key'].str.strip().eq('')
    frame['date_key'] = frame['date_key'].mask(missing_batch, '未填写批次')
    identifiers = frame[[*SOURCE_GROUP, 'panel_id']]
    if identifiers.isna().any(axis=None) or any(
        identifiers[column].str.strip().eq('').any() for column in identifiers
    ):
        raise LifetimeDataInvalid('LIFETIME_IDENTITY_MISSING')
    for column in ['test_time', *list(REPORT_FIELDS)[7:]]:
        frame[column] = pd.to_numeric(frame[column], errors='coerce').astype(float)
        frame[column] = frame[column].where(np.isfinite(frame[column]))
    if frame.test_time.isna().any() or frame.test_time.lt(0).any():
        raise LifetimeDataInvalid('LIFETIME_TIME_INVALID')
    frame = frame.drop_duplicates()
    key = [*SOURCE_GROUP, 'panel_id', 'test_time']
    if frame.duplicated(key).any():
        raise LifetimeDataInvalid('LIFETIME_MEASUREMENT_CONFLICT')
    frame = frame.sort_values(key, kind='stable')
    ids = frame[[*SOURCE_GROUP, 'panel_id']].drop_duplicates().reset_index(drop=True)
    if sample_numberer is None:
        numbers = ids.groupby(SOURCE_GROUP, sort=False).cumcount() + 1
    else:
        numbers = sample_numberer(ids)
    ids['sample_number'] = numbers.astype('int64')
    frame = frame.merge(ids, on=[*SOURCE_GROUP, 'panel_id'], validate='many_to_one')
    frame['panel_id'] = frame.pop('sample_number')
    frame = frame.sort_values(key, kind='stable')
    public = frame.rename(columns=REPORT_FIELDS).reset_index(drop=True)
    public.attrs = {}
    return public


def filter_report(
    frame: pd.DataFrame, products: list[str], batches: list[str],
    statuses: list[str] | None = None,
) -> pd.DataFrame:
    mask = pd.Series(True, index=frame.index)
    for column, values in [('产品型号', products), (BATCH_COLUMN, batches),
                           ('产品状态', statuses)]:
        if values:
            mask &= frame[column].isin(values)
    return frame.loc[mask].copy()
