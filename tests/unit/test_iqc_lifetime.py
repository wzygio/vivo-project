"""Public lifetime service behavior, independent of database and Streamlit."""

import pandas as pd
import pytest

from src.iqc_domain.application.lifetime.lifetime import LifetimeReportService
from src.iqc_domain.core.lifetime.lifetime import LifetimeDataInvalid, filter_report


def source_frame():
    records = []
    for screen in ('W', 'R', 'G', 'B'):
        for panel in ('private-b', 'private-a'):
            for time, decay in [('100', '0.98'), ('0', '1.0'), ('20', '0.99')]:
                records.append(dict(
                    product_group='M678', product_id='屏体', wo_name='量产',
                    date_key='2026/3/10', panel_id=panel, test_time=time, bu=screen,
                    luminance='123.15', lumi_decay='1.0084', cie_x='0.1376',
                    cie_xy='0.0472', iss='150.66', curr_decay='0.9972',
                    efficiency='8.027367', eff_decay=decay,
                    jncd={'0': '0.15', '20': '0.75', '100': '1.25'}[time],
                ))
    return pd.DataFrame(records)


class MemorySource:
    def __init__(self, frame):
        self.frame = frame

    def read_report(self):
        return self.frame.copy()


def test_public_measurements_and_anonymous_numbers_are_stable():
    raw = source_frame()
    raw['ext_user'] = 'private-operator'
    raw.attrs['internal'] = 'private-metadata'
    result = LifetimeReportService(MemorySource(raw)).get_report()
    assert len(result) == 24
    assert len(result.columns) == 16
    assert result['样品编号'].tolist()[:6] == [1, 1, 1, 2, 2, 2]
    assert result['测试时间'].tolist()[:3] == [0, 20, 100]
    assert result['效率衰减'].tolist()[:3] == [1.0, 0.99, 0.98]
    assert result['亮度衰减'].iloc[0] == 1.0084
    assert result['JNCD'].tolist()[:3] == [0.15, 0.75, 1.25]
    assert 'private' not in result.to_json() and not result.attrs
    assert 'panel_id' not in result.columns
    shuffled = LifetimeReportService(MemorySource(raw.sample(frac=1, random_state=9))).get_report()
    pd.testing.assert_frame_equal(result, shuffled)
    assert 'panel_id' in raw.columns


def test_empty_missing_measurements_duplicates_and_more_than_five_samples():
    raw = source_frame()
    empty = LifetimeReportService(MemorySource(raw.iloc[:0])).get_report()
    assert empty.empty and len(empty.columns) == 16
    raw.loc[0, 'eff_decay'] = '/'
    raw.loc[1, 'iss'] = None
    raw.loc[2, 'luminance'] = 'inf'
    extra = raw.iloc[[0]].copy()
    extra['panel_id'] = 'private-z'
    for number in range(6):
        extra['panel_id'] = f'private-z{number}'
        raw = pd.concat([raw, extra], ignore_index=True)
    result = LifetimeReportService(MemorySource(pd.concat([raw, raw]))).get_report()
    assert len(result) == len(raw)
    assert result['样品编号'].max() == 8
    assert result['Iss'].isna().sum() == 1
    assert result['亮度'].isna().sum() == 1
    assert result['效率衰减'].isna().sum() == 7


@pytest.mark.parametrize('column,value', [('test_time', '-1'), ('test_time', 'bad'),
                                         ('panel_id', None), ('bu', '  ')])
def test_invalid_identity_or_time_is_not_a_successful_report(column, value):
    raw = source_frame()
    raw.loc[0, column] = value
    with pytest.raises(LifetimeDataInvalid):
        LifetimeReportService(MemorySource(raw)).get_report()


def test_conflicting_measurements_are_not_averaged():
    raw = source_frame()
    conflict = raw.iloc[[0]].copy()
    conflict['eff_decay'] = '0.5'
    with pytest.raises(LifetimeDataInvalid):
        LifetimeReportService(MemorySource(pd.concat([raw, conflict]))).get_report()


@pytest.mark.parametrize('scope', [(), ('M999',)])
def test_scoped_report_without_matching_products_has_complete_empty_schema(scope):
    raw = source_frame()
    result = LifetimeReportService(MemorySource(raw), enabled_products=scope).get_report()
    assert result.empty and len(result.columns) == 16
    assert not result.attrs


@pytest.mark.parametrize('column,value,code', [
    ('panel_id', None, 'LIFETIME_IDENTITY_MISSING'),
    ('bu', '  ', 'LIFETIME_IDENTITY_MISSING'),
    ('test_time', 'bad', 'LIFETIME_TIME_INVALID'),
])
def test_enabled_measurements_still_fail_validation(column, value, code):
    raw = source_frame()
    raw.loc[0, column] = value
    with pytest.raises(LifetimeDataInvalid, match=code):
        LifetimeReportService(MemorySource(raw), enabled_products=('M678',)).get_report()


def test_enabled_conflicting_measurements_still_fail_validation():
    raw = source_frame()
    conflict = raw.iloc[[0]].assign(eff_decay='0.5')
    service = LifetimeReportService(
        MemorySource(pd.concat([raw, conflict])), enabled_products=('M678',),
    )
    with pytest.raises(LifetimeDataInvalid, match='LIFETIME_MEASUREMENT_CONFLICT'):
        service.get_report()


def test_group_numbers_do_not_change_on_filtering_or_cross_group_overlap():
    raw = source_frame()
    other = raw.iloc[[0]].copy()
    other['product_group'] = 'M999'
    other['date_key'] = 'other-batch'
    report = LifetimeReportService(MemorySource(pd.concat([raw, other]))).get_report()
    selected = filter_report(report, ['M999'], ['other-batch'])
    assert selected['样品编号'].tolist() == [1]
    assert filter_report(report, ['M678'], ['other-batch']).empty


@pytest.mark.parametrize('batch', [None, pd.NA, '', ' \t '])
def test_missing_batch_is_retained_with_public_label(batch):
    raw = source_frame()
    missing = raw.copy()
    missing['date_key'] = batch
    combined = pd.concat([raw, missing], ignore_index=True)
    original = combined.copy(deep=True)
    report = LifetimeReportService(MemorySource(combined)).get_report()
    selected = filter_report(report, ['M678'], ['未填写批次'])
    assert len(report) == 48 and len(selected) == 24
    assert selected['样品编号'].tolist() == [1, 1, 1, 2, 2, 2] * 4
    assert selected['效率衰减'].tolist() == [1.0, 0.99, 0.98] * 8
    assert not selected['蒸镀批次'].isna().any()
    pd.testing.assert_frame_equal(combined, original)
    shuffled = LifetimeReportService(MemorySource(combined.sample(frac=1, random_state=9))).get_report()
    pd.testing.assert_frame_equal(report, shuffled)


def test_different_empty_batch_forms_share_one_group_and_conflicts_still_fail():
    raw = source_frame()
    raw['date_key'] = [None, '', ' \t '] * 8
    duplicate = raw.iloc[[0]].copy()
    duplicate['date_key'] = ''
    report = LifetimeReportService(MemorySource(pd.concat([raw, duplicate]))).get_report()
    assert len(report) == 24
    assert report['蒸镀批次'].unique().tolist() == ['未填写批次']
    duplicate['eff_decay'] = '0.5'
    with pytest.raises(LifetimeDataInvalid, match='LIFETIME_MEASUREMENT_CONFLICT'):
        LifetimeReportService(MemorySource(pd.concat([raw, duplicate]))).get_report()


@pytest.mark.parametrize('metric,source_column', [
    ('效率衰减', 'eff_decay'), ('亮度衰减', 'lumi_decay'),
    ('JNCD', 'jncd'),
])
def test_chart_keeps_numeric_time_missing_gaps_and_anonymous_hover(metric, source_column):
    from app.charts.iqc_domain.lifetime import build_lifetime_chart
    raw = source_frame()
    raw.loc[raw.test_time.eq('20'), source_column] = None
    report = LifetimeReportService(MemorySource(raw)).get_report()
    group = report[report['测试画面'].eq('W')]
    chart = build_lifetime_chart(group, metric=metric)
    assert len(chart.data) == 2
    assert chart.data[0].name == '1'
    assert list(chart.data[0].x) == [0, 20, 100]
    assert pd.isna(chart.data[0].y[1])
    assert chart.data[0].connectgaps is False
    assert 'private' not in chart.to_json() and 'panel_id' not in chart.to_json()
    assert chart.layout.xaxis.type == 'linear'
    assert chart.layout.xaxis.dtick == 100
    assert chart.layout.xaxis.tick0 == 0
    assert chart.layout.xaxis.tickformat == '.0f'
    assert chart.layout.yaxis.title.text == metric
    assert metric in chart.data[0].hovertemplate
    assert chart.data[0].y[0] == group.iloc[0][metric]


@pytest.mark.parametrize('value', [None, '/', '-', 'inf', '-inf', 'NaN'])
def test_invalid_jncd_is_blank_without_changing_other_measurements(value):
    raw = source_frame()
    raw.loc[0, 'jncd'] = value
    report = LifetimeReportService(MemorySource(raw)).get_report()
    assert len(report) == len(raw)
    assert report['JNCD'].isna().sum() == 1
    assert report['效率衰减'].notna().all()
    assert report['亮度衰减'].notna().all()


@pytest.mark.parametrize('metric', ['效率衰减', '亮度衰减', 'JNCD'])
@pytest.mark.parametrize('values,expected', [
    ([1.0, 0.96, 0.98, 0.97], 0.914),
    ([0.8, 0.86, 0.84, 0.9], 1.124), ([0.95] * 4, 0.95),
])
def test_chart_forecasts_each_sample_from_100_to_400_without_changing_measurements(
    metric, values, expected,
):
    from app.charts.iqc_domain.lifetime import build_lifetime_chart

    frame = pd.DataFrame({
        '样品编号': [1] * 6 + [2] * 4,
        '测试时间': [1200, 400, 0, 100, 200, 300, 100, 200, 300, 400],
        metric: [0.75, values[3], 1.0, *values[:3], 1.0, 0.99, 0.98, 0.97],
    })
    original = frame.copy(deep=True)
    chart = build_lifetime_chart(frame, metric=metric)
    observed = [trace for trace in chart.data if trace.showlegend is not False]
    predicted = [trace for trace in chart.data if trace.showlegend is False]
    assert len(observed) == len(predicted) == 2
    assert list(observed[0].x) == [0, 100, 200, 300, 400, 1200]
    assert list(observed[0].y) == [1.0, *values, 0.75]
    for measured, forecast, anchor, target in zip(
        observed, predicted, [values[3], 0.97], [expected, 0.89],
    ):
        assert list(forecast.x) == [400, 1200]
        assert list(forecast.y) == pytest.approx([anchor, target])
        assert forecast.line.color == measured.line.color
        assert forecast.line.width == measured.line.width == 2
        assert forecast.line.dash == 'dash'
        assert forecast.marker.size == measured.marker.size == 6
        assert forecast.legendgroup == measured.legendgroup == measured.name
        assert list(forecast.customdata) == ['实测', '预测']
        assert '%{customdata}' in forecast.hovertemplate
        assert metric in forecast.hovertemplate
    assert chart.layout.xaxis.dtick == 100
    assert chart.layout.height == 320
    pd.testing.assert_frame_equal(frame, original)


@pytest.mark.parametrize('times,values', [
    ([0, 100], [1.0, 0.99]), ([0, 400], [1.0, 0.97]),
    ([99, 401], [0.99, 0.97]), ([100, 400], [None, 0.97]),
    ([100, 400], [0.99, float('nan')]),
    ([100, 400], [float('inf'), 0.97]),
    ([100, 400], [0.99, float('-inf')]),
    ([200, 400], [0.99, 0.97]),
    ([100, 200, 400], [1.0, 0.99, 0.97]),
    ([100, 200, 300, 400], [1.0, float('nan'), 0.98, 0.97]),
    ([100, 200, 200, 300, 400], [1.0, 0.99, 0.99, 0.98, 0.97]),
])
def test_chart_requires_four_distinct_finite_measurements(times, values):
    from app.charts.iqc_domain.lifetime import build_lifetime_chart

    frame = pd.DataFrame({'样品编号': 1, '测试时间': times, '效率衰减': values})
    chart = build_lifetime_chart(frame)
    assert len(chart.data) == 1
    assert list(chart.data[0].x) == times
