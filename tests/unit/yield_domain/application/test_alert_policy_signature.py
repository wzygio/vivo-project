import os

import pytest
import yaml

from src.shared_kernel.config import ConfigLoader
from src.yield_domain.composition import yield_alert_policy_signature


@pytest.fixture
def policy_files(tmp_path, monkeypatch):
    paths = {
        'global': tmp_path / 'config/global.yaml',
        'product': tmp_path / 'config/domain/yield_domain/shared.yaml',
        'domain': tmp_path / 'config/domain/yield_domain.yaml',
    }
    values = {
        'global': {'application': {'cache_ttl_hours': 12}, 'data_forward': {'enabled': False},
                   'report_cutoff': {'latest_day_time': '12:00:00'}, 'data_source': {'factory': 'ARRAY'},
                   'resources': {'yield_domain': {'files': {'static_warning_lines': 'spec.xlsx'}},
                                 'inline_domain': {'files': {}}, 'indicator_domain': {'files': {}}}},
        'product': {'product_overrides': {'P1': {'processing': {'threshold': .1}}, 'P2': {}}},
        'domain': {'submodules': ['shared'], 'dashboard': {'enabled': True}},
    }
    for key, path in paths.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(values[key]), encoding='utf-8')
    monkeypatch.setattr(ConfigLoader, 'get_project_root', staticmethod(lambda: tmp_path))
    return paths, values


def test_unrelated_resource_registration_and_touch_do_not_expire_yield_results(policy_files):
    paths, values = policy_files
    before = yield_alert_policy_signature('P1')
    stat = paths['global'].stat()
    os.utime(paths['global'], ns=(stat.st_atime_ns, stat.st_mtime_ns + 1000000000))
    assert yield_alert_policy_signature('P1') == before
    values['global']['resources']['indicator_domain']['files']['qtime_alerts'] = 'qtime.xlsx'
    values['global']['resources']['inline_domain']['files']['aoi_rs_trend_alerts'] = 'rs.xlsx'
    paths['global'].write_text(yaml.safe_dump(values['global']), encoding='utf-8')
    assert yield_alert_policy_signature('P1') == before


@pytest.mark.parametrize('part', [
    'product', 'domain', 'time_policy', 'yield_resource', 'lot_factory_mapping', 'lot_scope', 'target_defect_groups',
])
def test_real_yield_policy_changes_still_invalidate_results(policy_files, part):
    paths, values = policy_files
    before = yield_alert_policy_signature('P1')
    if part == 'product':
        values['product']['product_overrides']['P1']['processing']['threshold'] = .2
        key = 'product'
    elif part == 'domain':
        values['domain']['dashboard']['enabled'] = False
        key = 'domain'
    elif part == 'time_policy':
        values['global']['data_forward']['enabled'] = True
        key = 'global'
    elif part == 'lot_factory_mapping':
        values['product']['defect_group_factory_mapping'] = {'Array_Line': 'OLED'}
        key = 'product'
    elif part == 'lot_scope':
        values['product']['product_overrides']['P1']['data_source'] = {'lot_ids': ['L3ZB6BE03']}
        key = 'product'
    elif part == 'target_defect_groups':
        values['product']['target_defect_groups'] = ['OLED_Mura']
        key = 'product'
    else:
        values['global']['resources']['yield_domain']['files']['static_warning_lines'] = 'other.xlsx'
        key = 'global'
    paths[key].write_text(yaml.safe_dump(values[key]), encoding='utf-8')
    assert yield_alert_policy_signature('P1') != before


@pytest.mark.parametrize(('key', 'value'), [
    ('defect_group_factory_mapping', {'Array_Line': 'ARRAY'}),
    ('target_defect_groups', ['Array_Line']),
])
def test_relocating_config_keeps_existing_publications_valid(policy_files, key, value):
    paths, values = policy_files
    values['global']['data_source'][key] = value
    paths['global'].write_text(yaml.safe_dump(values['global']), encoding='utf-8')
    before = yield_alert_policy_signature('P1')
    del values['global']['data_source'][key]
    values['product'][key] = value
    for owner in ('global', 'product'):
        paths[owner].write_text(yaml.safe_dump(values[owner]), encoding='utf-8')
    assert yield_alert_policy_signature('P1') == before


def test_editing_another_product_keeps_published_signature(policy_files):
    paths, values = policy_files
    before = yield_alert_policy_signature('P1')
    values['product']['product_overrides']['P2'] = {'processing': {'threshold': .5}}
    paths['product'].write_text(yaml.safe_dump(values['product']), encoding='utf-8')
    assert yield_alert_policy_signature('P1') == before


def test_code_trend_volatility_only_changes_signature_when_it_changes_behavior(policy_files):
    paths, values = policy_files
    before = yield_alert_policy_signature('P1')
    values['domain']['submodules'].append('mwd_trend')
    paths['domain'].write_text(yaml.safe_dump(values['domain']), encoding='utf-8')
    mwd = paths['product'].with_name('mwd_trend.yaml')

    mwd.write_text('code_trend: {volatility: 0.2}\n', encoding='utf-8')
    assert yield_alert_policy_signature('P1') == before

    mwd.write_text('code_trend: {volatility: 0.05}\n', encoding='utf-8')
    assert yield_alert_policy_signature('P1') != before
