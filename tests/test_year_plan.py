"""Synthetic regression coverage for period-independent year-plan headers."""
from datetime import date
import json
from pathlib import Path
import re
import sys
from unittest.mock import patch

import pandas as pd
import pytest
from openpyxl import Workbook

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'Code'))
import projexcellent_config

with patch.object(projexcellent_config, "DEFAULT_CONFIG_PATH", str(Path(__file__).resolve().parents[1] / "projexcellent_config.example.json")):
    import make_report as report


def chart_data(text):
    decoder = json.JSONDecoder()
    result = {}
    for match in re.finditer(r'Plotly\.newPlot\(\s*"(nn-sideways-bar[^\"]*)"\s*,\s*', text):
        traces, _ = decoder.raw_decode(text[match.end():])
        result[match[1]] = traces
    return result


def month_traces(traces, month):
    return [t for t in traces if t.get('customdata') and t['customdata'][0][0] == month]


def capacity(year=2026, current_month=12, current_billed=0):
    billed = [80 if m < current_month else current_billed if m == current_month else 0 for m in range(1, 13)]
    cumulative = pd.Series(billed).cumsum()
    return pd.DataFrame({'Tabblad': pd.date_range(f'{year}-01-01', periods=12, freq='MS'),
                         'uren per maand': billed, 'cumulatief': cumulative,
                         'resterend': 1200 - cumulative, 'werkbare uren per maand': [100]*12,
                         'werkbare dagen per maand': [20]*12})


def entries(year=2026):
    return pd.DataFrame({'date': pd.to_datetime([f'{year-1}-12-20', f'{year}-01-15', f'{year}-11-24', f'{year+1}-01-02']),
                         'duration_hours': [900, 8, 8, 900]})


@pytest.mark.parametrize('asof', [date(2026, 11, 15), date(2026, 12, 1), date(2026, 12, 15), date(2026, 12, 31), date(2027, 1, 1)])
def test_year_plan_uses_asof_year_and_preserves_partial_billing(asof):
    current_billed = 320 if asof == date(2026, 12, 31) else 16
    source = capacity(asof.year, asof.month, current_billed=current_billed)
    logged = entries(asof.year)
    summary, note = report.compute_year_plan_summary(source, logged, asof)
    assert summary is not None, note
    assert summary['reference_date'] == asof
    assert summary['period_month'] == pd.Timestamp(asof.year, asof.month, 1)
    assert summary['project_logged_hours'] == sum(logged.loc[(logged.date >= pd.Timestamp(asof.year, 1, 1)) & (logged.date <= pd.Timestamp(asof)), 'duration_hours'])
    assert sum(s['hours'] for s in summary['month_segments']) == pytest.approx(summary['nn_total_hours'])
    assert summary['nn_total_hours'] == 1200
    phases = {s['phase'] for s in summary['month_segments'] if s['month_num'] == asof.month}
    if asof.day == 31:
        assert phases == {'completed'}
    else:
        assert phases == {'current_billed', 'current_expected'}
        actual = next(s for s in summary['month_segments'] if s['month_num'] == asof.month and s['phase'] == 'current_billed')
        assert actual['hours'] == current_billed
    assert all(s['phase'] == 'completed' for s in summary['month_segments'] if s['month_num'] < asof.month)
    assert all(s['phase'] == 'future_expected' for s in summary['month_segments'] if s['month_num'] > asof.month)


def test_year_plan_handles_unavailable_capacity():
    summary, note = report.compute_year_plan_summary(None, entries(), date(2026, 12, 1))
    assert summary is None and note


@pytest.fixture
def reporting_workspace(tmp_path, monkeypatch):
    project = tmp_path / 'Projecten' / '2026_0001_example'
    (project / 'Deliverables').mkdir(parents=True)
    metadata = {'project_id': '2026_0001', 'project_name': 'Example delivery', 'programma': 'Example',
                'theme': 'Example', 'owner': 'Example owner', 'requester': 'Example requester',
                'status': 'Active', 'priority': 'Medium', 'start_date': date(2026, 1, 1),
                'target_end_date': date(2026, 12, 31), 'created_at': date(2026, 1, 1),
                'estimated_magnitude': 'Substantial (24-160 hrs)', 'hours_cap': 40}
    wb = Workbook(); ws = wb.active; ws.title = 'ProjectInfo'; ws.append(['Key', 'Value'])
    for key, value in metadata.items(): ws.append([key, value])
    wb.save(project / 'project_info.xlsx')
    wb = Workbook(); ws = wb.active; ws.title = 'TimeLog'
    for row in [['Project ID', '2026_0001'], ['Project Name', 'Example delivery'], ['Programma', 'Example'], [], []]: ws.append(row)
    ws.append(report.TIMELOG_COLUMNS)
    for day in [date(2026, 1, 15), date(2026, 11, 24), date(2026, 11, 30)]:
        values = {'Date*': day, 'DurationMinutes*': 480, 'ActivityType': 'Deep work', 'ActivityType*': 'Deep work', 'WhatIDid*': 'Example work', 'WhatIDid': 'Example work'}
        ws.append([values.get(key) for key in report.TIMELOG_COLUMNS])
    wb.save(project / 'time_log.xlsx')
    out = tmp_path / 'Reports'
    for key, value in {'PROJECTEN_DIR': str(tmp_path / 'Projecten'), 'REPORT_DIR': str(out),
                       'REPORTS_ARCHIVE_DIR': str(out / 'Archive'), 'WORKABLE_HOURS_PER_YEAR_OVERRIDE': 1200,
                       'PROFILE_PHOTO_PATH': '', 'TEAMNL_LOGO_PATH': '', 'USING_DUMMY_FALLBACK': False}.items():
        monkeypatch.setattr(report, key, value)
    monkeypatch.setattr(report.go.Figure, 'write_image', lambda self, path, **kwargs: Path(path).write_bytes(b'PNG export stub; unrelated to HTML headers'))
    return out


def test_combined_full_and_lite_headers_match_across_all_periods(reporting_workspace, monkeypatch):
    captured = {}
    original_export = report.export_multi_period_report
    def capture(payloads, *args, **kwargs):
        captured.update(payloads)
        return original_export(payloads, *args, **kwargs)
    monkeypatch.setattr(report, 'export_multi_period_report', capture)
    report.generate_reports('combined', date(2026, 12, 1))
    for key, hours in [('monthly-2026-01', 8), ('monthly-2026-11', 16), ('monthly-2026-12', 0), ('weekly', 8), ('biweekly', 8), ('yearly', 24)]:
        assert captured[key]['nn_summary']['project_logged_hours'] == hours
    expected = None
    for name in ['project_report_with_hours.html', 'project_report.html']:
        html = (reporting_workspace / name).read_text(encoding='utf-8')
        charts = chart_data(html)
        assert len(charts) == 15  # weekly, biweekly, yearly and twelve monthly selections
        if expected is None: expected = charts['nn-sideways-bar-yearly']
        assert all(traces == expected for traces in charts.values())
        for traces in charts.values():
            december = month_traces(traces, 'December 2026')
            assert december and all(t['marker']['color'] == report.YEAR_PLAN_CURRENT_EXPECTED_COLOR for t in december)
            assert all('Expected in month' in t['customdata'][0][1] for t in december)
            assert all('Available (remaining' in t['customdata'][0][3] for t in december)
        ids = re.findall(r'\bid="([^"]+)"', html)
        assert len(ids) == len(set(ids))
        # The selected-period metrics remain month-specific below the common header.
        assert 'Reported hours (month)' in html


@pytest.mark.parametrize('kind', ['weekly', 'biweekly', 'monthly', 'yearly'])
def test_single_period_full_and_lite_exports_use_the_asof_header(reporting_workspace, kind):
    report.generate_reports(kind, date(2026, 12, 1))
    outputs = list(reporting_workspace.glob('*.html'))
    assert len(outputs) == 2
    for path in outputs:
        charts = chart_data(path.read_text(encoding='utf-8'))
        assert len(charts) == 1
        december = month_traces(next(iter(charts.values())), 'December 2026')
        assert december and all(t['marker']['color'] == report.YEAR_PLAN_CURRENT_EXPECTED_COLOR for t in december)
        assert all('Available (remaining' in t['customdata'][0][3] for t in december)


def test_chart_retains_configured_billed_remaining_and_future_colours(monkeypatch):
    roles = {'YEAR_PLAN_COMPLETED_COLOR': '#112233', 'YEAR_PLAN_CURRENT_BILLED_COLOR': '#223344',
             'YEAR_PLAN_CURRENT_EXPECTED_COLOR': '#334455', 'YEAR_PLAN_EXPECTED_COLOR': '#445566'}
    for key, value in roles.items(): monkeypatch.setattr(report, key, value)
    summary, note = report.compute_year_plan_summary(capacity(2026, 11, 16), entries(), date(2026, 11, 15))
    html = report.build_nn_sideways_bar_chart_html(summary)
    traces = next(iter(chart_data(html).values()))
    assert {t['marker']['color'] for t in month_traces(traces, 'October 2026')} == {'#112233'}
    assert {t['marker']['color'] for t in month_traces(traces, 'November 2026')} == {'#223344', '#334455'}
    assert {t['marker']['color'] for t in month_traces(traces, 'December 2026')} == {'#445566'}


def test_previous_year_selections_keep_the_new_year_header(reporting_workspace):
    report.generate_reports('combined', date(2027, 1, 1))
    html = (reporting_workspace / 'project_report_with_hours.html').read_text(encoding='utf-8')
    charts = chart_data(html)
    expected = charts['nn-sideways-bar-yearly']
    assert len(charts) == 16  # thirteen months, weekly, biweekly and yearly
    assert all(traces == expected for traces in charts.values())
    assert all(t['customdata'][0][0].endswith('2027') for t in expected)
    january = month_traces(expected, 'January 2027')
    assert january and all(t['marker']['color'] == report.YEAR_PLAN_CURRENT_EXPECTED_COLOR for t in january)
