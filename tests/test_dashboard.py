from copy import deepcopy
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import pytest

from pipelines.dashboard import ROOT, build_payload
from pipelines.dashboard_metrics import (
    export_csv,
    percentage_change,
    previous_rows,
    select_rows,
    summarize,
    weekday_profile,
)


def sample_rows():
    stamp = datetime(2026, 11, 30, 19, tzinfo=UTC)
    days = [date(2026, 11, 20) + timedelta(days=index) for index in range(12)]
    dates = [{'date_key': int(day.strftime('%Y%m%d')), 'full_date': day} for day in days]
    sales, traffic = [], []
    for index, entry in enumerate(dates):
        gross = Decimal('100.10') * (index + 1)
        sales.append({'date_key': entry['date_key'], 'total_sales': gross, 'refund_amount': Decimal('0.10'),
                          'net_sales': gross - Decimal('0.10'), 'total_orders': index+1, 'source_created_at': stamp})
        traffic.append({'date_key': entry['date_key'], 'total_customers': 2*(index+1), 'peak_hour': time(18), 'source_created_at': stamp})
    inventory = [{'date_key': 20261201, 'total_items': 10, 'low_stock_items': 2, 'out_of_stock_items': 1,
                      'snapshot_at': stamp, 'source_created_at': stamp}]
    return {'dates': dates, 'sales': sales, 'traffic': traffic, 'inventory': inventory}


def test_dashboard_preserves_exact_money_and_reconciles_inventory():
    payload = build_payload(sample_rows())
    assert payload['totals']['sales'] == '7807.80'
    assert payload['totals']['refunds'] == '1.20'
    assert payload['totals']['net'] == '7806.60'
    assert payload['totals']['orders'] == 78
    assert payload['inventory']['healthy'] == 7
    assert payload['quality']['daily_rows'] == 12
    assert payload['daily'][0]['peak_hour'] == '18:00:00'


@pytest.mark.parametrize('mutation', ['missing_traffic', 'orphan_date', 'financial_corruption', 'invalid_inventory'])
def test_dashboard_refuses_misleading_warehouse_data(mutation):
    rows = deepcopy(sample_rows())
    if mutation == 'missing_traffic':
        rows['traffic'].pop()
    elif mutation == 'orphan_date':
        rows['dates'].pop()
    elif mutation == 'financial_corruption':
        rows['sales'][0]['net_sales'] += Decimal('.01')
    else:
        rows['inventory'][0]['low_stock_items'] = 99
    with pytest.raises(ValueError):
        build_payload(rows)


def test_empty_warehouse_is_an_explicit_empty_state():
    payload = build_payload({'dates': [], 'sales': [], 'traffic': [], 'inventory': []})
    assert payload['daily'] == [] and payload['period'] is None and payload['inventory'] is None


def test_equal_period_comparison_requires_full_coverage():
    daily = build_payload(sample_rows())['daily']
    current = select_rows(daily, date(2026,11,26), date(2026,12,1))
    prior = previous_rows(daily, date(2026,11,26), date(2026,12,1))
    assert len(current) == len(prior) == 6
    assert previous_rows(daily, date(2026,11,20), date(2026,11,25)) is None
    assert percentage_change(150, 100) == Decimal(50)
    assert percentage_change(100, 0) is None
    assert percentage_change(100, -10) is None


def test_metrics_and_csv_do_not_lose_cents_at_large_values():
    daily = [{'date': '2026-12-01', 'sales': '9999999999999.99', 'refunds': '0.01', 'net': '9999999999999.98', 'orders': 3, 'customers': 5, 'peak_hour': None},
             {'date': '2026-12-02', 'sales': '0.01', 'refunds': '0.00', 'net': '0.01', 'orders': 0, 'customers': 0, 'peak_hour': None}]
    totals = summarize(daily)
    assert totals['sales'] == Decimal('10000000000000.00')
    assert totals['net'] == Decimal('9999999999999.99')
    assert b'9999999999999.98' in export_csv(daily)


def test_weekday_average_includes_zero_activity_dates():
    rows = [{'date': '2026-11-23','customers': 20}, {'date': '2026-11-30','customers': 0}]
    monday = weekday_profile(rows)[0]
    assert monday == {'day': 'Mon','days': 2,'customers': 20,'average': 10}


def test_streamlit_filters_and_charts_render_from_reporting_payload(monkeypatch):
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    payload = build_payload(sample_rows())
    monkeypatch.setattr('pipelines.dashboard.load_payload', lambda: payload)
    st.cache_data.clear()
    app = AppTest.from_file(str(ROOT / 'dashboard' / 'app.py')).run(timeout=30)
    assert not app.exception
    assert any(title.value == 'Business overview' for title in app.title)
    assert app.metric[0].value == '₱7,807.80'
    assert len(app.get('plotly_chart')) == 3
    app.sidebar.selectbox[0].select('Last 7 days').run(timeout=30)
    assert not app.exception
    assert app.metric[2].value == '63'
    app.sidebar.selectbox[0].select('Custom range').run(timeout=30)
    assert not app.exception and len(app.sidebar.date_input) == 1
    next(widget for widget in app.selectbox if widget.label == 'Revenue measure').select('Refunds').run(timeout=30)
    next(widget for widget in app.selectbox if widget.label == 'Group revenue by').select('Monthly').run(timeout=30)
    assert not app.exception
    st.cache_data.clear()
