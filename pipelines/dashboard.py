"""Read-only Supabase reporting for the Python dashboard and private snapshot export."""
from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from dotenv import dotenv_values
from psycopg.rows import dict_row

from pipelines.artifacts import write_json
from pipelines.load.target import warehouse_config

ROOT = Path(__file__).resolve().parents[1]
REPORT_TABLES = ('dim_date', 'fact_sales_summary', 'fact_traffic_summary', 'fact_inventory_summary')
QUERIES = {
    'dates': 'SELECT date_key,full_date FROM dw_analytics.dim_date ORDER BY date_key',
    'sales': 'SELECT date_key,total_sales,refund_amount,net_sales,total_orders,source_created_at FROM dw_analytics.fact_sales_summary ORDER BY date_key',
    'traffic': 'SELECT date_key,total_customers,peak_hour,source_created_at FROM dw_analytics.fact_traffic_summary ORDER BY date_key',
    'inventory': 'SELECT date_key,total_items,low_stock_items,out_of_stock_items,snapshot_at,source_created_at FROM dw_analytics.fact_inventory_summary ORDER BY snapshot_at',
}


def exact_money(value) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite() or value != value.quantize(Decimal('.01')):
        raise ValueError('reporting money must be exact two-decimal values')
    return value


def build_payload(rows: dict, *, delivery: str = 'live_readonly', now: datetime | None = None) -> dict:
    sales, traffic, inventory = rows['sales'], rows['traffic'], rows['inventory']
    if any(len(rows[key]) > 50000 for key in rows):
        raise ValueError('reporting history exceeds the supported dashboard bound')
    calendar = {row['date_key']: row['full_date'] for row in rows['dates']}
    traffic_by_date = {row['date_key']: row for row in traffic}
    sale_keys = {row['date_key'] for row in sales}
    if len(sale_keys) != len(sales) or len(traffic_by_date) != len(traffic) or sale_keys != set(traffic_by_date):
        raise ValueError('sales and traffic daily coverage must agree without duplicate keys')
    daily, snapshots = [], []
    totals = {'sales': Decimal('0.00'), 'refunds': Decimal('0.00'), 'net': Decimal('0.00'), 'orders': 0, 'customers': 0}
    for row in sorted(sales, key=lambda item: item['date_key']):
        key = row['date_key']
        day = calendar.get(key)
        if not isinstance(day, date) or int(day.strftime('%Y%m%d')) != key:
            raise ValueError('reporting row has no valid calendar relationship')
        visit = traffic_by_date[key]
        gross, refund, net = map(exact_money, (row['total_sales'], row['refund_amount'], row['net_sales']))
        if gross < 0 or refund < 0 or net != gross - refund:
            raise ValueError('reporting financial reconciliation failed')
        orders, customers = row['total_orders'], visit['total_customers']
        if any(not isinstance(v, int) or isinstance(v, bool) or v < 0 for v in (orders, customers)):
            raise ValueError('reporting counts must be nonnegative integers')
        daily.append({'date': day.isoformat(), 'sales': f'{gross:.2f}', 'refunds': f'{refund:.2f}',
                          'net': f'{net:.2f}', 'orders': orders, 'customers': customers,
                          'peak_hour': visit['peak_hour'].isoformat() if visit['peak_hour'] else None})
        for name, value in (('sales', gross), ('refunds', refund), ('net', net), ('orders', orders), ('customers', customers)):
            totals[name] += value
        snapshots.extend([row['source_created_at'], visit['source_created_at']])
    latest = max(inventory, key=lambda row: row['snapshot_at']) if inventory else None
    stock = None
    if latest:
        total, low, empty = (latest[key] for key in ('total_items', 'low_stock_items', 'out_of_stock_items'))
        if any(not isinstance(v, int) or isinstance(v, bool) or v < 0 for v in (total, low, empty)) or low + empty > total:
            raise ValueError('inventory categories do not reconcile')
        stock = {'total': total, 'low': low, 'out': empty, 'healthy': total - low - empty,
                     'captured_at': latest['snapshot_at'].isoformat()}
        snapshots.append(latest['source_created_at'])
    if any(not isinstance(stamp, datetime) or stamp.tzinfo is None for stamp in snapshots):
        raise ValueError('source capture timestamps must include a timezone')
    return {'schema_version': 1, 'business': 'Jowen Two Three', 'timezone': 'Asia/Manila', 'delivery': delivery,
                'generated_at': (now or datetime.now(UTC)).isoformat(),
                'source_captured_at': max(snapshots).isoformat() if snapshots else None,
                'period': {'start': daily[0]['date'], 'end': daily[-1]['date']} if daily else None,
                'daily': daily, 'inventory': stock,
                'totals': {key: f'{value:.2f}' if isinstance(value, Decimal) else value for key, value in totals.items()},
                'quality': {'daily_rows': len(daily), 'financial_identity': True, 'calendar_integrity': True,
                             'traffic_coverage': True, 'scope': 'warehouse arithmetic, keys and daily coverage'}}


def verify_reader(connection) -> None:
    role = connection.execute('SELECT rolname,rolsuper,rolbypassrls,rolcreatedb,rolcreaterole,rolreplication FROM pg_roles WHERE rolname=current_user').fetchone()
    if role[0] != 'jowen_dashboard_reader' or any(role[1:]):
        raise ValueError('dashboard requires its dedicated restricted reporting login')
    for table in REPORT_TABLES:
        privileges = connection.execute(
            'SELECT has_table_privilege(current_user,%s,%s),has_table_privilege(current_user,%s,%s),'
            'has_table_privilege(current_user,%s,%s),has_table_privilege(current_user,%s,%s)',
            (f'dw_analytics.{table}', 'SELECT', f'dw_analytics.{table}', 'INSERT',
             f'dw_analytics.{table}', 'UPDATE', f'dw_analytics.{table}', 'DELETE')).fetchone()
        if not privileges[0] or any(privileges[1:]):
            raise ValueError('dashboard permissions must be SELECT only')


def load_payload(*, delivery: str = 'live_readonly') -> dict:
    values = dict(dotenv_values(ROOT / '.env.dashboard', interpolate=False))
    target = warehouse_config(values)
    if target.target != 'supabase':
        raise ValueError('business dashboard requires the configured Supabase reporting warehouse')
    with target.connect() as connection:
        connection.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        verify_reader(connection)
        with connection.cursor(row_factory=dict_row) as cursor:
            rows = {name: cursor.execute(query).fetchall() for name, query in QUERIES.items()}
    return build_payload(rows, delivery=delivery)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--export', type=Path, required=True, help='write a private snapshot JSON inside this repository')
    args = parser.parse_args(argv)
    destination = args.export.resolve()
    if not destination.is_relative_to(ROOT / 'data') or destination.suffix != '.json':
        raise ValueError('private snapshot exports must be JSON files under the gitignored data folder')
    payload = load_payload(delivery='exported_snapshot')
    write_json(destination, payload)
    print(json.dumps({'status': 'EXPORTED', 'daily_rows': len(payload['daily']), 'path': str(destination)}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
