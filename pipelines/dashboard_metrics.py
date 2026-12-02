"""Exact business metrics and exports shared by the Python dashboard and its tests."""
import csv
import io
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal


def select_rows(daily: list[dict], start: date, end: date) -> list[dict]:
    if end < start:
        raise ValueError('end date precedes start date')
    return [row for row in daily if start.isoformat() <= row['date'] <= end.isoformat()]


def summarize(rows: list[dict]) -> dict:
    totals = {key: sum((Decimal(row[key]) for row in rows), Decimal('0.00')) for key in ('sales', 'refunds', 'net')}
    totals.update({key: sum(row[key] for row in rows) for key in ('orders', 'customers')})
    totals['average_order'] = (totals['sales'] / totals['orders']).quantize(Decimal('.01'), rounding=ROUND_HALF_UP) if totals['orders'] else None
    totals['refund_rate'] = totals['refunds'] / totals['sales'] * 100 if totals['sales'] else None
    return totals


def previous_rows(daily: list[dict], start: date, end: date) -> list[dict] | None:
    length = (end - start).days + 1
    previous = select_rows(daily, start - timedelta(days=length), start - timedelta(days=1))
    return previous if len(previous) == length else None


def percentage_change(current, previous) -> Decimal | None:
    if previous is None or previous <= 0:
        return None
    return (Decimal(current) - Decimal(previous)) / Decimal(previous) * 100


def weekday_profile(rows: list[dict]) -> list[dict]:
    result = []
    for weekday, name in enumerate(('Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun')):
        days = [row for row in rows if date.fromisoformat(row['date']).weekday() == weekday]
        total = sum(row['customers'] for row in days)
        result.append({'day': name, 'days': len(days), 'customers': total,
                           'average': total / len(days) if days else None})
    return result


def export_csv(rows: list[dict]) -> bytes:
    stream = io.StringIO(newline='')
    columns = ('date', 'sales', 'refunds', 'net', 'orders', 'customers', 'peak_hour')
    writer = csv.DictWriter(stream, fieldnames=columns, extrasaction='ignore')
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue().encode('utf-8-sig')
