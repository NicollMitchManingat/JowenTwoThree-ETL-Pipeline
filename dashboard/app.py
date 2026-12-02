"""Jowen Two Three business dashboard. All application UI is authored in Python."""
from __future__ import annotations

import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import plotly.graph_objects as go
import psycopg
import streamlit as st

from pipelines.dashboard import load_payload
from pipelines.dashboard_metrics import (
    export_csv,
    percentage_change,
    previous_rows,
    select_rows,
    summarize,
    weekday_profile,
)

st.set_page_config(page_title='Jowen | Business overview', page_icon='📊', layout='wide')
GREEN, INK, MUTED, AMBER, RED = '#11966d', '#173b36', '#71827d', '#e6a23c', '#dc6270'
st.markdown('''<style>
  .stApp { background: #f3f6f5; color: #173b36; }
  [data-testid="stMainBlockContainer"] { max-width: 1520px; padding: 5rem 2.6rem 3rem; }
  [data-testid="stSidebar"] { background: #103a32; }
  [data-testid="stSidebar"] h1, [data-testid="stSidebar"] h2,
  [data-testid="stSidebar"] h3, [data-testid="stSidebar"] p,
  [data-testid="stSidebar"] label { color: #f3faf7; }
  [data-testid="stSidebar"] [data-testid="stCaptionContainer"] p { color: #b5d0c5; }
  [data-testid="stMetric"] { background: white; border-radius: 14px; padding: 1.15rem; border: 1px solid #e0e9e4; }
  [data-testid="stMetricValue"] { font-size: clamp(1.45rem, 2vw, 2.05rem); font-weight: 700; letter-spacing: -.04em; }
  [data-testid="stMetricLabel"] { font-size: .9rem; color: #667c72; }
  [data-testid="stVerticalBlockBorderWrapper"] > div { border-radius: 16px; background: white; }
  h1 { font-size: 2.35rem !important; font-weight: 750 !important; letter-spacing: -.045em; }
  h3 { font-size: 1.15rem !important; font-weight: 650 !important; }
  .brand-mark { background: #d8f1c7; color: #123b32; width: 52px; height: 52px; border-radius: 14px; display: grid; place-items: center; font-size: 1.3rem; font-weight: 800; margin: .5rem 0 1rem; }
  .eyebrow { display: block; font-size: .875rem; font-weight: 700; line-height: 1.6; letter-spacing: .14em; color: #75887e; padding-block: .15rem; margin: 0 0 .25rem; white-space: normal; overflow-wrap: anywhere; }
  [data-testid="stToolbar"] { visibility: hidden; }
  @media(max-width: 700px) { [data-testid="stMainBlockContainer"] { padding: 5rem 1rem 2rem; } h1 { font-size: 1.85rem !important; } }
</style>''', unsafe_allow_html=True)


@st.cache_data(ttl=60, show_spinner=False)
def warehouse_data():
    return load_payload()


def money(value) -> str:
    return '₱' + format(Decimal(value), ',.2f')


def moment(value) -> str:
    return datetime.fromisoformat(value).astimezone(ZoneInfo('Asia/Manila')).strftime('%d %b %Y, %I:%M %p')


def chart_layout(figure, *, height=310, currency=False):
    figure.update_layout(template='plotly_white', height=height, margin={'l': 10, 'r': 10, 't': 16, 'b': 10},
                         paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)',
                         font={'family': 'Arial, sans-serif', 'color': INK, 'size': 14},
                         showlegend=False, hovermode='x unified')
    figure.update_xaxes(showgrid=False, linecolor='#e5ece8', tickfont={'color': MUTED})
    figure.update_yaxes(gridcolor='#eaf0ec', zerolinecolor='#dce7e0', tickfont={'color': MUTED},
                        tickprefix='₱' if currency else '', rangemode='tozero')
    return figure


with st.sidebar:
    st.markdown('<div class="brand-mark">J23</div>', unsafe_allow_html=True)
    st.title('Jowen Two Three')
    st.caption('BUSINESS INTELLIGENCE')
    st.divider()
    st.subheader('Reporting period')
    preset = st.selectbox('Date range', ['All history', 'Last 30 days', 'Last 7 days', 'Custom range'])
    refresh = st.button('Refresh from Supabase', width='stretch', type='primary')
    st.caption('Read-only reporting · Philippine time')

if refresh:
    warehouse_data.clear()
try:
    with st.spinner('Reading your reporting warehouse…'):
        data = warehouse_data()
except (ValueError, OSError, psycopg.Error):
    st.title('Business overview')
    st.error('The reporting warehouse is unavailable. Check the private dashboard profile and try refreshing.')
    st.caption('One-time reporting login setup: python -m pipelines.dashboard_setup')
    st.stop()

if not data['daily']:
    st.title('Business overview')
    st.info('No reporting data has been loaded yet. Complete an approved ETL load, then refresh this page.')
    st.stop()

earliest, latest = map(date.fromisoformat, (data['period']['start'], data['period']['end']))
start, end = earliest, latest
if preset in ('Last 30 days', 'Last 7 days'):
    start = max(earliest, latest - timedelta(days=29 if preset == 'Last 30 days' else 6))
elif preset == 'Custom range':
    dates = st.sidebar.date_input('Business dates', value=(earliest, latest), min_value=earliest, max_value=latest, format='YYYY-MM-DD')
    if len(dates) != 2:
        st.info('Choose both a start date and an end date to view the report.')
        st.stop()
    start, end = dates

with st.sidebar:
    st.caption(f"Available: {earliest:%d %b %Y} – {latest:%d %b %Y}")
    st.divider()
    st.subheader('Warehouse connected')
    st.caption('Source captured')
    st.write(moment(data['source_captured_at']))
    st.caption('Refresh fetches current reporting facts. New POS activity appears after the ETL is loaded.')

rows = select_rows(data['daily'], start, end)
if not rows:
    st.info('There are no reporting rows in this date range.')
    st.stop()
totals = summarize(rows)
prior_rows = previous_rows(data['daily'], start, end)
prior = summarize(prior_rows) if prior_rows is not None else None

st.markdown('<div class="eyebrow">YOUR BUSINESS, AT A GLANCE</div>', unsafe_allow_html=True)
heading, download = st.columns([4, 1.3], vertical_alignment='bottom')
with heading:
    st.title('Business overview')
    st.caption(f'{start:%d %b %Y} – {end:%d %b %Y}  ·  {len(rows)} completed business dates  ·  Philippine pesos')
with download:
    st.download_button('Download daily report', data=export_csv(rows),
                       file_name=f'jowen_{start}_{end}.csv', mime='text/csv', width='stretch')

cards = st.columns(4)
for column, label, key, help_text in [
    (cards[0], 'Paid sales', 'sales', 'Paid transaction totals after POS discounts, before refunds.'),
    (cards[1], 'Net revenue', 'net', 'Paid sales minus refunds recorded in the selected period.'),
    (cards[2], 'Paid orders', 'orders', 'Distinct accepted paid transaction IDs.'),
    (cards[3], 'Recorded customers', 'customers', 'Counts recorded by customer_traffic; not unique customer identities.'),
]:
    change = percentage_change(totals[key], prior[key] if prior else None)
    column.metric(label, money(totals[key]) if key in ('sales', 'net') else f'{totals[key]:,}',
                  delta=f'{change:+.1f}% vs prior period' if change is not None else None, help=help_text)
if prior is None:
    st.caption('Period comparisons appear when a complete, equally long preceding period is available.')

left, right = st.columns([2.3, 1], gap='large')
with left, st.container(border=True):
    st.subheader('Revenue performance')
    metric_col, group_col = st.columns([1.7, 1])
    measure = metric_col.selectbox('Revenue measure', ['Net revenue', 'Paid sales', 'Refunds'], label_visibility='collapsed')
    grouping = group_col.selectbox('Group revenue by', ['Daily', 'Weekly', 'Monthly'], label_visibility='collapsed')
    key = {'Net revenue': 'net', 'Paid sales': 'sales', 'Refunds': 'refunds'}[measure]
    frame = pd.DataFrame([{'date': pd.Timestamp(row['date']), 'amount': Decimal(row[key])} for row in rows])
    if grouping != 'Daily':
        frame = frame.set_index('date').resample('W-SUN' if grouping == 'Weekly' else 'MS').sum().reset_index()
    figure = go.Figure(go.Scatter(x=frame['date'], y=frame['amount'].map(float), mode='lines',
                                 line={'color': GREEN, 'width': 3}, fill='tozeroy', fillcolor='rgba(17,150,109,.10)',
                                 hovertemplate='%{x|%d %b %Y}<br>₱%{y:,.2f}<extra></extra>'))
    st.plotly_chart(chart_layout(figure, currency=True), width='stretch', config={'displayModeBar': False},
                    alt=f'{measure} over the selected business dates')
    st.caption('Weekly points use week-ending Sundays; monthly points use the first of the month. Edge periods may be partial.')

with right, st.container(border=True):
    st.subheader('Business signals')
    st.caption('AVERAGE PAID ORDER')
    st.markdown(f"### {money(totals['average_order']) if totals['average_order'] is not None else '—'}")
    st.caption('Paid sales ÷ paid orders')
    st.divider()
    st.caption('REFUNDS IN THIS PERIOD')
    st.markdown(f"### {money(totals['refunds'])}")
    rate = totals['refund_rate']
    st.caption(f'{rate:.2f}% of paid sales' if rate is not None else 'No paid sales denominator in this period')
    st.divider()
    best = max(rows, key=lambda row: Decimal(row['net']))
    st.caption('STRONGEST NET REVENUE DAY')
    st.write(f"**{date.fromisoformat(best['date']):%d %b %Y}** · {money(best['net'])}")
    if totals['orders'] == 0:
        st.info('No paid orders were recorded in this period. Confirm source coverage before interpreting activity.')

traffic_col, inventory_col = st.columns([1.5, 1], gap='large')
with traffic_col, st.container(border=True):
    st.subheader('When customers visit')
    profile = weekday_profile(rows)
    figure = go.Figure(go.Bar(x=[item['day'] for item in profile], y=[item['average'] for item in profile],
                             customdata=[item['days'] for item in profile],
                             marker_color=[GREEN if item['average'] == max((x['average'] or 0) for x in profile) else '#b5d9ca' for item in profile],
                             marker_cornerradius=5,
                             hovertemplate='%{x}<br>%{y:.1f} customers/day<br>%{customdata} observed dates<extra></extra>'))
    st.plotly_chart(chart_layout(figure, height=270), width='stretch', config={'displayModeBar': False},
                    alt='Average recorded customers by weekday, including zero-activity dates')
    active = [item for item in profile if item['days'] and item['average'] > 0]
    if active:
        busiest = max(active, key=lambda item: item['average'])
        st.write(f"**{busiest['day']} is the busiest observed weekday** — {busiest['average']:.1f} recorded customers per day.")
    st.caption('Averages include zero-activity dates. Use the observed pattern to review staffing; this is not a forecast.')

with inventory_col, st.container(border=True):
    st.subheader('Inventory health')
    stock = data['inventory']
    if stock:
        st.caption(f"Current snapshot · {moment(stock['captured_at'])}")
        figure = go.Figure(go.Pie(labels=['Healthy', 'Low stock', 'Out of stock'],
                                 values=[stock['healthy'], stock['low'], stock['out']], hole=.76,
                                 sort=False, marker={'colors': [GREEN, AMBER, RED]}, textinfo='none',
                                 hovertemplate='%{label}: %{value} items<extra></extra>'))
        figure.update_layout(height=215, margin={'l': 5, 'r': 5, 't': 5, 'b': 5}, showlegend=False,
                             paper_bgcolor='rgba(0,0,0,0)', annotations=[{'text': f"<b>{stock['total']}</b><br>active items", 'x': .5, 'y': .5, 'showarrow': False, 'font': {'size': 21, 'color': INK}}])
        st.plotly_chart(figure, width='stretch', config={'displayModeBar': False}, alt='Current healthy, low-stock and out-of-stock item counts')
        counts = st.columns(3)
        for column, label, count in zip(counts, ('Healthy', 'Low stock', 'Out of stock'), (stock['healthy'], stock['low'], stock['out']), strict=True):
            column.write(f'**{count}**')
            column.caption(label)
        if stock['out']:
            st.warning(f"{stock['out']} active items are out of stock; review replenishment in the POS inventory.")
        elif stock['low']:
            st.warning(f"Review replenishment for {stock['low']} low-stock items.")
        st.caption('Actual capture-time counts, independent of the sales date filter. Item-level names are not stored in these reporting facts.')
    else:
        st.info('No inventory snapshot is available.')

st.subheader('Daily business report')
st.caption('Sort by a column header. CSV download includes every date in the selected range.')
table = pd.DataFrame([{'Business date': row['date'], 'Paid sales': float(Decimal(row['sales'])), 'Refunds': float(Decimal(row['refunds'])),
                       'Net revenue': float(Decimal(row['net'])), 'Orders': row['orders'], 'Customers': row['customers'],
                       'Peak hour': (row['peak_hour'][:5] if row['peak_hour'] else '—')} for row in reversed(rows)])
st.dataframe(table, hide_index=True, width='stretch', height=365,
              column_config={key: st.column_config.NumberColumn(format='₱ %.2f') for key in ('Paid sales', 'Refunds', 'Net revenue')})

with st.expander('Data freshness & metric definitions'):
    st.write(f"**Source captured:** {moment(data['source_captured_at'])} Philippine time")
    st.write(f"**Dashboard fetched:** {moment(data['generated_at'])} Philippine time · cached for up to 60 seconds")
    st.write('The dashboard reads Supabase reporting facts with a dedicated SELECT-only login. It does not write warehouse or POS records.')
    st.write('Paid sales are before refunds; net revenue subtracts refunds recorded in the period. Customers are recorded counts, not identified unique people. Peak hour is the busiest recorded hour for that day; it is not an hourly traffic dataset.')
    st.write(f"**Reporting checks passed:** financial arithmetic, date relationships and sales/traffic coverage across {data['quality']['daily_rows']} dates.")
    st.caption('Financial metrics and CSV values use exact Decimal amounts. Chart coordinates use approximate floating-point values for display only.')

st.caption('Jowen Two Three · Business reporting · Powered by the verified ETL warehouse')
