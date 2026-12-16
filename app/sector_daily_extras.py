"""Validated Sina daily extras, with guarded current/prior-day reconciliation."""
from __future__ import annotations
import time
from datetime import date, datetime, timezone
import requests
from .sources.sina_daily import fetch_sector_daily
from .sources.sina_history import sector_catalog
from .services.cratedb import sql
from .services.serv00_online import upload_daily_records

EXTRAS = ('turnover', 'main_net_amount', 'main_net_ratio', 'main_compass', 'main_compass_count')
MAP = dict(zip(EXTRAS, ('turnover','r0_net','r0_ratio','r0x_ratio','cnt_r0x_ratio')))

def fetch_extras(days):
    days = list(dict.fromkeys(days))
    session = requests.Session()
    sectors = sector_catalog(session)
    if len(sectors) != 229 or len({(s['sector_type'], s['sector_code']) for s in sectors}) != 229:
        raise RuntimeError('Sina catalog not 229 unique sectors')
    data = {d: {} for d in days}
    for sector in sectors:
        points = fetch_sector_daily(session, sector, 20)
        for point in points:
            day = str(point.get('opendate'))
            if day not in data: continue
            row = {'source':'sina', 'sector_code':sector['sector_code'], 'trade_date':day}
            for field, key in MAP.items():
                value = point.get(key)
                if value in (None, '', '-'):
                    raise RuntimeError(f'{day} {sector["sector_code"]}: missing {field}')
                row[field] = int(float(value)) if field == 'main_compass_count' else float(value)
            data[day][row['sector_code']] = row
        time.sleep(0.3)
    for day in days:
        if len(data[day]) != 229:
            raise RuntimeError(f'{day}: {len(data[day])}/229; no uploads')
    return data

def prior_trade_dates(day, limit=2):
    result = sql('SELECT DISTINCT trade_date FROM doc.sector_flow_daily WHERE trade_date < ? ORDER BY trade_date DESC LIMIT ?',
                 [day, limit])
    values = []
    for (raw,) in result.get('rows', []):
        if isinstance(raw, (int, float)):
            value = datetime.fromtimestamp(raw/1000, timezone.utc).date().isoformat()
        else:
            value = str(raw)[:10]
        values.append(value)
    if len(values) != limit: raise RuntimeError(f'Only {len(values)} prior trading days')
    return values

def update_crate(day, rows):
    stmt = """UPDATE doc.sector_flow_daily SET
      turnover = COALESCE(turnover, ?), main_net_amount = COALESCE(main_net_amount, ?),
      main_net_ratio = COALESCE(main_net_ratio, ?), main_compass = COALESCE(main_compass, ?),
      main_compass_count = COALESCE(main_compass_count, ?)
      WHERE source = ? AND sector_code = ? AND trade_date = ?"""
    bulk = [[*(row[f] for f in EXTRAS), row['source'], row['sector_code'], day]
            for row in rows.values()]
    result = sql(stmt, bulk_args=bulk)
    counts = result.get('results', [])
    if len(counts) != 229 or any(x.get('rowcount') != 1 for x in counts):
        raise RuntimeError(f'CrateDB {day}: unexpected update counts; inspect before retry')
    return 229

def reconcile(day, base_records, extras):
    if len(base_records) != 229: raise RuntimeError(f'{day}: incomplete base records')
    merged = []
    for row in base_records:
        if row['source'] != 'sina' or row['sector_code'] not in extras:
            raise RuntimeError(f'{day}: unexpected sector {row["sector_code"]}')
        merged.append({**row, **{f:extras[row['sector_code']][f] for f in EXTRAS}})
    if len({r['sector_code'] for r in merged}) != 229:
        raise RuntimeError(f'{day}: duplicate sector')
    uploaded = upload_daily_records(merged)
    if uploaded != 229: raise RuntimeError(f'Serv00 {day}: {uploaded}/229')
    crate = update_crate(day, extras)
    return {'ok': True, 'date':day, 'serv00':uploaded, 'cratedb':crate}
