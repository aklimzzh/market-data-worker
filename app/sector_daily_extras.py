from __future__ import annotations

import time
from datetime import date
import requests

from .sources.sina_daily import fetch_sector_daily
from .sources.sina_history import sector_catalog
from .services.cratedb import sql
from .services.serv00_online import upload_daily_records

EXTRAS = ("turnover", "main_net_amount", "main_net_ratio", "main_compass", "main_compass_count")


def _number(value, integer=False):
    if value in (None, "", "-"):
        return None
    return int(float(value)) if integer else float(value)


def fetch_extras(targets: list[str], sleep_seconds: float = 0.3) -> dict[str, list[dict]]:
    targets = sorted(set(date.fromisoformat(d).isoformat() for d in targets))
    session = requests.Session()
    sectors = sector_catalog(session)
    if len(sectors) != 229 or len({(s["sector_type"], s["sector_code"]) for s in sectors}) != 229:
        raise RuntimeError("Sina sector catalog incomplete")
    rows = {day: {} for day in targets}
    failures = []
    for sector in sectors:
        try:
            points = fetch_sector_daily(session, sector, max(15, len(targets) + 5))
            for point in points:
                day = str(point.get("opendate"))
                if day not in rows:
                    continue
                item = {
                    "source": "sina", "sector_code": sector["sector_code"],
                    "sector_type": sector["sector_type"], "sector_name": sector["sector_name"],
                    "trade_date": day,
                    "turnover": _number(point.get("turnover")),
                    "main_net_amount": _number(point.get("r0_net")),
                    "main_net_ratio": _number(point.get("r0_ratio")),
                    "main_compass": _number(point.get("r0x_ratio")),
                    "main_compass_count": _number(point.get("cnt_r0x_ratio"), True),
                }
                rows[day][(item["source"], item["sector_code"])] = item
        except Exception as exc:
            failures.append(f'{sector["sector_code"]}: {exc}')
        time.sleep(sleep_seconds)
    if failures:
        raise RuntimeError(f"Sina daily fetch failures ({len(failures)}): {failures[:5]}")
    result = {}
    for day, entries in rows.items():
        if len(entries) != 229:
            raise RuntimeError(f"{day}: only {len(entries)}/229 daily records; no writes")
        incomplete = [r["sector_code"] for r in entries.values() if any(r[k] is None for k in EXTRAS)]
        if incomplete:
            raise RuntimeError(f"{day}: missing extra fields for {len(incomplete)} sectors; no writes")
        result[day] = list(entries.values())
    return result


def update_crate_extras(records: list[dict]) -> int:
    # UPDATE only: never create a partial daily row or overwrite base minute-derived fields.
    statement = """UPDATE doc.sector_flow_daily SET
      turnover = ?, main_net_amount = ?, main_net_ratio = ?,
      main_compass = ?, main_compass_count = ?
      WHERE source = ? AND sector_code = ? AND trade_date = ?"""
    total = 0
    for row in records:
        args = [row[k] for k in EXTRAS] + [row["source"], row["sector_code"], row["trade_date"]]
        result = sql(statement, args=args)
        total += int(result.get("rowcount", 0))
    if total != 229:
        raise RuntimeError(f"CrateDB updated {total}/229 rows")
    return total


def enrich_current_day(trade_date: str, base_records: list[dict]) -> dict:
    daily = fetch_extras([trade_date])[trade_date]
    lookup = {(r["source"], r["sector_code"]): r for r in daily}
    if len(base_records) != 229:
        raise RuntimeError("base records not complete")
    merged = []
    for row in base_records:
        key = (row["source"], row["sector_code"])
        if key not in lookup:
            raise RuntimeError(f"missing daily sector: {key}")
        merged.append({**row, **{field: lookup[key][field] for field in EXTRAS}})
    # Serv00 receives complete base+extra records, not a partial payload.
    uploaded = upload_daily_records(merged)
    if uploaded != 229:
        raise RuntimeError(f"Serv00 uploaded {uploaded}/229")
    crate = update_crate_extras(daily)
    return {"ok": True, "trade_date": trade_date, "serv00_upserted": uploaded, "crate_updated": crate}
