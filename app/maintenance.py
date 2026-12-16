from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pandas as pd
from zoneinfo import ZoneInfo

from .calendar_update import run as calendar_update
from .config import DATA_DIR
from .fundflow_backfill import run as fundflow_backfill
from .services.archive_day import archive_day
from .services.etf_index_repair import repair_etf_exchange, repair_indexes
from .services.index_minute import retention as index_retention
from .services.serv00_audit import audit_trade_date
from .services.serv00_online import build_daily
from .sector_daily_extras import fetch_extras, prior_trade_dates, reconcile

TZ = ZoneInfo("Asia/Shanghai")


def atomic_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(path)


def prune_parquet(keep: int = 5) -> list[str]:
    files = sorted((DATA_DIR / "archive").glob("**/*.parquet"), key=lambda item: item.name)
    removed = []
    if len(files) > keep:
        for path in files[:-keep]:
            path.unlink()
            removed.append(str(path))
    return removed


def _sector_parquet_exists(trade_date: str) -> bool:
    day = datetime.fromisoformat(trade_date)
    return (DATA_DIR / "archive" / day.strftime("%Y/%m") / f"{trade_date}.parquet").exists()


def publish_sector_daily(trade_date: str, extras: dict | None = None) -> dict:
    """Publish one day's final sector observations to Serv00 from archived minutes."""
    day = datetime.fromisoformat(trade_date)
    path = DATA_DIR / "archive" / day.strftime("%Y/%m") / f"{trade_date}.parquet"
    if not path.is_file():
        raise FileNotFoundError(f"sector parquet missing: {path}")

    frame = pd.read_parquet(path)
    required = {
        "source", "sector_code", "sector_type", "sector_name", "trade_date",
        "minute_ts", "avg_price", "pct_change", "in_amount", "out_amount",
        "net_amount", "net_ratio",
    }
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"sector parquet missing columns: {sorted(missing)}")
    frame = frame.loc[frame["trade_date"].astype(str) == trade_date].copy()
    frame = frame.dropna(subset=["source", "sector_code", "minute_ts", "net_amount"])
    frame["minute_ts"] = pd.to_datetime(frame["minute_ts"], utc=True, errors="coerce")
    frame = frame.dropna(subset=["minute_ts"])
    if frame.empty:
        raise RuntimeError(f"no valid sector minutes for {trade_date}")

    records = build_daily(frame)
    if not records:
        raise RuntimeError(f"no daily sector records for {trade_date}")
    if len(records) != 229:
        raise RuntimeError(
            f"incomplete sector coverage for {trade_date}: {len(records)}/229; "
            "daily upload skipped"
        )
    if extras is None:
        extras = fetch_extras([trade_date])[trade_date]
    result = reconcile(trade_date, records, extras)
    uploaded = result["serv00"]
    print(f"[FUNDFLOW:DAILY] Serv00 uploaded={uploaded} date={trade_date}", flush=True)
    return {"ok": True, "trade_date": trade_date, "sectors": len(records),
            "serv00_upserted": uploaded, "source": "sector parquet final minute"}


def run(
    trade_date: str,
    sleep_seconds: float = 0.5,
    refresh_calendar: bool = False,
    archive_only: bool = False,
) -> None:
    status_path = DATA_DIR / "status" / f"maintenance_{trade_date}.json"
    status = {
        "trade_date": trade_date,
        "archive_only": archive_only,
        "started_at": datetime.now(TZ).isoformat(timespec="seconds"),
        "state": "RUNNING",
        "steps": {},
    }
    atomic_json(status_path, status)
    try:
        print(
            f"[MAINTENANCE] trade_date={trade_date} archive_only={archive_only}",
            flush=True,
        )
        if not archive_only:
            before = audit_trade_date(trade_date)
            status["steps"]["audit_before"] = before
            print(
                f"[AUDIT:BEFORE] missing_exchanges={before['missing_exchanges']} "
                f"missing_indexes={before['missing_indexes']}",
                flush=True,
            )
            etf_repairs = [
                repair_etf_exchange(trade_date, exchange)
                for exchange in before["missing_exchanges"]
            ]
            status["steps"]["etf_repair"] = {"ok": True, "repaired": etf_repairs}
            status["steps"]["index_repair"] = repair_indexes(
                trade_date, before["missing_indexes"]
            )
            after = audit_trade_date(trade_date)
            status["steps"]["audit_after"] = after
            if not after["ok"]:
                raise RuntimeError(
                    f"repair validation failed: exchanges={after['missing_exchanges']} "
                    f"indexes={after['missing_indexes']}"
                )

            # Rolling/final repair already created the authoritative sector parquet.
            # Only fall back to Sina history when the parquet is genuinely missing.
            if _sector_parquet_exists(trade_date):
                status["steps"]["fundflow"] = {
                    "ok": True,
                    "skipped": True,
                    "reason": "sector parquet already exists",
                }
                print("[FUNDFLOW] skipped; existing sector parquet found", flush=True)
            else:
                print("[FUNDFLOW] parquet missing; fallback backfill started", flush=True)
                fundflow_backfill(trade_date, sleep_seconds)
                backfill_path = DATA_DIR / "status" / f"backfill_{trade_date}.json"
                status["steps"]["fundflow"] = {
                    "ok": True,
                    **json.loads(backfill_path.read_text(encoding="utf-8")),
                }

        status["steps"]["crate_archive"] = archive_day(trade_date)
        # CrateDB daily is already rebuilt by archive_day; publish the same
        # day's sector close observations to Serv00 without fetching Sina daily.
        if not archive_only:
            try:
                previous = prior_trade_dates(trade_date)
                extras_by_day = fetch_extras([trade_date] + previous)
                status["steps"]["serv00_sector_daily"] = publish_sector_daily(trade_date, extras_by_day[trade_date])
                status["steps"]["sector_daily_recheck"] = {}
                for previous_day in previous:
                    if _sector_parquet_exists(previous_day):
                        status["steps"]["sector_daily_recheck"][previous_day] = publish_sector_daily(previous_day, extras_by_day[previous_day])
                    else:
                        status["steps"]["sector_daily_recheck"][previous_day] = {"ok": False, "reason": "archived parquet unavailable; no unsafe partial Serv00 upload"}
                if any(not item.get("ok", False) for item in status["steps"]["sector_daily_recheck"].values()):
                    raise RuntimeError("prior-day recheck incomplete: missing archived parquet")
            except Exception as exc:
                status["steps"]["serv00_sector_daily"] = {
                    "ok": False, "error": f"{type(exc).__name__}: {exc}",
                }
                atomic_json(status_path, status)
                print(f"[FUNDFLOW:DAILY] failed: {exc}", flush=True)


        # Retention is allowed only after both Sector and Index archives validate.
        status["steps"]["index_1m_retention"] = index_retention()

        if not archive_only:
            removed = prune_parquet(keep=5)
            status["steps"]["local_retention"] = {
                "ok": True,
                "keep_trade_days": 5,
                "removed": removed,
            }
            if refresh_calendar:
                print("[CALENDAR] Saturday refresh started", flush=True)
                calendar_update()
                status["steps"]["calendar_update"] = {"ok": True}

        status["state"] = (
            "PARTIAL" if status["steps"].get("serv00_sector_daily", {}).get("ok") is False
            else "SUCCESS"
        )
        status["finished_at"] = datetime.now(TZ).isoformat(timespec="seconds")
        atomic_json(status_path, status)
        print(json.dumps(status, ensure_ascii=False, indent=2), flush=True)
    except Exception as exc:
        status["state"] = "FAILED"
        status["error"] = f"{type(exc).__name__}: {exc}"
        status["finished_at"] = datetime.now(TZ).isoformat(timespec="seconds")
        atomic_json(status_path, status)
        raise
