"""
MongoDB store for live market snapshots.
Saves the same compact bar shape as the HTTP API:
  { date, time, open, high, low, close, direction, volume, payout }
One document per asset (upsert) — no history bloat.
"""

from __future__ import annotations

import os
import time
from datetime import datetime
from typing import Any

_client = None
_col = None
_disabled_reason = None


def _num(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _int(v):
    if v is None or v == "":
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return None


def compact_doc(row: dict) -> dict[str, Any]:
    """Same fields as API bars + asset id for upsert."""
    candle = row.get("candle") or {}
    asset = row.get("asset")
    if not asset:
        raise ValueError("asset required")

    raw_time = str(candle.get("time") or "")
    date_s, time_s = "", ""
    if " " in raw_time:
        date_s, time_s = raw_time.split(" ", 1)
    elif candle.get("timestamp"):
        try:
            dt = datetime.fromtimestamp(int(candle["timestamp"]))
            date_s = dt.strftime("%Y-%m-%d")
            time_s = dt.strftime("%H:%M:%S")
        except (TypeError, ValueError, OSError):
            pass
    else:
        time_s = raw_time

    o = _num(candle.get("open")) or 0.0
    h = _num(candle.get("high")) or 0.0
    l = _num(candle.get("low")) or 0.0
    c = _num(candle.get("close")) or 0.0
    volume = _int(candle.get("ticks")) or 0
    payout = _int(row.get("payout"))

    return {
        "_id": asset,
        "asset": asset,
        "date": date_s,
        "time": time_s,
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "direction": "up" if c >= o else "down",
        "volume": volume,
        "payout": payout,
        "updated": int(time.time()),
    }


def init_mongo(uri: str | None = None, db_name: str = "qxqueen", coll_name: str = "market_live"):
    """Connect once. Safe to call multiple times."""
    global _client, _col, _disabled_reason

    if _col is not None:
        return _col
    if _disabled_reason:
        return None

    uri = (uri or os.getenv("MONGODB_URI") or "").strip()
    if not uri:
        _disabled_reason = "MONGODB_URI missing"
        return None

    try:
        from pymongo import MongoClient
    except ImportError:
        _disabled_reason = "pymongo not installed (pip install pymongo)"
        print(f"[mongo] {_disabled_reason}")
        return None

    try:
        _client = MongoClient(
            uri,
            serverSelectionTimeoutMS=8000,
            connectTimeoutMS=8000,
            maxPoolSize=5,
        )
        _client.admin.command("ping")
        db = _client[db_name]
        _col = db[coll_name]
        try:
            print(f"[mongo] connected -> {db_name}.{coll_name}")
        except Exception:
            pass
        return _col
    except Exception as e:
        _disabled_reason = str(e)
        _client = None
        _col = None
        try:
            print(f"[mongo] connect failed: {e}")
        except Exception:
            pass
        return None


def save_market(row: dict) -> bool:
    """Upsert one compact market doc. Overwrites same _id → MB stays flat."""
    col = _col if _col is not None else init_mongo()
    if col is None:
        return False
    try:
        doc = compact_doc(row)
        col.replace_one({"_id": doc["_id"]}, doc, upsert=True)
        return True
    except Exception as e:
        print(f"[mongo] save failed {row.get('asset')}: {e}")
        return False


def status() -> dict:
    return {
        "enabled": _col is not None,
        "reason": _disabled_reason,
        "db": "qxqueen",
        "collection": "market_live",
    }
