"""
Quotex Signal-Bot Market Data API
=================================
1-minute live OHLC for signal bots. Compact JSON only.

  python view_data.py
  (or run-viewer.bat)

  http://127.0.0.1:8787/?symbol=NZDUSD_otc&history=30

Response `data` bars look like:
  { date, time, open, high, low, close, direction, volume, payout }
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
import re
import sys
import threading
import time
import webbrowser
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

SCRIPT_DIR = Path(__file__).resolve().parent
# On Vercel /var/task is read-only — writable work dir must be /tmp
if os.getenv("VERCEL") or os.getenv("VERCEL_ENV"):
    _WORKDIR = Path(os.getenv("QUOTEX_ROOT") or "/tmp/quotex-data")
    _WORKDIR.mkdir(parents=True, exist_ok=True)
    try:
        os.chdir(_WORKDIR)
    except OSError:
        pass
else:
    _WORKDIR = SCRIPT_DIR
    os.chdir(SCRIPT_DIR)
sys.path.insert(0, str(SCRIPT_DIR))

DATA_DIR = _WORKDIR / "data"


def quotex_root() -> str:
    """Directory where pyquotex writes session.json (must be writable)."""
    return str(_WORKDIR)
# Local default 8787; cloud platforms inject PORT. Bind 0.0.0.0 for deploy.
HOST = (os.getenv("HOST") or os.getenv("BIND_HOST") or "0.0.0.0").strip() or "0.0.0.0"
PORT = int(os.getenv("PORT") or os.getenv("VIEWER_PORT") or "8787")
PERIOD = 60  # 1m — best for candle signal bots
HISTORY_KEEP = 360  # keep up to ~6h in memory after fetch
CANDLE_BARS = 120  # request last ~2h only (broker ~200 bar limit)
CANDLE_TIMEOUT = 12  # seconds per asset
FETCH_PAUSE = 0.05
ROUND_SLEEP = 0.5

logging.getLogger("websocket").setLevel(logging.ERROR)
logging.getLogger("urllib3").setLevel(logging.ERROR)

from markets import MARKETS  # noqa: E402

_MARKET_BY_CODE = {code: label for label, code in MARKETS}

_lock = threading.Lock()
_state = {
    "live": False,
    "status": "starting",
    "updated": None,
    "updated_ts": 0,
    "markets": {},
}

# Live worker runtime (for on-demand HTTP fetch)
_runtime: dict = {"client": None, "loop": None}
_priority: list[str] = []
_priority_lock = threading.Lock()


def _num(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _fmt_price(v):
    n = _num(v)
    if n is None:
        return None
    if abs(n) >= 10:
        return f"{n:.3f}"
    return f"{n:.5f}"


def _bar(ts, o, h, l, c, closed: bool, ticks=None) -> dict:
    """Internal bar (kept for live loop / mongo)."""
    doc = {
        "time": datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") if ts else "",
        "timestamp": int(ts) if ts else None,
        "open": _fmt_price(o),
        "high": _fmt_price(h),
        "low": _fmt_price(l),
        "close": _fmt_price(c),
        "candle_closed": closed,
    }
    if ticks is not None and ticks != "":
        try:
            doc["ticks"] = int(float(ticks))
        except (TypeError, ValueError):
            pass
    return doc


def _num_price(v):
    n = _num(v)
    return n if n is not None else 0.0


def compact_bar(bar: dict, payout=None) -> dict:
    """Public candle shape used by QX QUEEN AI bots."""
    raw_time = str(bar.get("time") or "")
    date_s, time_s = "", ""
    if " " in raw_time:
        date_s, time_s = raw_time.split(" ", 1)
    elif bar.get("timestamp"):
        try:
            dt = datetime.fromtimestamp(int(bar["timestamp"]))
            date_s = dt.strftime("%Y-%m-%d")
            time_s = dt.strftime("%H:%M:%S")
        except (TypeError, ValueError, OSError):
            pass
    else:
        time_s = raw_time

    o = _num_price(bar.get("open"))
    h = _num_price(bar.get("high"))
    l = _num_price(bar.get("low"))
    c = _num_price(bar.get("close"))
    vol = bar.get("ticks")
    try:
        volume = int(float(vol)) if vol is not None and vol != "" else 0
    except (TypeError, ValueError):
        volume = 0

    pay = payout
    if pay is None:
        pay = bar.get("payout")
    try:
        pay_out = int(float(pay)) if pay is not None and pay != "" else None
    except (TypeError, ValueError):
        pay_out = None

    return {
        "date": date_s,
        "time": time_s,
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "direction": "up" if c >= o else "down",
        "volume": volume,
        "payout": pay_out,
    }


def symbol_from_file(filename: str) -> str:
    name = filename.replace(".csv", "").replace(".CSV", "")
    m = re.match(r"^([A-Z0-9]+)(?:_(otc))?_", name, re.I)
    if not m:
        return name
    pair, otc = m.groups()
    pair = pair.upper()
    if len(pair) == 6 and pair.isalpha():
        pair = f"{pair[:3]}/{pair[3:]}"
    return f"{pair} (OTC)" if otc else pair


def code_from_file(filename: str) -> str:
    name = filename.replace(".csv", "").replace(".CSV", "")
    m = re.match(r"^([A-Z0-9]+(?:_otc)?)", name, re.I)
    return m.group(1) if m else name


def seed_from_csv() -> dict:
    """Bootstrap from CSV: last closed candle + short history."""
    out = {}
    if not DATA_DIR.exists():
        return out
    for path in sorted(DATA_DIR.glob("*.csv")):
        try:
            with path.open("r", encoding="utf-8", newline="") as f:
                rows = list(csv.DictReader(f))
            if not rows:
                continue
            asset = code_from_file(path.name)
            label = symbol_from_file(path.name)
            hist = []
            for r in rows[-HISTORY_KEEP:]:
                ts = int(float(r.get("timestamp") or 0))
                hist.append(
                    _bar(
                        ts,
                        r.get("open"),
                        r.get("high"),
                        r.get("low"),
                        r.get("close"),
                        True,
                        r.get("ticks"),
                    )
                )
            last = hist[-1]
            out[asset] = {
                "asset": asset,
                "symbol": label,
                "period": PERIOD,
                "candle": last,  # last closed (from CSV)
                "current": None,
                "candles": hist,
            }
        except OSError:
            continue
    return out


def set_meta(*, live: bool, status: str) -> None:
    with _lock:
        _state["live"] = live
        _state["status"] = status
        _state["updated"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _state["updated_ts"] = int(time.time())


def put_market(asset: str, row: dict) -> None:
    with _lock:
        _state["markets"][asset] = row
        _state["updated"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _state["updated_ts"] = int(time.time())
    # Compact upsert → qxqueen.market_live (1 doc/asset, no history bloat)
    try:
        from mongo_store import save_market

        save_market(row)
    except Exception:
        pass


def replace_markets(markets: dict) -> None:
    with _lock:
        _state["markets"] = markets
        _state["updated"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _state["updated_ts"] = int(time.time())


def match_symbol(query: str, row: dict) -> bool:
    q = (query or "").strip()
    if not q:
        return True
    asset = (row.get("asset") or "").lower()
    symbol = (row.get("symbol") or "").lower().replace(" ", "")

    def compact(s: str) -> str:
        return (
            s.lower()
            .replace(" ", "")
            .replace("/", "")
            .replace("-", "")
            .replace("_", "")
            .replace("(", "")
            .replace(")", "")
        )

    qc = compact(q)
    ac = compact(asset)
    sc = compact(symbol)
    qb = qc.replace("otc", "")
    ab = ac.replace("otc", "")
    if qc and ac and (qc == ac or qb == ab):
        return True
    if qc and sc and (qc == sc or qb == sc.replace("otc", "")):
        return True
    return False


def resolve_asset_candidates(query: str) -> list[str]:
    """
    Map UI/AI names → Quotex codes to try (ordered).
    EURUSD_otc → [EURUSD_otc, EURUSD] (list has real EURUSD)
    """
    q = (query or "").strip()
    if not q:
        return []

    def compact(s: str) -> str:
        return s.lower().replace(" ", "").replace("/", "").replace("-", "").replace("_", "")

    qc = compact(q)
    wants_otc = "otc" in qc
    base = qc.replace("otc", "")
    if not base:
        return [q]

    scored: list[tuple[int, str]] = []
    for code in _MARKET_BY_CODE:
        cn = compact(code)
        cbase = cn.replace("otc", "")
        if cn == qc:
            scored.append((0, code))
        elif cbase == base:
            # prefer OTC match when query wants OTC
            is_otc = "_otc" in code.lower()
            scored.append((1 if is_otc == wants_otc else 2, code))

    scored.sort(key=lambda x: (x[0], x[1]))
    out = [c for _, c in scored]

    # Synthetic fallbacks
    for cand in (f"{base.upper()}_otc", base.upper(), q):
        if cand not in out:
            out.append(cand)
    return out


def resolve_asset_code(query: str) -> str | None:
    cands = resolve_asset_candidates(query)
    return cands[0] if cands else None


def get_payload(symbol: str = "", history: int = 0) -> dict:
    """
    Compact response:
      ?symbol=X&history=N  → data = [bars...] for that ONE asset
      (no symbol)          → asset codes only (no OHLC dump)
    """
    with _lock:
        live = _state["live"]
        status = _state["status"]
        updated = _state["updated"]
        updated_ts = _state["updated_ts"]
        rows = list(_state["markets"].values())

    rows.sort(key=lambda r: r.get("asset") or "")
    if symbol:
        rows = [r for r in rows if match_symbol(symbol, r)]
        # Dedupe by compact asset base (EURUSD + EURUSD_otc alias)
        seen = set()
        uniq = []
        for r in rows:
            key = (r.get("asset") or "").lower().replace("_", "").replace("otc", "")
            if key in seen:
                continue
            seen.add(key)
            uniq.append(r)
        rows = uniq

    base = {
        "ok": True,
        "live": live,
        "status": status,
        "timeframe": "1m",
        "period": PERIOD,
        "updated": updated,
        "updated_ts": updated_ts,
    }

    if not symbol:
        assets = sorted({r.get("asset") for r in rows if r.get("asset")})
        return {
            **base,
            "count": len(assets),
            "assets": assets,
            "data": [],
            "hint": "Use ?symbol=EURUSD_otc&history=100 for candles + payout",
        }

    if not rows:
        return {
            **base,
            "asset": symbol,
            "count": 0,
            "data": [],
            "hint": "Asset not loaded yet — wait for live connect, or check asset code",
        }

    if history > 0:
        r = rows[0]
        pay = r.get("payout")
        candles = r.get("candles") or []
        if not candles and r.get("candle"):
            candles = [r["candle"]]
        bars = [compact_bar(c, pay) for c in candles[-history:]]
        return {
            **base,
            "asset": r.get("asset") or symbol,
            "count": len(bars),
            "data": bars,
        }

    r = rows[0]
    bar = compact_bar(r.get("candle") or {}, r.get("payout"))
    return {
        **base,
        "asset": r.get("asset") or symbol,
        "count": 1,
        "data": [{"asset": r.get("asset") or symbol, **bar}],
    }


def split_closed_current(candles: list[dict], now: float):
    """Return (closed_list ascending, current_forming_or_None)."""
    if not candles:
        return [], None
    closed = []
    current = None
    for c in candles:
        ts = c.get("time")
        if ts is None:
            continue
        if ts > 10_000_000_000:
            ts = ts / 1000.0
        if ts + PERIOD <= now + 0.5:
            closed.append(c)
        else:
            current = c
    if current is None and candles:
        last = candles[-1]
        last_ts = last.get("time") or 0
        if last_ts > 10_000_000_000:
            last_ts = last_ts / 1000.0
        if last_ts + PERIOD > now + 0.5:
            current = last
        else:
            closed = candles
    return closed, current


def _as_payout(v) -> int | None:
    if v is None or v == "":
        return None
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    if n <= 0:
        return None
    if n <= 1.0:
        n *= 100.0
    return int(round(n))


def payout_info(client, asset_code: str) -> dict:
    info = {
        "payout": None,
        "payout_1m": None,
        "payout_5m": None,
        "market_open": None,
    }
    try:
        instruments = client.api.instruments or []
        for i in instruments:
            if not i or len(i) < 15:
                continue
            code = i[1] if len(i) > 1 else None
            if code != asset_code:
                continue
            p1 = _as_payout(i[-9]) if len(i) >= 9 else None
            p5 = _as_payout(i[-8]) if len(i) >= 8 else None
            if p1 is None:
                p1 = _as_payout(i[5]) if len(i) > 5 else None
            if p1 is None:
                p1 = _as_payout(i[18]) if len(i) > 18 else None
            info["payout_1m"] = p1
            info["payout_5m"] = p5
            info["payout"] = p1
            info["market_open"] = bool(i[14])
            return info
        raw = client.get_payout_by_asset(asset_code, "all")
        if raw:
            info["payout_1m"] = _as_payout(raw.get("1M"))
            info["payout_5m"] = _as_payout(raw.get("5M"))
            info["payout"] = info["payout_1m"]
    except Exception:
        return info
    return info


def clear_session_token(email: str, client) -> None:
    try:
        from pyquotex.config import update_session

        ua = (client.session_data or {}).get("user_agent") or "Quotex/1.0"
        fresh = {"cookies": None, "token": None, "user_agent": ua}
        client.session_data = fresh
        if getattr(client, "api", None) is not None:
            client.api.session_data = fresh
            client.api.state.SSID = None
        update_session(email, fresh)
    except Exception as e:
        print(f"[session] clear failed: {e}")


async def connect_live(client, email: str, attempts: int = 3):
    last_msg = "not connected"
    for i in range(1, attempts + 1):
        set_meta(live=False, status=f"connecting to Quotex ({i}/{attempts})...")
        try:
            check, msg = await client.connect()
            last_msg = msg or ""
        except Exception as e:
            last_msg = str(e)
            check = False
        ok = False
        try:
            ok = bool(check) and await client.check_connect()
        except Exception:
            ok = False
        if ok:
            return True, last_msg
        print(f"[quotex] connect attempt {i} failed: {last_msg}")
        clear_session_token(email, client)
        await asyncio.sleep(2)
    return False, last_msg


def queue_priority(asset_code: str) -> None:
    with _priority_lock:
        if asset_code in _priority:
            _priority.remove(asset_code)
        _priority.insert(0, asset_code)


def ws_up(client) -> bool:
    try:
        return bool(client and client.api and client.api.state.check_websocket_if_connect == 1)
    except Exception:
        return False


def _candle_ts(c: dict) -> float:
    ts = c.get("time") or 0
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        return 0.0
    if ts > 10_000_000_000:
        ts = ts / 1000.0
    return ts


async def fetch_market(client, label: str, asset_code: str) -> dict | None:
    try:
        asset_name, asset_data = await client.get_available_asset(asset_code, force_open=True)
        if not asset_name:
            print(f"[fetch] {asset_code}: asset not found")
            return None
        raw = await client.get_candles(
            asset_name,
            time.time(),
            PERIOD * CANDLE_BARS,
            PERIOD,
            timeout=CANDLE_TIMEOUT,
        )
        if not raw:
            print(f"[fetch] {asset_code}: empty candles")
            return None
        raw = sorted(raw, key=_candle_ts)
        now = time.time()
        closed, forming = split_closed_current(raw, now)
        source = closed if closed else raw
        hist = []
        for c in source[-HISTORY_KEEP:]:
            hist.append(
                _bar(
                    _candle_ts(c),
                    c.get("open"),
                    c.get("high"),
                    c.get("low"),
                    c.get("close"),
                    True,
                    c.get("ticks"),
                )
            )
        last_closed = hist[-1] if hist else None
        current = None
        if forming:
            current = _bar(
                _candle_ts(forming),
                forming.get("open"),
                forming.get("high"),
                forming.get("low"),
                forming.get("close"),
                False,
                forming.get("ticks"),
            )
        if not last_closed and current:
            last_closed = current
            hist = [current]
        if not last_closed:
            print(f"[fetch] {asset_code}: no usable bars")
            return None
        pay = payout_info(client, asset_code)
        if pay.get("payout") is None and asset_name != asset_code:
            pay = payout_info(client, asset_name)
        market_open = pay.get("market_open")
        if market_open is None and asset_data and len(asset_data) > 2:
            try:
                market_open = bool(asset_data[2])
            except Exception:
                market_open = None
        print(f"[fetch] {asset_code}: {len(hist)} bars · payout={pay.get('payout')}")
        return {
            "asset": asset_code,
            "symbol": label,
            "period": PERIOD,
            "candle": last_closed,
            "current": current,
            "candles": hist,
            "payout": pay.get("payout"),
            "payout_1m": pay.get("payout_1m"),
            "payout_5m": pay.get("payout_5m"),
            "market_open": market_open,
        }
    except Exception as e:
        print(f"[fetch] {asset_code} error: {e}")
        return None


async def fetch_and_store(
    client, label: str, asset_code: str, aliases: list[str] | None = None
) -> bool:
    row = await fetch_market(client, label, asset_code)
    if not row:
        return False
    put_market(asset_code, row)
    # Alias so ?symbol=EURUSD_otc finds EURUSD bars
    for alias in aliases or []:
        a = (alias or "").strip()
        if not a or a == asset_code:
            continue
        put_market(a, {**row, "asset": a})
    return True


def ensure_market_sync(query: str, timeout: float = 28.0) -> bool:
    """Load requested symbol on-demand (try OTC + real aliases)."""
    candidates = resolve_asset_candidates(query)
    if not candidates:
        return False

    with _lock:
        rows = list(_state["markets"].values())
    for row in rows:
        if match_symbol(query, row):
            return True
    for code in candidates:
        with _lock:
            if code in _state["markets"]:
                return True

    client = _runtime.get("client")
    loop = _runtime.get("loop")
    if not client or not loop:
        for code in candidates:
            queue_priority(code)
        return False

    for code in candidates:
        queue_priority(code)

    # Prefer codes that exist in MARKETS first
    try_order = [c for c in candidates if c in _MARKET_BY_CODE] + [
        c for c in candidates if c not in _MARKET_BY_CODE
    ]
    per = max(8.0, timeout / max(1, min(3, len(try_order))))

    for code in try_order[:4]:
        label = _MARKET_BY_CODE.get(code, code)
        try:
            fut = asyncio.run_coroutine_threadsafe(
                fetch_and_store(client, label, code, aliases=candidates + [query]),
                loop,
            )
            if fut.result(timeout=per):
                print(f"[ensure] ready {query} via {code}")
                return True
        except Exception as e:
            print(f"[ensure] {code}: {e}")
            continue
    return False


async def _fetch_symbol_once_async(query: str) -> bool:
    """
    Serverless-safe path: connect Quotex in THIS request, fetch one symbol, store in memory.
    Used on Vercel where background live_worker cannot stay warm.
    """
    from dotenv import load_dotenv
    from pyquotex.stable_api import Quotex

    load_dotenv(SCRIPT_DIR / ".env")
    email = (os.getenv("QUOTEX_EMAIL") or "").strip()
    password = (os.getenv("QUOTEX_PASSWORD") or "").strip()
    if not email or not password or email.startswith("your_"):
        set_meta(live=False, status="missing QUOTEX_EMAIL / QUOTEX_PASSWORD")
        return False

    candidates = resolve_asset_candidates(query)
    if not candidates:
        set_meta(live=False, status=f"unknown asset: {query}")
        return False

    set_meta(live=False, status=f"ondemand connect for {query}...")
    client = Quotex(
        email=email,
        password=password,
        lang="en",
        host="market-qx.trade",
        root_path=quotex_root(),
    )
    client.debug_ws_enable = False

    check, msg = await connect_live(client, email, attempts=2)
    if not check:
        set_meta(live=False, status=f"connect failed: {msg}")
        return False

    try:
        await client.get_instruments()
    except Exception as e:
        print(f"[ondemand instruments] {e}")

    set_meta(live=True, status=f"ondemand fetch {query}")
    try_order = [c for c in candidates if c in _MARKET_BY_CODE] + [
        c for c in candidates if c not in _MARKET_BY_CODE
    ]

    ok = False
    for code in try_order[:4]:
        label = _MARKET_BY_CODE.get(code, code)
        try:
            if await fetch_and_store(client, label, code, aliases=candidates + [query]):
                ok = True
                set_meta(live=True, status=f"live · {code}")
                break
        except Exception as e:
            print(f"[ondemand] {code}: {e}")

    try:
        await client.close()
    except Exception:
        pass

    if not ok:
        set_meta(live=False, status=f"no candles for {query}")
    return ok


def fetch_symbol_blocking(query: str) -> bool:
    """Blocking wrapper for serverless / when live loop is not ready."""
    q = (query or "").strip()
    if not q:
        return False
    # Already cached?
    with _lock:
        rows = list(_state["markets"].values())
    for row in rows:
        if match_symbol(q, row):
            return True
    try:
        return bool(asyncio.run(_fetch_symbol_once_async(q)))
    except Exception as e:
        set_meta(live=False, status=f"ondemand error: {e}")
        print(f"[ondemand] {e}")
        return False


async def live_worker() -> None:
    from dotenv import load_dotenv
    from pyquotex.stable_api import Quotex

    load_dotenv(SCRIPT_DIR / ".env")
    email = (os.getenv("QUOTEX_EMAIL") or "").strip()
    password = (os.getenv("QUOTEX_PASSWORD") or "").strip()

    replace_markets({})
    set_meta(live=False, status="connecting Quotex for live 1m + payout")

    if not email or not password or email.startswith("your_"):
        set_meta(live=False, status="missing .env credentials — set QUOTEX_EMAIL / QUOTEX_PASSWORD")
        return

    client = Quotex(
        email=email,
        password=password,
        lang="en",
        host="market-qx.trade",
        root_path=quotex_root(),
    )
    client.debug_ws_enable = False

    check, msg = await connect_live(client, email, attempts=3)
    if not check:
        set_meta(live=False, status=f"connect failed: {msg}")
        return

    try:
        await client.get_instruments()
    except Exception as e:
        print(f"[instruments] {e}")

    _runtime["client"] = client
    _runtime["loop"] = asyncio.get_running_loop()

    set_meta(live=True, status="live — warming markets...")
    print("Connected — fetching candles...")

    warm = [
        "EURUSD_otc",
        "EURUSD",
        "NZDUSD_otc",
        "NZDCAD_otc",
        "NZDJPY_otc",
        "XAUUSD_otc",
        "BTCUSD_otc",
        "USDDZD_otc",
    ]
    for code in warm:
        label = _MARKET_BY_CODE.get(code)
        if not label:
            continue
        try:
            aliases = resolve_asset_candidates(code)
            await fetch_and_store(client, label, code, aliases=aliases)
            set_meta(live=True, status=f"live · loaded {code}")
        except Exception as e:
            print(f"[warm] {code}: {e}")
        await asyncio.sleep(FETCH_PAUSE)

    set_meta(live=True, status="live 1m OHLC + payout")
    sweep = 0
    while True:
        try:
            if not ws_up(client):
                set_meta(live=False, status="reconnecting...")
                check, msg = await connect_live(client, email, attempts=3)
                if not check:
                    set_meta(live=False, status=f"reconnect failed: {msg}")
                    await asyncio.sleep(5)
                    continue
                try:
                    await client.get_instruments()
                except Exception:
                    pass
                _runtime["client"] = client
                set_meta(live=True, status="live 1m OHLC + payout")

            if sweep % 5 == 0:
                try:
                    await client.get_instruments()
                except Exception:
                    pass

            with _priority_lock:
                pri = list(_priority)
                _priority.clear()

            order = []
            seen = set()
            for code in pri:
                label = _MARKET_BY_CODE.get(code, code)
                order.append((label, code))
                seen.add(code)
            for label, code in MARKETS:
                if code not in seen:
                    order.append((label, code))

            ok_n = 0
            for label, code in order:
                if not ws_up(client):
                    break
                try:
                    aliases = resolve_asset_candidates(code)
                    if await fetch_and_store(client, label, code, aliases=aliases):
                        ok_n += 1
                        set_meta(live=True, status=f"live · {ok_n} markets · last {code}")
                except Exception as e:
                    print(f"[sweep] {code}: {e}")
                await asyncio.sleep(FETCH_PAUSE)

            sweep += 1
            await asyncio.sleep(ROUND_SLEEP)
        except Exception as e:
            set_meta(live=False, status=f"loop error: {e}")
            print(f"[loop] {e}")
            await asyncio.sleep(5)


def start_live_thread() -> None:
    def runner():
        try:
            asyncio.run(live_worker())
        except Exception as e:
            set_meta(live=False, status=f"worker crashed: {e}")

    threading.Thread(target=runner, name="quotex-signal-feed", daemon=True).start()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:
        sys.stdout.write("[%s] %s\n" % (self.log_date_time_string(), fmt % args))

    def _json(self, code: int, obj) -> None:
        try:
            body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, OSError):
            # Browser refreshed / cancelled while we were fetching
            pass

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)
        symbol = (qs.get("symbol") or qs.get("asset") or [""])[0]
        try:
            history = int((qs.get("history") or ["0"])[0])
        except ValueError:
            history = 0
        history = max(0, min(history, HISTORY_KEEP))

        if path in ("/", "/live", "/data", "/api", "/signal"):
            if symbol:
                ensure_market_sync(symbol, timeout=30.0)
                # If still empty, one more pass after short wait (sweep may have it)
                payload = get_payload(symbol=symbol, history=history)
                if payload.get("count", 0) == 0:
                    time.sleep(0.4)
                    ensure_market_sync(symbol, timeout=20.0)
            self._json(200, get_payload(symbol=symbol, history=history))
            return

        self._json(
            404,
            {
                "ok": False,
                "error": "Use http://127.0.0.1:8787/?symbol=EURUSD_otc&history=100",
                "examples": [
                    "http://127.0.0.1:8787/?symbol=EURUSD_otc&history=100",
                    "http://127.0.0.1:8787/?symbol=NZDUSD_otc&history=30",
                ],
            },
        )


# Vercel docs: BaseHTTPRequestHandler entry must be lowercase `handler`
handler = Handler


def main() -> None:
    global HOST, PORT

    from dotenv import load_dotenv

    load_dotenv(SCRIPT_DIR / ".env")
    HOST = (os.getenv("HOST") or os.getenv("BIND_HOST") or "0.0.0.0").strip() or "0.0.0.0"
    PORT = int(os.getenv("PORT") or os.getenv("VIEWER_PORT") or "8787")

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    replace_markets({})
    set_meta(live=False, status="starting")

    # Mongo: qxqueen.market_live (compact upserts)
    try:
        from mongo_store import init_mongo, status as mongo_status

        init_mongo()
        print(f"  Mongo: {mongo_status()}")
    except Exception as e:
        print(f"  Mongo: skipped ({e})")

    start_live_thread()

    display_host = "127.0.0.1" if HOST in ("0.0.0.0", "::") else HOST
    url = f"http://{display_host}:{PORT}/"
    demo = f"{url}?symbol=NZDUSD_otc&history=30"
    server = ThreadingHTTPServer((HOST, PORT), Handler)

    print("=" * 60)
    print("  QUOTEX SIGNAL-BOT FEED  (1m OHLC + payout)")
    print("=" * 60)
    print(f"  bind: {HOST}:{PORT}")
    print(f"  local: {demo}")
    print("  One market at a time via ?symbol=ASSET")
    print("  Compact bars: date/time/OHLC/direction/volume/payout")
    print("  Press Ctrl+C to stop")
    print("=" * 60)

    open_browser = (os.getenv("OPEN_BROWSER") or "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    cloud = any(
        os.getenv(k)
        for k in (
            "RAILWAY_ENVIRONMENT",
            "RENDER",
            "FLY_APP_NAME",
            "K_SERVICE",
        )
    )
    if open_browser or (not cloud and HOST in ("127.0.0.1", "localhost")):
        threading.Timer(0.8, lambda: webbrowser.open(demo)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
