"""
Vercel / FastAPI entrypoint — `app` must exist at import time.
On Vercel: per-request Quotex fetch (background worker cannot stay live).
Local: background live_worker + ensure_market_sync.
"""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

app = FastAPI(title="Quotex Signal Feed")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

_worker_started = False
_worker_lock = threading.Lock()
SCRIPT_DIR = Path(__file__).resolve().parent


def _is_vercel() -> bool:
    return bool(os.getenv("VERCEL") or os.getenv("VERCEL_ENV"))


def _boot_once() -> None:
    global _worker_started
    with _worker_lock:
        if _worker_started:
            return
        _worker_started = True
        try:
            from dotenv import load_dotenv

            load_dotenv(SCRIPT_DIR / ".env")
        except Exception:
            pass
        try:
            from mongo_store import init_mongo

            init_mongo()
        except Exception:
            pass

        # Background live loop only off-Vercel (Railway/VPS/local)
        if _is_vercel():
            try:
                from view_data import DATA_DIR, replace_markets, set_meta

                DATA_DIR.mkdir(parents=True, exist_ok=True)
                replace_markets({})
                set_meta(live=False, status="vercel ondemand mode")
            except Exception as e:
                print(f"[app] init failed: {e}")
            return

        try:
            from view_data import DATA_DIR, replace_markets, set_meta, start_live_thread

            DATA_DIR.mkdir(parents=True, exist_ok=True)
            replace_markets({})
            set_meta(live=False, status="starting")
            start_live_thread()
        except Exception as e:
            print(f"[app] worker start failed: {e}")


def _runtime_ready() -> bool:
    try:
        from view_data import _runtime

        return bool(_runtime.get("client") and _runtime.get("loop"))
    except Exception:
        return False


@app.get("/")
@app.get("/live")
@app.get("/data")
@app.get("/api")
@app.get("/signal")
def live_feed(
    symbol: str = Query(""),
    asset: str = Query(""),
    history: int = Query(0, ge=0, le=360),
):
    _boot_once()
    from view_data import (
        HISTORY_KEEP,
        ensure_market_sync,
        fetch_symbol_blocking,
        get_payload,
    )

    sym = (symbol or asset or "").strip()
    hist = max(0, min(int(history or 0), HISTORY_KEEP))
    if hist <= 0:
        hist = 30

    if not sym:
        # Default symbol so bare URL still returns candles (helps QX backend + browser checks)
        sym = "EURUSD_otc"

    # Prefer shared live loop when ready; otherwise blocking ondemand connect
    if _is_vercel() or not _runtime_ready():
        fetch_symbol_blocking(sym)
    else:
        ensure_market_sync(sym, timeout=25.0)
        payload = get_payload(symbol=sym, history=hist)
        if payload.get("count", 0) == 0:
            time.sleep(0.4)
            ensure_market_sync(sym, timeout=15.0)
            if get_payload(symbol=sym, history=hist).get("count", 0) == 0:
                fetch_symbol_blocking(sym)

    return JSONResponse(get_payload(symbol=sym, history=hist))


@app.get("/health")
def health():
    _boot_once()
    try:
        from view_data import get_payload

        p = get_payload(symbol="", history=0)
        return {
            "ok": True,
            "live": p.get("live"),
            "status": p.get("status"),
            "platform": "vercel" if _is_vercel() else "local",
            "mode": "ondemand" if _is_vercel() else "live-worker",
        }
    except Exception as e:
        return {"ok": True, "live": False, "status": str(e), "platform": "vercel"}
