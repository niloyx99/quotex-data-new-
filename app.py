"""
Vercel ASGI entrypoint (FastAPI).
Local long-running server remains: python view_data.py
"""

from __future__ import annotations

import os
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(SCRIPT_DIR / ".env")

_worker_started = False
_worker_lock = threading.Lock()


def _boot_once() -> None:
    global _worker_started
    with _worker_lock:
        if _worker_started:
            return
        _worker_started = True
        try:
            from mongo_store import init_mongo

            init_mongo()
        except Exception:
            pass
        try:
            from view_data import DATA_DIR, replace_markets, set_meta, start_live_thread

            DATA_DIR.mkdir(parents=True, exist_ok=True)
            replace_markets({})
            set_meta(live=False, status="starting (vercel)")
            start_live_thread()
        except Exception as e:
            print(f"[app] worker start failed: {e}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    _boot_once()
    yield


app = FastAPI(title="Quotex Signal Feed", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
@app.get("/live")
@app.get("/data")
@app.get("/api")
@app.get("/signal")
def live_feed(
    symbol: str = Query("", alias="symbol"),
    asset: str = Query("", alias="asset"),
    history: int = Query(0, ge=0, le=360),
):
    _boot_once()
    from view_data import HISTORY_KEEP, ensure_market_sync, get_payload
    import time

    sym = (symbol or asset or "").strip()
    hist = max(0, min(int(history or 0), HISTORY_KEEP))

    if sym:
        ensure_market_sync(sym, timeout=25.0)
        payload = get_payload(symbol=sym, history=hist)
        if payload.get("count", 0) == 0:
            time.sleep(0.4)
            ensure_market_sync(sym, timeout=15.0)
            payload = get_payload(symbol=sym, history=hist)
        return JSONResponse(payload)

    return JSONResponse(get_payload(symbol="", history=hist))


@app.get("/health")
def health():
    _boot_once()
    from view_data import get_payload

    p = get_payload(symbol="", history=0)
    return {
        "ok": True,
        "live": p.get("live"),
        "status": p.get("status"),
        "platform": "vercel" if os.getenv("VERCEL") else "local",
    }
