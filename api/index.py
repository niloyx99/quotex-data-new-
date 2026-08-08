"""Fallback Vercel serverless function (BaseHTTPRequestHandler)."""

from __future__ import annotations

import json
import sys
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


class handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:
        return

    def do_GET(self) -> None:
        try:
            from dotenv import load_dotenv

            load_dotenv(ROOT / ".env")
        except Exception:
            pass

        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)
        symbol = (qs.get("symbol") or qs.get("asset") or [""])[0]
        try:
            history = int((qs.get("history") or ["0"])[0])
        except ValueError:
            history = 0

        try:
            from app import _boot_once
            from view_data import HISTORY_KEEP, ensure_market_sync, get_payload

            _boot_once()
            history = max(0, min(history, HISTORY_KEEP))
            if symbol:
                ensure_market_sync(symbol, timeout=20.0)
            payload = get_payload(symbol=symbol, history=history)
        except Exception as e:
            payload = {"ok": False, "error": str(e), "live": False}

        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)
