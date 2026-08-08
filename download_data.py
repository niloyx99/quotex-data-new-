"""
Universal Quotex Historical Data Downloader
===========================================
Automatically downloads historical candles for ALL configured markets.

Setup:
    1. Open .env and set QUOTEX_EMAIL + QUOTEX_PASSWORD
    2. Optional: FETCH_DAYS=7  TIMEFRAME=1m
    3. python download_data.py
       (or double-click run-download.bat)
"""

from __future__ import annotations

import os
import sys
import time
import asyncio
import csv
import logging
import re
from datetime import datetime, timedelta
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
os.chdir(SCRIPT_DIR)
sys.path.insert(0, str(SCRIPT_DIR))

try:
    from dotenv import load_dotenv
except ImportError:
    print("ERROR: python-dotenv is not installed.")
    print("  Run:  pip install -r requirements.txt")
    sys.exit(1)

ENV_PATH = SCRIPT_DIR / ".env"
ENV_EXAMPLE = SCRIPT_DIR / ".env.example"

if not ENV_PATH.exists():
    if ENV_EXAMPLE.exists():
        ENV_PATH.write_text(ENV_EXAMPLE.read_text(encoding="utf-8"), encoding="utf-8")
    else:
        ENV_PATH.write_text(
            "QUOTEX_EMAIL=your_email@example.com\n"
            "QUOTEX_PASSWORD=your_password_here\n"
            "FETCH_DAYS=7\n"
            "TIMEFRAME=1m\n",
            encoding="utf-8",
        )
    print(f"Created {ENV_PATH} — fill credentials, then run again.")
    sys.exit(1)

load_dotenv(ENV_PATH)

try:
    from pyquotex.stable_api import Quotex
except ImportError as e:
    print(f"ERROR: Cannot import pyquotex ({e})")
    print("  Run:  pip install -r requirements.txt")
    sys.exit(1)

logging.basicConfig(level=logging.WARNING)

EMAIL = (os.getenv("QUOTEX_EMAIL") or "").strip()
PASSWORD = (os.getenv("QUOTEX_PASSWORD") or "").strip()

PLACEHOLDER_EMAILS = {"", "your_email@example.com", "email@example.com"}
PLACEHOLDER_PASSWORDS = {"", "your_password_here", "password"}

if EMAIL in PLACEHOLDER_EMAILS or PASSWORD in PLACEHOLDER_PASSWORDS:
    print("ERROR: Quotex credentials are missing or still placeholders.")
    print(f"  Edit: {ENV_PATH}")
    sys.exit(1)

# Display name -> Quotex asset code (shared list)
from markets import MARKETS


def parse_timeframe(value: str) -> int:
    """Accept 60, 1m, 5m, 15m, 1h, etc. -> seconds."""
    raw = (value or "1m").strip().lower()
    if raw.isdigit():
        return int(raw)

    match = re.fullmatch(r"(\d+)\s*([smh])", raw)
    if not match:
        raise ValueError(f"Invalid timeframe: {value!r} (use 60 / 1m / 5m / 1h)")

    amount = int(match.group(1))
    unit = match.group(2)
    if unit == "s":
        return amount
    if unit == "m":
        return amount * 60
    if unit == "h":
        return amount * 3600
    raise ValueError(f"Invalid timeframe unit: {value!r}")


def print_progress(fetched_seconds, total_seconds, candle_count, start_ts):
    pct = min(fetched_seconds / total_seconds, 1.0) if total_seconds > 0 else 0
    bar_len = 30
    filled = int(bar_len * pct)
    bar = "#" * filled + "-" * (bar_len - filled)

    elapsed = time.time() - start_ts
    if pct > 0.01:
        eta_secs = (elapsed / pct) * (1 - pct)
        eta_str = str(timedelta(seconds=int(eta_secs)))
    else:
        eta_str = "..."

    print(
        f"\r    [{bar}] {pct * 100:5.1f}%  "
        f"{candle_count:,} candles  "
        f"{elapsed:.0f}s  ETA {eta_str}   ",
        end="",
        flush=True,
    )


def save_candles_csv(all_candles, csv_path: Path):
    skipped = 0
    written = 0
    with open(csv_path, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["timestamp", "datetime", "open", "high", "low", "close", "ticks"])
        for c in all_candles:
            op = c.get("open")
            hi = c.get("high")
            lo = c.get("low")
            cl = c.get("close")
            if None in (op, hi, lo, cl):
                skipped += 1
                continue
            dt_str = datetime.fromtimestamp(c["time"]).strftime("%Y-%m-%d %H:%M:%S")
            writer.writerow([c["time"], dt_str, op, hi, lo, cl, c.get("ticks", 0)])
            written += 1
    return written, skipped


async def fetch_one_market(client, label: str, asset_code: str, period: int, days: float, data_dir: Path):
    duration_seconds = int(86400 * days)
    print(f"\n>>> {label}  [{asset_code}]")

    try:
        asset_name, asset_data = await client.get_available_asset(asset_code, force_open=True)
    except Exception as e:
        print(f"    SKIP — asset lookup failed: {e}")
        return False, str(e)

    try:
        is_open = bool(asset_data[2]) if asset_data and len(asset_data) > 2 else True
    except Exception:
        is_open = True

    if not is_open:
        print("    Note: market currently closed — still fetching history...")

    start_time = time.time()

    def on_progress(fetched_secs, total_secs, count):
        print_progress(fetched_secs, total_secs, count, start_time)

    try:
        all_candles = await client.get_candles_deep(
            asset_name,
            duration_seconds,
            period,
            progress_callback=on_progress,
        )
    except Exception as e:
        print(f"\n    SKIP — fetch error: {e}")
        return False, str(e)

    print()

    if not all_candles:
        print("    SKIP — no candles returned")
        return False, "no candles"

    safe_name = str(asset_name).replace("/", "_").replace("\\", "_")
    csv_path = data_dir / f"{safe_name}_{period}s_{days}days.csv"
    written, skipped = save_candles_csv(all_candles, csv_path)
    elapsed = time.time() - start_time
    print(f"    OK — saved {written:,} candles ({elapsed:.1f}s) -> {csv_path.name}")
    if skipped:
        print(f"    skipped incomplete: {skipped:,}")
    return True, csv_path.name


async def main():
    try:
        period = parse_timeframe(os.getenv("TIMEFRAME", "1m"))
    except ValueError as e:
        print(f"ERROR: {e}")
        return

    try:
        days = float(os.getenv("FETCH_DAYS", "7"))
    except ValueError:
        print("ERROR: FETCH_DAYS must be a number (e.g. 7)")
        return

    if period <= 0 or days <= 0:
        print("ERROR: TIMEFRAME / FETCH_DAYS must be > 0")
        return

    data_dir = SCRIPT_DIR / "data"
    data_dir.mkdir(exist_ok=True)

    print("\n=======================================================")
    print("QUOTEX AUTO MARKET DATA DOWNLOADER")
    print("=======================================================")
    print(f"Account:   {EMAIL}")
    print(f"Markets:   {len(MARKETS)}")
    print(f"Timeframe: {period}s ({os.getenv('TIMEFRAME', '1m')})")
    print(f"Days:      {days}")
    print(f"Output:    {data_dir}")
    print("=======================================================")

    print("\nConnecting to Quotex...")
    client = Quotex(
        email=EMAIL,
        password=PASSWORD,
        lang="en",
        host="market-qx.trade",
        root_path=str(SCRIPT_DIR),
    )
    client.debug_ws_enable = False

    try:
        check, msg = await client.connect()
    except Exception as e:
        print(f"Connection ERROR: {e}")
        return

    if not check:
        print(f"Connection FAILED: {msg}")
        print("  Check .env credentials / internet. Email PIN may be required.")
        return

    print("Connected. Starting automatic download for all markets...\n")

    ok_list = []
    fail_list = []

    for i, (label, code) in enumerate(MARKETS, start=1):
        print(f"[{i}/{len(MARKETS)}] {label}")
        success, info = await fetch_one_market(client, label, code, period, days, data_dir)
        if success:
            ok_list.append(label)
        else:
            fail_list.append((label, info))
        # small pause between markets to reduce broker rate-limit risk
        await asyncio.sleep(1.0)

    await client.close()

    print("\n=======================================================")
    print("DOWNLOAD SUMMARY")
    print("=======================================================")
    print(f"Success: {len(ok_list)}/{len(MARKETS)}")
    print(f"Failed:  {len(fail_list)}/{len(MARKETS)}")
    if fail_list:
        print("\nFailed markets:")
        for label, reason in fail_list:
            print(f"  - {label}: {reason}")
    print(f"\nCSV files folder: {data_dir}")
    print("=======================================================\n")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nCancelled by user.")
