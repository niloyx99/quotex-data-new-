@echo off
cd /d "%~dp0"

echo Stopping old server on port 8787...
for /f "tokens=5" %%a in ('netstat -ano ^| findstr ":8787" ^| findstr "LISTENING"') do (
  taskkill /F /PID %%a >nul 2>&1
)

echo.
echo Quotex Signal-Bot Feed (compact 1m OHLC)
echo   http://127.0.0.1:8787/?symbol=NZDUSD_otc^&history=30
echo.
python view_data.py
pause
