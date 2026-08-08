@echo off
cd /d "%~dp0"
echo.
echo Installing / updating Python packages...
python -m pip install -r requirements.txt
echo.
echo Starting Quotex data downloader...
python download_data.py
pause
