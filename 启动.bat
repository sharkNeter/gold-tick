@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo ============================================
echo   Gold Price Monitor  /  金价监控
echo   Page will open automatically
echo   Keep this window open (hourly job runs here)
echo ============================================
echo.
python server.py
if errorlevel 1 (
  echo.
  echo [!] Python not found or failed. Please install Python 3 and retry.
  pause
)
