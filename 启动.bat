@echo off
setlocal
chcp 65001 >nul
cd /d "%~dp0"

echo ============================================
echo   GoldTick - Gold Price Monitor
echo   Page will open automatically.
echo   Keep this window open (hourly job runs here).
echo ============================================
echo.

set "PY=py -3"
%PY% --version >nul 2>&1
if errorlevel 1 set "PY=python"
%PY% --version >nul 2>&1
if errorlevel 1 set "PY=python3"
%PY% --version >nul 2>&1
if errorlevel 1 goto :nopython

%PY% server.py
if errorlevel 1 (
    echo.
    echo [!] Service exited with an error. See data\server.log
    pause
    exit /b 1
)
exit /b 0

:nopython
echo [!] Python 3 not found. Please install Python 3 and check "Add to PATH".
pause
exit /b 1
