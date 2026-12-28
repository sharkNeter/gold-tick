@echo off
setlocal enabledelayedexpansion
chcp 65001 >nul

echo ============================================
echo   GoldTick - Stop
echo ============================================
echo.

set "FOUND=0"
for %%P in (8899 8900 8901 8902 8903 8904 8905 8906 8907 8908 8909 8910 8911 8912 8913 8914 8915 8916 8917 8918) do (
    for /f "tokens=5" %%A in ('netstat -ano -p tcp ^| findstr /R /C:":%%P .*LISTENING"') do (
        set "SVPID=%%A"
        tasklist /FI "PID eq !SVPID!" /NH 2>nul | findstr /I "python" >nul
        if not errorlevel 1 (
            taskkill /PID !SVPID! /F >nul 2>&1
            if not errorlevel 1 (
                echo   [OK] Stopped PID !SVPID!
                set "FOUND=1"
            )
        )
    )
)

if "!FOUND!"=="0" (
    echo   [!] No running GoldTick service found
) else (
    echo.
    echo   [OK] Service stopped
)
echo.
pause
