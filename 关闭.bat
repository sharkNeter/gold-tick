@echo off
setlocal
set "MONITOR_DIR=%~dp0"

echo ============================================
echo   Gold Price Monitor - Stop
echo ============================================
echo.

powershell -NoProfile -ExecutionPolicy Bypass -Command "$dir=($env:MONITOR_DIR -replace '/','\').TrimEnd('\'); $needle=$dir+'\server.py'; $found=@(); $all=@(Get-CimInstance Win32_Process | Where-Object { $_.Name -match '^(python|pythonw|py)[0-9]*\.exe$' }); foreach($p in $all){ $cl=$p.CommandLine; if(-not $cl){continue}; $norm=($cl -replace '/','\'); if($norm.Contains($needle)){$found+=$p; continue}; if($norm -match 'server\.py'){ $listen=@(Get-NetTCPConnection -OwningProcess $p.ProcessId -State Listen -ErrorAction SilentlyContinue | Where-Object { $_.LocalPort -ge 8899 -and $_.LocalPort -le 8918 }); if($listen.Count -gt 0){$found+=$p} } }; if($found.Count -eq 0){ Write-Host '[!] No running gold-price service found' } else { foreach($p in $found){ Write-Host ('  Stopping PID '+$p.ProcessId+' ('+$p.Name+')'); Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }; Write-Host '[OK] Service stopped' }"

echo.
pause
