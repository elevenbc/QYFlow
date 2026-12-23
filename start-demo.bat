@echo off
setlocal
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start-demo.ps1" %*
if errorlevel 1 (
    echo.
    echo QYFlow demo failed to start. See error message above.
    pause
    exit /b 1
)
endlocal
