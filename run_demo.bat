@echo off
cd /d "%~dp0"
where python >nul 2>nul
if %ERRORLEVEL% EQU 0 (
    python demo_server.py
) else (
    where py >nul 2>nul
    if %ERRORLEVEL% EQU 0 (
        py -3 demo_server.py
    ) else (
        echo [Loi] Khong tim thay Python 3. Vui long cai dat Python 3.10+ va thu lai.
        pause
        exit /b 1
    )
)
if %ERRORLEVEL% NEQ 0 pause
