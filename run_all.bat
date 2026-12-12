@echo off
setlocal
cd /d "%~dp0"

echo [1/3] Self-test (synthetic data only)
python scripts\member3_selftest.py
if errorlevel 1 goto fail

echo [2/3] Sample mode
python scripts\run_member3.py --mode sample
if errorlevel 1 goto fail

echo [3/3] Full mode
python scripts\run_member3.py --mode full
if errorlevel 1 goto fail

echo.
echo ALL STEPS COMPLETED SUCCESSFULLY.
if not defined NOPAUSE pause
endlocal & exit /b 0

:fail
set "RC=%ERRORLEVEL%"
if "%RC%"=="0" set "RC=1"
echo.
echo A STEP FAILED (exit code %RC%). Later steps were NOT run. See the messages above and the newest file in logs\.
if not defined NOPAUSE pause
endlocal & exit /b %RC%
