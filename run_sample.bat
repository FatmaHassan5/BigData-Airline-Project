@echo off
setlocal
cd /d "%~dp0"
if not exist "scripts\run_member3.py" goto notroot

python scripts\run_member3.py --mode sample
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" echo.
if not "%RC%"=="0" echo The run FAILED (exit code %RC%). See the messages above and the newest file in logs\.
if not defined NOPAUSE pause
endlocal & exit /b %RC%

:notroot
echo.
echo ERROR: scripts\run_member3.py was not found next to this launcher.
echo Extract the whole project folder first, then run this file from the project root.
echo (Running a .bat from inside a ZIP copies only that file to a temporary folder.)
if not defined NOPAUSE pause
endlocal & exit /b 2
