@echo off
setlocal
python -X utf8 "%~dp0scripts\debug_ui.py"
set "result=%errorlevel%"
if not "%result%"=="0" pause
exit /b %result%
