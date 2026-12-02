@echo off
REM Twisto DataOps - flux mobilites (Planificateur de tâches Windows)
REM Variables requises : TWISTO_DB_DSN ; optionnelles : TEAMS_WEBHOOK_URL, SMTP_PASSWORD, EXPORT_DIR
cd /d %~dp0..
if not exist logs mkdir logs
call .venv\Scripts\activate.bat
set PYTHONPATH=src
if "%EXPORT_DIR%"=="" set EXPORT_DIR=data\lake\validations_inbox
python -m twisto_dataops.pipeline gbfs >> logs\scheduler.log 2>&1
if errorlevel 1 exit /b 1
python -m twisto_dataops.pipeline opendata --only parkings_relais >> logs\scheduler.log 2>&1
if errorlevel 1 exit /b 1
exit /b 0
