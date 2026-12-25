@echo off
cls

cd /d "%~dp0"

:: PostgreSQL 18 서버 시작
..\PostgreSQL\18\bin\pg_ctl.exe start -D ..\PostgreSQL\18\data -l ..\PostgreSQL\18\start.log

:: 웹서버 시작
python -m uvicorn main:app --no-access-log

pause