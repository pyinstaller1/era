@echo off
cls

cd /d "%~dp0"

:: PostgreSQL 서버 시작
..\PostgreSQL\17\bin\pg_ctl.exe start -D ..\PostgreSQL\17\data -l ..\PostgreSQL\17\start.log

:: 웹서버 시작
python -m uvicorn main:app --reload

pause