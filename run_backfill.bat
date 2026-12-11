@echo off
REM Windows 작업 스케줄러가 매일 새벽에 이 배치파일을 실행합니다.
REM 프로젝트 폴더 경로가 다르면 아래 cd 경로를 실제 경로로 바꿔주세요.

cd /d C:\projects\naver-commerce-dashboard
call venv\Scripts\activate.bat
python backfill_historical.py >> backfill_log.txt 2>&1
