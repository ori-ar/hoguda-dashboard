@echo off
REM Windows 작업 스케줄러가 이 배치파일을 실행합니다.
REM 프로젝트 폴더 경로가 다르면 아래 cd 경로를 실제 경로로 바꿔주세요.
REM 로그 파일(sync_log.txt)은 sync_orders.py 내부에서 자동 로테이션 관리하므로
REM 여기서 별도로 >> 리다이렉션하지 않습니다 (중복 기록/무한 증가 방지).

cd /d C:\projects\naver-commerce-dashboard
call venv\Scripts\activate.bat
python sync_orders.py
