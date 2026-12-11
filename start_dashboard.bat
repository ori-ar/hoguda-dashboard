@echo off
REM 대시보드(dashboard.py)를 구동합니다.
REM 프로젝트 폴더 경로가 다르면 아래 cd 경로를 실제 경로로 바꿔주세요.

cd /d C:\projects\naver-commerce-dashboard
call venv\Scripts\activate.bat

echo 대시보드를 시작합니다... (종료하려면 이 창에서 Ctrl+C)
REM 감독 실행기로 켭니다: 꺼지면 다시 켜고, 화면의 업데이트 버튼이 서버를 자동 재시작합니다.
python run_dashboard.py
