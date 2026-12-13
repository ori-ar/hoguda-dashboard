@echo off
chcp 65001 >nul
REM 대시보드(dashboard.py)를 구동합니다.
REM 프로젝트 폴더 경로가 다르면 아래 cd 경로를 실제 경로로 바꿔주세요.

cd /d C:\projects\naver-commerce-dashboard

REM 이미 3000번 포트로 서버가 켜져 있으면(백그라운드 실행 포함) 중복으로 켜지 않습니다.
netstat -ano | findstr :3000 | findstr LISTENING >nul
if not errorlevel 1 (
    echo 이미 대시보드 서버가 켜져 있어요. ^(3000번 포트 사용 중^)
    echo 백그라운드로 돌고 있다면 이 창은 필요 없습니다. 상태 확인: 서버_상태_확인.bat
    echo 예전 방식으로 바꾸고 싶다면 서버_백그라운드_끄기.bat 를 먼저 실행하세요.
    pause
    exit /b 0
)

call venv\Scripts\activate.bat

echo 대시보드를 시작합니다... (종료하려면 이 창에서 Ctrl+C)
REM 감독 실행기로 켭니다: 꺼지면 다시 켜고, 화면의 업데이트 버튼이 서버를 자동 재시작합니다.
python run_dashboard.py
