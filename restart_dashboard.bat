@echo off
chcp 65001 >nul
REM 대시보드(dashboard.py)를 재시작합니다.
REM 3000번 포트를 쓰고 있는 기존 프로세스를 찾아서 종료한 뒤, 다시 시작합니다.
REM 어느 창에서 켜져있었는지 몰라도 PID 기준으로 종료하기 때문에 상관없습니다.

REM [백그라운드 실행으로 등록되어 있으면] 작업 스케줄러 방식으로 재시작하고 끝냅니다.
schtasks /Query /TN HogudaDashboard >nul 2>&1
if not errorlevel 1 (
    echo 백그라운드 실행으로 등록되어 있어요. 그 방식으로 재시작합니다...
    powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0server_background.ps1" -Action Restart
    exit /b 0
)

REM 감독 실행기(run_dashboard.py)가 켜져 있으면 먼저 끕니다. (안 끄면 아래에서 서버를 종료해도 감독 실행기가 다시 켜서 겹칠 수 있음)
powershell -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like '*run_dashboard.py*' -and $_.ProcessId -ne $PID } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }"

echo 3000번 포트를 사용 중인 프로세스를 확인합니다...

set FOUND=0
for /f "tokens=5" %%P in ('netstat -ano ^| findstr :3000 ^| findstr LISTENING') do (
    echo 기존 프로세스(PID %%P)를 종료합니다...
    taskkill /F /PID %%P
    set FOUND=1
)

if "%FOUND%"=="0" (
    echo 실행 중인 프로세스가 없습니다. 바로 새로 시작합니다.
)

REM 프로세스가 완전히 정리될 시간을 잠깐 둡니다.
timeout /t 2 /nobreak >nul

cd /d C:\projects\naver-commerce-dashboard
call venv\Scripts\activate.bat

echo 대시보드를 다시 시작합니다... (종료하려면 이 창에서 Ctrl+C)
python run_dashboard.py
