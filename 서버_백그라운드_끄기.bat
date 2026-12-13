@echo off
chcp 65001 >nul
REM 백그라운드 실행 해제 + 서버 끄기 (이후 start_dashboard.bat 으로 예전처럼 실행 가능)
REM 같은 폴더의 server_background.ps1 을 실행합니다. 관리자 권한 창이 뜨면 "예"를 눌러 주세요.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0server_background.ps1" -Action Uninstall
if errorlevel 1 pause
