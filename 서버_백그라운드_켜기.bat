@echo off
chcp 65001 >nul
REM 대시보드 서버를 창 없이 백그라운드로 상시 실행 (설치/등록)
REM 같은 폴더의 server_background.ps1 을 실행합니다. 관리자 권한 창이 뜨면 "예"를 눌러 주세요.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0server_background.ps1" -Action Install
if errorlevel 1 pause
