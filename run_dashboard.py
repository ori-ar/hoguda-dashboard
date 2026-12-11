"""
호구다 대시보드 감독 실행기 (자동 재시작 + 업데이트 실패 시 자동 되돌리기)

사용법 (start_dashboard.bat 안의 'python dashboard.py' 줄을 아래로 바꾸세요):
    python run_dashboard.py

하는 일
    - dashboard.py를 자식 프로세스로 실행하고, 꺼지면 다시 켭니다.
    - 화면의 '업데이트'/'되돌리기' 버튼이 서버를 끄면(종료 코드 75) 바로 다시 켭니다.
    - 업데이트 직후 새 코드가 90초 안에 오류로 꺼지면, 업데이트 직전 백업으로 자동 복구한 뒤 다시 켭니다.
    - Ctrl+C로 이 창을 끄면 대시보드도 같이 꺼집니다 (정상 종료).

이 파일은 업데이트 버튼의 대상이 아닙니다 (바꿀 일이 생기면 직접 복사).
"""

import json
import os
import shutil
import subprocess
import sys
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RESTART_EXIT_CODE = 75
HEALTHY_SECONDS = 90          # 업데이트 후 이 시간 이상 살아 있으면 '정상 켜짐'으로 판단
PENDING_FILE = os.path.join(BASE_DIR, "update_pending.json")
LAST_ERROR_FILE = os.path.join(BASE_DIR, "update_last_error.json")


def log(msg):
    print(f"[감독 {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def read_json(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def remove_quietly(path):
    try:
        os.remove(path)
    except OSError:
        pass


def auto_rollback(pending, exit_code):
    """업데이트 직후 켜지지 못한 경우: 백업으로 복구. 성공하면 True."""
    backup = pending.get("backup", "")
    try:
        from updater import restore_backup_dir  # 늦게 불러옴 - 이 파일은 updater가 깨져도 실행되게
        restore_backup_dir(BASE_DIR, backup)
        shutil.rmtree(backup, ignore_errors=True)   # 이미 쓴 백업은 정리
    except Exception as e:
        log(f"자동 되돌리기 실패: {type(e).__name__}: {e}")
        return False
    try:
        with open(LAST_ERROR_FILE, "w", encoding="utf-8") as f:
            json.dump({"at": time.strftime("%Y-%m-%dT%H:%M:%S+09:00"), "sha": pending.get("sha", ""),
                       "exit_code": exit_code}, f, ensure_ascii=False)
    except OSError:
        pass
    return True


def main():
    env = dict(os.environ)
    env["HOGUDA_SUPERVISED"] = "1"
    quick_failures = 0
    child = None
    try:
        while True:
            log("대시보드를 켭니다 (dashboard.py)")
            started = time.time()
            child = subprocess.Popen([sys.executable, "-u", "dashboard.py"], cwd=BASE_DIR, env=env)
            marked_healthy = False
            while child.poll() is None:
                time.sleep(1)
                if not marked_healthy and time.time() - started >= HEALTHY_SECONDS:
                    marked_healthy = True
                    if os.path.exists(PENDING_FILE):
                        remove_quietly(PENDING_FILE)
                        log("새 버전이 정상적으로 켜져 업데이트를 확정했습니다")
            code = child.returncode
            alive = time.time() - started

            if code == RESTART_EXIT_CODE:
                log("재시작 요청을 받아 다시 켭니다")
                quick_failures = 0
                time.sleep(1)
                continue
            if code == 0:
                log("대시보드가 정상 종료되어 감독 실행기도 종료합니다")
                return 0

            pending = read_json(PENDING_FILE)
            if pending and alive < HEALTHY_SECONDS:
                log(f"업데이트 직후 {alive:.0f}초 만에 꺼졌습니다 (종료 코드 {code}). 이전 버전으로 자동 복구합니다")
                ok = auto_rollback(pending, code)
                remove_quietly(PENDING_FILE)
                log("이전 버전으로 복구했습니다" if ok else "복구에 실패했습니다. 수동 확인이 필요합니다")
                time.sleep(2)
                continue

            quick_failures = quick_failures + 1 if alive < 60 else 0
            delay = min(30, 3 * (2 ** min(quick_failures, 4)))
            log(f"예기치 않게 꺼졌습니다 (종료 코드 {code}). {delay}초 뒤 다시 켭니다")
            time.sleep(delay)
    except KeyboardInterrupt:
        log("Ctrl+C - 종료합니다")
        if child is not None and child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
        return 0


if __name__ == "__main__":
    sys.exit(main())
