"""
호구다 대시보드 감독 실행기 (자동 재시작 + 업데이트 실패 시 자동 되돌리기 + 창 없이 실행)

사용법
    python run_dashboard.py                 # 평소 방식: 이 창에 로그가 보이고, 창을 닫으면 서버도 꺼집니다.
    pythonw run_dashboard.py --background   # 창 없이 실행: 로그는 logs\\dashboard.log 파일에 쌓입니다.
                                            # (보통은 server_background.ps1 / 서버_백그라운드_켜기.bat 이 이 방식으로 등록해 줍니다)

하는 일
    - dashboard.py를 자식 프로세스로 실행하고, 꺼지면 다시 켭니다.
    - 화면의 '업데이트'/'되돌리기' 버튼이 서버를 끄면(종료 코드 75) 바로 다시 켭니다.
    - 업데이트 직후 새 코드가 90초 안에 오류로 꺼지면, 업데이트 직전 백업으로 자동 복구한 뒤 다시 켭니다.
    - 시작할 때 3000번 포트를 이미 다른 서버가 쓰고 있으면 중복으로 켜지 않고 종료합니다(종료 코드 2).
    - Ctrl+C로 이 창을 끄면 대시보드도 같이 꺼집니다 (정상 종료).

창 없이 실행(--background 또는 pythonw로 실행)할 때
    - 감독 실행기와 서버의 출력을 모두 logs\\dashboard.log 에 기록합니다. (5MB마다 새 파일, 5개까지 보관)
    - 서버는 창이 뜨지 않는 상태로 켭니다.

이 파일은 업데이트 버튼의 대상이 아닙니다 (바꿀 일이 생기면 직접 복사).
"""

import json
import logging
import logging.handlers
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RESTART_EXIT_CODE = 75
PORT_BUSY_EXIT_CODE = 2       # 이미 켜져 있어서 중복 실행을 막고 종료할 때의 종료 코드
HEALTHY_SECONDS = 90          # 업데이트 후 이 시간 이상 살아 있으면 '정상 켜짐'으로 판단
SERVER_PORT = 3000            # dashboard.py가 쓰는 포트 (바꾸면 dashboard.py와 같이 바꿀 것)
PORT_WAIT_SECONDS = int(os.environ.get("HOGUDA_PORT_WAIT", "10"))
PENDING_FILE = os.path.join(BASE_DIR, "update_pending.json")
LAST_ERROR_FILE = os.path.join(BASE_DIR, "update_last_error.json")

LOG_DIR = os.path.join(BASE_DIR, "logs")
LOG_FILE = os.path.join(LOG_DIR, "dashboard.log")
LOG_MAX_BYTES = int(os.environ.get("HOGUDA_LOG_MAX_BYTES", str(5 * 1024 * 1024)))
LOG_BACKUPS = 5

# 창 없이 실행하는 경우: --background 로 켰거나, pythonw처럼 화면 출력이 아예 없는 상태(sys.stdout이 None)
BACKGROUND = ("--background" in sys.argv[1:]) or sys.stdout is None or sys.stderr is None
_file_logger = None


def setup_file_logger():
    """창 없이 실행할 때 쓰는 로그 파일(크기가 차면 자동으로 새 파일로 넘김)."""
    global _file_logger
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        handler = logging.handlers.RotatingFileHandler(
            LOG_FILE, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUPS, encoding="utf-8"
        )
        handler.setFormatter(logging.Formatter("%(asctime)s %(message)s", "%Y-%m-%d %H:%M:%S"))
        lg = logging.getLogger("hoguda.supervisor")
        lg.setLevel(logging.INFO)
        lg.propagate = False
        lg.addHandler(handler)
        _file_logger = lg
    except Exception:
        _file_logger = None   # 로그 파일을 못 만들어도 서버 실행은 계속함


def log(msg):
    if BACKGROUND:
        if _file_logger is not None:
            _file_logger.info("[감독] %s", msg)
        return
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


def child_python(exe=None):
    """서버(자식 프로세스)를 켤 파이썬. 감독 실행기가 pythonw(창 없는 파이썬)로 켜졌어도,
    자식은 같은 폴더의 python.exe로 켭니다(출력을 파이프로 받아 로그에 남기고, 창은 CREATE_NO_WINDOW로 막음).
    방화벽에서 python.exe 기준으로 허용해 둔 경우에도 그대로 통과하게 평소와 같은 실행 파일을 씁니다."""
    exe = exe or sys.executable
    if os.path.basename(exe).lower() == "pythonw.exe":
        candidate = os.path.join(os.path.dirname(exe), "python.exe")
        if os.path.exists(candidate):
            return candidate
    return exe


def port_in_use(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def wait_for_port_free(port, seconds):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if not port_in_use(port):
            return True
        time.sleep(1)
    return not port_in_use(port)


def pump_output(stream):
    """서버가 내보내는 글자를 읽어서 로그 파일에 적습니다(창 없이 실행할 때만 사용)."""
    try:
        for raw in iter(stream.readline, b""):
            text = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if text.strip() and _file_logger is not None:
                _file_logger.info("[서버] %s", text)
    except (OSError, ValueError):
        pass
    finally:
        try:
            stream.close()
        except OSError:
            pass


def launch_child(env):
    """서버를 켜고 (프로세스, 출력 읽는 스레드 또는 None)을 돌려줍니다."""
    if not BACKGROUND:
        return subprocess.Popen([sys.executable, "-u", "dashboard.py"], cwd=BASE_DIR, env=env), None
    child_env = dict(env)
    child_env["PYTHONIOENCODING"] = "utf-8"   # 서버가 내보내는 한글을 파이프로 안전하게 받기 위함(파일 읽기·쓰기 인코딩은 건드리지 않음)
    child = subprocess.Popen(
        [child_python(), "-u", "dashboard.py"],
        cwd=BASE_DIR,
        env=child_env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),   # 윈도우에서 검은 창이 뜨지 않게 함
    )
    pump = threading.Thread(target=pump_output, args=(child.stdout,), daemon=True)
    pump.start()
    return child, pump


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
    if BACKGROUND:
        setup_file_logger()
        log(f"감독 실행기를 창 없이 시작합니다 (폴더: {BASE_DIR}, 로그: {LOG_FILE})")

    # 이미 서버가 켜져 있으면(예: 창에서 켠 서버, 이미 등록된 백그라운드 서버) 겹쳐서 켜지 않음
    if port_in_use(SERVER_PORT):
        log(f"{SERVER_PORT}번 포트를 이미 쓰고 있습니다. 최대 {PORT_WAIT_SECONDS}초 기다려 봅니다")
        if not wait_for_port_free(SERVER_PORT, PORT_WAIT_SECONDS):
            log("이미 다른 대시보드가 켜져 있는 것 같습니다. 중복 실행을 막기 위해 종료합니다")
            return PORT_BUSY_EXIT_CODE

    env = dict(os.environ)
    env["HOGUDA_SUPERVISED"] = "1"
    quick_failures = 0
    child = None
    try:
        while True:
            log("대시보드를 켭니다 (dashboard.py)")
            started = time.time()
            child, pump = launch_child(env)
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
            if pump is not None:
                pump.join(timeout=3)   # 꺼지기 직전에 남긴 글자(오류 내용 등)까지 로그에 적기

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
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception:
        # 창 없이 실행 중에는 화면이 없으므로, 예상 못한 오류도 로그에 남기고 비정상 종료(작업 스케줄러가 다시 켬)
        if BACKGROUND and _file_logger is not None:
            _file_logger.exception("[감독] 예상하지 못한 오류로 종료합니다")
            sys.exit(1)
        raise
