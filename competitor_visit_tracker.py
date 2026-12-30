"""
네이버 스마트스토어 오늘/총 방문자 수 수집 스크립트 (자동 복구 포함)

접속 정보(토큰·쿠키)는 refresh_session.py가 만들어주는 session_config.json 에서 읽는다.
평소에는 브라우저 없이 requests로만 동작하고, 접속 정보가 만료돼 실패했을 때만
refresh_session.py를 직접 한 번 실행해 새 정보를 받은 뒤 곧바로 다시 시도한다.

작업 스케줄러: CompetitorVisitTracker(매시 정각·30분), RefreshSession(1시간마다)

실패 종류별 처리
  - 접속 정보 문제(401/403/429, 로그인 화면으로 넘어감, 응답 모양이 다름): 새로 받고 재시도
  - 일시 장애(네트워크 끊김, 네이버 서버 오류 5xx): 잠시 뒤 한 번만 재시도, 접속 정보는 건드리지 않음
  - 새로 받아도 계속 실패: 3번까지는 매번, 그 뒤에는 2시간에 한 번만 복구를 시도(반복 접속으로 차단이 길어지지 않게)

결과 확인
  - visitor_log.txt : 성공·실패·복구 기록과 실패 이유 (토큰·쿠키 값은 적지 않음)
  - 종료 코드 0 성공 / 1 실패 → 작업 스케줄러의 '마지막 실행 결과'에서도 실패가 보임
"""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

import requests

TODAY_KEY = "today"
TOTAL_KEY = "total"

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "competitor_visits.db"
CONFIG_PATH = BASE_DIR / "session_config.json"
REFRESH_SCRIPT = BASE_DIR / "refresh_session.py"
STATE_PATH = BASE_DIR / "visitor_recover_state.json"
LOG_PATH = BASE_DIR / "visitor_log.txt"
LOG_MAX_BYTES = 1_000_000          # 넘으면 visitor_log.txt.1 로 넘기고 새로 씀

STORE_INTERVAL_SEC = 5
REQUEST_TIMEOUT_SEC = 10
RATE_LIMIT_WAIT_SEC = 30           # 429일 때 한 번 쉬는 시간(네이버가 더 길게 요구해도 이만큼만 기다림)
TEMP_WAIT_SEC = 10                 # 일시 장애일 때 재시도 전 대기
REFRESH_TIMEOUT_SEC = 90           # refresh_session.py 자체 제한(60초)보다 넉넉하게
BUSY_WAIT_SEC = 60                 # 예약 갱신과 겹쳤을 때 그쪽이 끝나기를 기다리는 시간
REFRESH_BUSY_EXIT = 3              # refresh_session.py가 '이미 갱신 중'일 때 돌려주는 값
RECOVER_FREE_TRIES = 3             # 연속으로 이만큼 복구에 실패할 때까지는 매번 시도
RECOVER_BACKOFF_SEC = 2 * 3600     # 그 뒤에는 이 간격으로만 시도

# rtk/rts/referer/x-client-lct/쿠키를 제외한 고정 헤더 (거의 안 바뀜)
STATIC_HEADERS = {
    "accept": "application/json, text/plain, */*",
    "accept-language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
    "priority": "u=1, i",
    "sec-ch-ua": '"Not=A?Brand";v="99", "Google Chrome";v="151", "Chromium";v="151"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/151.0.0.0 Safari/537.36"
    ),
    "x-service-type": "NONE",
}


class SessionProblem(Exception):
    """접속 정보를 새로 받으면 풀릴 수 있는 실패."""


class TemporaryProblem(Exception):
    """네트워크·네이버 서버 쪽 일시 장애. 접속 정보를 새로 받아도 소용없음."""


def log(message):
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {message}"
    try:
        print(line)
    except UnicodeEncodeError:
        pass
    try:
        if LOG_PATH.exists() and LOG_PATH.stat().st_size > LOG_MAX_BYTES:
            os.replace(LOG_PATH, LOG_PATH.with_name(LOG_PATH.name + ".1"))
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass  # 기록을 못 남겨도 수집은 계속


def load_session_config():
    """접속 정보. 파일이 없거나 깨졌거나 스토어 정보가 비어 있으면 SessionProblem."""
    try:
        config = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise SessionProblem("접속 정보 파일(session_config.json)이 없음")
    except (OSError, ValueError):
        raise SessionProblem("접속 정보 파일을 읽을 수 없음")
    if not isinstance(config, dict) or not config.get("stores"):
        raise SessionProblem("접속 정보에 스토어 정보가 비어 있음")
    return config


def session_age_text(config):
    """접속 정보를 받은 지 얼마나 됐는지 - 유효 시간이 또 바뀌면 기록만 보고 알 수 있게 함께 남김."""
    try:
        sec = (datetime.now() - datetime.fromisoformat(config["captured_at"])).total_seconds()
    except (KeyError, TypeError, ValueError):
        return "접속 정보 나이 모름"
    minutes = max(int(sec // 60), 0)
    return f"접속 정보 나이 {minutes // 60}시간 {minutes % 60}분"


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS visits (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            store_name TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            today_visit INTEGER,
            total_visit INTEGER
        )
        """
    )
    conn.commit()
    conn.close()


def save(store_name: str, today, total):
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO visits (store_name, checked_at, today_visit, total_visit) "
        "VALUES (?, ?, ?, ?)",
        (store_name, datetime.now().isoformat(timespec="seconds"), today, total),
    )
    conn.commit()
    conn.close()


def _is_count(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def request_visit(target: dict, cookies: dict):
    """한 번 요청해서 (오늘, 전체) 방문자 수를 돌려줌. 실패하면 종류에 맞는 예외."""
    headers = dict(STATIC_HEADERS)
    for key in ("referer", "x-client-lct", "x-client-rtk", "x-client-rts"):
        if key in target:
            headers[key] = target[key]
    try:
        resp = requests.get(target["visit_url"], headers=headers, cookies=cookies, timeout=REQUEST_TIMEOUT_SEC)
    except requests.RequestException as e:
        raise TemporaryProblem(f"네이버에 연결하지 못함({type(e).__name__})")

    if resp.status_code >= 500:
        raise TemporaryProblem(f"네이버 서버 오류({resp.status_code})")
    if resp.status_code == 429:
        raise SessionProblem("요청 거절(429)")
    if resp.status_code in (401, 403):
        raise SessionProblem(f"인증 실패({resp.status_code})")
    if resp.status_code != 200:
        raise SessionProblem(f"예상 밖 응답({resp.status_code})")
    try:
        data = resp.json()
        today, total = data.get(TODAY_KEY), data.get(TOTAL_KEY)
    except (ValueError, AttributeError):
        raise SessionProblem("방문자 수 대신 다른 화면이 옴(로그인 화면 등)")
    if not (_is_count(today) and _is_count(total)):
        raise SessionProblem("응답에 방문자 수가 없음")
    return today, total


def fetch_visit(target: dict, cookies: dict):
    """요청 1회 + 필요하면 잠시 쉬고 재시도 1회. (429와 일시 장애만 쉬었다 재시도할 가치가 있음)"""
    try:
        return request_visit(target, cookies)
    except TemporaryProblem:
        time.sleep(TEMP_WAIT_SEC)
    except SessionProblem as e:
        if "429" not in str(e):
            raise
        time.sleep(RATE_LIMIT_WAIT_SEC)
    return request_visit(target, cookies)


def collect(done):
    """아직 저장하지 못한 스토어를 모두 수집해 저장하고, 성공한 이름을 done에 더함. {스토어: 예외} 로 실패만 돌려줌."""
    config = load_session_config()
    targets = [(n, t) for n, t in config["stores"].items() if n not in done]
    failed = {}
    for i, (name, target) in enumerate(targets):
        if i:
            time.sleep(STORE_INTERVAL_SEC)
        try:
            today, total = fetch_visit(target, config.get("cookies") or {})
        except (SessionProblem, TemporaryProblem) as e:
            log(f"[{name}] 실패: {e} · {session_age_text(config)}")
            failed[name] = e
            continue
        save(name, today, total)
        done.add(name)
        log(f"[{name}] 정상: 오늘 {today} 전체 {total} · {session_age_text(config)}")
    return failed


# ---------- 자동 복구 ----------
def _load_state():
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        return {"streak": int(state.get("streak", 0)), "last_at": float(state.get("last_at", 0))}
    except (OSError, ValueError, TypeError, AttributeError):
        return {"streak": 0, "last_at": 0.0}


def _save_state(streak, last_at):
    try:
        STATE_PATH.write_text(json.dumps({"streak": streak, "last_at": last_at}), encoding="utf-8")
    except OSError:
        pass


def recover_allowed(state, now):
    if state["streak"] < RECOVER_FREE_TRIES:
        return True
    return not (0 <= now - state["last_at"] < RECOVER_BACKOFF_SEC)


def _captured_at():
    try:
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8")).get("captured_at")
    except (OSError, ValueError, AttributeError):
        return None


def refresh_session():
    """refresh_session.py를 실행해 새 접속 정보를 받음. 받았으면 True."""
    before = _captured_at()
    env = dict(os.environ, PYTHONIOENCODING="utf-8")
    output = b""
    try:
        # 출력을 파이프로 받으면, 멈춘 크롬이 파이프를 붙잡고 있을 때(윈도우) 시간 제한이 지나도 못 빠져나옴 → 임시 파일로 받음
        with tempfile.TemporaryFile() as out:
            proc = subprocess.run(
                [sys.executable, str(REFRESH_SCRIPT)], cwd=str(BASE_DIR), env=env,
                stdout=out, stderr=subprocess.STDOUT, timeout=REFRESH_TIMEOUT_SEC,
            )
            out.seek(0)
            output = out.read()
    except subprocess.TimeoutExpired:
        log(f"접속 정보 갱신 실패: {REFRESH_TIMEOUT_SEC}초 안에 끝나지 않음")
        return False
    except OSError as e:
        log(f"접속 정보 갱신 실패: 실행하지 못함({type(e).__name__})")
        return False

    if proc.returncode == REFRESH_BUSY_EXIT:      # 예약 갱신이 마침 도는 중 - 끝나면 그 결과를 씀
        deadline = time.monotonic() + BUSY_WAIT_SEC
        while time.monotonic() < deadline:
            time.sleep(2)
            if _captured_at() != before:
                return True
        log("접속 정보 갱신 실패: 예약 갱신이 끝나지 않음")
        return False
    if proc.returncode != 0 or _captured_at() == before:
        lines = [x.strip() for x in output.decode("utf-8", "replace").splitlines() if x.strip()]
        reason = next((x for x in reversed(lines) if "못" in x or "Error" in x or "중단" in x), "이유를 알 수 없음")
        log(f"접속 정보 갱신 실패(종료 코드 {proc.returncode}): {reason[:200]}")
        return False
    return True


def run_once():
    """0 성공, 1 실패(하나라도 못 가져옴)."""
    init_db()
    done = set()      # 이번 실행에서 이미 저장한 스토어(복구 뒤 다시 수집할 때 중복 저장 방지)

    def attempt():
        try:
            return list(collect(done).values())
        except SessionProblem as e:
            log(f"실패: {e}")
            return [e]

    problems = attempt()
    if not problems:
        _save_state(0, 0.0)
        return 0
    if not any(isinstance(e, SessionProblem) for e in problems):
        return 1                                   # 네트워크·네이버 서버 문제 - 다음 차례에 다시

    state, now = _load_state(), time.time()
    if not recover_allowed(state, now):
        left = int((RECOVER_BACKOFF_SEC - (now - state["last_at"])) // 60) + 1
        log(f"자동 복구 쉬는 중: 연속 {state['streak']}번 실패해 약 {left}분 뒤에 다시 시도")
        return 1

    log("자동 복구 시작: 접속 정보를 새로 받음")
    if refresh_session():
        problems = attempt()
    if any(isinstance(e, SessionProblem) for e in problems):
        _save_state(state["streak"] + 1, now)
        log(f"자동 복구 실패 (연속 {state['streak'] + 1}번째)")
        return 1
    _save_state(0, 0.0)
    if problems:
        return 1
    log("자동 복구 성공")
    return 0


if __name__ == "__main__":
    sys.exit(run_once())
