"""
경쟁사 네이버 스마트스토어 오늘/총 방문자 수 수집 스크립트
(하이브리드 구조 - 가벼운 requests 쪽)

세션/토큰은 하드코딩하지 않고 refresh_session.py가 만들어주는
session_config.json 에서 읽어옴. 이 스크립트는 브라우저 없이 순수
requests로만 동작하니, 자주(예: 매시간) 돌려도 부담이 적음.

401/403이 뜨면 코드 문제가 아니라 세션 만료이니, refresh_session.py를
먼저 실행해서 session_config.json을 갱신한 뒤 다시 실행할 것.

사용법:
1. refresh_session.py를 먼저 실행해서 session_config.json 생성
2. 이 스크립트 실행
3. Task Scheduler에 등록: refresh_session.py는 6~12시간마다,
   이 스크립트는 1시간마다 (원하는 주기로 조정)
"""

import json
import time
import sqlite3
from datetime import datetime
from pathlib import Path

import requests

TODAY_KEY = "today"
TOTAL_KEY = "total"

DB_PATH = "competitor_visits.db"
CONFIG_PATH = Path("session_config.json")
STORE_INTERVAL_SEC = 5
MAX_RETRIES = 3
DEFAULT_BACKOFF_SEC = 30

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


def load_session_config():
    if not CONFIG_PATH.exists():
        raise SystemExit(
            f"{CONFIG_PATH} 가 없습니다. 먼저 refresh_session.py를 실행하세요."
        )
    config = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    print(f"세션 설정 로드 (캡처 시각: {config.get('captured_at')})")
    return config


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


def fetch_visit(target: dict, cookies: dict):
    headers = dict(STATIC_HEADERS)
    for key in ("referer", "x-client-lct", "x-client-rtk", "x-client-rts"):
        if key in target:
            headers[key] = target[key]

    for attempt in range(1, MAX_RETRIES + 1):
        resp = requests.get(target["visit_url"], headers=headers, cookies=cookies, timeout=10)

        if resp.status_code == 429:
            wait = int(resp.headers.get("Retry-After", DEFAULT_BACKOFF_SEC))
            print(f"  429 발생, {wait}초 대기 후 재시도 ({attempt}/{MAX_RETRIES})")
            time.sleep(wait)
            continue

        if resp.status_code in (401, 403):
            raise RuntimeError(
                f"인증 실패 ({resp.status_code}) - 세션 만료. "
                "refresh_session.py 실행해서 session_config.json 갱신 필요"
            )

        resp.raise_for_status()
        data = resp.json()
        return data.get(TODAY_KEY), data.get(TOTAL_KEY)

    raise RuntimeError("재시도 횟수 초과 (계속 429)")


def run_once():
    init_db()
    config = load_session_config()
    cookies = config["cookies"]
    stores = config["stores"]

    if not stores:
        print("session_config.json에 스토어 정보가 없습니다.")
        return

    for name, target in stores.items():
        try:
            today, total = fetch_visit(target, cookies)
            save(name, today, total)
            print(f"[{name}] today={today} total={total}")
        except Exception as e:
            print(f"[{name}] 수집 실패: {e}")
        time.sleep(STORE_INTERVAL_SEC)


if __name__ == "__main__":
    run_once()