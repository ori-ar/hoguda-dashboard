"""
네이버 스마트스토어 방문자 수 수집용 - 세션 갱신 스크립트 (refresher)

역할: 로그인된 nodriver 전용 프로필로 각 스토어 홈페이지에 실제 접속해서,
페이지가 자체적으로 쏘는 visit API 요청의 헤더(x-client-rtk, x-client-rts,
referer, x-client-lct)와 로그인 쿠키를 네트워크 레벨에서 그대로 캡처해서
session_config.json 에 저장한다. visit_url도 자동으로 찾아내므로 더 이상
수동으로 DevTools에서 캡처할 필요 없음 (스토어 홈페이지 주소만 있으면 됨).

competitor_visit_tracker.py(가벼운 requests 버전)는 이 config만 읽어서 동작.
이 스크립트는 작업 스케줄러(RefreshSession)가 1시간마다 돌리고, 수집이 실패했을 때는
competitor_visit_tracker.py가 직접 한 번 더 부른다(자동 복구).

- 새 접속 정보를 못 얻으면 기존 session_config.json을 그대로 둔다(아직 쓸 수 있는 정보를 지우지 않기 위함).
- 같은 크롬 프로필을 두 곳에서 동시에 열 수 없으므로, session_refresh.lock으로 한 번에 하나만 실행한다.
- 종료 코드: 0 새 정보 저장, 1 실패(기존 정보 유지), 3 다른 쪽에서 이미 갱신 중

사전 준비:
  pip install nodriver
  (import 시 "SyntaxError: Non-UTF-8 ..." 뜨면 fix_nodriver_encoding.py 먼저 실행)

최초 1회 준비 (중요):
  HEADLESS = False 상태로 한 번 실행해서, 뜨는 브라우저 창에서 네이버 계정으로
  직접 로그인해둘 것. 이 로그인 세션이 USER_DATA_DIR 프로필에 저장되고,
  이후 실행부터는 자동으로 로그인된 상태로 시작함 (매번 로그인할 필요 없음).
  로그인이 만료되면(며칠~몇 주 단위) 다시 이 과정을 반복해야 함.
"""

import asyncio
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import psutil
import nodriver as uc
from nodriver import cdp

USER_DATA_DIR = r"C:\projects\naver-commerce-dashboard\nodriver-work-profile"
HEADLESS = False  # 최초 로그인 시 반드시 False. 로그인 완료 후엔 True로 바꿔도 됨

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "session_config.json"
LOCK_PATH = BASE_DIR / "session_refresh.lock"
LOCK_STALE_SEC = 180      # 이보다 오래된 잠금은 비정상 종료로 남은 것으로 보고 무시
REFRESH_TIMEOUT_SEC = 60  # 브라우저가 멈춰도 여기서 끊고 크롬을 정리함
EXIT_OK, EXIT_FAILED, EXIT_BUSY = 0, 1, 3

# 스토어 홈페이지 주소만 넣으면 됨 (visit_url은 자동으로 찾아냄)
STORE_HOMEPAGES = {
    "경쟁사A": "https://smartstore.naver.com/lcmall4166",
    # "경쟁사B": "https://smartstore.naver.com/...",
}

VOLATILE_HEADER_KEYS = ["x-client-rtk", "x-client-rts", "x-client-lct", "referer"]
CAPTURE_TIMEOUT_SEC = 10


async def capture_store(tab, name, homepage_url):
    print(f"[{name}] 접속 중: {homepage_url}")
    captured = {}

    async def on_request(event: cdp.network.RequestWillBeSent):
        if "/visit" in event.request.url and "visit_url" not in captured:
            captured["visit_url"] = event.request.url
            lower_map = {k.lower(): v for k, v in dict(event.request.headers).items()}
            for key in VOLATILE_HEADER_KEYS:
                if key in lower_map:
                    captured[key] = lower_map[key]

    handler_id = tab.add_handler(cdp.network.RequestWillBeSent, on_request)
    await tab.send(cdp.network.enable())
    await tab.send(cdp.page.navigate(url=homepage_url))

    waited = 0.0
    while "visit_url" not in captured and waited < CAPTURE_TIMEOUT_SEC:
        await asyncio.sleep(0.5)
        waited += 0.5

    tab.remove_handler(cdp.network.RequestWillBeSent, on_request)

    if "visit_url" not in captured:
        print(f"[{name}] visit 요청을 못 찾음 (페이지 구조 변경 또는 차단 가능성)")
        return None

    print(f"[{name}] 캡처 완료: {captured.get('visit_url')}")
    return captured


async def get_all_cookies(tab):
    cookies = await tab.send(cdp.storage.get_cookies())
    return {c.name: c.value for c in cookies}


def force_kill_leftover_chrome():
    """browser.stop()이 확실히 종료를 못 시키는 경우를 대비한 안전장치.
    USER_DATA_DIR을 쓰는 chrome.exe만 정확히 골라서 죽임 (다른 크롬 창은 안 건드림)."""
    killed = 0
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            if (proc.info["name"] or "").lower() != "chrome.exe":
                continue
            cmdline = proc.info["cmdline"] or []
            if any(USER_DATA_DIR.lower() in arg.lower() for arg in cmdline):
                proc.kill()
                killed += 1
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    if killed:
        print(f"잔여 크롬 프로세스 {killed}개 강제 종료")


def acquire_lock():
    """한 번에 하나만 실행되게 잠금 파일을 만든다. 이미 갱신 중이면 False."""
    for _ in range(2):
        try:
            fd = os.open(str(LOCK_PATH), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode("ascii"))
            os.close(fd)
            return True
        except FileExistsError:
            try:
                if time.time() - LOCK_PATH.stat().st_mtime < LOCK_STALE_SEC:
                    return False
                LOCK_PATH.unlink()
            except FileNotFoundError:
                pass  # 그사이 상대가 끝냄 - 다시 시도
    return False


def release_lock():
    try:
        LOCK_PATH.unlink()
    except FileNotFoundError:
        pass


def save_config(cookies, stores):
    """임시 파일에 다 쓴 뒤 바꿔치기 - 수집기가 쓰다 만 파일을 읽는 일이 없게 함."""
    config = {
        "captured_at": datetime.now().isoformat(timespec="seconds"),
        "cookies": cookies,
        "stores": stores,
    }
    tmp = CONFIG_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8")
    for attempt in range(10):
        try:
            os.replace(tmp, CONFIG_PATH)
            break
        except PermissionError:      # 윈도우: 마침 수집기가 파일을 읽는 중이면 잠깐 뒤 다시
            if attempt == 9:
                raise
            time.sleep(0.3)
    print(f"저장 완료: {CONFIG_PATH}")


def previous_stores():
    try:
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8")).get("stores") or {}
    except (OSError, ValueError):
        return {}


async def refresh():
    """새 접속 정보를 하나라도 얻어 저장했으면 True."""
    force_kill_leftover_chrome()  # 지난번에 비정상 종료된 크롬이 프로필을 잡고 있으면 새로 못 열림
    browser = await uc.start(headless=HEADLESS, user_data_dir=USER_DATA_DIR)
    try:
        tab = browser.main_tab
        captured = {}
        for name, homepage in STORE_HOMEPAGES.items():
            result = await capture_store(tab, name, homepage)
            if result:
                captured[name] = result
            await asyncio.sleep(2)

        if not captured:
            print("새 접속 정보를 얻지 못해 기존 session_config.json을 그대로 둡니다.")
            return False

        cookies = await get_all_cookies(tab)
        old = previous_stores()
        stores = {n: captured.get(n) or old.get(n) for n in STORE_HOMEPAGES}
        save_config(cookies, {n: v for n, v in stores.items() if v})
        return True
    finally:
        browser.stop()
        await asyncio.sleep(1.5)  # stop()이 처리될 시간을 살짝 줌
        force_kill_leftover_chrome()


def main():
    if not acquire_lock():
        print("다른 쪽에서 이미 접속 정보를 갱신하고 있습니다.")
        return EXIT_BUSY
    try:
        ok = uc.loop().run_until_complete(asyncio.wait_for(refresh(), REFRESH_TIMEOUT_SEC))
        return EXIT_OK if ok else EXIT_FAILED
    except asyncio.TimeoutError:
        print(f"{REFRESH_TIMEOUT_SEC}초 안에 끝나지 않아 중단했습니다.")
        return EXIT_FAILED
    finally:
        release_lock()


if __name__ == "__main__":
    sys.exit(main())
