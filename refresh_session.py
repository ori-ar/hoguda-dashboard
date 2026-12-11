"""
네이버 스마트스토어 방문자 수 수집용 - 세션 갱신 스크립트 (refresher)

역할: 로그인된 nodriver 전용 프로필로 각 스토어 홈페이지에 실제 접속해서,
페이지가 자체적으로 쏘는 visit API 요청의 헤더(x-client-rtk, x-client-rts,
referer, x-client-lct)와 로그인 쿠키를 네트워크 레벨에서 그대로 캡처해서
session_config.json 에 저장한다. visit_url도 자동으로 찾아내므로 더 이상
수동으로 DevTools에서 캡처할 필요 없음 (스토어 홈페이지 주소만 있으면 됨).

competitor_visit_tracker.py(가벼운 requests 버전)는 이 config만 읽어서 동작.
이 스크립트는 몇 시간~하루 주기로, tracker는 훨씬 자주(예: 매시간) 돌리는
하이브리드 구조를 위한 것.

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
from datetime import datetime
from pathlib import Path

import psutil
import nodriver as uc
from nodriver import cdp

USER_DATA_DIR = r"C:\projects\naver-commerce-dashboard\nodriver-work-profile"
HEADLESS = False  # 최초 로그인 시 반드시 False. 로그인 완료 후엔 True로 바꿔도 됨

CONFIG_PATH = Path("session_config.json")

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


async def refresh():
    browser = await uc.start(headless=HEADLESS, user_data_dir=USER_DATA_DIR)
    try:
        tab = browser.main_tab
        stores = {}
        for name, homepage in STORE_HOMEPAGES.items():
            result = await capture_store(tab, name, homepage)
            if result:
                stores[name] = result
            await asyncio.sleep(2)

        cookies = await get_all_cookies(tab)

        config = {
            "captured_at": datetime.now().isoformat(timespec="seconds"),
            "cookies": cookies,
            "stores": stores,
        }
        CONFIG_PATH.write_text(
            json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print(f"저장 완료: {CONFIG_PATH.resolve()}")
    finally:
        browser.stop()
        await asyncio.sleep(1.5)  # stop()이 처리될 시간을 살짝 줌
        force_kill_leftover_chrome()


if __name__ == "__main__":
    uc.loop().run_until_complete(refresh())