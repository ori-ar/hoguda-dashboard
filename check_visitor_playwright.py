"""
방문자수 확인 - Playwright(진짜 크로미움 브라우저)로 접근 테스트 (재시도판)

1차 시도에서 로그인 페이지로 리다이렉트되는 걸 확인했는데, 실제 사람이 쓰는
브라우저에서도 같은 증상이 있고 "한 번 더 접속하면 정상적으로 뜬다"는
제보가 있어서, 같은 브라우저 세션(쿠키 유지)으로 재접속을 시도해봅니다.

실행:
    python check_visitor_playwright.py
"""

from playwright.sync_api import sync_playwright

STORE_URL = "https://smartstore.naver.com/lcmall4166/products/4872582373"


def is_login_page(page) -> bool:
    return "nid.naver.com" in page.url or "로그인" in page.title()


def try_load_store(page, attempt_label: str):
    print(f"\n--- {attempt_label}: {STORE_URL} 접속 ---")
    seen_requests = []
    page.on("request", lambda req: seen_requests.append(req.url))

    try:
        page.goto(STORE_URL, wait_until="load", timeout=30000)
        page.wait_for_timeout(3000)
    except Exception as e:
        print(f"페이지 로딩 중 오류: {e}")

    print(f"현재 URL: {page.url}")
    print(f"페이지 타이틀: {page.title()}")

    if is_login_page(page):
        print("-> 로그인 페이지로 리다이렉트됨")
        return False, seen_requests

    visit_related = [u for u in seen_requests if "visit" in u.lower()]
    if visit_related:
        print(f"-> 정상 접속, 'visit' 관련 요청 {len(visit_related)}개 발견:")
        for u in visit_related:
            print(f"   {u}")
        return True, seen_requests
    else:
        print("-> 정상 접속된 것 같지만 'visit' 요청은 아직 안 보임")
        return True, seen_requests


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/151.0.0.0 Safari/537.36"
            ),
            viewport={"width": 1920, "height": 1080},
            device_scale_factor=1,
            is_mobile=False,
            has_touch=False,
            locale="ko-KR",
        )

        success, _ = try_load_store(page, "1차 시도")

        if not success:
            print("\n같은 세션(쿠키 유지)으로 재접속을 시도합니다...")
            success, requests_2 = try_load_store(page, "2차 시도 (재접속)")

            if success:
                visit_related = [u for u in requests_2 if "visit" in u.lower()]
                if visit_related:
                    # visit 응답을 직접 다시 요청해서 실제 JSON 데이터 확인
                    try:
                        api_response = page.request.get(visit_related[0])
                        print(f"\n=== visit API 직접 재조회 ===")
                        print(f"상태코드: {api_response.status}")
                        print(f"응답: {api_response.text()}")
                    except Exception as e:
                        print(f"직접 재조회 실패: {e}")

        screenshot_path = "visitor_check_screenshot.png"
        page.screenshot(path=screenshot_path, full_page=False)
        print(f"\n최종 화면을 {screenshot_path}로 저장했습니다.")

        browser.close()


if __name__ == "__main__":
    main()