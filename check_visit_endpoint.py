"""
스마트스토어 방문자수 엔드포인트(비공식) 접근 가능 여부 진단 스크립트

브라우저에서 확인한 요청을 최소 조건부터 단계적으로 재현해서, 어느 수준의
헤더까지 있어야 정상 응답이 오는지 확인합니다. (쿠키 없이도 되는지가 핵심 -
쿠키까지 필요하면 자동화가 훨씬 까다로워짐)

실행:
    pip install requests --break-system-packages   (이미 설치되어 있으면 생략)
    python check_visit_endpoint.py
"""

import requests

URL = "https://smartstore.naver.com/i/v2/channels/2sWDxnQJGQBao5LbDrebY/visit"


def try_request(label, headers):
    print(f"=== {label} ===")
    try:
        r = requests.get(URL, headers=headers, timeout=10)
        print(f"상태코드: {r.status_code}")
        print(f"응답 본문: {r.text[:300]}")
    except Exception as e:
        print(f"요청 실패: {e}")
    print()


def main():
    # 1) 아무 헤더도 안 붙이고 기본값 그대로
    try_request("1) 헤더 없음 (requests 기본값)", {})

    # 2) 브라우저처럼 보이는 User-Agent만 추가
    ua = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/151.0.0.0 Safari/537.36"
    )
    try_request("2) User-Agent만 추가", {"User-Agent": ua})

    # 3) User-Agent + Referer + Accept (브라우저 요청과 거의 비슷하게, 쿠키/x-client-* 헤더는 제외)
    try_request(
        "3) User-Agent + Referer + Accept (쿠키/x-client-* 헤더는 아직 제외)",
        {
            "User-Agent": ua,
            "Referer": "https://smartstore.naver.com/lcmall4166",
            "Accept": "application/json, text/plain, */*",
        },
    )


if __name__ == "__main__":
    main()
