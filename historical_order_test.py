"""
네이버 커머스 API - 조건형 상품 주문 상세 내역 조회 테스트
(결제일시 기준으로 과거 특정 기간 주문을 직접 검색)

지금까지 쓰던 "변경 상품 주문 내역 조회" API는 최근 상태변경분만 알려줘서
"어제"나 "1주일 전" 같은 과거 특정 날짜의 매출을 통으로 가져올 수 없었습니다.

이 API(GET /v1/pay-order/seller/product-orders)는 결제일시
(rangeType=PAYED_DATETIME) 기준으로 최대 180일 전까지 직접 검색할 수 있습니다.

이 스크립트는 본 수집 로직을 만들기 전에 실제 응답 구조(필드명, 페이지네이션
방식)를 눈으로 확인하기 위한 테스트입니다. pageSize를 일부러 작게 잡아서
출력이 너무 길어지지 않게 했습니다.

실행:
    python historical_order_test.py
"""

import os
import json
from datetime import datetime, timedelta, timezone

import requests
from dotenv import load_dotenv

from auth_test import get_access_token

load_dotenv()
CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")
SEARCH_URL = "https://api.commerce.naver.com/external/v1/pay-order/seller/product-orders"

KST = timezone(timedelta(hours=9))
FMT = "%Y-%m-%dT%H:%M:%S.000+09:00"


def search_orders_by_date(
    access_token: str,
    from_dt: datetime,
    to_dt: datetime,
    range_type: str = "PAYED_DATETIME",
    page: int = 1,
    page_size: int = 5,
) -> dict:
    params = {
        "from": from_dt.strftime(FMT),
        "to": to_dt.strftime(FMT),
        "rangeType": range_type,
        "page": page,
        "pageSize": page_size,
    }
    headers = {"Authorization": f"Bearer {access_token}"}

    response = requests.get(SEARCH_URL, params=params, headers=headers)

    if response.status_code != 200:
        print("응답 코드:", response.status_code)
        print("응답 본문:", response.text)
        response.raise_for_status()

    return response.json()


if __name__ == "__main__":
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
    access_token = token_info["access_token"]

    # 테스트 대상: "어제" 하루 전체 (00:00 ~ 24:00, KST)
    now = datetime.now(KST)
    target_start = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    target_end = target_start + timedelta(days=1)

    print(f"조회 구간(어제): {target_start} ~ {target_end}\n")

    result = search_orders_by_date(access_token, target_start, target_end, page_size=5)

    print("=== 원본 응답 (구조 확인용, pageSize=5로 일부만) ===\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
