"""
네이버 커머스 API - 과거 특정 날짜 주문 정식 백필 스크립트

"변경 상품 주문 내역 조회" API는 최근 상태변경분만 알려줘서 과거 특정 날짜의
매출을 온전히 가져올 수 없었습니다. 이 스크립트는 "조건형 상품 주문 상세
내역 조회" API(결제일시 기준 최대 180일 전까지 검색 가능)로 지정한 날짜의
주문을 통째로 가져와 orders.db에 채워넣습니다.

이 API는 검색 결과(content) 안에 order/productOrder 상세 정보가 이미
포함되어 있어서, 기존 sync_orders.py의 upsert_product_orders를 그대로
재사용할 수 있습니다 (별도 상세조회 호출 불필요).

실행:
    python backfill_historical.py
    (기본값: 어제, 7일 전 두 날짜를 백필합니다. 날짜를 바꾸려면 아래
     TARGET_DAYS_AGO 리스트를 수정하세요. 예: [1, 7, 14] 등)
"""

import os
import time
from datetime import datetime, timedelta, timezone

import requests
from dotenv import load_dotenv

from token_cache import get_cached_token
from db_setup import init_db, DB_PATH
from sync_orders import upsert_product_orders

load_dotenv()
CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")
SEARCH_URL = "https://api.commerce.naver.com/external/v1/pay-order/seller/product-orders"

KST = timezone(timedelta(hours=9))
FMT = "%Y-%m-%dT%H:%M:%S.000+09:00"

# 오늘로부터 며칠 전을 백필할지 (1=어제, 7=1주일 전)
TARGET_DAYS_AGO = [1, 7]


def search_orders_page(
    access_token: str,
    from_dt: datetime,
    to_dt: datetime,
    page: int,
    page_size: int = 100,
    range_type: str = "PAYED_DATETIME",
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

    if response.status_code == 429:
        print("    [경고] 요청 한도 초과, 2초 대기 후 재시도")
        time.sleep(2)
        return search_orders_page(access_token, from_dt, to_dt, page, page_size, range_type)

    if response.status_code != 200:
        print("응답 코드:", response.status_code)
        print("응답 본문:", response.text)
        response.raise_for_status()

    return response.json()


def collect_day(access_token: str, day_start: datetime, day_end: datetime) -> list:
    """하루 전체(day_start~day_end) 주문을 페이지 넘기며 전부 수집"""
    all_contents = []
    page = 1
    while True:
        result = search_orders_page(access_token, day_start, day_end, page)
        data = result.get("data") or {}
        contents = data.get("contents") or []
        all_contents.extend(contents)

        pagination = data.get("pagination") or {}
        print(f"    {page}페이지: {len(contents)}건 수신 (누적 {len(all_contents)}건)")

        if not pagination.get("hasNext"):
            break
        page += 1
        time.sleep(0.2)

    return all_contents


def main():
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    init_db()

    print("토큰 확인 중 (캐시된 토큰이 유효하면 재사용)...")
    access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)

    now = datetime.now(KST)

    for days_ago in TARGET_DAYS_AGO:
        day_start = (now - timedelta(days=days_ago)).replace(hour=0, minute=0, second=0, microsecond=0)
        day_end = day_start + timedelta(days=1)

        print(f"\n=== {days_ago}일 전 ({day_start.date()}) 백필 시작 ===")
        contents = collect_day(access_token, day_start, day_end)

        if not contents:
            print("  해당 날짜에 결제 건이 없습니다.")
            continue

        # content = {"order": ..., "productOrder": ..., "delivery": ...}
        # -> 기존 upsert_product_orders가 기대하는 구조와 동일해서 바로 재사용 가능
        details = [item["content"] for item in contents if "content" in item]

        # changed_map은 없음(이 API엔 lastChangedType/Date가 없음) -> 해당 컬럼은 NULL로 저장됨
        upsert_product_orders(details, {})
        print(f"  [완료] {len(details)}건을 orders.db에 저장했습니다.")

    print(f"\n전체 백필 완료. ({DB_PATH})")


if __name__ == "__main__":
    main()
