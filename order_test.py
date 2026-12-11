"""
네이버 커머스 API - 변경 상품 주문 내역 조회 테스트 (수정판 v2)

수정 내용:
    1. [버그 수정] 실제 목록은 data.lastChangeStatuses 에 들어있습니다.
    2. [기능 추가] "more" 필드가 있으면 moreSequence로 다음 페이지를 계속 호출.
    3. [기능 추가] from_dt/to_dt를 직접 지정할 수 있도록 확장
       (sync_orders.py의 증분 동기화에서 사용하기 위함. 지정 안 하면
        기존처럼 hours_back 기준으로 동작하므로 단독 실행은 그대로 됩니다.)

주의: 이 API는 상태 변경 이력만 알려줄 뿐, 상품명/수량/결제금액은 없습니다.
     금액 데이터는 order_detail_test.py의 상세 조회 API로 별도 조회해야 합니다.
"""

import os
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import requests
from dotenv import load_dotenv

from auth_test import get_access_token

load_dotenv()

CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")
ORDER_URL = "https://api.commerce.naver.com/external/v1/pay-order/seller/product-orders/last-changed-statuses"

KST = timezone(timedelta(hours=9))


def get_all_changed_product_orders(
    access_token: str,
    hours_back: int = 24,
    last_changed_type: Optional[str] = None,
    max_pages: int = 100,
    from_dt: Optional[datetime] = None,
    to_dt: Optional[datetime] = None,
) -> list:
    """
    조회 구간(최대 24시간) 내에서 상태가 변경된 상품주문 내역을
    페이지네이션을 따라가며 전부 수집합니다.

    from_dt/to_dt를 지정하면 hours_back은 무시되고 해당 구간을 그대로 사용합니다.
    (sync_orders.py에서 "마지막 동기화 이후"부터 증분 수집할 때 사용)
    """
    now = to_dt or datetime.now(KST)
    from_time = from_dt or (now - timedelta(hours=hours_back))
    fmt = "%Y-%m-%dT%H:%M:%S.000+09:00"

    last_changed_from = from_time.strftime(fmt)
    last_changed_to = now.strftime(fmt)

    all_items = []
    more_sequence = None
    page = 1

    while True:
        params = {
            "lastChangedFrom": last_changed_from,
            "lastChangedTo": last_changed_to,
        }
        if last_changed_type:
            params["lastChangedType"] = last_changed_type
        if more_sequence:
            params["moreSequence"] = more_sequence

        headers = {"Authorization": f"Bearer {access_token}"}
        response = requests.get(ORDER_URL, params=params, headers=headers)

        if response.status_code == 429:
            print("[경고] 초당 요청 한도 초과(429). 2초 대기 후 재시도합니다.")
            time.sleep(2)
            continue

        if response.status_code != 200:
            print("응답 코드:", response.status_code)
            print("응답 본문:", response.text)
            response.raise_for_status()

        result = response.json()
        data = result.get("data") or {}
        items = data.get("lastChangeStatuses") or []
        all_items.extend(items)

        print(f"  {page}페이지: {len(items)}건 수신 (누적 {len(all_items)}건)")

        more = data.get("more")
        if not more:
            break

        more_sequence = more.get("moreSequence")
        last_changed_from = more.get("moreFrom", last_changed_from)

        page += 1
        if page > max_pages:
            print(f"[경고] 페이지가 {max_pages}개를 초과해 강제 종료합니다.")
            break

        time.sleep(0.2)

    return all_items


if __name__ == "__main__":
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
    access_token = token_info["access_token"]

    items = get_all_changed_product_orders(access_token, hours_back=24)

    print(f"\n[최종 결과] 최근 24시간 내 변경된 상품주문 총 {len(items)}건\n")

    status_count = {}
    for item in items:
        status = item.get("productOrderStatus", "UNKNOWN")
        status_count[status] = status_count.get(status, 0) + 1
    print("상태별 건수:", json.dumps(status_count, ensure_ascii=False, indent=2))

    product_order_ids = [item["productOrderId"] for item in items]
    with open("changed_product_order_ids.json", "w", encoding="utf-8") as f:
        json.dump(product_order_ids, f, ensure_ascii=False, indent=2)
    print(f"\nproductOrderId {len(product_order_ids)}건을 changed_product_order_ids.json에 저장했습니다.")
