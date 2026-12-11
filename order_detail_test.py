"""
네이버 커머스 API - 상품 주문 상세 내역 조회 테스트

order_test.py가 저장해둔 changed_product_order_ids.json 파일에서
productOrderId를 읽어와 상세 정보(상품명, 수량, 결제금액 등)를 조회합니다.

주의:
    - POST 요청이며, JSON body로 productOrderIds 배열을 담아 보냅니다.
    - 한 번에 보낼 수 있는 productOrderId 개수에 제한이 있을 수 있어
      안전하게 100개씩 끊어서(chunk) 요청합니다.
    - 정확한 응답 필드명(금액/상품명이 어느 키에 들어있는지)은
      아직 확정하지 않았으므로, 이 스크립트는 원본 JSON을 그대로 출력합니다.
      출력된 구조를 보고 다음 단계(DB 매핑)에서 필드명을 확정합니다.
"""

import os
import json

import requests
from dotenv import load_dotenv

from auth_test import get_access_token

load_dotenv()

CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")
DETAIL_URL = "https://api.commerce.naver.com/external/v1/pay-order/seller/product-orders/query"

CHUNK_SIZE = 100  # 한 번 호출에 담을 productOrderId 개수 (안전하게 100으로 설정)


def get_product_order_details(access_token: str, product_order_ids: list) -> list:
    """
    productOrderId 목록을 받아 상세 내역을 조회합니다.
    (내부적으로 CHUNK_SIZE 단위로 나눠서 여러 번 호출)
    """
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
    }

    all_results = []
    for i in range(0, len(product_order_ids), CHUNK_SIZE):
        chunk = product_order_ids[i : i + CHUNK_SIZE]
        body = {"productOrderIds": chunk}

        response = requests.post(DETAIL_URL, headers=headers, json=body)

        if response.status_code != 200:
            print("응답 코드:", response.status_code)
            print("응답 본문:", response.text)
            response.raise_for_status()

        result = response.json()
        data = result.get("data") or []
        all_results.extend(data)
        print(f"  {i + 1}~{i + len(chunk)}번째 요청: {len(data)}건 수신")

    return all_results


if __name__ == "__main__":
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    # order_test.py 실행 결과 파일에서 productOrderId 읽어오기
    try:
        with open("changed_product_order_ids.json", "r", encoding="utf-8") as f:
            all_ids = json.load(f)
    except FileNotFoundError:
        raise SystemExit(
            "changed_product_order_ids.json이 없습니다. 먼저 order_test.py를 실행해주세요."
        )

    if not all_ids:
        raise SystemExit("조회할 productOrderId가 없습니다 (최근 변경된 주문이 없는 상태).")

    # 우선 테스트로 앞 5건만 조회 (구조 확인용)
    sample_ids = all_ids[:5]
    print(f"테스트 샘플 {len(sample_ids)}건 상세 조회 시작...\n")

    token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
    access_token = token_info["access_token"]

    details = get_product_order_details(access_token, sample_ids)

    print(f"\n[조회 결과] {len(details)}건\n")
    print(json.dumps(details, ensure_ascii=False, indent=2))
