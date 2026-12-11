"""
취소/반품 사유 필드가 실제로 어느 위치에 있는지 확인하는 진단 스크립트

DB에서 최근 취소/반품 건 몇 개를 찾아, 그 product_order_id로 상세조회 API를
다시 호출해서 원본 JSON 구조를 그대로 출력합니다. (DB에 저장하지 않음, 순수 확인용)

실행:
    python check_cancel_return_fields.py
"""

import json

from db_setup import init_db, get_connection
from token_cache import get_cached_token
from order_detail_test import get_product_order_details
from sync_orders import CLIENT_ID, CLIENT_SECRET


def main():
    init_db()
    conn = get_connection()
    cur = conn.cursor()

    cur.execute(
        "SELECT product_order_id FROM product_orders WHERE product_order_status = 'CANCELED' "
        "ORDER BY payment_date DESC LIMIT 1"
    )
    row = cur.fetchone()
    cancel_id = row[0] if row else None

    cur.execute(
        "SELECT product_order_id FROM product_orders WHERE product_order_status = 'RETURNED' "
        "ORDER BY payment_date DESC LIMIT 1"
    )
    row = cur.fetchone()
    return_id = row[0] if row else None
    conn.close()

    ids = [i for i in [cancel_id, return_id] if i]
    if not ids:
        print("DB에 취소/반품 건이 없습니다.")
        return

    print(f"조회 대상: 취소={cancel_id}, 반품={return_id}\n")
    access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)
    details = get_product_order_details(access_token, ids)

    for item in details:
        po = item.get("productOrder", {})
        print(f"=== product_order_id={po.get('productOrderId')} (status={po.get('productOrderStatus')}) ===")
        print(json.dumps(item, ensure_ascii=False, indent=2))
        print()


if __name__ == "__main__":
    main()
