"""
기존 취소/반품 건에 사유(reason)/완료일 필드 채우기 (1회성 백필)

이 필드들은 최근에 새로 파싱을 시작한 거라, 이미 취소/반품 처리된 기존
건들은 비어있습니다. 그 건들의 product_order_id를 모아서 상세조회 API로
다시 가져와 채워넣습니다. (upsert라서 다른 필드는 그대로, 새 필드만 채워짐)

실행:
    python backfill_cancel_return_reasons.py
"""

import time

from db_setup import init_db, get_connection
from token_cache import get_cached_token
from order_detail_test import get_product_order_details
from sync_orders import upsert_product_orders, CLIENT_ID, CLIENT_SECRET

CHUNK_SIZE = 50  # 상세조회 API 한 번에 넣을 product_order_id 개수


def get_ids_missing_reason():
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT product_order_id FROM product_orders
        WHERE product_order_status = 'CANCELED' AND cancel_completed_date IS NULL
        UNION
        SELECT product_order_id FROM product_orders
        WHERE product_order_status = 'RETURNED' AND return_completed_date IS NULL
        """
    )
    ids = [row[0] for row in cur.fetchall()]
    conn.close()
    return ids


def main():
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    init_db()
    ids = get_ids_missing_reason()
    if not ids:
        print("채울 대상이 없습니다 (이미 다 채워져 있거나 취소/반품 건이 없음).")
        return

    print(f"대상: {len(ids)}건")
    print("토큰 확인 중...")
    access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)

    total_done = 0
    for i in range(0, len(ids), CHUNK_SIZE):
        chunk = ids[i:i + CHUNK_SIZE]
        print(f"  [{i + 1}~{i + len(chunk)}/{len(ids)}] 조회 중...")
        details = get_product_order_details(access_token, chunk)
        upsert_product_orders(details, {})
        total_done += len(details)
        time.sleep(0.3)

    print(f"\n=== 완료: 총 {total_done}건 갱신 ===")


if __name__ == "__main__":
    main()
