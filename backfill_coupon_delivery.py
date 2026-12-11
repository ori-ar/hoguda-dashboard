"""
기존 orders.db에 이미 저장된 주문들을 다시 상세조회해서
delivery_fee_amount / coupon_discount_amount 두 필드를 채워넣는 1회성 스크립트.

배경:
    sync_orders.py는 "변경된" 주문만 계속 수집하기 때문에, 이미 상태가
    확정된(과거) 주문들은 새 컬럼이 추가돼도 자동으로 채워지지 않습니다.
    이 스크립트를 한 번 돌리면 DB에 있는 모든 productOrderId를 다시
    상세조회 API로 조회해서 새 필드를 채우고 기존 데이터를 최신화합니다.

주의:
    - DB에 쌓인 건수만큼 상세조회 API를 호출합니다 (100개씩 청크).
      건수가 많으면 몇 분 정도 걸릴 수 있습니다.
    - 기존 행은 삭제하지 않고 업데이트만 하므로 안전합니다.

실행:
    python backfill_coupon_delivery.py
"""

import os
import sqlite3

from dotenv import load_dotenv

from auth_test import get_access_token
from order_detail_test import get_product_order_details
from db_setup import init_db, DB_PATH
from sync_orders import upsert_product_orders

load_dotenv()
CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")


def get_all_existing_ids() -> list:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("SELECT product_order_id, last_changed_type, last_changed_date FROM product_orders")
    rows = cur.fetchall()
    conn.close()
    return rows


def main():
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    init_db()

    rows = get_all_existing_ids()
    if not rows:
        print("DB에 저장된 주문이 없습니다. 백필할 대상이 없어 종료합니다.")
        return

    # upsert_product_orders는 changed_map(lastChangedType/Date 메타)도 필요하므로
    # 기존에 저장돼있던 값을 그대로 재사용해 덮어쓰지 않도록 구성
    changed_map = {
        pid: {"lastChangedType": lct, "lastChangedDate": lcd}
        for pid, lct, lcd in rows
    }
    product_order_ids = list(changed_map.keys())
    print(f"백필 대상: {len(product_order_ids)}건")

    print("토큰 발급 중...")
    token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
    access_token = token_info["access_token"]

    print("상세 정보 재조회 중 (건수가 많으면 시간이 걸립니다)...")
    details = get_product_order_details(access_token, product_order_ids)

    print("DB 업데이트 중...")
    upsert_product_orders(details, changed_map)

    print(f"\n[완료] {len(details)}건의 delivery_fee_amount / coupon_discount_amount를 채웠습니다.")


if __name__ == "__main__":
    main()
