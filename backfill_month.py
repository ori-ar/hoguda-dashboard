"""
과거 데이터 일괄 백필 (1회성 스크립트)

날짜 비교 달력에서 임의의 과거 날짜를 골라도 데이터가 비어있지 않도록,
지정한 구간을 한 번에 채워넣습니다.

주의: 매일 밤 도는 backfill_historical.py(어제/7일전만 갱신)는 이 스크립트와
별개로 그대로 둡니다 - 이건 과거 데이터를 채우는 용도입니다.

collect_day() 등 핵심 로직은 backfill_historical.py 걸 그대로 재사용합니다
("조건형 상품 주문 상세 내역 조회" API, 결제일시 기준 최대 180일 전까지 가능).

실행:
    python backfill_month.py
    (기본값: START_DAYS_AGO~END_DAYS_AGO. 이미 1~30일은 완료했다는 전제로
     기본값을 31~180으로 잡아뒀습니다. 처음부터 다시 하려면 START_DAYS_AGO를
     1로 바꾸면 됩니다 - 이미 있는 날짜를 다시 받아도 upsert라 안전합니다,
     그냥 시간이 더 걸릴 뿐입니다.)
"""

import time
from datetime import datetime, timedelta, timezone

from db_setup import init_db, DB_PATH
from token_cache import get_cached_token
from sync_orders import upsert_product_orders
from backfill_historical import collect_day, CLIENT_ID, CLIENT_SECRET

KST = timezone(timedelta(hours=9))
START_DAYS_AGO = 31    # 어디부터 시작할지 (1=어제부터). 이미 30일까지 끝냈으니 31부터 이어감
END_DAYS_AGO = 180     # 어디까지(포함) 백필할지 - API 자체 한도가 180일


def main():
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    init_db()
    print("토큰 확인 중 (캐시된 토큰이 유효하면 재사용)...")
    access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)

    now = datetime.now(KST)
    total_saved = 0
    total_days_with_data = 0
    total_days = END_DAYS_AGO - START_DAYS_AGO + 1

    print(f"백필 범위: {START_DAYS_AGO}일 전 ~ {END_DAYS_AGO}일 전 (총 {total_days}일)")

    for i, days_ago in enumerate(range(START_DAYS_AGO, END_DAYS_AGO + 1), start=1):
        day_start = (now - timedelta(days=days_ago)).replace(hour=0, minute=0, second=0, microsecond=0)
        day_end = day_start + timedelta(days=1)

        print(f"\n=== [{i}/{total_days}] {days_ago}일 전 ({day_start.date()}) 백필 중... ===")
        contents = collect_day(access_token, day_start, day_end)

        if not contents:
            print("  해당 날짜에 결제 건이 없습니다.")
            continue

        # content = {"order": ..., "productOrder": ..., "delivery": ...}
        # -> 기존 upsert_product_orders가 기대하는 구조와 동일해서 바로 재사용 가능
        details = [item["content"] for item in contents if "content" in item]

        # changed_map은 없음(이 API엔 lastChangedType/Date가 없음) -> 해당 컬럼은 NULL로 저장됨
        upsert_product_orders(details, {})
        total_saved += len(details)
        total_days_with_data += 1
        print(f"  [완료] {len(details)}건 저장")

        time.sleep(0.3)  # 하루 단위 호출 사이에 살짝 여유 (안전하게)

    print(f"\n=== 전체 완료: {total_days_with_data}일치(데이터 있던 날), 총 {total_saved}건 저장 ({DB_PATH}) ===")


if __name__ == "__main__":
    main()