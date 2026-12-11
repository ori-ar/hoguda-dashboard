"""
대시보드 매출과 네이버 자체 통계 간 차이 원인 진단 스크립트

"오늘 00:00 ~ 현재 정시"까지의 매출을 여러 구성요소로 쪼개서 출력합니다.
- 원 결제금액(조정 전) vs 조정매출(쿠폰 되살림 - 배송비) 차이가 얼마인지
- 취소 건을 포함/제외했을 때 차이
- 아직 쿠폰/배송비 필드가 채워지지 않은(백필 누락) 행이 있는지
- 쿠폰이 적용된 개별 주문 목록 (네이버 화면과 수동 대조용)

실행:
    python debug_revenue_diff.py
"""

import sqlite3
from datetime import datetime, timezone, timedelta

from db_setup import DB_PATH, init_db

KST = timezone(timedelta(hours=9))
FMT = "%Y-%m-%dT%H:%M:%S.000+09:00"


def get_today_cutoff_range():
    now = datetime.now(KST)
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    end = now.replace(minute=0, second=0, microsecond=0)
    return start.strftime(FMT), end.strftime(FMT), end.strftime("%H:%M")


def main():
    init_db()
    start_iso, end_iso, cutoff_label = get_today_cutoff_range()

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    print(f"[구간] 오늘 00:00 ~ {cutoff_label}\n")

    # 1) 원 결제금액 합계 (조정 전, 취소 포함 전체)
    cur.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(total_payment_amount), 0),
               COALESCE(SUM(coupon_discount_amount), 0),
               COALESCE(SUM(delivery_fee_amount), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        """,
        (start_iso, end_iso),
    )
    total_count, raw_total, coupon_total, delivery_total = cur.fetchone()
    adjusted_total = raw_total + coupon_total - delivery_total

    print("=== 전체 (취소 포함) ===")
    print(f"  건수                         : {total_count}건")
    print(f"  1) 원 결제금액 합계 (조정 전)   : {raw_total:>12,}원")
    print(f"  2) + 쿠폰 할인 합계             : {coupon_total:>12,}원")
    print(f"  3) - 배송비 합계                : {delivery_total:>12,}원")
    print(f"  4) = 대시보드 표시값(조정매출)   : {adjusted_total:>12,}원   <- 지금 화면에 뜨는 숫자")
    print()

    # 2) 취소 건 제외했을 때
    cur.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(total_payment_amount), 0),
               COALESCE(SUM(coupon_discount_amount), 0),
               COALESCE(SUM(delivery_fee_amount), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status != 'CANCELED'
        """,
        (start_iso, end_iso),
    )
    nc_count, nc_raw, nc_coupon, nc_delivery = cur.fetchone()
    nc_adjusted = nc_raw + nc_coupon - nc_delivery

    print("=== 취소 건 제외 ===")
    print(f"  건수                         : {nc_count}건")
    print(f"  원 결제금액 합계 (조정 전)      : {nc_raw:>12,}원   <- 네이버 통계와 우선 비교해볼 값")
    print(f"  조정매출 (쿠폰 되살림-배송비)   : {nc_adjusted:>12,}원")
    print()

    # 3) 취소 건만
    cur.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(total_payment_amount), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status = 'CANCELED'
        """,
        (start_iso, end_iso),
    )
    c_count, c_raw = cur.fetchone()
    print("=== 취소 건만 ===")
    print(f"  건수: {c_count}건 / 원 결제금액 합계: {c_raw:,}원")
    print()

    # 4) 백필 누락 점검 (coupon/delivery가 NULL인 행)
    cur.execute(
        """
        SELECT COUNT(*) FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
          AND (coupon_discount_amount IS NULL OR delivery_fee_amount IS NULL)
        """,
        (start_iso, end_iso),
    )
    (null_count,) = cur.fetchone()
    print("=== 백필 상태 점검 ===")
    print(f"  쿠폰/배송비 필드가 비어있는(NULL) 행: {null_count}건", end="")
    if null_count > 0:
        print("  <- backfill_coupon_delivery.py를 아직 안 돌렸거나 일부 누락된 것으로 보입니다")
    else:
        print("  (모두 채워져 있음, 정상)")
    print()

    # 5) 쿠폰이 실제로 적용된 주문 목록 (수동 대조용)
    cur.execute(
        """
        SELECT product_name, payment_date, total_payment_amount, coupon_discount_amount, delivery_fee_amount, product_order_status
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
          AND (COALESCE(coupon_discount_amount,0) > 0 OR COALESCE(delivery_fee_amount,0) > 0)
        ORDER BY payment_date
        """,
        (start_iso, end_iso),
    )
    coupon_rows = cur.fetchall()
    print(f"=== 쿠폰/배송비가 있는 개별 주문 목록 ({len(coupon_rows)}건, 네이버 화면과 대조용) ===")
    for name, pdate, amount, coupon, delivery, status in coupon_rows:
        print(f"  {pdate[:16]}  {status:<12}  결제 {amount:>8,}원  쿠폰 {coupon or 0:>7,}원  배송비 {delivery or 0:>6,}원  {name[:30]}")

    conn.close()

    print("\n=== 참고: 네이버 통계와 비교하는 법 ===")
    print("  - 네이버 쪽 숫자가 '원 결제금액 합계(취소 제외)'와 가깝다면")
    print("    -> 네이버는 쿠폰/배송비 보정을 안 하는 지표라는 뜻입니다.")
    print("  - 그 경우 조정 공식을 다시 뺄지, 이대로 '보정된 매출'을 별도 지표로 유지할지 정하면 됩니다.")


if __name__ == "__main__":
    main()
