"""
반품완료 시각 추적 가능 여부 검증 스크립트

목적: product_order_status='RETURNED'인 최근 건들의 last_changed_date가
      실제로 "반품완료로 전환된 시각"으로 볼 수 있을 만큼 채워져 있는지 확인.

확인 항목:
    1. 최근 14일 이내 RETURNED 건 중 last_changed_date가 비어있는(NULL) 비율
    2. last_changed_type 값 분포 (반품완료 관련 값인지 확인)
    3. 실제 샘플 몇 건 (결제일, 반품완료 추정시각, claim_status 같이 출력)

실행:
    python check_return_timing.py
"""

from datetime import datetime, timedelta, timezone

from db_setup import init_db, get_connection

KST = timezone(timedelta(hours=9))
FMT = "%Y-%m-%dT%H:%M:%S.000+09:00"


def main():
    init_db()
    conn = get_connection()
    cur = conn.cursor()

    now = datetime.now(KST)
    two_weeks_ago = (now - timedelta(days=14)).strftime(FMT)

    print("=== 1) 최근 14일 RETURNED 건 중 last_changed_date NULL 비율 ===")
    cur.execute(
        """
        SELECT
            COUNT(*) AS total,
            SUM(CASE WHEN last_changed_date IS NULL THEN 1 ELSE 0 END) AS null_count
        FROM product_orders
        WHERE product_order_status = 'RETURNED' AND payment_date >= ?
        """,
        (two_weeks_ago,),
    )
    total, null_count = cur.fetchone()
    total = total or 0
    null_count = null_count or 0
    filled = total - null_count
    print(f"  전체 {total}건 중 값 있음 {filled}건 / NULL {null_count}건")
    if total > 0:
        print(f"  -> 채워진 비율: {filled / total * 100:.1f}%")

    print("\n=== 2) last_changed_type 값 분포 (같은 조건) ===")
    cur.execute(
        """
        SELECT last_changed_type, COUNT(*)
        FROM product_orders
        WHERE product_order_status = 'RETURNED' AND payment_date >= ?
        GROUP BY last_changed_type
        ORDER BY 2 DESC
        """,
        (two_weeks_ago,),
    )
    for t, count in cur.fetchall():
        print(f"  {t or '(NULL)':<25} {count}건")

    print("\n=== 3) 샘플 10건 (결제일 / 마지막변경시각 / claim_status) ===")
    cur.execute(
        """
        SELECT product_order_id, product_name, payment_date, last_changed_type,
               last_changed_date, claim_type, claim_status
        FROM product_orders
        WHERE product_order_status = 'RETURNED' AND payment_date >= ?
        ORDER BY last_changed_date DESC
        LIMIT 10
        """,
        (two_weeks_ago,),
    )
    for row in cur.fetchall():
        pid, name, pay_date, lc_type, lc_date, claim_type, claim_status = row
        print(f"\n  [{pid}] {name[:30] if name else ''}")
        print(f"    결제일: {pay_date}")
        print(f"    마지막변경: {lc_date} (type={lc_type})")
        print(f"    claim_type={claim_type}, claim_status={claim_status}")

    conn.close()
    print("\n(마지막변경(last_changed_date)이 결제일보다 한참 뒤 날짜로 잘 찍혀있고,")
    print(" NULL 비율이 낮으면 -> 이 값을 반품완료 시각으로 써도 괜찮다는 뜻입니다)")


if __name__ == "__main__":
    main()
