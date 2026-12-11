"""
현재 orders.db에 반품(RETURNED) 관련 데이터가 실제로 들어있는지 확인하는 진단 스크립트

확인 항목:
    1. product_order_status별 전체 건수 (RETURNED가 있는지)
    2. RETURNED 상태 주문 샘플 (있다면)
    3. 반품이 진행중(아직 완료 안 됨)인 건 - claim_status가 RETURN 관련인데
       product_order_status는 아직 RETURNED로 안 바뀐 경우

실행:
    python check_returns.py
"""

from db_setup import init_db, get_connection


def main():
    init_db()
    conn = get_connection()
    cur = conn.cursor()

    print("=== 1) 전체 상태별 건수 ===")
    cur.execute(
        """
        SELECT product_order_status, COUNT(*)
        FROM product_orders
        GROUP BY product_order_status
        ORDER BY 2 DESC
        """
    )
    rows = cur.fetchall()
    for status, count in rows:
        marker = "  <-- 반품 완료" if status == "RETURNED" else ""
        print(f"  {status:<20} {count:>6}건{marker}")

    return_count = next((c for s, c in rows if s == "RETURNED"), 0)
    print(f"\n총 RETURNED 건수: {return_count}건")

    print("\n=== 2) RETURNED 상태 주문 샘플 (최대 5건) ===")
    cur.execute(
        """
        SELECT product_order_id, product_name, total_payment_amount, remain_payment_amount,
               claim_type, claim_status, payment_date, last_changed_date
        FROM product_orders
        WHERE product_order_status = 'RETURNED'
        ORDER BY last_changed_date DESC
        LIMIT 5
        """
    )
    for row in cur.fetchall():
        pid, name, total_amt, remain_amt, claim_type, claim_status, pay_date, changed_date = row
        print(f"  [{pid}] {name[:30]}")
        print(f"    결제금액 {total_amt:,}원 / 잔여(순매출반영) {remain_amt:,}원")
        print(f"    claim_type={claim_type}, claim_status={claim_status}")
        print(f"    결제일={pay_date} / 최종변경={changed_date}")

    if return_count == 0:
        print("  (RETURNED 상태 데이터가 아직 없습니다)")

    print("\n=== 3) 반품 진행중(아직 미완료) 건 - claim_status가 RETURN 관련인데 상태는 다른 경우 ===")
    cur.execute(
        """
        SELECT product_order_id, product_name, product_order_status, claim_type, claim_status, last_changed_date
        FROM product_orders
        WHERE claim_type = 'RETURN' AND product_order_status != 'RETURNED'
        ORDER BY last_changed_date DESC
        LIMIT 10
        """
    )
    in_progress = cur.fetchall()
    if in_progress:
        for row in in_progress:
            pid, name, status, claim_type, claim_status, changed_date = row
            print(f"  [{pid}] {name[:30]} - 현재상태={status}, claim_status={claim_status}, 변경일={changed_date}")
    else:
        print("  (진행중인 반품 건 없음)")

    conn.close()


if __name__ == "__main__":
    main()
