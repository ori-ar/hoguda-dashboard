"""
인덱스 적용 효과 확인용 진단 스크립트

주요 쿼리 몇 개를 실제로 실행해서 걸리는 시간을 재고,
SQLite의 EXPLAIN QUERY PLAN으로 인덱스를 실제로 타는지 확인합니다.

실행:
    python check_query_speed.py
    (db_setup.py로 인덱스를 먼저 적용한 뒤에 실행해야 개선된 결과를 봅니다)
"""

import time
from datetime import datetime, timedelta, timezone

from db_setup import get_connection

KST = timezone(timedelta(hours=9))
FMT = "%Y-%m-%dT%H:%M:%S.000+09:00"


def time_query(label: str, sql: str, params: tuple):
    conn = get_connection()
    cur = conn.cursor()

    # 실행 계획 확인 (인덱스를 타는지)
    cur.execute(f"EXPLAIN QUERY PLAN {sql}", params)
    plan = cur.fetchall()
    uses_index = any("USING INDEX" in str(row) for row in plan)

    # 실제 소요 시간 측정 (3회 평균)
    times = []
    for _ in range(3):
        start = time.perf_counter()
        cur.execute(sql, params)
        cur.fetchall()
        times.append((time.perf_counter() - start) * 1000)  # ms

    conn.close()
    avg_ms = sum(times) / len(times)
    index_note = "인덱스 사용 O" if uses_index else "인덱스 사용 X (전체 스캔)"
    print(f"  [{label}] 평균 {avg_ms:.2f}ms - {index_note}")
    for row in plan:
        print(f"    plan: {row}")


def main():
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM product_orders")
    (total_rows,) = cur.fetchone()
    conn.close()
    print(f"=== product_orders 전체 건수: {total_rows:,}건 ===\n")

    now = datetime.now(KST)
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    today_end = now

    time_query(
        "오늘 총매출 집계",
        "SELECT COUNT(*), COALESCE(SUM(total_payment_amount), 0) FROM product_orders WHERE payment_date >= ? AND payment_date < ?",
        (today_start.strftime(FMT), today_end.strftime(FMT)),
    )

    time_query(
        "오늘 취소 집계",
        "SELECT COUNT(*), COALESCE(SUM(total_payment_amount), 0) FROM product_orders WHERE payment_date >= ? AND payment_date < ? AND product_order_status = 'CANCELED'",
        (today_start.strftime(FMT), today_end.strftime(FMT)),
    )

    month_ago = now - timedelta(days=30)
    time_query(
        "최근 30일 상품 TOP10",
        """
        SELECT product_name, SUM(total_payment_amount) AS revenue
        FROM product_orders WHERE payment_date >= ? AND payment_date < ?
        GROUP BY product_name ORDER BY revenue DESC LIMIT 10
        """,
        (month_ago.strftime(FMT), now.strftime(FMT)),
    )

    print("\n(참고: '인덱스 사용 X'가 하나라도 보이면 db_setup.py를 아직 안 돌렸거나,")
    print(" 옛날 orders.db 파일을 그대로 쓰고 있는 건 아닌지 확인해주세요.)")


if __name__ == "__main__":
    main()
