"""
취소/반품 사유 코드 중 아직 한글 매핑이 안 된 것들을 찾는 스크립트

DB에 실제로 쌓인 cancel_reason / return_reason 값들을 전부 모아서,
dashboard.py의 CANCEL_RETURN_REASON_KO 사전에 없는 것들만 건수와 함께 보여줍니다.
(추측으로 번역을 채우면 틀릴 위험이 있어서, 실제 발생한 코드만 확인 후
정확하게 매핑하기 위한 스크립트입니다)

실행:
    python check_reason_codes.py
"""

from db_setup import init_db, get_connection
from dashboard import CANCEL_RETURN_REASON_KO


def main():
    init_db()
    conn = get_connection()
    cur = conn.cursor()

    cur.execute(
        """
        SELECT cancel_reason AS reason, COUNT(*) FROM product_orders
        WHERE cancel_reason IS NOT NULL
        GROUP BY cancel_reason
        UNION ALL
        SELECT return_reason AS reason, COUNT(*) FROM product_orders
        WHERE return_reason IS NOT NULL
        GROUP BY return_reason
        """
    )
    rows = cur.fetchall()
    conn.close()

    # 취소/반품 양쪽에서 같은 코드가 나올 수 있어 합산
    counts = {}
    for reason, count in rows:
        counts[reason] = counts.get(reason, 0) + count

    known = [r for r in counts if r in CANCEL_RETURN_REASON_KO]
    unknown = [r for r in counts if r not in CANCEL_RETURN_REASON_KO]

    print(f"=== 이미 매핑된 코드 ({len(known)}개) ===")
    for r in sorted(known, key=lambda x: -counts[x]):
        print(f"  {r} -> {CANCEL_RETURN_REASON_KO[r]} ({counts[r]}건)")

    print(f"\n=== 아직 한글 매핑이 안 된 코드 ({len(unknown)}개) ===")
    if not unknown:
        print("  없습니다 - 전부 매핑되어 있어요.")
    for r in sorted(unknown, key=lambda x: -counts[x]):
        print(f"  {r} ({counts[r]}건)")


if __name__ == "__main__":
    main()
