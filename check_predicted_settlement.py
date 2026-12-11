"""
"다음 정산 예상 기준금액(베타)" 카드가 왜 비어있는지 진단하는 스크립트

get_predicted_settlement_basis()와 동일한 계산 과정을 그대로 출력해서,
어느 단계에서 왜 None이 나오는지 확인합니다.

실행:
    python check_predicted_settlement.py
"""

from datetime import datetime, timedelta, timezone

from db_setup import init_db, get_connection

KST = timezone(timedelta(hours=9))
SETTLE_CUTOFF_HOUR = 17
SETTLE_CUTOFF_MINUTE = 30


def main():
    init_db()
    conn = get_connection()
    cur = conn.cursor()

    print("=== settlements 테이블 최근 5건 ===")
    cur.execute(
        """
        SELECT settle_expect_date, settle_basis_start_date, settle_basis_end_date, settle_complete_date
        FROM settlements ORDER BY settle_expect_date DESC LIMIT 5
        """
    )
    for row in cur.fetchall():
        print(f"  예정일={row[0]}, 기준시작={row[1]}, 기준종료={row[2]}, 완료일={row[3] or '(미완료)'}")

    print("\n=== 예측 카드 계산 과정 ===")
    cur.execute("SELECT settle_basis_end_date FROM settlements ORDER BY settle_expect_date DESC LIMIT 1")
    row = cur.fetchone()
    conn.close()

    if not row or not row[0]:
        print("settlements 테이블이 비어있습니다. settlement_sync.py가 정상 동작 중인지 확인해주세요.")
        return

    last_basis_end = datetime.strptime(row[0], "%Y-%m-%d")
    window_start = last_basis_end.replace(
        hour=SETTLE_CUTOFF_HOUR, minute=SETTLE_CUTOFF_MINUTE, second=0, microsecond=0, tzinfo=KST
    )
    print(f"가장 최근 기준종료일: {row[0]}")
    print(f"-> window_start = {window_start}")

    now = datetime.now(KST)
    window_end = now.replace(hour=SETTLE_CUTOFF_HOUR, minute=SETTLE_CUTOFF_MINUTE, second=0, microsecond=0)
    print(f"\n현재 시각: {now}")
    print(f"오늘 17:30 = {window_end}")
    if now < window_end:
        window_end -= timedelta(days=1)
        print(f"-> 아직 오늘 17:30 전이라, window_end를 어제 17:30으로 내림 = {window_end}")
    else:
        print(f"-> 오늘 17:30을 이미 지나서, window_end = 오늘 17:30 그대로")

    print(f"\nwindow_start = {window_start}")
    print(f"window_end   = {window_end}")

    if window_end <= window_start:
        print("\n=> window_end <= window_start 이므로 None 반환 (카드에 '없음' 표시)")
        gap_minutes = (window_start - window_end).total_seconds() / 60
        print(f"   (두 시점 차이: {gap_minutes:.0f}분 - 이만큼 네이버 쪽 기준종료일이 이미 앞서있다는 뜻)")
    else:
        print(f"\n=> 정상적으로 구간이 있어야 하는데 카드에 안 뜬다면 다른 문제입니다 (버그 의심)")


if __name__ == "__main__":
    main()
