"""
동기화 구멍(gap) 탐지 + 자동 백필 스크립트

sync_orders.py는 1분마다 증분 동기화를 하는데, 서버가 꺼져있었거나 스케줄러가
한동안 멈춰있었던 구간이 있으면 그 시간대의 상태변경(특히 취소/반품완료 같은
이벤트)을 놓칠 수 있습니다. 이 스크립트는:

    1) sync_log 테이블에서 "연속된 두 성공 동기화 사이에 비정상적으로 큰 시간차"를
       찾아서 구멍이 있었던 구간을 탐지합니다.
    2) 구멍이 발견된 날짜들을, backfill_historical.py의 collect_day()로 다시
       통째로 가져와서 채워넣습니다 (최대 180일 전까지 가능).

주의: collect_day()가 쓰는 API는 lastChangedType/lastChangedDate를 안 주기
때문에, 구멍 기간에 일어난 상태변경의 "정확한 시각"까지는 복구가 안 됩니다.
다만 주문/취소/반품 등 "현재 상태"는 정상적으로 채워집니다 - 완전한 복구는
아니지만, 아무것도 없는 것보다는 훨씬 낫습니다.

실행:
    python check_gaps.py           # 탐지만 하고 보고서만 출력 (안전, 아무것도 안 바꿈)
    python check_gaps.py --fill    # 탐지된 구멍의 날짜들을 실제로 백필까지 실행

정기적으로 (예: 매주 한 번) 돌려보면 좋습니다.
"""

import sys
import time
from datetime import datetime, timedelta, timezone

from db_setup import init_db, get_connection
from token_cache import get_cached_token
from sync_orders import upsert_product_orders
from backfill_historical import collect_day, CLIENT_ID, CLIENT_SECRET

KST = timezone(timedelta(hours=9))
FMT = "%Y-%m-%dT%H:%M:%S.000+09:00"

# 이보다 큰 간격이 연속된 두 성공 동기화 사이에 있으면 "구멍"으로 판단
# (정상적으로는 1분 주기 + 3분 겹침 버퍼라 몇 분 이내여야 정상)
GAP_THRESHOLD_MINUTES = 10


def find_gaps() -> list:
    """sync_log에서 성공한 동기화들을 시간순으로 보면서, 비정상적으로 벌어진
    구간을 찾아 (gap_start, gap_end) 튜플 리스트로 반환."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT synced_from, synced_to
        FROM sync_log
        WHERE status = 'SUCCESS' AND synced_from IS NOT NULL AND synced_to IS NOT NULL
        ORDER BY synced_from ASC
        """
    )
    rows = cur.fetchall()
    conn.close()

    gaps = []
    prev_to = None
    for synced_from_str, synced_to_str in rows:
        try:
            synced_from = datetime.fromisoformat(synced_from_str)
            synced_to = datetime.fromisoformat(synced_to_str)
        except (ValueError, TypeError):
            continue

        if prev_to is not None:
            gap_minutes = (synced_from - prev_to).total_seconds() / 60
            if gap_minutes > GAP_THRESHOLD_MINUTES:
                gaps.append((prev_to, synced_from, gap_minutes))

        if prev_to is None or synced_to > prev_to:
            prev_to = synced_to

    return gaps


def gap_dates(gaps: list) -> list:
    """구멍 구간들을 겹치는 날짜(date) 리스트로 변환 (중복 제거, 오래된 순).
    180일보다 오래된 날짜는 API 한도를 넘어가서 제외합니다."""
    now = datetime.now(KST)
    oldest_allowed = (now - timedelta(days=179)).date()

    dates = set()
    for gap_start, gap_end, _ in gaps:
        d = gap_start.date()
        while d <= gap_end.date():
            if d >= oldest_allowed:
                dates.add(d)
            d += timedelta(days=1)

    return sorted(dates)


def print_report(gaps: list, dates: list):
    if not gaps:
        print("구멍 없음 - 동기화 이력이 연속적으로 잘 이어져 있습니다.")
        return

    print(f"=== 구멍 {len(gaps)}건 발견 ===\n")
    for gap_start, gap_end, gap_minutes in gaps:
        print(f"  {gap_start.strftime('%Y-%m-%d %H:%M')} ~ {gap_end.strftime('%Y-%m-%d %H:%M')} "
              f"({gap_minutes:.0f}분 공백)")

    print(f"\n영향받는 날짜: {len(dates)}일")
    for d in dates:
        print(f"  {d}")


def fill_gaps(dates: list):
    if not dates:
        print("\n채워넣을 날짜가 없습니다.")
        return

    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    init_db()
    print(f"\n토큰 확인 중...")
    access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)

    total_saved = 0
    for i, d in enumerate(dates, start=1):
        day_start = datetime.combine(d, datetime.min.time()).replace(tzinfo=KST)
        day_end = day_start + timedelta(days=1)

        print(f"\n=== [{i}/{len(dates)}] {d} 백필 중... ===")
        contents = collect_day(access_token, day_start, day_end)

        if not contents:
            print("  해당 날짜에 결제 건이 없습니다.")
            continue

        details = [item["content"] for item in contents if "content" in item]
        upsert_product_orders(details, {})
        total_saved += len(details)
        print(f"  [완료] {len(details)}건 저장")

        time.sleep(0.3)

    print(f"\n=== 구멍 백필 완료: 총 {total_saved}건 저장 ===")
    print("(주의: 이 기간에 일어난 상태변경의 정확한 시각(last_changed_date)은 복구되지 않았습니다)")


def main():
    init_db()
    gaps = find_gaps()
    dates = gap_dates(gaps)
    print_report(gaps, dates)

    if "--fill" in sys.argv:
        fill_gaps(dates)
    elif gaps:
        print("\n실제로 채워넣으려면: python check_gaps.py --fill")


if __name__ == "__main__":
    main()
