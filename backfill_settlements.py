"""
정산 내역 과거분 일괄 백필 (1회성 스크립트)

sync_settlements()는 1분마다 최근 10일치만 계속 갱신하는 구조라서,
그보다 오래된 완료 정산 내역은 DB에 없습니다. 이 스크립트로 원하는 기간을
한 번에 채워넣습니다. (fetch_daily_settlements / upsert_settlements는
settlement_sync.py 걸 그대로 재사용)

실행:
    python backfill_settlements.py
    (기본 180일. 범위를 바꾸려면 아래 DAYS_BACK 값을 수정하세요)

주의: 이 API는 한 번에 조회 가능한 구간이 "시작일~종료일 1달 이내"로 제한되어
있습니다 (실제로 180일을 한 번에 조회해보고 확인함). 그래서 전체 기간을
28일 단위(안전하게 30일보다 살짝 적게)로 잘라서 여러 번 나눠 호출합니다.
"""

import os
import time
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv

from db_setup import init_db
from token_cache import get_cached_token
from settlement_sync import fetch_daily_settlements, upsert_settlements

load_dotenv()
CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")

KST = timezone(timedelta(hours=9))
DAYS_BACK = 180
CHUNK_DAYS = 28  # API 제약(1달 이내)에 맞춰 안전하게 28일 단위로 분할


def daterange_chunks(start_date, end_date, chunk_days):
    """start_date~end_date를 chunk_days 단위 구간 리스트로 쪼갬"""
    chunks = []
    current = start_date
    while current < end_date:
        chunk_end = min(current + timedelta(days=chunk_days), end_date)
        chunks.append((current, chunk_end))
        current = chunk_end
    return chunks


def main():
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    init_db()
    print("토큰 확인 중 (캐시된 토큰이 유효하면 재사용)...")
    access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)

    now = datetime.now(KST)
    overall_start = (now - timedelta(days=DAYS_BACK)).date()
    overall_end = now.date()

    chunks = daterange_chunks(overall_start, overall_end, CHUNK_DAYS)
    print(f"전체 구간: {overall_start} ~ {overall_end} ({len(chunks)}개 구간으로 분할)\n")

    total_saved = 0
    for i, (chunk_start, chunk_end) in enumerate(chunks, start=1):
        start_str = chunk_start.strftime("%Y-%m-%d")
        end_str = chunk_end.strftime("%Y-%m-%d")
        print(f"=== [{i}/{len(chunks)}] {start_str} ~ {end_str} 조회 중... ===")

        page = 1
        chunk_saved = 0
        while True:
            result = fetch_daily_settlements(access_token, start_str, end_str, page_number=page)
            elements = result.get("elements") or []
            upsert_settlements(elements)
            chunk_saved += len(elements)

            pagination = result.get("pagination") or {}
            total_pages = pagination.get("totalPages", 1)
            if page >= total_pages:
                break
            page += 1

        print(f"  -> {chunk_saved}건 저장")
        total_saved += chunk_saved
        time.sleep(0.3)  # 구간 사이에 살짝 여유

    print(f"\n=== 전체 완료: 총 {total_saved}건 저장 ===")


if __name__ == "__main__":
    main()