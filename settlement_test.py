"""
네이버 커머스 API - 일별 정산 내역 조회 테스트

'정산' API 그룹 권한이 새로 추가되어, 실제 정산 데이터를 API로 받아올 수 있는지
확인하는 테스트 스크립트입니다. (지금까지는 expected_settlement_amount로
추정치만 계산했는데, 이제 진짜 확정된 정산 내역을 직접 조회할 수 있습니다)

커머스API센터 문서 기준:
    GET /v1/pay-settle/settle/daily
    필수 파라미터:
        startDate (date, 예: 2022-01-01) - 조회 시작일
        endDate   (date, 예: 2022-02-01) - 조회 종료일
        pageNumber (int32, 예: 1) - 페이지 번호

실행:
    python settlement_test.py
"""

import os
import json
from datetime import datetime, timedelta, timezone

import requests
from dotenv import load_dotenv

from auth_test import get_access_token

load_dotenv()
CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")
SETTLE_URL = "https://api.commerce.naver.com/external/v1/pay-settle/settle/daily"

KST = timezone(timedelta(hours=9))


def get_daily_settlements(access_token: str, start_date: str, end_date: str, page_number: int = 1) -> dict:
    params = {
        "startDate": start_date,
        "endDate": end_date,
        "pageNumber": page_number,
    }
    headers = {"Authorization": f"Bearer {access_token}"}

    response = requests.get(SETTLE_URL, params=params, headers=headers)

    if response.status_code != 200:
        print("응답 코드:", response.status_code)
        print("응답 본문:", response.text)
        response.raise_for_status()

    return response.json()


if __name__ == "__main__":
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    print("토큰 발급 중 (새 권한 반영을 위해 캐시 무시하고 직접 발급)...")
    token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
    access_token = token_info["access_token"]

    now = datetime.now(KST)
    # 처리중/예정 건이 조금이라도 보이는지 확인하기 위해 오늘 이후 며칠까지 포함해서 조회
    start = (now - timedelta(days=7)).strftime("%Y-%m-%d")
    end = (now + timedelta(days=5)).strftime("%Y-%m-%d")

    print(f"조회 구간: {start} ~ {end}\n")

    result = get_daily_settlements(access_token, start, end, page_number=1)

    print("=== 원본 응답 ===\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))