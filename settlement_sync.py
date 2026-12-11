"""
네이버 커머스 API - 정산 내역 수집

GET /v1/pay-settle/settle/daily 를 호출해서 정산 데이터를 가져옵니다.

핵심 발견: settleCompleteDate가 null인 항목이 "아직 확정 안 된 다음 정산 예정"
건입니다. settleExpectDate가 그 정산이 언제 이루어질지, settleAmount가
(수수료/혜택/반품안심케어 등을 이미 다 반영해서) 네이버가 직접 계산한
예정 금액입니다. 완료된 뒤에는 settleCompleteDate가 채워지고 금액이
최종 확정됩니다.

이 모듈은 sync_orders.py의 1분 주기 동기화에 얹혀서 같이 실행되도록
설계되었습니다 (정산 예정 금액이 하루 동안 계속 바뀔 수 있어서, 최신
상태로 유지하려면 자주 갱신하는 게 좋습니다).
"""

from datetime import datetime, timedelta, timezone

import requests

from db_setup import get_connection

SETTLE_URL = "https://api.commerce.naver.com/external/v1/pay-settle/settle/daily"
KST = timezone(timedelta(hours=9))

# 조회 범위: 과거 며칠 + 오늘 (완료분 갱신 확인용 + 예정분 확보용)
LOOKBACK_DAYS = 10


def fetch_daily_settlements(access_token: str, start_date: str, end_date: str, page_number: int = 1) -> dict:
    params = {
        "startDate": start_date,
        "endDate": end_date,
        "pageNumber": page_number,
    }
    headers = {"Authorization": f"Bearer {access_token}"}
    response = requests.get(SETTLE_URL, params=params, headers=headers)

    if response.status_code != 200:
        print("  [정산] 응답 코드:", response.status_code)
        print("  [정산] 응답 본문:", response.text)
        response.raise_for_status()

    return response.json()


def upsert_settlements(elements: list):
    if not elements:
        return
    conn = get_connection()
    cur = conn.cursor()
    now_str = datetime.now(KST).isoformat()

    for el in elements:
        cur.execute(
            """
            INSERT INTO settlements (
                settle_expect_date, settle_basis_start_date, settle_basis_end_date,
                settle_complete_date, settle_amount, pay_settle_amount,
                commission_settle_amount, benefit_settle_amount, deduction_restore_settle_amount,
                pay_holdback_amount, minus_charge_amount, difference_settle_amount,
                return_care_settle_amount, normal_settle_amount, quick_settle_amount, synced_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(settle_expect_date) DO UPDATE SET
                settle_basis_start_date=excluded.settle_basis_start_date,
                settle_basis_end_date=excluded.settle_basis_end_date,
                settle_complete_date=excluded.settle_complete_date,
                settle_amount=excluded.settle_amount,
                pay_settle_amount=excluded.pay_settle_amount,
                commission_settle_amount=excluded.commission_settle_amount,
                benefit_settle_amount=excluded.benefit_settle_amount,
                deduction_restore_settle_amount=excluded.deduction_restore_settle_amount,
                pay_holdback_amount=excluded.pay_holdback_amount,
                minus_charge_amount=excluded.minus_charge_amount,
                difference_settle_amount=excluded.difference_settle_amount,
                return_care_settle_amount=excluded.return_care_settle_amount,
                normal_settle_amount=excluded.normal_settle_amount,
                quick_settle_amount=excluded.quick_settle_amount,
                synced_at=excluded.synced_at
            """,
            (
                el.get("settleExpectDate"),
                el.get("settleBasisStartDate"),
                el.get("settleBasisEndDate"),
                el.get("settleCompleteDate"),
                el.get("settleAmount"),
                el.get("paySettleAmount"),
                el.get("commissionSettleAmount"),
                el.get("benefitSettleAmount"),
                el.get("deductionRestoreSettleAmount"),
                el.get("payHoldbackAmount"),
                el.get("minusChargeAmount"),
                el.get("differenceSettleAmount"),
                el.get("returnCareSettleAmount"),
                el.get("normalSettleAmount"),
                el.get("quickSettleAmount"),
                now_str,
            ),
        )

    conn.commit()
    conn.close()


def sync_settlements(access_token: str):
    """최근 LOOKBACK_DAYS일 ~ 오늘+5일 범위로 정산 내역을 조회해서 저장.
    (완료분 재확인 + 예정분 최신화를 한 번에 처리)"""
    now = datetime.now(KST)
    start = (now - timedelta(days=LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    end = (now + timedelta(days=5)).strftime("%Y-%m-%d")

    page = 1
    total_saved = 0
    while True:
        result = fetch_daily_settlements(access_token, start, end, page_number=page)
        elements = result.get("elements") or []
        upsert_settlements(elements)
        total_saved += len(elements)

        pagination = result.get("pagination") or {}
        total_pages = pagination.get("totalPages", 1)
        if page >= total_pages:
            break
        page += 1

    return total_saved
