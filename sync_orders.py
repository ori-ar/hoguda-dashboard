"""
네이버 커머스 API - 주문 동기화 파이프라인 (증분 동기화판)

흐름:
    1) sync_log에서 "마지막으로 성공한 동기화 시각"을 확인
       - 있으면: 그 시각(약간의 overlap 포함)부터 지금까지만 조회 (증분)
       - 없으면(최초 실행): 최근 24시간을 백필
    2) 토큰 발급
    3) 변경된 상품주문 ID 수집 (페이지네이션)
    4) 상세 정보(금액/상품명) 조회 (청크 단위)
    5) SQLite에 upsert
    6) sync_log에 이번 실행 결과 기록 (성공/실패 모두)

이 스크립트를 Windows 작업 스케줄러에 등록해 N분마다 돌리면
"준실시간 매출 수집기"가 완성됩니다.
"""

import hashlib
import logging
import os
import sqlite3
from datetime import datetime, timezone, timedelta
from logging.handlers import RotatingFileHandler

from dotenv import load_dotenv

from token_cache import get_cached_token
from order_test import get_all_changed_product_orders
from order_detail_test import get_product_order_details
from db_setup import init_db, DB_PATH, get_connection
from settlement_sync import sync_settlements

load_dotenv()
CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")

KST = timezone(timedelta(hours=9))
OVERLAP_MINUTES = 3   # 경계값 누락 방지용 여유 시간
MAX_WINDOW_HOURS = 24  # API 제약(최대 24시간)

# 로그 파일 위치/용량 관리
# 1분마다 실행되는 스크립트라 print()로 그냥 쌓으면 로그가 DB보다 커짐 -> 자동 로테이션 적용
# 파일에는 이 logger로 남기는 "요약"만 기록되고, 페이지별 수신 건수 같은 상세 출력(print)은
# 터미널에서 직접 실행할 때만 보이고 파일에는 안 쌓입니다.
LOG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sync_log.txt")

logger = logging.getLogger("sync_orders")
logger.setLevel(logging.INFO)
if not logger.handlers:
    file_handler = RotatingFileHandler(
        LOG_PATH, maxBytes=1 * 1024 * 1024, backupCount=3, encoding="utf-8-sig"
    )  # 파일당 최대 1MB, 백업 3개까지만 -> 전체 최대 약 4MB로 제한
    file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(console_handler)



def get_last_sync_to():
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT synced_to FROM sync_log WHERE status = 'SUCCESS' ORDER BY id DESC LIMIT 1"
    )
    row = cur.fetchone()
    conn.close()
    return row[0] if row else None


def log_sync_start(synced_from: str, synced_to: str) -> int:
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO sync_log (synced_from, synced_to, started_at, status) VALUES (?,?,?,?)",
        (synced_from, synced_to, datetime.now(KST).isoformat(), "RUNNING"),
    )
    conn.commit()
    log_id = cur.lastrowid
    conn.close()
    return log_id


def log_sync_finish(log_id: int, changed_count: int, detail_count: int, status: str, error_message: str = None):
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        UPDATE sync_log
        SET changed_count=?, detail_count=?, finished_at=?, status=?, error_message=?
        WHERE id=?
        """,
        (changed_count, detail_count, datetime.now(KST).isoformat(), status, error_message, log_id),
    )
    conn.commit()
    conn.close()


def _sum_coupon_discount(po: dict) -> int:
    """appliedCoupons 배열의 couponDiscountAmount를 모두 합산
    (판매자 부담/관리자(네이버) 부담 쿠폰 구분 없이 전부 포함)"""
    coupons = po.get("appliedCoupons") or []
    return sum(c.get("couponDiscountAmount", 0) or 0 for c in coupons)


def _extract_model_name(po: dict):
    """standardPurchaseOptions 배열에서 optionName이 '적용모델'인 항목의 값을 반환.
    없으면 None (칫솔처럼 기종 구분이 없는 상품 등)"""
    options = po.get("standardPurchaseOptions") or []
    for opt in options:
        if opt.get("optionName") == "적용모델":
            return opt.get("valueName")
    return None


def _hash_orderer(order: dict):
    """주문자 식별값(ordererNo)을 SHA-256으로 해시. 원본 회원번호는 저장하지 않음.
    (신규/재구매 판별에는 쓰지만, 이 값만으로는 실제 회원을 역으로 알아낼 수 없음)"""
    orderer_no = order.get("ordererNo")
    if not orderer_no:
        return None
    return hashlib.sha256(str(orderer_no).encode("utf-8")).hexdigest()


def upsert_product_orders(details: list, changed_map: dict):
    conn = get_connection()
    cur = conn.cursor()
    now_str = datetime.now(KST).isoformat()

    for item in details:
        order = item.get("order", {})
        po = item.get("productOrder", {})
        delivery = item.get("delivery", {})
        cancel_info = item.get("cancel") or {}
        return_info = item.get("return") or {}
        product_order_id = po.get("productOrderId")
        changed_meta = changed_map.get(product_order_id, {})
        coupon_discount_amount = _sum_coupon_discount(po)
        model_name = _extract_model_name(po)
        orderer_hash = _hash_orderer(order)

        cur.execute(
            """
            INSERT INTO product_orders (
                product_order_id, order_id, order_date, payment_date, payment_means,
                product_id, product_name, quantity, remain_quantity, unit_price,
                total_product_amount, total_payment_amount, remain_payment_amount,
                delivery_fee_amount, coupon_discount_amount, pay_location_type, inflow_path,
                pickup_date, model_name, orderer_hash,
                payment_commission, expected_settlement_amount,
                product_order_status, claim_type, claim_status,
                cancel_reason, cancel_detailed_reason, cancel_completed_date,
                return_reason, return_detailed_reason, return_completed_date,
                last_changed_type, last_changed_date, synced_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(product_order_id) DO UPDATE SET
                order_date=excluded.order_date,
                payment_date=excluded.payment_date,
                payment_means=excluded.payment_means,
                product_id=excluded.product_id,
                product_name=excluded.product_name,
                quantity=excluded.quantity,
                remain_quantity=excluded.remain_quantity,
                unit_price=excluded.unit_price,
                total_product_amount=excluded.total_product_amount,
                total_payment_amount=excluded.total_payment_amount,
                remain_payment_amount=excluded.remain_payment_amount,
                delivery_fee_amount=excluded.delivery_fee_amount,
                coupon_discount_amount=excluded.coupon_discount_amount,
                pay_location_type=excluded.pay_location_type,
                inflow_path=excluded.inflow_path,
                pickup_date=excluded.pickup_date,
                model_name=excluded.model_name,
                orderer_hash=excluded.orderer_hash,
                payment_commission=excluded.payment_commission,
                expected_settlement_amount=excluded.expected_settlement_amount,
                product_order_status=excluded.product_order_status,
                claim_type=excluded.claim_type,
                claim_status=excluded.claim_status,
                cancel_reason=excluded.cancel_reason,
                cancel_detailed_reason=excluded.cancel_detailed_reason,
                cancel_completed_date=excluded.cancel_completed_date,
                return_reason=excluded.return_reason,
                return_detailed_reason=excluded.return_detailed_reason,
                return_completed_date=excluded.return_completed_date,
                last_changed_type=COALESCE(excluded.last_changed_type, product_orders.last_changed_type),
                last_changed_date=COALESCE(excluded.last_changed_date, product_orders.last_changed_date),
                synced_at=excluded.synced_at
            """,
            (
                product_order_id,
                order.get("orderId"),
                order.get("orderDate"),
                order.get("paymentDate"),
                order.get("paymentMeans"),
                po.get("productId"),
                po.get("productName"),
                po.get("quantity"),
                po.get("remainQuantity"),
                po.get("unitPrice"),
                po.get("totalProductAmount"),
                po.get("totalPaymentAmount"),
                po.get("remainPaymentAmount"),
                po.get("deliveryFeeAmount", 0),
                coupon_discount_amount,
                order.get("payLocationType"),
                po.get("inflowPath"),
                delivery.get("pickupDate"),
                model_name,
                orderer_hash,
                po.get("paymentCommission"),
                po.get("expectedSettlementAmount"),
                po.get("productOrderStatus"),
                po.get("claimType"),
                po.get("claimStatus"),
                cancel_info.get("cancelReason"),
                cancel_info.get("cancelDetailedReason"),
                cancel_info.get("cancelCompletedDate"),
                return_info.get("returnReason"),
                return_info.get("returnDetailedReason"),
                return_info.get("returnCompletedDate"),
                changed_meta.get("lastChangedType"),
                changed_meta.get("lastChangedDate"),
                now_str,
            ),
        )

    conn.commit()
    conn.close()


def print_summary():
    """상태별 집계 상세 - 콘솔 전용 (파일 로그에는 안 남음, 터미널에서 직접 실행할 때만 보임)"""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT product_order_status, COUNT(*), SUM(remain_payment_amount)
        FROM product_orders GROUP BY product_order_status ORDER BY 3 DESC
        """
    )
    rows = cur.fetchall()
    conn.close()

    print("\n[상태별 집계 미리보기 (remain_payment_amount 기준)]")
    print(f"{'상태':<20}{'건수':>8}{'금액합계':>15}")
    total = 0
    for status, count, amount in rows:
        amount = amount or 0
        total += amount
        print(f"{status:<20}{count:>8}{amount:>15,}")
    print(f"\n현재 DB 전체 순매출 합계: {total:,}원")
    return total


def run_sync():
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요.")

    init_db()

    now = datetime.now(KST)
    last_synced_to_str = get_last_sync_to()

    if last_synced_to_str:
        from_dt = datetime.fromisoformat(last_synced_to_str) - timedelta(minutes=OVERLAP_MINUTES)
    else:
        from_dt = now - timedelta(hours=24)
        logger.info("[최초 동기화] sync_log 이력이 없어 최근 24시간을 백필합니다.")

    # API 제약(최대 24시간) 안전장치: 스케줄러가 오래 멈췄다 재개된 경우 대비
    if now - from_dt > timedelta(hours=MAX_WINDOW_HOURS):
        logger.warning("마지막 동기화 이후 24시간이 넘게 지나 일부 구간이 누락될 수 있습니다. 최근 24시간만 수집합니다.")
        from_dt = now - timedelta(hours=MAX_WINDOW_HOURS)

    to_dt = now
    log_id = log_sync_start(from_dt.isoformat(), to_dt.isoformat())

    try:
        access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)

        # 페이지별 수신 건수 등 상세 진행상황은 order_test.py 내부에서 print()로 출력됨
        # (콘솔에서 직접 실행할 때만 보이고, 파일 로그에는 안 남음 - 용량 관리 목적)
        changed_items = get_all_changed_product_orders(access_token, from_dt=from_dt, to_dt=to_dt)
        changed_map = {item["productOrderId"]: item for item in changed_items}
        product_order_ids = list(changed_map.keys())

        details = []
        if product_order_ids:
            details = get_product_order_details(access_token, product_order_ids)
            upsert_product_orders(details, changed_map)

        log_sync_finish(log_id, len(product_order_ids), len(details), "SUCCESS")
        total = print_summary()
        logger.info(f"동기화 완료 - 변경 {len(product_order_ids)}건, 저장 {len(details)}건, 현재 순매출 합계 {total:,}원")

        # 정산 데이터 수집은 별도 실패 허용 (여기서 에러 나도 위 주문 동기화 성공 기록엔 영향 없음)
        try:
            settle_count = sync_settlements(access_token)
            logger.info(f"정산 데이터 갱신 - {settle_count}건")
        except Exception as settle_err:
            logger.error(f"정산 데이터 수집 실패 (주문 동기화는 정상 완료됨): {settle_err}")

    except Exception as e:
        log_sync_finish(log_id, 0, 0, "FAILED", str(e))
        logger.error(f"동기화 실패: {e}")
        raise


if __name__ == "__main__":
    run_sync()
