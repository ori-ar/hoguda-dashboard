"""
SQLite 데이터베이스 초기 설정

주문 데이터 사본을 저장할 테이블을 만듭니다.
(고객 개인정보(이름/연락처/주소)는 매출 대시보드에 불필요하므로 저장하지 않습니다)
"""

import sqlite3

DB_PATH = "orders.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS product_orders (
    product_order_id           TEXT PRIMARY KEY,
    order_id                   TEXT NOT NULL,
    order_date                 TEXT,
    payment_date                TEXT,
    payment_means               TEXT,
    product_id                   TEXT,
    product_name                  TEXT,
    quantity                       INTEGER,
    remain_quantity                 INTEGER,
    unit_price                       INTEGER,
    total_product_amount              INTEGER,
    total_payment_amount              INTEGER,
    remain_payment_amount             INTEGER,   -- 취소/반품 반영 후 순결제금액
    delivery_fee_amount                INTEGER,   -- 배송비 (매출 계산 시 제외 대상)
    coupon_discount_amount              INTEGER,   -- 쿠폰 할인 합계, 판매자/관리자 부담 모두 포함 (매출 계산 시 제외 대상)
    pay_location_type                    TEXT,   -- PC / MOBILE 접근 경로 구분
    inflow_path                           TEXT,   -- 유입경로 (예: 검색>쇼핑검색(네이버쇼핑))
    pickup_date                            TEXT,   -- 집화(발송)처리일시 -- 빠른정산 기준일(집화+1영업일) 계산용
    model_name                              TEXT,   -- standardPurchaseOptions 중 "적용모델" 값 (기종별 매출 분석용)
    orderer_hash                             TEXT,   -- 주문자 식별값(ordererNo)을 SHA-256 해시한 값. 원본 회원번호는 저장하지 않음 (신규/재구매 분석용, 개인정보 아님)
    payment_commission                   INTEGER,
    expected_settlement_amount            INTEGER,   -- 수수료 차감 후 정산 예정액
    product_order_status                   TEXT,
    claim_type                              TEXT,
    claim_status                             TEXT,
    last_changed_type                         TEXT,
    last_changed_date                          TEXT,
    synced_at                                   TEXT
);

CREATE TABLE IF NOT EXISTS sync_log (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    synced_from     TEXT,
    synced_to        TEXT,
    changed_count      INTEGER,
    detail_count         INTEGER,
    started_at              TEXT,
    finished_at               TEXT,
    status                       TEXT,
    error_message                  TEXT
);

CREATE TABLE IF NOT EXISTS settlements (
    settle_expect_date          TEXT PRIMARY KEY,   -- 정산 예정/완료일 (예: 2026-08-24)
    settle_basis_start_date      TEXT,
    settle_basis_end_date         TEXT,
    settle_complete_date           TEXT,   -- NULL이면 아직 미완료(=예정 상태)
    settle_amount                    INTEGER,   -- 최종 정산액 (완료/예정 공통, 네이버가 직접 계산)
    pay_settle_amount                 INTEGER,
    commission_settle_amount           INTEGER,
    benefit_settle_amount                INTEGER,
    deduction_restore_settle_amount       INTEGER,
    pay_holdback_amount                     INTEGER,
    minus_charge_amount                      INTEGER,
    difference_settle_amount                  INTEGER,
    return_care_settle_amount                  INTEGER,
    normal_settle_amount                        INTEGER,
    quick_settle_amount                          INTEGER,
    synced_at                                     TEXT
);

CREATE TABLE IF NOT EXISTS visitor_snapshots (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    checked_at   TEXT UNIQUE,   -- competitor_visits.db(외부, 사용자가 직접 관리)에서 복사해온 수집 시각
    today_visit  INTEGER,
    total_visit  INTEGER
);

-- 대시보드 쿼리 대부분이 payment_date 구간(WHERE payment_date >= ? AND < ?)으로
-- 필터링하는데, 인덱스가 없으면 매번 테이블 전체를 훑게 됩니다. 데이터가 몇 개월치로
-- 쌓이면서 이게 체감 지연의 주 원인이 되어 추가합니다. (기존 데이터/쿼리 결과에는
-- 영향 없음 - 조회 속도만 빨라짐)
CREATE INDEX IF NOT EXISTS idx_product_orders_payment_date ON product_orders(payment_date);
CREATE INDEX IF NOT EXISTS idx_product_orders_status ON product_orders(product_order_status);
CREATE INDEX IF NOT EXISTS idx_product_orders_last_changed_date ON product_orders(last_changed_date);
CREATE INDEX IF NOT EXISTS idx_settlements_complete_date ON settlements(settle_complete_date);
CREATE INDEX IF NOT EXISTS idx_visitor_snapshots_checked_at ON visitor_snapshots(checked_at);
"""

# 이미 만들어진 orders.db에는 없을 수 있는 컬럼들.
# (컬럼, 타입) 형태로 추가하면 기존 데이터는 그대로 두고 컬럼만 안전하게 붙습니다.
NEW_COLUMNS = [
    ("delivery_fee_amount", "INTEGER"),
    ("coupon_discount_amount", "INTEGER"),
    ("pay_location_type", "TEXT"),
    ("inflow_path", "TEXT"),
    ("pickup_date", "TEXT"),
    ("model_name", "TEXT"),
    ("orderer_hash", "TEXT"),
    ("cancel_reason", "TEXT"),            # 취소 사유 코드 (예: PRODUCT_UNSATISFIED_BY_PURCHASER)
    ("cancel_detailed_reason", "TEXT"),   # 취소 상세 사유 (사람이 읽을 수 있는 텍스트)
    ("cancel_completed_date", "TEXT"),    # 취소 완료일
    ("return_reason", "TEXT"),            # 반품 사유 코드
    ("return_detailed_reason", "TEXT"),   # 반품 상세 사유
    ("return_completed_date", "TEXT"),    # 반품 완료일
]


def _ensure_columns(conn):
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(product_orders)")
    existing = {row[1] for row in cur.fetchall()}
    for column, coltype in NEW_COLUMNS:
        if column not in existing:
            cur.execute(f"ALTER TABLE product_orders ADD COLUMN {column} {coltype}")
            print(f"[마이그레이션] product_orders.{column} 컬럼을 추가했습니다.")


def get_connection():
    """모든 코드가 이 함수로 연결을 얻도록 통일.
    WAL 모드: 읽기(대시보드)와 쓰기(sync_orders.py 등 스케줄러)가 서로 덜 막게 해줌.
    timeout: 다른 프로세스가 쓰는 중이면 즉시 실패하지 않고 최대 10초까지 기다림."""
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    conn = get_connection()
    conn.executescript(SCHEMA)
    _ensure_columns(conn)
    conn.commit()
    conn.close()
    print(f"[완료] {DB_PATH}에 테이블 생성/확인 완료")


if __name__ == "__main__":
    init_db()