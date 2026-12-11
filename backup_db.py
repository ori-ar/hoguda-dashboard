"""
orders.db 백업 + 용량 정리 스크립트

흐름:
    1) SQLite 공식 백업 API로 안전하게 스냅샷 복사
       (WAL 모드에서도 기록 중인 데이터 누락 없이 안전함 - 단순 파일 복사와 다름)
    2) 원본 DB에 VACUUM 실행 (삭제/갱신으로 조각난 공간 정리, 파일 용량 축소)
    3) 보관 기간(기본 14일)이 지난 오래된 백업 파일 자동 삭제

실행:
    python backup_db.py
    (Windows 작업 스케줄러에 매일 새벽 한 번 등록해서 씁니다 - run_backup.bat 참고)
"""

import glob
import os
import sqlite3
from datetime import datetime, timedelta, timezone

from db_setup import DB_PATH

KST = timezone(timedelta(hours=9))
BACKUP_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "backups")
RETENTION_DAYS = 14  # 이보다 오래된 백업 파일은 자동 삭제


def backup_database() -> str:
    """SQLite 공식 백업 API 사용. WAL 모드에서도 안전하게 일관된 스냅샷을 만듭니다."""
    os.makedirs(BACKUP_DIR, exist_ok=True)
    now = datetime.now(KST)
    backup_path = os.path.join(BACKUP_DIR, f"orders_{now.strftime('%Y%m%d_%H%M%S')}.db")

    src = sqlite3.connect(DB_PATH)
    dst = sqlite3.connect(backup_path)
    with dst:
        src.backup(dst)
    dst.close()
    src.close()

    size_mb = os.path.getsize(backup_path) / (1024 * 1024)
    print(f"[완료] 백업 저장: {backup_path} ({size_mb:.2f}MB)")
    return backup_path


def vacuum_database():
    """원본 DB 파일을 재정리해서 조각난 공간을 회수 (용량 축소 효과)"""
    before_mb = os.path.getsize(DB_PATH) / (1024 * 1024)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("VACUUM")
    conn.close()
    after_mb = os.path.getsize(DB_PATH) / (1024 * 1024)
    print(f"[완료] VACUUM 정리: {before_mb:.2f}MB -> {after_mb:.2f}MB")


def cleanup_old_backups():
    cutoff = datetime.now(KST) - timedelta(days=RETENTION_DAYS)
    removed = 0
    for path in glob.glob(os.path.join(BACKUP_DIR, "orders_*.db")):
        mtime = datetime.fromtimestamp(os.path.getmtime(path), tz=KST)
        if mtime < cutoff:
            os.remove(path)
            removed += 1
    print(f"[완료] {RETENTION_DAYS}일 지난 백업 {removed}개 삭제")


def main():
    print(f"=== DB 백업 시작 ({datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S')}) ===")
    backup_database()
    vacuum_database()
    cleanup_old_backups()
    print("=== DB 백업 완료 ===\n")


if __name__ == "__main__":
    main()
