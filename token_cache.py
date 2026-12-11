"""
네이버 커머스 API 액세스 토큰 캐싱

문제: sync_orders.py는 작업 스케줄러가 1분마다 새 파이썬 프로세스로 실행합니다.
     메모리에만 토큰을 저장해두면 프로세스가 끝나는 순간 사라지므로, 매번 새로
     토큰을 발급받게 되어 비효율적입니다 (토큰 유효시간은 3시간인데 1분마다 재발급).

해결: 토큰을 파일(.token_cache.json)에 저장해두고, 여러 번의 프로세스 실행에
     걸쳐 재사용합니다. 만료 10분 전부터는 안전하게 새로 발급받습니다.

사용법 (기존 코드):
    token_info = get_access_token(CLIENT_ID, CLIENT_SECRET)
    access_token = token_info["access_token"]

사용법 (캐싱 적용):
    access_token = get_cached_token(CLIENT_ID, CLIENT_SECRET)
"""

import json
import os
import time
from typing import Optional

from auth_test import get_access_token

TOKEN_CACHE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".token_cache.json")
SAFETY_MARGIN_SECONDS = 600  # 만료 10분 전이면 미리 새로 발급 (경계에서 만료되는 것 방지)


def _load_cache() -> Optional[dict]:
    if not os.path.exists(TOKEN_CACHE_PATH):
        return None
    try:
        with open(TOKEN_CACHE_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, OSError):
        return None


def _save_cache(access_token: str, expires_at: float):
    data = {"access_token": access_token, "expires_at": expires_at}
    with open(TOKEN_CACHE_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f)


def get_cached_token(client_id: str, client_secret: str) -> str:
    """캐시에 유효한 토큰이 있으면 재사용하고, 없거나 만료 임박이면 새로 발급받아 캐싱합니다."""
    cached = _load_cache()
    now = time.time()

    if cached and cached.get("expires_at", 0) - now > SAFETY_MARGIN_SECONDS:
        remaining_min = int((cached["expires_at"] - now) / 60)
        print(f"  -> 캐시된 토큰 재사용 (남은 유효시간 약 {remaining_min}분)")
        return cached["access_token"]

    # 캐시가 없거나 만료 임박 -> 새로 발급
    print("  -> 캐시된 토큰이 없거나 만료 임박, 새로 발급받습니다")
    token_info = get_access_token(client_id, client_secret)
    access_token = token_info["access_token"]
    expires_in = token_info.get("expires_in", 10800)
    expires_at = now + expires_in
    _save_cache(access_token, expires_at)
    return access_token