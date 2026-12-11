"""
네이버 커머스 API - 인증 토큰 발급 테스트

가장 먼저 이 스크립트로 access_token이 정상 발급되는지 확인합니다.
이게 통과되어야 이후 주문 조회 등 나머지 API 호출이 가능합니다.

사전 준비:
    1. 같은 폴더에 .env 파일을 만들고 아래 값을 채워주세요.
       NAVER_CLIENT_ID=발급받은_클라이언트_ID
       NAVER_CLIENT_SECRET=발급받은_클라이언트_시크릿
    2. pip install -r requirements.txt
"""

import os
import time
import base64

import bcrypt
import requests
from dotenv import load_dotenv

load_dotenv()

CLIENT_ID = os.getenv("NAVER_CLIENT_ID")
CLIENT_SECRET = os.getenv("NAVER_CLIENT_SECRET")
TOKEN_URL = "https://api.commerce.naver.com/external/v1/oauth2/token"


def get_access_token(client_id: str, client_secret: str, account_type: str = "SELF") -> dict:
    """
    네이버 커머스 API 인증 토큰 발급

    account_type:
        "SELF"   - 내스토어 애플리케이션 (본인 스토어를 직접 연동하는 경우)
        "SELLER" - API대행사가 판매자를 대신해 발급하는 경우

    서명 방식:
        timestamp     = 현재 시각(밀리초, 문자열)
        password      = client_id + "_" + timestamp
        client_secret_sign = base64( bcrypt(password, salt=client_secret) )

        client_secret 자체가 bcrypt salt 포맷으로 발급되기 때문에,
        client_secret을 그대로 salt로 사용합니다.
    """
    timestamp = str(int(time.time() * 1000))
    password = f"{client_id}_{timestamp}"

    hashed = bcrypt.hashpw(password.encode("utf-8"), client_secret.encode("utf-8"))
    client_secret_sign = base64.b64encode(hashed).decode("utf-8")

    payload = {
        "client_id": client_id,
        "timestamp": timestamp,
        "client_secret_sign": client_secret_sign,
        "grant_type": "client_credentials",
        "type": account_type,
    }

    response = requests.post(TOKEN_URL, data=payload)

    if response.status_code != 200:
        # 401 + GW.AUTHN 코드가 뜨면 서명 생성 로직이나 시각 동기화 문제일 확률이 높습니다.
        print("응답 코드:", response.status_code)
        print("응답 본문:", response.text)
        response.raise_for_status()

    return response.json()


if __name__ == "__main__":
    if not CLIENT_ID or not CLIENT_SECRET:
        raise SystemExit(
            ".env 파일에 NAVER_CLIENT_ID, NAVER_CLIENT_SECRET을 먼저 설정해주세요."
        )

    result = get_access_token(CLIENT_ID, CLIENT_SECRET)

    print("[성공] 토큰 발급 완료")
    print("access_token :", result.get("access_token"))
    print("token_type   :", result.get("token_type"))
    print("expires_in(초):", result.get("expires_in"))
