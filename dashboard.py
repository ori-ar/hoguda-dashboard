"""
매출 현황 대시보드 (Flask 웹앱) v3

변경 사항 (요청 반영):
    1. 반품/교환 카드 삭제 (총매출 / 취소만 표기)
    2. "오늘 기준" 총매출을 1시간 단위로 분리 집계
    3. 오늘 페이지에 시간대별 매출 그래프 추가
       - 막대: 해당 시간에 발생한 매출 (1시간당 매출 파악용)
       - 선: 하루 누적 매출 (그 시각까지 쌓인 총 매출)

기준 시점: 모든 집계는 결제일시(payment_date) 기준입니다.
시간대별 그래프는 "오늘" 페이지에만 표시됩니다 (최근 30분 페이지는
구간 자체가 1시간보다 짧아 의미가 없어 제외).

실행:
    python dashboard.py
접속:
    http://localhost:3000/today   (오늘 기준 + 시간대별 그래프)
    http://localhost:3000/recent  (최근 30분 기준)
"""

import hashlib
import hmac
import json
import logging
import logging.handlers
import math
import os
import queue
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone, timedelta, date
from functools import wraps
from urllib.parse import urlencode

from flask import Flask, Response, render_template_string, redirect, request, session, send_from_directory, jsonify, g
from markupsafe import Markup
from dotenv import load_dotenv

from db_setup import DB_PATH, init_db, get_connection

load_dotenv()

DASHBOARD_USER = os.getenv("DASHBOARD_USER", "admin")
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD")

if not DASHBOARD_PASSWORD:
    raise SystemExit(
        ".env 파일에 DASHBOARD_PASSWORD를 설정해주세요 (대시보드 로그인 비밀번호).\n"
        "예: DASHBOARD_USER=admin\n"
        "    DASHBOARD_PASSWORD=원하는_비밀번호"
    )

app = Flask(__name__)
# 비밀번호를 해시해서 세션 서명키로 재사용 (별도 SECRET_KEY 설정 없이도 서버 재시작 후에도 유지됨)
app.secret_key = hashlib.sha256(DASHBOARD_PASSWORD.encode("utf-8")).hexdigest()

# 세션을 30일짜리 영구 세션으로 설정 (로그인 시 session.permanent=True와 함께 적용).
# SESSION_REFRESH_EACH_REQUEST(기본값 True)가 요청이 올 때마다 만료 시각을 자동으로
# 뒤로 미뤄줘서, 계속 사용 중인 동안은 사실상 로그아웃되지 않음 - 정말 30일간 한 번도
# 접속하지 않은 세션만 자연스럽게 만료됨.
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=30)
app.config["SESSION_REFRESH_EACH_REQUEST"] = True

# 로그인 쿠키 이름을 이 대시보드 전용으로 지정.
# 브라우저는 쿠키를 포트별로 나누지 않아서(lcmall.iptime.org:3000 과 lcmall.iptime.org:다른포트가 한 보관함을 씀),
# 같은 서버 PC에서 도는 다른 Flask 앱(광고 툴 등)과 기본 이름 'session'을 같이 쓰면 서로의 로그인 쿠키를 덮어써서
# 계속 로그아웃됩니다. 예전 'session' 쿠키는 다른 앱 것일 수 있으므로 일부러 지우지 않고 그냥 무시합니다.
app.config["SESSION_COOKIE_NAME"] = "hoguda_dashboard_session"

# ---------------------------------------------------------------------------
# 서버 부하 진단/완화 (Waitress "Task queue depth" 경고 대응)
# ---------------------------------------------------------------------------
# (1) 느린 요청 로깅: 처리에 SLOW_REQUEST_SECONDS초 이상 걸린 요청의 주소/소요시간을 콘솔에
#     남김. 큐가 쌓이는 원인(어떤 페이지/API가 스레드를 오래 잡는지)을 찾기 위한 용도.
SLOW_REQUEST_SECONDS = 1.0
_slow_logger = logging.getLogger("dashboard.slow")


@app.before_request
def _start_request_timer():
    g._req_started = time.perf_counter()


@app.after_request
def _log_slow_request(response):
    started = getattr(g, "_req_started", None)
    if started is not None:
        elapsed = time.perf_counter() - started
        if elapsed >= SLOW_REQUEST_SECONDS:
            _slow_logger.warning("SLOW %.2fs %s %s (status %s)", elapsed, request.method, request.full_path.rstrip("?"), response.status_code)
    return response


# (2) 실시간 API 캐시 (stale-while-revalidate): 같은 주소로 여러 탭/기기가 폴링해도 계산은 한 번만 함.
#     - TTL(5초) 안이면 저장된 결과를 그대로 돌려줌.
#     - TTL이 지났어도 MAX_STALE(120초) 안이면, 요청 스레드는 기다리지 않고 '직전 결과'를 즉시 돌려주고
#       백그라운드 스레드 하나가 뒤에서 새로 계산함. (계산이 2~3초씩 걸려도 요청 스레드가 그동안
#       줄줄이 묶여서 서버 전체가 막히는 일이 없게 하기 위함 - 폴링은 30초/2분 주기라 몇 초 묵은 값은 티가 안 남)
#     - 저장된 결과가 아예 없을 때(서버 시작 직후 첫 요청)만 동기로 계산하며, 이때도 같은 키는 한 번만 계산.
API_CACHE_TTL_SECONDS = 5
API_CACHE_MAX_STALE_SECONDS = 120
_api_cache = {}          # key -> (신선한 시각 한계, 사용가능 시각 한계, 결과)
_api_cache_lock = threading.Lock()
_api_key_locks = {}      # key -> Lock (첫 계산 중복 방지용)
_api_refreshing = set()  # 지금 백그라운드 갱신 중인 key
_cache_logger = logging.getLogger("dashboard.cache")


def _store_api_result(key, result, ttl, max_stale):
    now = time.monotonic()
    with _api_cache_lock:
        _api_cache[key] = (now + ttl, now + max_stale, result)
        if len(_api_cache) > 50:  # 날짜 파라미터 등으로 키가 계속 늘어나는 것 방지
            for k in [k for k, (_, stale_until, _) in _api_cache.items() if stale_until <= now]:
                _api_cache.pop(k, None)
                _api_key_locks.pop(k, None)


def _refresh_in_background(key, compute, ttl, max_stale):
    with _api_cache_lock:
        if key in _api_refreshing:
            return  # 이미 누군가 갱신 중
        _api_refreshing.add(key)

    def run():
        try:
            _store_api_result(key, compute(), ttl, max_stale)
        except Exception:
            # 실패해도 직전 결과는 MAX_STALE까지 계속 쓰임 - 요청 쪽에는 영향 없음
            _cache_logger.exception("백그라운드 캐시 갱신 실패: %s", key)
        finally:
            with _api_cache_lock:
                _api_refreshing.discard(key)

    threading.Thread(target=run, name="api-cache-refresh", daemon=True).start()


def cached_api_result(key, compute, ttl=API_CACHE_TTL_SECONDS, max_stale=API_CACHE_MAX_STALE_SECONDS):
    now = time.monotonic()
    entry = _api_cache.get(key)
    if entry:
        fresh_until, stale_until, value = entry
        if now < fresh_until:
            return value
        if now < stale_until:
            _refresh_in_background(key, compute, ttl, max_stale)
            return value

    # 쓸 수 있는 저장값이 없음 - 같은 키는 한 스레드만 계산하고 나머지는 그 결과를 사용
    with _api_cache_lock:
        key_lock = _api_key_locks.setdefault(key, threading.Lock())
    with key_lock:
        entry = _api_cache.get(key)
        if entry and time.monotonic() < entry[0]:
            return entry[2]
        result = compute()  # 예외가 나면 캐시하지 않고 그대로 전달
        _store_api_result(key, result, ttl, max_stale)
        return result


# (3-보조) 콘솔 출력이 막혀도 서버가 멈추지 않도록 로그를 별도 스레드로 넘김.
#     윈도우 콘솔은 창을 클릭하거나 글자를 드래그(빠른 편집/선택 모드)하면 출력이 멈추는데,
#     로그를 쓰는 스레드(요청 처리 스레드·Waitress 메인 스레드)가 그 출력에서 같이 멈춰버리면
#     서버 전체가 응답을 못 하게 됨. 큐에 넣기만 하고 바로 돌아오면 콘솔이 막혀도 영향이 없음
#     (큐가 가득 차면 새 로그는 그냥 버림).
class _DropWhenFullQueueHandler(logging.handlers.QueueHandler):
    def enqueue(self, record):
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            pass


def setup_nonblocking_logging():
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    log_queue = queue.Queue(maxsize=2000)
    console = logging.StreamHandler()
    console.setFormatter(logging.Formatter("%(levelname)s:%(name)s:%(message)s"))
    listener = logging.handlers.QueueListener(log_queue, console)
    listener.start()
    root.addHandler(_DropWhenFullQueueHandler(log_queue))
    root.setLevel(logging.WARNING)
    return listener


def format_compact_won(amount) -> Markup:
    """카드 상단 큰 금액 전용 축약 표기.
    1,000원 미만: 그대로 (예: 500원)
    1,000~9,999원: 천원 단위, 소수 1자리 절삭 (예: 5,100원 -> 5.1 천원)
    10,000~999,999원(100만원 미만): 만원 단위, 소수 1자리까지 절삭 (예: 957,000원 -> 95.7 만원)
    100만원~억 미만: 만원 단위, 소수자리까지 전부 절삭 (예: 1,005,000원 -> 100 만원, 소수 없음)
    억 이상: 억원 단위, 소수 1자리 절삭
    소수부가 .0이면 정수로 표기. 반올림이 아니라 항상 내림(절삭).
    숫자와 단위 사이에는 일반 공백 대신 가는 공백(U+2009, thin space)을 넣어서
    너무 벌어지지 않으면서 살짝만 구분되게 함.
    숫자 부분만 <span class="value-num">으로 감싸서 CSS에서 단위보다 크게 키울 수 있게 함."""
    amount = int(amount)
    sign = "-" if amount < 0 else ""
    abs_amount = abs(amount)
    gap = "\u2009"  # thin space - 일반 스페이스보다 좁음

    def fmt(val: float) -> str:
        return f"{val:.0f}" if val == int(val) else f"{val:.1f}"

    if abs_amount < 1000:
        number_str, unit_str = f"{sign}{abs_amount:,}", "원"
    elif abs_amount < 100_000_000:
        if abs_amount < 10_000:
            val = (abs_amount // 100) / 10
            number_str, unit_str = f"{sign}{fmt(val)}", "천원"
        elif abs_amount < 1_000_000:
            val = (abs_amount // 1000) / 10
            number_str, unit_str = f"{sign}{fmt(val)}", "만원"
        else:
            # 100만원 이상부터는 만원 단위 소수자리까지 절삭 (정수 만원만)
            man = abs_amount // 10_000
            number_str, unit_str = f"{sign}{man:,}", "만원"
    else:
        val = (abs_amount // 10_000_000) / 10
        number_str, unit_str = f"{sign}{fmt(val)}", "억원"

    return Markup(f'<span class="value-num">{number_str}</span>{gap}{unit_str}')


def format_precise_won_styled(amount) -> Markup:
    """평균 객단가용: 축약 없이 정확한 금액을 그대로 보여주되,
    숫자 부분만 <span class="value-num">으로 감싸서 단위(원)보다 크게 강조."""
    amount = int(amount)
    gap = "\u2009"
    return Markup(f'<span class="value-num">{amount:,}</span>{gap}원')


def format_count_styled(count, unit: str = "명") -> Markup:
    """방문자수 등 단순 개수 표기용: 숫자 부분만 <span class="value-num">으로
    감싸서 단위보다 크게 강조 (fmt_won/format_precise_won_styled와 동일한 시각 규칙)."""
    count = int(count)
    gap = "\u2009"
    return Markup(f'<span class="value-num">{count:,}</span>{gap}{unit}')


app.jinja_env.globals["fmt_won"] = format_compact_won
app.jinja_env.globals["fmt_won_precise"] = format_precise_won_styled
app.jinja_env.globals["fmt_count"] = format_count_styled


LOGIN_TEMPLATE = """
<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>로그인 - 호구다 매출 현황</title>
<link rel="icon" type="image/png" href="/static/favicon-v2.png">
<style>
  body { font-family: 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif; background: #f5f6f8; display: flex; align-items: center; justify-content: center; min-height: 100vh; margin: 0; padding: 16px; box-sizing: border-box; }
  .box { background: white; padding: 32px 28px; border-radius: 12px; box-shadow: 0 1px 3px rgba(0,0,0,0.08); width: 100%; max-width: 320px; }
  h1 { font-size: 18px; margin: 0 0 20px; text-align: center; color: #222; }
  input[type="text"], input[type="password"] { width: 100%; box-sizing: border-box; padding: 12px; margin-bottom: 12px; border: 1px solid #ddd; border-radius: 8px; font-size: 15px; }
  button { width: 100%; padding: 12px; background: #3b4ecb; color: white; border: none; border-radius: 8px; font-size: 15px; font-weight: 700; cursor: pointer; }
  .error { color: #e0475a; font-size: 13px; margin-bottom: 12px; text-align: center; }
  .remember-row { display: flex; align-items: center; gap: 6px; margin: -4px 0 14px; font-size: 13px; color: #666; }
  .remember-row input[type="checkbox"] { width: auto; margin: 0; }
  .remember-row label { cursor: pointer; user-select: none; }
</style>
</head>
<body>
  <div class="box">
    <h1>호구다 매출 현황</h1>
    {% if error %}<div class="error">{{ error }}</div>{% endif %}
    <form method="post" id="loginForm">
      <input type="text" name="username" id="usernameInput" placeholder="아이디" autocomplete="username" required>
      <input type="password" name="password" placeholder="비밀번호" autocomplete="current-password" required>
      <div class="remember-row">
        <input type="checkbox" id="rememberCheckbox">
        <label for="rememberCheckbox">아이디 저장</label>
      </div>
      <button type="submit">로그인</button>
    </form>
  </div>
  <script>
    // 아이디 저장 - 서버로는 안 보내고 브라우저 로컬 저장소에만 남김 (비밀번호는 저장 안 함)
    (function () {
      const STORAGE_KEY = 'hoguda_saved_username';
      const usernameInput = document.getElementById('usernameInput');
      const rememberCheckbox = document.getElementById('rememberCheckbox');
      const form = document.getElementById('loginForm');

      const saved = localStorage.getItem(STORAGE_KEY);
      if (saved) {
        usernameInput.value = saved;
        rememberCheckbox.checked = true;
      }

      form.addEventListener('submit', function () {
        if (rememberCheckbox.checked) {
          localStorage.setItem(STORAGE_KEY, usernameInput.value);
        } else {
          localStorage.removeItem(STORAGE_KEY);
        }
      });
    })();
  </script>
</body>
</html>
"""


def login_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get("logged_in"):
            return redirect(f"/login?next={request.path}")
        return f(*args, **kwargs)
    return decorated


STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")


@app.route("/static/<path:filename>")
def static_files(filename):
    return send_from_directory(STATIC_DIR, filename)


@app.route("/favicon.ico")
def favicon_ico():
    # 브라우저가 <link> 태그와 무관하게 루트 경로로 직접 요청하는 경우 대응
    return send_from_directory(STATIC_DIR, "favicon-v2.ico", mimetype="image/vnd.microsoft.icon")


@app.route("/login", methods=["GET", "POST"])
def login():
    error = None
    if request.method == "POST":
        username = request.form.get("username", "")
        password = request.form.get("password", "")
        if username == DASHBOARD_USER and password == DASHBOARD_PASSWORD:
            session.permanent = True
            session["logged_in"] = True
            next_url = request.args.get("next") or "/today"
            return redirect(next_url)
        error = "아이디 또는 비밀번호가 올바르지 않습니다."
    return render_template_string(LOGIN_TEMPLATE, error=error)


@app.route("/logout")
def logout():
    session.clear()
    return redirect("/login")


# ---------------------------------------------------------------------------
# 깃허브 코드 업데이트 (화면: /admin/update) - 실제 동작은 updater.py에 있음.
# updater.py가 없거나 문제가 있어도 대시보드 자체는 그대로 켜지도록 방어함.
# ---------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def _password_ok(candidate):
    return hmac.compare_digest(str(candidate).encode("utf-8"), DASHBOARD_PASSWORD.encode("utf-8"))


UPDATER_ENABLED = False
try:
    from updater import register_updater
    register_updater(app, BASE_DIR, login_required, _password_ok)
    UPDATER_ENABLED = True
except ImportError:
    print("업데이트 기능 꺼짐: updater.py가 없습니다.")
except Exception as _updater_error:  # 업데이트 장치 문제로 대시보드가 안 켜지는 일은 없게
    print(f"업데이트 기능 꺼짐: {type(_updater_error).__name__}")

# 자동 업데이트 (매일 새벽 정해진 시각에 최신 버전 적용) - 실제 동작은 auto_update.py에 있음.
# 이 기능에 문제가 있어도 대시보드와 '업데이트' 버튼은 그대로 켜지도록 방어함.
AUTO_UPDATE_ENABLED = False
if UPDATER_ENABLED:
    try:
        from auto_update import register_auto_update, start_auto_update_thread
        register_auto_update(app, BASE_DIR, login_required)
        AUTO_UPDATE_ENABLED = True
    except ImportError:
        print("자동 업데이트 꺼짐: auto_update.py가 없습니다.")
    except Exception as _auto_update_error:
        print(f"자동 업데이트 꺼짐: {type(_auto_update_error).__name__}")

# 모바일 좌우 밀기로 상단 메뉴 이동 (tab_swipe.py). 파일이 없거나 오류가 나도 대시보드는 그대로 동작.
try:
    from tab_swipe import register_tab_swipe
    register_tab_swipe(app)
except ImportError:
    print("모바일 밀어서 이동 꺼짐: tab_swipe.py가 없습니다.")
except Exception as _tab_swipe_error:
    print(f"모바일 밀어서 이동 꺼짐: {type(_tab_swipe_error).__name__}")

# 광고 지표 화면 (메뉴 '광고·순위' 안의 '광고 지표', /ads) - ad_stats.py. 광고 수집기가 쌓은 ad_data.db 와 주문 데이터를 '읽기만' 합니다.
# 파일이 없거나 오류가 나도 대시보드의 다른 화면은 그대로 동작합니다.
try:
    from ad_stats import register_ad_stats
    register_ad_stats(app, login_required, get_connection)
except ImportError:
    print("광고 화면 꺼짐: ad_stats.py가 없습니다.")
except Exception as _ad_stats_error:
    print(f"광고 화면 꺼짐: {type(_ad_stats_error).__name__}")

# 키워드 순위 화면 (메뉴 '광고·순위' 안의 '키워드 순위', /rank) - rank_stats.py. 순위 수집기가 쌓은 rank_data.db 를 '읽기만' 합니다.
# 파일이 없거나 오류가 나도 대시보드의 다른 화면은 그대로 동작합니다.
try:
    from rank_stats import register_rank_stats
    register_rank_stats(app, login_required, get_connection)
except ImportError:
    print("순위 화면 꺼짐: rank_stats.py가 없습니다.")
except Exception as _rank_stats_error:
    print(f"순위 화면 꺼짐: {type(_rank_stats_error).__name__}")



KST = timezone(timedelta(hours=9))
FMT = "%Y-%m-%dT%H:%M:%S.000+09:00"
RECENT_MINUTES = 30
TODAY_REFRESH_SECONDS = 120   # 오늘 페이지: 숫자/그래프는 이 주기로 부드럽게(깜빡임 없이) 갱신
RECENT_REFRESH_SECONDS = 30   # 최근 30분 메뉴: 숫자/그래프는 이 주기로 부드럽게 갱신
# 전체 페이지 새로고침은 더 이상 고정 주기가 아니라, 부분갱신이 연속 실패했을
# 때만 안전장치로 시도됨 (프론트엔드 JS의 refreshWithRetry/tryFullReload 참고)

# 매출 계산 기준: 실결제금액 그대로 사용
# (검증 결과 네이버 자체 매출 통계 = 쿠폰 할인이 반영된 최종 결제금액과 정확히 일치함이
#  확인되어, 쿠폰 되살리기/배송비 제외 보정은 제거함. coupon_discount_amount /
#  delivery_fee_amount 컬럼 자체는 DB에 계속 저장하되 매출 계산에는 사용하지 않음)
ADJUSTED_AMOUNT_SQL = "total_payment_amount"

# 상태값 한글 표기 매핑 (지금까지 실제로 관측된 productOrderStatus 값 기준)
# 새로운 상태값이 나오면 ELSE로 원본 코드가 그대로 표시되니 여기에 추가하면 됩니다.
STATUS_LABEL_CASE = (
    "CASE product_order_status "
    "WHEN 'PAYMENT_WAITING' THEN '결제대기' "
    "WHEN 'PAYED' THEN '결제완료' "
    "WHEN 'DELIVERING' THEN '배송중' "
    "WHEN 'DELIVERED' THEN '배송완료' "
    "WHEN 'PURCHASE_DECIDED' THEN '구매확정' "
    "WHEN 'CANCELED' THEN '취소' "
    "WHEN 'RETURNED' THEN '반품' "
    "WHEN 'EXCHANGED' THEN '교환' "
    "ELSE product_order_status END"
)

# 취소/반품 사유 코드 -> 한글. 실제로 관측되었거나 네이버 공식 문서/문의글에서
# 확인된 코드만 등록합니다 (전체 목록이 공개되어 있지 않음). 목록에 없는 코드는
# 원문 코드를 그대로 보여주므로 안전합니다 - 새 코드를 보게 되면 여기에 추가하면 됩니다.
CANCEL_RETURN_REASON_KO = {
    "MISTAKE_ORDER": "주문 실수",
    "WRONG_ORDER": "주문 실수",
    "SIMPLE_INTENT_CHANGED": "단순 변심",
    "INTENT_CHANGED": "변심",
    "PRODUCT_UNSATISFIED_BY_PURCHASER": "구매자 상품 불만족",
    "PRODUCT_UNSATISFIED": "상품 불만족",
    "FAMILY_PAY_REJECTED": "패밀리결제 승인 거절",
    "BROKEN_AND_BAD": "파손 및 불량",
    "COLOR_AND_SIZE": "색상/사이즈 불만족",
    "DELAYED_DELIVERY_BY_PURCHASER": "배송 지연",
    "WRONG_DELAYED_DELIVERY": "오배송/배송 지연",
    "WRONG_DELIVERY": "오배송",
    "SOLD_OUT": "품절",
    "ETC": "기타",
}


def _translate_reason(code):
    if not code:
        return None
    return CANCEL_RETURN_REASON_KO.get(code, code)

# 상품 카테고리 분류 규칙 (네이버 API엔 공식 카테고리 필드가 없어서
# 상품명(product_name)에 포함된 키워드로 추정 분류합니다).
# 형식: (카테고리명, [모두 포함되어야 하는 키워드들(AND) - ('A','B')처럼 괄호로 묶으면 그 중 하나만 있어도 OK(OR)], [포함되면 제외할 키워드들(NOT)])
# 위에서부터 순서대로 검사해서 먼저 매칭되는 카테고리로 분류되므로,
# 더 구체적인(우선순위 높은) 규칙을 위쪽에 두세요.
# 실제 상품 라인업과 다르면 이 목록만 고치면 바로 반영됩니다.
CATEGORY_RULES = [
    ("강화유리", ["강화유리"], []),
    ("우레탄", ["우레탄"], []),
    # 맥세이프 거치대&그립톡 상품군 (링스트랩, 그립톡, 진공흡착 차량거치대, 링거치대 등 맥세이프 액세서리 라인업).
    # 포함 키워드 목록 안에 ('A', 'B', ...) 처럼 괄호로 묶은 항목은 "이 중 하나라도 있으면 통과(OR)"라는 뜻.
    # → 상품명에 아래 단어 중 하나라도 있으면 이 그룹으로 묶임. 라인업이 늘면 이 괄호 안에 단어만 추가하면
    #   오늘 기준 / 최근 30분 / 판매량 통계 / 요약 / 내보내기가 모두 한 번에 반영됨.
    # '케이스'가 들어간 상품은 아래 맥세이프케이스로 보냄 (예: '맥세이프 카드지갑 케이스').
    ("맥세이프거치대&그립톡", [("거치대", "그립톡", "링스트랩", "진공흡착")], ["케이스"]),
    # (예전 규칙 유지) '맥세이프'+'거치대'+'그립톡'이 모두 들어 있으면, '케이스' 단어가 있어도 이 그룹.
    ("맥세이프거치대&그립톡", ["맥세이프", "거치대", "그립톡"], []),
    # 맥세이프 케이스 상품군: 상품명에 '맥세이프'와 '케이스'가 모두 들어 있는 상품만 해당
    # (위 거치대&그립톡 규칙과 같이 단어가 붙어 있지 않아도, 순서가 바뀌어도 매칭).
    # 예전엔 '맥세이프'만 들어가도 이 카테고리였지만, 맥세이프 거치대/그립톡 같은 다른
    # 제품군이 생겨서 '케이스'가 들어간 것만 담도록 좁히고 이름도 '맥세이프케이스'로 바꿈.
    # 어느 규칙에도 안 걸리는 맥세이프 상품(예: 링스트랩 단품)은 '기타'로 분류됨.
    ("맥세이프케이스", ["맥세이프", "케이스"], []),
    ("갤럭시방탄", ["갤럭시", "방탄", "범퍼"], ["맥세이프"]),
    ("아이폰방탄", ["아이폰", "렌즈보호"], []),
    ("칫솔", ["칫솔"], []),
    ("아이폰젤리", ["아이폰", "풀커버", "슬림"], []),
    ("갤럭시젤리", ["갤럭시", "슬림", "클리어"], []),
    ("카드", ["카드"], []),
]
CATEGORY_DEFAULT = "기타"

# 하드 케이스 규칙 - 상품명에 '하드'가 있으면 무조건 하드 케이스로 분류함(리얼슬림 하드 등).
# 아이폰방탄/갤럭시방탄/젤리 규칙에 먼저 걸려서 엉뚱한 카테고리로 들어가는 일이 없도록,
# 필름류(강화유리/우레탄) 바로 다음 순서에 끼워 넣음 (아래에서 CATEGORY_RULES에 합침).
# 형식은 위와 같고, 네 번째 값은 '브랜드 단어' - 이 중 하나가 상품명 또는 모델명(model_name)
# 어디에든 있으면 통과함 (상품명에 '아이폰'/'갤럭시'가 없어도 모델명이 '아이폰16'이면 아이폰하드).
# 아이폰도 갤럭시도 확인 안 되는 하드 케이스(예: 에어팟 하드 케이스)는 '기타하드'로 모음.
HARD_CASE_RULES = [
    ("아이폰하드", ["하드"], [], ["아이폰"]),
    ("갤럭시하드", ["하드"], [], ["갤럭시"]),
    ("기타하드", ["하드"], []),
]
_film_rule_count = 2  # 맨 앞의 강화유리/우레탄 두 규칙 뒤에 하드 규칙을 넣음
CATEGORY_RULES = CATEGORY_RULES[:_film_rule_count] + HARD_CASE_RULES + CATEGORY_RULES[_film_rule_count:]

# 판매량 통계 페이지의 카테고리 탭 표시 순서. (분류 우선순위는 위 CATEGORY_RULES의 순서가 정하고,
# 탭은 보기 편한 순서로 따로 정함 - 하드 탭은 예전 '하드' 탭 자리에 둠.)
# 여기 없는 카테고리가 생기면 자동으로 '기타' 앞에 이어 붙음.
CATEGORY_TAB_ORDER = [
    "강화유리", "우레탄", "맥세이프거치대&그립톡", "맥세이프케이스",
    "갤럭시방탄", "아이폰방탄", "칫솔", "아이폰젤리", "갤럭시젤리", "카드",
    "갤럭시하드", "아이폰하드", "기타하드",
]

def _unpack_category_rule(rule):
    """규칙을 (카테고리명, 포함(AND), 제외(NOT), 브랜드단어(OR, 상품명/모델명 어디든))로 풀어줌."""
    category, includes, excludes = rule[0], rule[1], rule[2]
    brand_words = rule[3] if len(rule) > 3 else []
    return category, includes, excludes, brand_words


def category_tab_names() -> list:
    names = [rule[0] for rule in CATEGORY_RULES]
    ordered = [n for n in CATEGORY_TAB_ORDER if n in names]
    ordered += [n for n in names if n not in ordered]
    return ordered + [CATEGORY_DEFAULT]


def _category_case_sql(column: str = "product_name", model_column: str = "model_name") -> str:
    parts = []
    for rule in CATEGORY_RULES:
        category, includes, excludes, brand_words = _unpack_category_rule(rule)
        conditions = []
        for kw in includes:
            if isinstance(kw, (tuple, list)):  # 묶음 항목 = 이 중 하나라도 포함(OR)
                conditions.append("(" + " OR ".join(f"{column} LIKE '%{k}%'" for k in kw) + ")")
            else:
                conditions.append(f"{column} LIKE '%{kw}%'")
        conditions += [f"{column} NOT LIKE '%{kw}%'" for kw in excludes]
        if brand_words:
            either = " OR ".join(
                f"{column} LIKE '%{kw}%' OR COALESCE({model_column}, '') LIKE '%{kw}%'" for kw in brand_words
            )
            conditions.append(f"({either})")
        cond_sql = " AND ".join(conditions)
        parts.append(f"WHEN {cond_sql} THEN '{category}'")
    whens = " ".join(parts)
    return f"CASE {whens} ELSE '{CATEGORY_DEFAULT}' END"


TEMPLATE = """
<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<!-- 전체 새로고침은 JS(tryFullReload)가 네트워크 확인 후 안전하게 처리 -->
<!-- (예전엔 meta refresh를 썼는데, 그건 네트워크 끊겼을 때 재시도 없이 바로 브라우저 오류 페이지로 넘어가버려서 제거함) -->
<title>호구다 매출 현황 - {{ page_title }}</title>
<link rel="icon" type="image/png" href="/static/favicon-v2.png">
<script>
  // 화면이 그려지기 전에 테마부터 정해서 깜빡임(잘못된 테마가 잠깐 보였다 바뀌는 현상) 방지.
  // 우선순위: 사용자가 직접 고른 테마(localStorage) > 시스템(OS/브라우저) 설정 > 기본값(라이트)
  (function () {
    const saved = localStorage.getItem('theme');
    const theme = (saved === 'light' || saved === 'dark')
      ? saved
      : (window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
    document.documentElement.setAttribute('data-theme', theme);
  })();

  // Chart.js는 캔버스에 직접 그리는 방식이라 CSS 변수를 자동으로 안 따라감(글자색/격자선 등).
  // 아래 부분에서 이 함수로 현재 테마에 맞는 색을 받아다 차트 옵션에 직접 넣어줌.
  function getChartThemeColors() {
    const isDark = document.documentElement.getAttribute('data-theme') === 'dark';
    return {
      tick: isDark ? '#b8b8c4' : '#666666',
      grid: isDark ? 'rgba(255,255,255,0.1)' : 'rgba(0,0,0,0.08)',
      legend: isDark ? '#e4e4ea' : '#333333',
    };
  }
</script>
<style>
  :root, [data-theme="light"] {
    --bg-page: #f5f6f8;
    --text-primary: #222;
    --text-secondary: #555;
    --text-muted: #888;
    --text-faint: #999;
    --text-faint2: #aaa;
    --bg-card: #ffffff;
    --card-shadow: 0 1px 3px rgba(0,0,0,0.08);
    --modal-shadow: 0 4px 24px rgba(0,0,0,0.2);
    --border-light: #eee;
    --border-subtle: rgba(0,0,0,0.06);
    --border-subtle2: rgba(0,0,0,0.08);
    --border-input: #e5e5e5;
    --table-header-bg: #fafafa;
    --modal-overlay-bg: rgba(0,0,0,0.4);
    --detail-btn-bg: #f2f2f2;
    --detail-btn-bg-hover: #e6e6e6;
    --nav-bg: #ffffff;
    --color-blue: #3b4ecb;
    --chart-grid-color: rgba(0,0,0,0.08);
    --chart-tick-color: #666666;
    --chart-legend-color: #333333;
    --if-bar-1: #3b4ecb;
    --if-bar-2: #8b97e6;
    --if-bar-3: #bcc3f0;
    --if-track: #eef0f6;
    --if-up: #047a38;
    --if-down: #b3202f;
  }
  [data-theme="dark"] {
    --bg-page: #14141f;
    --text-primary: #e4e4ea;
    --text-secondary: #b8b8c4;
    --text-muted: #8a8a98;
    --text-faint: #8a8a98;
    --text-faint2: #6f6f82;
    --bg-card: #1e1e2e;
    --card-shadow: 0 1px 3px rgba(0,0,0,0.4);
    --modal-shadow: 0 4px 24px rgba(0,0,0,0.55);
    --border-light: #2e2e42;
    --border-subtle: rgba(255,255,255,0.08);
    --border-subtle2: rgba(255,255,255,0.1);
    --border-input: #3a3a4e;
    --table-header-bg: #24243a;
    --modal-overlay-bg: rgba(0,0,0,0.6);
    --detail-btn-bg: #2a2a3e;
    --detail-btn-bg-hover: #34344a;
    --nav-bg: #1e1e2e;
    --color-blue: #7c8cf5;
    --chart-grid-color: rgba(255,255,255,0.1);
    --chart-tick-color: #b8b8c4;
    --chart-legend-color: #e4e4ea;
    --if-bar-1: #7c8cf5;
    --if-bar-2: #5a68cf;
    --if-bar-3: #474d8c;
    --if-track: #2a2a3e;
    --if-up: #6ee7a0;
    --if-down: #ff9aa6;
  }
  body { font-family: 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif; background: var(--bg-page); margin: 0; padding: 24px; color: var(--text-primary); transition: background 0.2s, color 0.2s; }
  h1 { font-size: 20px; margin-bottom: 4px; }
  .updated { color: var(--text-muted); font-size: 13px; margin-bottom: 16px; }
  /* 페이지 간 이동(오늘/최근30분/요약/판매량 통계)은 이제 상단 탭 바(.top-tab-bar)로
     통일됨 - 여기 nav-row는 '오늘' 페이지의 비교 대상 선택 컨트롤만 담음 */
  .nav-row { display: flex; justify-content: flex-end; align-items: center; flex-wrap: wrap; gap: 12px; margin-bottom: 24px; }
  .cards { display: flex; gap: 16px; margin-bottom: 32px; flex-wrap: wrap; }
  .card { background: var(--bg-card); border-radius: 12px; padding: 20px 24px; box-shadow: var(--card-shadow); min-width: 220px; }
  .card.cancel { min-width: 150px; }
  .card .label { font-size: 13px; color: var(--text-muted); margin-bottom: 6px; }
  .card .value { font-size: 26px; font-weight: 700; }
  .card .value .value-num { font-size: 30px; }
  .card .count { font-size: 12px; color: var(--text-faint); margin-top: 4px; }
  .settle-breakdown { font-size: 11px; color: var(--text-faint2); margin-top: 6px; line-height: 1.5; }
  .cancel-return-line { font-size: 14px; font-weight: 700; margin-top: 6px; display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .cancel-return-line.cancel-line { color: #e0475a; }
  .cancel-return-line.return-line { color: #d67e2c; }
  .detail-btn {
    font-size: 11px;
    font-weight: 700;
    color: var(--text-secondary);
    background: var(--detail-btn-bg);
    border: none;
    border-radius: 6px;
    padding: 3px 9px;
    cursor: pointer;
    flex-shrink: 0;
  }
  .detail-btn:hover { background: var(--detail-btn-bg-hover); }
  .modal-overlay {
    display: none;
    position: fixed;
    inset: 0;
    background: var(--modal-overlay-bg);
    z-index: 1000;
    align-items: center;
    justify-content: center;
    padding: 16px;
  }
  .modal-overlay.open { display: flex; }
  .modal-box {
    background: var(--bg-card);
    border-radius: 12px;
    max-width: 720px;
    width: 100%;
    max-height: 80vh;
    overflow-y: auto;
    padding: 20px;
    box-shadow: var(--modal-shadow);
  }
  .modal-header { display: flex; align-items: center; justify-content: space-between; margin-bottom: 14px; }
  .modal-header h3 { margin: 0; font-size: 16px; color: var(--text-primary); }
  .modal-close { background: none; border: none; font-size: 20px; color: var(--text-faint); cursor: pointer; padding: 0 4px; }
  .modal-empty { color: var(--text-faint); font-size: 13px; padding: 20px 0; text-align: center; }
  .settle-today-complete { font-size: 12px; color: var(--text-secondary); margin-top: 12px; padding-top: 10px; border-top: 1px solid rgba(255,255,255,0.12); }
  .settle-date-row { display: flex; align-items: center; justify-content: space-between; margin-bottom: 6px; gap: 8px; }
  .settle-date-title { font-weight: 700; font-size: 12px; }
  .prev-window-date { font-size: 11px; color: var(--text-faint); margin-top: 4px; }
  .prev-window-amount { font-size: 19px; font-weight: 700; color: var(--text-primary); margin-top: 2px; }
  .prev-window-count { font-size: 12px; font-weight: 400; color: var(--text-faint); }
  .prev-window-formula { font-size: 11px; color: var(--text-faint); margin-top: 4px; }
  .settle-date-form { display: flex; }
  .date-picker-btn.small { padding: 3px 10px; font-size: 11px; }
  .card.total .value { color: var(--color-blue); }
  .card.total .sub { font-size: 12px; color: var(--text-faint); margin-top: 8px; }
  .compare-badge { display: block; width: fit-content; margin-top: 8px; padding: 3px 10px; border-radius: 6px; font-size: 12px; font-weight: 700; }
  .compare-badge.week, .compare-badge.custom { margin-top: 3px; }
  .compare-badge.up { background: #e6f7ed; color: #03c75a; }
  .compare-badge.down { background: #ffe1e5; color: #e0475a; }
  .compare-badge.week.up { background: #f2f9f4; color: #5fae86; }
  .compare-badge.week.down { background: #fbedef; color: #cf8b95; }
  .compare-badge.custom.up { background: #eef0fb; color: #6b78c9; }
  .compare-badge.custom.down { background: #f6eefb; color: #b07fc9; }
  .card.cancel .value { color: #e0475a; }
  .card.cancel-return .value { color: #d6336c; }
  .card.settlement { background: #1a1a1a; }
  .card.settlement .label { color: #999; }
  .card.settlement .value { color: #ffffff; font-size: 22px; }
  .card.settlement .value .value-num { font-size: 26px; }
  .card.settlement .settle-breakdown { color: #888; }
  .card.settlement .settle-today-complete { color: #bbb; }
  .card.settlement .settle-date-title { color: #ddd; }
  .card.realtime .value { color: #03c75a; }
  .card.currenthour .value { color: #ea9a3e; }

  /* 피버타임 효과: 이번 시간대 누적 매출이 일정 구간을 넘을 때마다 카드 외곽에
     색깔 링 + 펄스 글로우를 줌 (10/15/20/25/30만원, 5단계). 단계가 오를수록
     색은 노랑→빨강으로, 펄스는 더 빨라짐(급박한 느낌). box-shadow만 써서
     카드 크기/배치에는 영향 없음(border를 직접 쓰면 박스 크기가 미세하게
     바뀔 수 있어서 피함). */
  .card.currenthour.fever-1 { animation: fever-pulse-1 1.8s ease-in-out infinite; }
  .card.currenthour.fever-2 { animation: fever-pulse-2 1.6s ease-in-out infinite; }
  .card.currenthour.fever-3 { animation: fever-pulse-3 1.4s ease-in-out infinite; }
  .card.currenthour.fever-4 { animation: fever-pulse-4 1.2s ease-in-out infinite; }
  .card.currenthour.fever-5 { animation: fever-pulse-5 1.0s ease-in-out infinite; }
  @keyframes fever-pulse-1 {
    0%, 100% { box-shadow: 0 0 0 2px #ffd700, 0 0 10px rgba(255, 215, 0, 0.4); }
    50% { box-shadow: 0 0 0 2px #ffd700, 0 0 16px rgba(255, 215, 0, 0.65); }
  }
  @keyframes fever-pulse-2 {
    0%, 100% { box-shadow: 0 0 0 2px #ff9800, 0 0 14px rgba(255, 152, 0, 0.45); }
    50% { box-shadow: 0 0 0 2px #ff9800, 0 0 22px rgba(255, 152, 0, 0.75); }
  }
  @keyframes fever-pulse-3 {
    0%, 100% { box-shadow: 0 0 0 3px #ff5722, 0 0 18px rgba(255, 87, 34, 0.5); }
    50% { box-shadow: 0 0 0 3px #ff5722, 0 0 26px rgba(255, 87, 34, 0.8); }
  }
  @keyframes fever-pulse-4 {
    0%, 100% { box-shadow: 0 0 0 3px #e53935, 0 0 20px rgba(229, 57, 53, 0.55); }
    50% { box-shadow: 0 0 0 3px #e53935, 0 0 30px rgba(229, 57, 53, 0.85); }
  }
  @keyframes fever-pulse-5 {
    0%, 100% { box-shadow: 0 0 0 4px #ff3b30, 0 0 22px rgba(255, 59, 48, 0.6); }
    50% { box-shadow: 0 0 0 4px #ff3b30, 0 0 34px rgba(255, 59, 48, 0.9); }
  }
  .card.visitor-stats .value { color: #17a2b8; }
  .predicted-settlement-box { border: 1px dashed #c9c0e8; background: var(--bg-card); }
  .predicted-settlement-box .settle-today-complete { border-top-color: var(--border-subtle2); }
  .predicted-settlement-period { font-size: 12px; color: var(--text-muted); margin-bottom: 6px; }
  .live-badge {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    font-size: 11px;
    font-weight: 700;
    color: #d6336c;
    background: #fce8ef;
    padding: 3px 9px;
    border-radius: 999px;
    vertical-align: middle;
    margin-left: 6px;
  }
  .live-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: #d6336c;
    animation: live-pulse 1.6s ease-in-out infinite;
  }
  @keyframes live-pulse {
    0% { box-shadow: 0 0 0 0 rgba(214, 51, 108, 0.55); }
    70% { box-shadow: 0 0 0 6px rgba(214, 51, 108, 0); }
    100% { box-shadow: 0 0 0 0 rgba(214, 51, 108, 0); }
  }
  .live-badge.small { font-size: 9px; padding: 2px 7px; gap: 4px; }
  .live-badge.small .live-dot { width: 5px; height: 5px; }
  /* 실시간 갱신으로 값이 바뀔 때 짧게 반짝이는 효과. transform/box-shadow는
     레이아웃(주변 요소 배치)에 영향을 안 줘서, 어떤 요소(div, span, td 등)에도
     안전하게 붙을 수 있음. */
  @keyframes value-flash-anim {
    0% {
      background-color: rgba(255, 196, 0, 0.6);
      transform: scale(1.14);
      box-shadow: 0 0 16px rgba(255, 196, 0, 0.5);
    }
    60% {
      transform: scale(1.02);
    }
    100% {
      background-color: rgba(255, 196, 0, 0);
      transform: scale(1);
      box-shadow: 0 0 0 rgba(255, 196, 0, 0);
    }
  }
  .value-flash {
    animation: value-flash-anim 0.9s cubic-bezier(0.34, 1.56, 0.64, 1);
    border-radius: 6px;
  }
  .predicted-settlement-value { font-size: 26px; font-weight: 700; color: #7a5cf0; }
  .predicted-settlement-value .value-num { font-size: 30px; }
  .predicted-settlement-warning { font-size: 11px; color: #b08fd6; margin-top: 8px; }
  .formula-boxes {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
    margin-top: 14px;
    padding-top: 14px;
    border-top: 1px solid var(--border-subtle);
    flex-wrap: wrap;
  }
  .formula-box { text-align: center; flex: 1; min-width: 70px; padding: 6px 10px; border-radius: 10px; }
  .formula-box-label { font-size: 11px; font-weight: 700; margin-bottom: 4px; }
  .formula-box-value { font-size: 19px; font-weight: 700; white-space: nowrap; }
  .formula-box.gross .formula-box-label, .formula-box.gross .formula-box-value { color: var(--color-blue); }
  .formula-box.refund .formula-box-label, .formula-box.refund .formula-box-value { color: #d6336c; }
  .formula-box.base { background: #f0ecfb; border: 1px solid #ded4f7; }
  .formula-box.base .formula-box-label, .formula-box.base .formula-box-value { color: #7a5cf0; }
  .formula-op { font-size: 18px; color: var(--text-faint2); font-weight: 300; flex-shrink: 0; }
  table { width: 100%; border-collapse: collapse; background: var(--bg-card); border-radius: 12px; overflow: hidden; box-shadow: var(--card-shadow); }
  th, td { padding: 10px 14px; text-align: left; border-bottom: 1px solid var(--border-light); font-size: 14px; color: var(--text-primary); }
  th { background: var(--table-header-bg); color: var(--text-secondary); font-weight: 600; }
  tr:last-child td { border-bottom: none; }
  .status-badge { padding: 2px 8px; border-radius: 6px; font-size: 12px; background: #eef2ff; color: #3b4ecb; white-space: nowrap; }
  .status-badge.status-canceled { background: #ffe1e5; color: #e0475a; font-weight: 700; }
  tr.row-canceled td:not(.status-cell) { text-decoration: line-through; text-decoration-color: #e0475a; text-decoration-thickness: 2px; color: var(--text-faint2); }
  section { margin-bottom: 32px; }
  h2 { font-size: 16px; margin-bottom: 12px; color: var(--text-primary); }
  .product-name { max-width: 320px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .chart-box { background: var(--bg-card); border-radius: 12px; padding: 20px; box-shadow: var(--card-shadow); position: relative; }
  .chart-row { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 32px; }
  .chart-row section { margin-bottom: 0; }
  /* 오늘 화면 둘째 줄(카테고리 그래프 | 유입경로 주문 흐름 카드): 두 칸의 높이를 맞춤 — 키가 작은 쪽 상자를 늘려 아래 빈 공간이 생기지 않게. 한 칸으로 쌓이는 좁은 화면에서는 아무 영향 없음 */
  .chart-row.chart-row-flow > section { display: flex; flex-direction: column; }
  .chart-row.chart-row-flow > section > .chart-box { flex: 1 1 auto; min-height: 0; }
  .nr-stats { margin-top: 12px; font-size: 13px; color: var(--text-secondary); line-height: 1.8; }

  /* ---- 관심 키워드 순위 (순위 화면에서 ★로 고른 키워드만 보여 주는 읽기 전용 구역. 색만으로 구분하지 않고 글자도 함께) ---- */
  .rkp[hidden] { display: none; }
  .rkp-asof { margin-left: 8px; font-size: 12px; font-weight: 400; color: var(--text-muted); font-variant-numeric: tabular-nums; }
  .rkp-note { margin: 0 0 10px; padding: 8px 12px; border-radius: 8px; font-size: 12px; line-height: 1.5; background: var(--table-header-bg); color: var(--text-secondary); }
  .rkp-note.warn { background: #fff4dd; color: #8a5a00; }
  [data-theme="dark"] .rkp-note.warn { background: #3a3014; color: #ffd479; }
  .rkp .table-scroll table { min-width: 0; }
  .rkp-table { table-layout: fixed; }
  /* 칸 순서: 순위(어제 대비) -> 키워드 -> 그래프(남는 폭을 모두 차지) -> 24시간 범위. 순위를 키워드 바로 앞에 붙여 한눈에 읽히게 함 */
  .rkp-table col.k1 { width: 168px; } .rkp-table col.k2 { width: 270px; } .rkp-table col.k4 { width: 88px; }
  .rkp-table th, .rkp-table td { vertical-align: middle; white-space: nowrap; }
  .rkp-table tbody td { padding: 4px 8px; }
  .rkp-table thead th { padding: 8px; }
  .rkp-h-short { display: none; }
  .rkp-rkbox { display: flex; align-items: center; gap: 6px; }
  .rkp-rkbox .rk-dl { min-width: 60px; text-align: left; }
  .rkp-table td.rkp-rk { text-align: left; }
  .rkp-table th.c, .rkp-table td.c { text-align: center; }
  .rkp-table th.r, .rkp-table td.r { text-align: right; }
  .rkp-table td.rkp-kw { white-space: normal; min-width: 0; }
  /* 상품 묶음 소제목 줄(통계의 카테고리 이름) */
  .rkp-table tr.rkp-gh th { padding: 6px 8px; text-align: left; font-size: 12.5px; font-weight: 700; color: var(--text-secondary); background: var(--table-header-bg); border-bottom: 1px solid var(--border-light); white-space: nowrap; }
  .rkp-table tr.rkp-gh th:first-child { text-align: left; padding-left: 8px; }
  .rkp-gn { margin-left: 8px; font-size: 11.5px; font-weight: 500; color: var(--text-secondary); font-variant-numeric: tabular-nums; }
  .rkp-kwlink { display: block; font-weight: 700; font-size: 14px; color: var(--text-primary); text-decoration: none; overflow-wrap: anywhere; line-height: 1.25; }
  .rkp-kwlink:hover { text-decoration: underline; }
  .rkp-kwlink:focus-visible, .rkp-foot a:focus-visible { outline: 2px solid var(--color-blue); outline-offset: 2px; border-radius: 4px; }
  .rkp-line { display: flex; align-items: baseline; gap: 6px; margin-top: 1px; max-width: 100%; min-width: 0; }
  .rkp-line .rkp-pname { margin-top: 0; flex: 1 1 auto; min-width: 0; }
  .rkp-vol { flex: 0 0 auto; font-size: 11.5px; font-weight: 700; line-height: 1.25; color: var(--text-secondary); font-variant-numeric: tabular-nums; white-space: nowrap; }
  .rkp-pname { display: block; margin-top: 1px; max-width: 100%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-size: 11.5px; line-height: 1.25; color: var(--text-muted); }
  .rkp-sub { display: block; margin-top: 1px; font-size: 11px; line-height: 1.2; color: var(--text-faint); }
  .rkp-range { font-size: 12px; color: var(--text-secondary); font-variant-numeric: tabular-nums; }
  .rkp-foot { margin: 8px 2px 0; font-size: 12px; color: var(--text-faint); line-height: 1.6; }
  .rkp-foot, .rkp-note { word-break: keep-all; overflow-wrap: anywhere; }
  .rkp-foot a { color: var(--color-blue); text-decoration: none; }
  svg.rkp-sp { display: block; width: 100%; height: 30px; overflow: visible; }
  .rkp-sp path { fill: none; stroke: var(--color-blue); stroke-width: 1.8px; stroke-linejoin: round; stroke-linecap: round; vector-effect: non-scaling-stroke; }
  .rkp-sp path.sp-last { stroke-width: 7px; stroke: var(--color-blue); }       /* 마지막 점: 길이 0에 가까운 선 + 둥근 끝 -> 그림이 가로로 늘어나도 동그란 점 */
  .rkp-sp path.sp-last.t1 { stroke: #0a9b4b; } .rkp-sp path.sp-last.t2 { stroke: #e0a800; } .rkp-sp path.sp-last.t3 { stroke: #f07a00; }
  .rkp-sp path.sp-last.t4 { stroke: #e0453a; } .rkp-sp path.sp-last.t5 { stroke: #b3261e; }
  [data-theme="dark"] .rkp-sp path.sp-last.t1 { stroke: #4ade80; } [data-theme="dark"] .rkp-sp path.sp-last.t2 { stroke: #facc15; } [data-theme="dark"] .rkp-sp path.sp-last.t3 { stroke: #fb923c; }
  [data-theme="dark"] .rkp-sp path.sp-last.t4 { stroke: #f87171; } [data-theme="dark"] .rkp-sp path.sp-last.t5 { stroke: #ef4444; }
  .rkp-sp path.sp-out { stroke: #d92b2b; stroke-width: 4px; }
  .rk-pill { display: inline-block; min-width: 68px; text-align: center; padding: 2px 10px; border-radius: 9px; font-size: 22px; font-weight: 800; line-height: 1.2; font-variant-numeric: tabular-nums; white-space: nowrap; background: var(--table-header-bg); color: var(--text-primary); }
  .rk-pill small { font-size: 13px; font-weight: 700; }
  /* ---- 30분 화면: 방문자 변화 원인 힌트 (변화가 클 때만 나타나는 한 줄 띠. 색은 판단 단계 카드와 같은 규칙) ---- */
  .rkh-wrap { margin: 0 0 16px; }
  .rkh.pace-card { padding: 12px 16px; }
  .rkh-head { display: flex; align-items: center; gap: 4px 10px; flex-wrap: wrap; margin-bottom: 4px; }
  .rkh-title { font-size: 15px; font-weight: 700; color: var(--text-primary); font-variant-numeric: tabular-nums; line-height: 1.4; text-wrap: balance; }
  .rkh-week { font-size: 12px; color: var(--text-secondary); }
  .rkh-verdict { font-size: 13px; font-weight: 600; color: var(--lv-fg, var(--text-secondary)); line-height: 1.5; }
  .rkh-chips { display: flex; flex-wrap: wrap; gap: 6px 8px; margin-top: 8px; }
  .rkh-chips:empty { display: none; }
  .rkh-chip { display: inline-flex; align-items: center; gap: 6px; min-height: 36px; padding: 3px 10px; border-radius: 10px; background: var(--table-header-bg);
              color: var(--text-primary); font-size: 13px; font-weight: 700; text-decoration: none; touch-action: manipulation; transition: background-color 120ms ease; }
  .rkh-chip:active { background: var(--border-light); }
  @media (hover: hover) and (pointer: fine) { .rkh-chip:hover { background: var(--border-light); } }
  .rkh-chip:focus-visible, .rkh-link:focus-visible { outline: 2px solid var(--color-blue); outline-offset: 2px; }
  .rkh-chip .rk-pill.sm { min-width: 0; padding: 1px 7px; border-radius: 7px; font-size: 14px; line-height: 1.25; }
  .rkh-chip .rk-pill.sm small { font-size: 10.5px; }
  .rkh-chip .rk-pill.sm.out { font-size: 11.5px; }
  .rkh-arrow { color: var(--text-muted); }
  .rkh-more { align-self: center; font-size: 12px; color: var(--text-secondary); }
  .rkh-foot { display: flex; justify-content: space-between; align-items: center; gap: 4px 12px; flex-wrap: wrap; margin-top: 8px; font-size: 12px; color: var(--text-secondary); }
  .rkh-link { color: var(--color-blue); font-weight: 600; text-decoration: none; }
  @media (max-width: 640px) {
    .rkh-title { font-size: 14px; } .rkh.pace-card { padding: 11px 13px; }
    .rkh-head { margin-bottom: 2px; } .rkh-chips { margin-top: 6px; gap: 6px; } .rkh-foot { margin-top: 4px; }
    .rkh-week { display: none; } .rkh.has-chips .rkh-verdict { display: none; } .rkh-how { display: none; }
    .rkh-chip { flex: 1 1 100%; min-width: 0; } .rkh-kw { flex: 1 1 auto; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  }
  @media (pointer: coarse) { .rkh-chip { min-height: 40px; } .rkh-link { display: inline-flex; align-items: center; min-height: 40px; } }
  @media (prefers-reduced-motion: reduce) { .rkh-chip { transition: none; } }
  /* 순위 구간 5단계 (키워드 순위 화면과 같은 색): 1~3 순조로움 / 4~12 작은 경고 / 13~20 중간 경고 / 21~40 위험 / 41~·200위 밖 심각 */
  .rk-pill.t1 { background: rgba(3,162,74,0.14); color: #026b30; }
  .rk-pill.t2 { background: #fff3c4; color: #7a5800; }
  .rk-pill.t3 { background: #ffddb8; color: #8f3f00; }
  .rk-pill.t4 { background: #ffc9c4; color: #a3180f; }
  .rk-pill.t5 { background: #b3261e; color: #ffffff; }
  .rk-pill.out { font-size: 14px; }
  .rk-pill.t0 { background: transparent; color: var(--text-faint); font-weight: 500; font-size: 12px; min-width: 0; }
  [data-theme="dark"] .rk-pill.t1 { background: rgba(74,222,128,0.16); color: #4ade80; }
  [data-theme="dark"] .rk-pill.t2 { background: rgba(250,204,21,0.16); color: #fde047; }
  [data-theme="dark"] .rk-pill.t3 { background: rgba(251,146,60,0.2); color: #fdba74; }
  [data-theme="dark"] .rk-pill.t4 { background: rgba(248,113,113,0.22); color: #fca5a5; }
  [data-theme="dark"] .rk-pill.t5 { background: #d93a3a; color: #ffffff; }
  .rkp-table tbody td.rkp-gc { padding: 0 4px; }
  .rkp-sparklink { display: block; padding: 6px 4px; border-radius: 8px; color: inherit; text-decoration: none; touch-action: manipulation; transition: background-color 120ms ease; }
  .rkp-sparklink:active { background: var(--table-header-bg); }
  @media (hover: hover) and (pointer: fine) { .rkp-sparklink:hover { background: var(--table-header-bg); } }
  .rkp-sparklink:focus-visible { outline: 2px solid var(--color-blue); outline-offset: 2px; }
  .rk-dl { font-size: 13px; font-weight: 700; font-variant-numeric: tabular-nums; white-space: nowrap; }
  .rk-dl.up { color: #c42020; } .rk-dl.down { color: #2450c4; } .rk-dl.flat { color: var(--text-faint); font-weight: 500; }
  [data-theme="dark"] .rk-dl.up { color: #ff8a8a; } [data-theme="dark"] .rk-dl.down { color: #8fb0ff; }
  @media (max-width: 900px) {
    .rkp-table col.k1 { width: 150px; } .rkp-table col.k2 { width: 220px; } .rkp-table col.k4 { width: 76px; }
    .rkp-rkbox .rk-dl { min-width: 52px; font-size: 12px; }
    .rk-pill { min-width: 60px; font-size: 20px; }
  }
  @media (max-width: 640px) {
    .rkp-hide-m { display: none; }
    .rkp-h-long { display: none; } .rkp-h-short { display: inline; }
    .rkp-table col.k1 { width: 76px; } .rkp-table col.k2 { width: auto; } .rkp-table col.k3 { width: 118px; }
    .rkp-table tbody td { padding: 4px 3px; }
    .rkp-table thead th { padding: 8px 3px; }
    .rkp-table td.rkp-rk, .rkp-table th:first-child { padding-left: 8px; }
    .rkp-table th:nth-child(3), .rkp-table td:nth-child(3) { padding-right: 8px; }
    .rkp-table tbody td.rkp-gc { padding: 0 8px 0 3px; }
    .rkp-sparklink { padding: 7px 2px; }
    .rkp-rkbox { flex-direction: column; align-items: center; gap: 1px; }
    .rkp-rkbox .rk-dl { min-width: 0; text-align: center; font-size: 11.5px; line-height: 1.2; }
    .rkp-table td.rkp-rk { text-align: center; }
    .rkp-table th:first-child { text-align: center; }
    .rkp-kwlink { font-size: 13.5px; }
    svg.rkp-sp { height: 26px; }
    .rk-pill { min-width: 54px; padding: 1px 6px; font-size: 18px; }
    .rk-pill small { font-size: 11.5px; }
    .rk-pill.out { font-size: 12.5px; padding: 2px 5px; }
  }

  /* ---- 판매 속도 점검 / 마감 예상 / 유입경로 건당 금액 (색만으로 구분하지 않고 글자 라벨을 항상 함께 표시) ---- */
  .pace-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 16px; }
  .pace-card { background: var(--bg-card); border-radius: 12px; padding: 18px 20px; box-shadow: var(--card-shadow);
               border-left: 5px solid var(--lv-bar, #bbb); }
  .pace-head { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 8px; }
  .pace-title { font-size: 13px; color: var(--text-muted); }
  .pace-badge { display: inline-flex; align-items: center; gap: 6px; padding: 3px 10px; border-radius: 999px;
                font-size: 12px; font-weight: 700; background: var(--lv-bg, #eee); color: var(--lv-fg, #555); }
  .pace-dot { width: 8px; height: 8px; border-radius: 50%; background: var(--lv-bar, #999); display: inline-block; }
  .pace-main { font-size: 28px; font-weight: 700; font-variant-numeric: tabular-nums; line-height: 1.25; }
  .pace-main small { font-size: 14px; font-weight: 600; color: var(--text-muted); margin-right: 4px; }
  .pace-sub { margin-top: 6px; font-size: 13px; color: var(--text-secondary); line-height: 1.6; font-variant-numeric: tabular-nums; }
  .pace-hint { margin-top: 8px; font-size: 13px; font-weight: 600; color: var(--lv-fg, var(--text-secondary)); line-height: 1.5; }
  .pace-card[data-level="fast"], .pace-card[data-level="normal"], .pace-card[data-level="ok"] {
    --lv-bar: #03c75a; --lv-bg: #e6f7ed; --lv-fg: #047a38; }
  .pace-card[data-level="slow"], .pace-card[data-level="notice"] {
    --lv-bar: #f0a500; --lv-bg: #fff4d6; --lv-fg: #8a5a00; }
  .pace-card[data-level="very_slow"], .pace-card[data-level="alert"] {
    --lv-bar: #e0475a; --lv-bg: #ffe1e5; --lv-fg: #b3202f; }
  .pace-card[data-level="quiet"], .pace-card[data-level="unknown"], .pace-card[data-level="stale"], .pace-card[data-level="loading"] {
    --lv-bar: #9aa0a6; --lv-bg: #eceff1; --lv-fg: #4b5359; }
  [data-theme="dark"] .pace-card[data-level="fast"], [data-theme="dark"] .pace-card[data-level="normal"], [data-theme="dark"] .pace-card[data-level="ok"] {
    --lv-bar: #4ade80; --lv-bg: rgba(3,199,90,0.18); --lv-fg: #6ee7a0; }
  [data-theme="dark"] .pace-card[data-level="slow"], [data-theme="dark"] .pace-card[data-level="notice"] {
    --lv-bar: #fbbf24; --lv-bg: rgba(251,191,36,0.16); --lv-fg: #fcd34d; }
  [data-theme="dark"] .pace-card[data-level="very_slow"], [data-theme="dark"] .pace-card[data-level="alert"] {
    --lv-bar: #ff6b7d; --lv-bg: rgba(224,71,90,0.2); --lv-fg: #ff9aa6; }
  [data-theme="dark"] .pace-card[data-level="quiet"], [data-theme="dark"] .pace-card[data-level="unknown"],
  [data-theme="dark"] .pace-card[data-level="stale"], [data-theme="dark"] .pace-card[data-level="loading"] {
    --lv-bar: #6b7280; --lv-bg: #2a2a3e; --lv-fg: #b8b8c4; }
  .usual-line[data-level="fast"], .usual-line[data-level="normal"], .usual-line[data-level="ok"] {
    --lv-bar: #03c75a; --lv-bg: #e6f7ed; --lv-fg: #047a38; }
  .usual-line[data-level="slow"], .usual-line[data-level="notice"] {
    --lv-bar: #f0a500; --lv-bg: #fff4d6; --lv-fg: #8a5a00; }
  .usual-line[data-level="very_slow"], .usual-line[data-level="alert"] {
    --lv-bar: #e0475a; --lv-bg: #ffe1e5; --lv-fg: #b3202f; }
  .usual-line[data-level="quiet"], .usual-line[data-level="unknown"], .usual-line[data-level="stale"], .usual-line[data-level="loading"] {
    --lv-bar: #9aa0a6; --lv-bg: #eceff1; --lv-fg: #4b5359; }
  [data-theme="dark"] .usual-line[data-level="fast"], [data-theme="dark"] .usual-line[data-level="normal"], [data-theme="dark"] .usual-line[data-level="ok"] {
    --lv-bar: #4ade80; --lv-bg: rgba(3,199,90,0.18); --lv-fg: #6ee7a0; }
  [data-theme="dark"] .usual-line[data-level="slow"], [data-theme="dark"] .usual-line[data-level="notice"] {
    --lv-bar: #fbbf24; --lv-bg: rgba(251,191,36,0.16); --lv-fg: #fcd34d; }
  [data-theme="dark"] .usual-line[data-level="very_slow"], [data-theme="dark"] .usual-line[data-level="alert"] {
    --lv-bar: #ff6b7d; --lv-bg: rgba(224,71,90,0.2); --lv-fg: #ff9aa6; }
  [data-theme="dark"] .usual-line[data-level="quiet"], [data-theme="dark"] .usual-line[data-level="unknown"],
  [data-theme="dark"] .usual-line[data-level="stale"], [data-theme="dark"] .usual-line[data-level="loading"] {
    --lv-bar: #6b7280; --lv-bg: #2a2a3e; --lv-fg: #b8b8c4; }
  .usual-line { display: flex; align-items: center; flex-wrap: wrap; gap: 6px 10px; margin: 0 0 10px; font-size: 13px;
                color: var(--text-secondary); font-variant-numeric: tabular-nums; }
  .usual-line .usual-text { line-height: 1.5; min-width: 0; overflow-wrap: anywhere; }
  .usual-note { margin: -4px 0 10px; font-size: 12px; color: var(--text-faint); line-height: 1.5; }
  .usual-note:empty { display: none; }
  /* ---- 인기 기종 TOP5 + 지금 뜨는 기종 (30분 화면). 급증 표시는 카드의 data-level 색(--lv-*)을 따라감 ---- */
  .pace-grid-hm .hm-card { grid-column: 1 / -1; word-break: keep-all; overflow-wrap: break-word; }
  .hm-head { display: flex; align-items: center; flex-wrap: wrap; gap: 6px 10px; margin-bottom: 4px; }
  .hm-range { margin-top: 2px; font-size: 13px; color: var(--text-secondary); font-variant-numeric: tabular-nums; }
  .hm-range span + span { margin-left: 10px; }
  .hm-list { list-style: none; margin: 10px 0 0; padding: 0; }
  .hm-list:empty, .hm-range:empty, .hm-empty:empty, .hm-note:empty { display: none; }
  .hm-row { display: grid; grid-template-columns: 22px minmax(0, 1fr) 96px 40px; grid-template-areas: "rank name count count" ". bar vs chg";
    column-gap: 8px; row-gap: 5px; align-items: center; padding: 9px 0; border-top: 1px solid var(--border-light); }
  .hm-row:first-child { border-top: 0; padding-top: 2px; }
  .hm-rank { grid-area: rank; font-size: 15px; font-weight: 700; color: var(--text-secondary); text-align: center; font-variant-numeric: tabular-nums; }
  .hm-row:nth-child(-n+3) .hm-rank { color: var(--text-primary); }
  .hm-name { grid-area: name; font-size: 15px; font-weight: 700; color: var(--text-primary); line-height: 1.35; }
  .hm-hot { margin-left: 6px; vertical-align: 1px; display: inline-block; padding: 1px 8px; border-radius: 999px; font-size: 11px; font-weight: 700; background: var(--lv-bg); color: var(--lv-fg); }
  .hm-count { grid-area: count; font-size: 15px; font-weight: 700; font-variant-numeric: tabular-nums; text-align: right; white-space: nowrap; }
  .hm-count small { font-size: 12px; font-weight: 500; color: var(--text-secondary); margin-left: 1px; }
  .hm-bar { grid-area: bar; height: 8px; border-radius: 4px; background: var(--if-track); overflow: hidden; }
  .hm-bar i { display: block; height: 100%; border-radius: 4px; background: var(--if-bar-2); }
  .hm-row.is-hot .hm-bar i { background: var(--lv-bar); }
  .hm-row.is-extra-start { border-top: 1px dashed var(--text-faint2); margin-top: 2px; }
  .hm-vs { grid-area: vs; font-size: 12px; color: var(--text-secondary); white-space: nowrap; font-variant-numeric: tabular-nums; text-align: right; }
  .hm-vs.more { color: var(--if-up); font-weight: 700; }
  .hm-chg { grid-area: chg; min-width: 34px; font-size: 12px; font-weight: 700; text-align: right; white-space: nowrap; font-variant-numeric: tabular-nums; color: var(--text-secondary); }
  .hm-chg.up { color: var(--if-up); }
  .hm-chg.new { color: var(--if-bar-1); }
  .hm-meta { grid-column: 2 / -1; font-size: 12px; color: var(--lv-fg); font-variant-numeric: tabular-nums; line-height: 1.45; }
  .hm-empty { margin: 10px 0 0; font-size: 15px; font-weight: 600; color: var(--text-primary); line-height: 1.5; text-wrap: balance; }
  .hm-note { margin-top: 10px; font-size: 12px; color: var(--text-secondary); line-height: 1.5; }
  /* 보통 PC 폭(700~1799px): 기종을 가로로 나란히 놓아 카드 높이를 낮춘다.
     칸마다 [순위·기종·건수 / 막대 / 평소 대비·순위 변화 / 급증 근거] 4줄이고, 줄 높이를 옆 칸과 공유(subgrid)해서
     한 칸의 기종명이 두 줄이 돼도 막대 높이가 서로 어긋나지 않는다. */
  @media (min-width: 700px) and (max-width: 1799px) {
    .pace-grid-hm { grid-template-columns: 1fr 1fr; }
    .pace-grid-hm .hm-card { display: grid; grid-template-columns: auto minmax(0, 1fr); column-gap: 14px; align-items: center; padding: 14px 20px 12px; }
    .hm-head { margin-bottom: 0; }
    .hm-range { margin-top: 0; }
    .hm-list, .hm-empty, .hm-note { grid-column: 1 / -1; }
    .hm-list { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); column-gap: 24px; margin-top: 10px; }
    .hm-row, .hm-row:first-child { grid-row: span 4; grid-template-rows: subgrid; grid-template-columns: 18px minmax(0, 1fr) auto;
      grid-template-areas: "rank name count" "bar bar bar" "vs vs chg" "meta meta meta"; column-gap: 6px; row-gap: 0; align-items: end; padding: 0 0 8px; border-top: 0; }
    .hm-rank { text-align: left; }
    .hm-rank, .hm-name, .hm-count { font-size: 14px; line-height: 1.35; }
    .hm-bar { height: 6px; margin: 5px 0 4px; }
    .hm-vs { display: flex; align-items: center; gap: 6px; height: 18px; }
    .hm-chg { line-height: 18px; }
    .hm-name .hm-hot { display: none; }   /* 칸이 좁아 이름이 두 줄로 갈라지므로, 급증 표시는 '평소 대비' 옆에 붙인다 */
    .hm-row.is-hot .hm-vs::after { content: "급증"; padding: 0 7px; border-radius: 999px; font-size: 11px; font-weight: 700; line-height: 16px; background: var(--lv-bg); color: var(--lv-fg); }
    .hm-meta { grid-area: meta; align-self: start; margin-top: 2px; }
    .hm-meta span { display: inline-block; }
    .hm-empty { margin-top: 8px; }
    .hm-note { margin-top: 2px; }
    .hm-empty:not(:empty) + .hm-note { margin-top: 4px; }
    /* 순위 밖 급증 기종: 모두 6칸 이하면 같은 줄에 이어 붙이고 세로 점선으로 구분, 더 많으면 새 줄로 내려 가로 점선으로 구분 */
    .hm-row.is-extra-start { position: relative; margin-top: 0; border-top: 0; }
    .hm-row.is-extra-start::before { content: ""; position: absolute; left: -13px; top: 2px; bottom: 8px; border-left: 1px dashed var(--text-faint2); }
    .hm-list:has(> :nth-child(7)) .is-extra-start { grid-column-start: 1; }
    .hm-list:has(> :nth-child(7)) .is-extra-start::before { display: none; }
    .hm-list:has(> :nth-child(7)) .is-extra-start, .hm-list:has(> :nth-child(7)) .is-extra-start ~ .hm-row { border-top: 1px dashed var(--text-faint2); padding-top: 8px; }
  }
  @media (min-width: 700px) and (max-width: 1199px) {
    .hm-row.is-extra-start:nth-child(3n+1)::before { display: none; }
  }
  @media (min-width: 1200px) and (max-width: 1799px) {
    .hm-list { grid-template-columns: repeat(5, minmax(0, 1fr)); }
    .hm-list:has(> :nth-child(6):last-child) { grid-template-columns: repeat(6, minmax(0, 1fr)); }
  }
  /* 6칸을 한 줄에 놓기엔 좁은 폭: 3칸씩 두 줄 */
  @media (min-width: 1200px) and (max-width: 1399px) {
    .hm-list:has(> :nth-child(6):last-child) { grid-template-columns: repeat(3, minmax(0, 1fr)); }
    .hm-list:has(> :nth-child(6):last-child) .is-extra-start:nth-child(3n+1)::before { display: none; }
  }
  @media (min-width: 700px) { .recent-top > .cards .compare-badge { word-break: keep-all; } }   /* 금액이 커서 두 줄이 될 때 '원)'만 떨어지지 않게 */
  /* 최근 30분 상단 카드(700~1799px): 줄마다 오른쪽 끝까지 채워 아래 판매 속도 카드의 끝선과 맞춘다.
     1380px 이상은 5장 한 줄, 900px 이상은 3장+2장, 그 아래는 2장씩(방문자 카드가 남는 칸을 채움) */
  @media (min-width: 700px) and (max-width: 1799px) {
    .recent-top > .cards { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); }
    .recent-top > .cards .card { min-width: 0; }
    .recent-top > .cards .card.visitor-stats { grid-column: span 2; }
  }
  @media (min-width: 900px) and (max-width: 1379px) {
    .recent-top > .cards { grid-template-columns: repeat(3, minmax(0, 1fr)); }
  }
  @media (min-width: 1380px) and (max-width: 1799px) {
    .recent-top > .cards { display: flex; flex-wrap: nowrap; }
    .recent-top > .cards .card { flex: 1 1 0; }
    .recent-top > .cards .card.cancel { flex-grow: 0.7; }
  }
  /* 아주 넓은 PC 화면(1800px 이상): 인기 기종 카드를 오른쪽 세로 칸에 놓고, 카드들의 끝선을 맞춘다.
     - 오른쪽 끝: 상단 카드들이 왼쪽 칸을 꽉 채워서 마지막 카드의 오른쪽 끝 = 판매 속도 카드의 오른쪽 끝
     - 아래쪽 끝: 인기 기종 카드의 아래 = 판매 속도 카드의 아래 (짧은 쪽이 늘어난다). 상단 카드 줄과 판매 속도 줄은 같은 높이(1fr씩)
     section·pace-grid는 배치에서만 빠지고(display: contents) 안의 카드가 바깥 격자에 직접 놓인다. */
  @media (min-width: 1800px) {
    .recent-top { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) clamp(360px, 20vw, 480px); column-gap: 16px;
                  grid-template-rows: 1fr auto auto 1fr auto; margin-bottom: 32px; }
    .recent-top > .cards { grid-column: 1 / 3; grid-row: 1; flex-wrap: nowrap; margin-bottom: 0; }
    .recent-top > .cards .card { flex: 1 1 0; min-width: 0; }
    .recent-top > .cards .card.cancel { flex-grow: 0.7; }
    .recent-top > .rkh-wrap { grid-column: 1 / 3; grid-row: 2; margin: 16px 0 0; }
    .recent-top > section { display: contents; }
    .recent-top > section > h2 { grid-column: 1 / 3; grid-row: 3; margin-top: 28px; }
    .recent-top .pace-grid { display: contents; }
    .recent-top #paceCard { grid-column: 1; grid-row: 4; }
    .recent-top #gapCard { grid-column: 2; grid-row: 4; }
    .recent-top .pace-foot { grid-column: 1 / -1; grid-row: 5; }
    .recent-top #hotCard { grid-column: 3; grid-row: 1 / 5; display: flex; flex-direction: column; }
    /* 카드가 늘어나면 남는 높이를 줄마다 고르게 나눈다(줄이 3개 이하면 줄이 지나치게 벌어지므로 그대로 두고 안내문만 아래로) */
    .recent-top .hm-list:not(:empty) { flex: 1 0 auto; display: flex; flex-direction: column; margin-top: 6px; }
    .recent-top .hm-row { align-content: center; padding: 6px 0; }
    .recent-top .hm-list:has(> :nth-child(4)) .hm-row { flex: 1 0 auto; }
    .recent-top .hm-note { margin-top: auto; padding-top: 8px; }
    .recent-top .hm-empty:not(:empty) { margin: auto 0; padding: 16px 0; text-align: center; }              /* 순위 보류·동기화 지연 안내: 빈 카드의 가운데 */
    .recent-top .hm-empty:not(:empty) + .hm-note { margin-top: 0; }
    /* 순위 변화가 하나도 없을 때(직전 3시간 자료 부족)는 빈칸을 없애 '평소 대비'의 오른쪽 끝을 건수와 맞춘다 */
    .recent-top .hm-list.no-chg .hm-row { grid-template-columns: 22px minmax(0, 1fr) 96px; grid-template-areas: "rank name count" ". bar vs"; }
    .recent-top .hm-list.no-chg .hm-chg { display: none; }
  }
  .pace-row { display: flex; align-items: baseline; flex-wrap: wrap; gap: 0 12px; }
  .pace-now { font-size: 13px; color: var(--text-secondary); font-variant-numeric: tabular-nums; line-height: 1.5; }
  .pace-foot { margin-top: 8px; font-size: 12px; color: var(--text-faint); line-height: 1.5; }
  /* 휴대폰: 카드를 낮게 - 여백·글자를 줄이고, 지금 상태가 좋을 때(초록)는 풀어쓴 안내 문장을 숨김 (배지와 같은 말이라서) */
  @media (max-width: 640px) {
    .pace-grid { gap: 8px; }
    .pace-card { padding: 10px 12px; border-left-width: 4px; border-radius: 10px; }
    .pace-head { gap: 4px 8px; margin-bottom: 2px; }
    .pace-title { font-size: 12px; }
    .pace-badge { padding: 2px 8px; font-size: 12px; }
    .pace-main { font-size: 22px; line-height: 1.3; }
    .pace-now { font-size: 13px; }
    .pace-sub { margin-top: 1px; font-size: 12px; line-height: 1.45; }
    #gapSub { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .pace-hint { margin-top: 3px; font-size: 12px; line-height: 1.45; }
    .pace-card[data-level="fast"] .pace-hint, .pace-card[data-level="normal"] .pace-hint, .pace-card[data-level="ok"] .pace-hint { display: none; }
    .pace-foot { margin-top: 6px; font-size: 11.5px; }
  }
  .sr-only { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; border: 0; }
  .card.forecast { flex: 0 1 260px; min-width: 240px; max-width: 280px; }
  .card.forecast {
    --fc-bg: #f5f2ff; --fc-border: #b3a5ee; --fc-text: #5a43b8; --fc-sub: #6b6590;
    --fc-fill: #7b66d9; --fc-hatch: #8f7de0; --fc-track: rgba(123,102,217,0.12);
    background: var(--fc-bg); border: 1.5px dashed var(--fc-border); box-shadow: none; }
  [data-theme="dark"] .card.forecast {
    --fc-bg: rgba(139,120,255,0.12); --fc-border: rgba(167,150,255,0.5); --fc-text: #c9bfff; --fc-sub: #a9a3cf;
    --fc-fill: #8f7de8; --fc-hatch: #a99bff; --fc-track: rgba(167,150,255,0.16); }
  .card.forecast .label { color: var(--fc-sub); }
  .card.forecast .value { font-variant-numeric: tabular-nums; font-weight: 500; color: var(--fc-text); }
  .card.forecast .count { color: var(--fc-sub); }
  .forecast-tag { font-size: 11px; font-weight: 700; padding: 0 8px; border-radius: 999px; border: 1px dashed var(--fc-border); color: var(--fc-text); margin-left: 4px; vertical-align: middle; }
  .fc-bar { display: flex; height: 10px; margin-top: 8px; border-radius: 3px; overflow: hidden; background: var(--fc-track); }
  .fc-done { height: 100%; background: var(--fc-fill); }
  .fc-exp { height: 100%; box-sizing: border-box; border: 1px dashed var(--fc-border); border-left: 0;
    background: repeating-linear-gradient(45deg, var(--fc-hatch) 0, var(--fc-hatch) 2px, transparent 2px, transparent 6px); }
  .fc-marker { position: relative; height: 12px; margin-top: 4px; }
  .fc-marker .fc-line { position: absolute; top: 5px; height: 2px; background: var(--fc-text); }
  .fc-marker .fc-tick { position: absolute; top: 1px; width: 2px; height: 10px; background: var(--fc-text); }
  .fc-marker .fc-dot { position: absolute; top: 2px; width: 8px; height: 8px; margin-left: -4px; border-radius: 50%; background: var(--fc-text); }
  .fc-legend { display: flex; flex-wrap: wrap; gap: 2px 12px; margin-top: 4px; font-size: 11px; color: var(--fc-sub); }
  .fc-legend span.fc-item { display: inline-flex; align-items: center; gap: 5px; }
  .fc-swatch { width: 10px; height: 10px; border-radius: 2px; box-sizing: border-box; }
  .fc-swatch.done { background: var(--fc-fill); }
  .fc-swatch.exp { border: 1px dashed var(--fc-border);
    background: repeating-linear-gradient(45deg, var(--fc-hatch) 0, var(--fc-hatch) 2px, transparent 2px, transparent 4px); }
  .fc-rangetext { font-size: 12px; color: var(--fc-text); margin-top: 4px; font-variant-numeric: tabular-nums; }
  .card.forecast[data-state="early"] .fc-meter, .card.forecast[data-state="unknown"] .fc-meter,
  .card.forecast[data-state="loading"] .fc-meter { display: none; }
  .card.forecast[data-state="ok"] #forecastRange { display: none; }
  .card.forecast .compare-badge, .card.forecast .compare-badge.week { background: rgba(123,102,217,0.08); }
  [data-theme="dark"] .card.forecast .compare-badge, [data-theme="dark"] .card.forecast .compare-badge.week { background: rgba(167,150,255,0.12); }
  .card.forecast .compare-badge.up, .card.forecast .compare-badge.week.up { color: #2f7a55; }
  .card.forecast .compare-badge.down, .card.forecast .compare-badge.week.down { color: #b0364a; }
  [data-theme="dark"] .card.forecast .compare-badge.up, [data-theme="dark"] .card.forecast .compare-badge.week.up { color: #7fdca6; }
  [data-theme="dark"] .card.forecast .compare-badge.down, [data-theme="dark"] .card.forecast .compare-badge.week.down { color: #ff9aa6; }
  .forecast-note { font-size: 11px; color: var(--fc-sub); margin-top: 6px; line-height: 1.5; }
  .forecast-note div { margin-top: 2px; }
  .inflow-table th, .inflow-table td { font-variant-numeric: tabular-nums; white-space: nowrap; }
  .inflow-table { overflow: visible; }   /* 표 자체가 overflow:hidden 이면 안쪽의 '이름 칸 왼쪽 고정'이 듣지 않음(옆으로 미는 건 바깥 .table-scroll 이 맡음) */
  .inflow-table th, .inflow-table td { padding-left: 10px; padding-right: 10px; }
  .inflow-table th:not(:first-child), .inflow-table td:not(:first-child) { text-align: right; }
  .inflow-table td:first-child { white-space: normal; word-break: break-all; }
  /* 증감률은 금액 아래 줄로 내려 열 폭을 줄이고, 옆으로 밀어 볼 때도 경로 이름 칸은 왼쪽에 붙어 있게 함 */
  .inflow-table td .inflow-delta { display: block; font-size: 12px; }
  .inflow-table th { white-space: normal; line-height: 1.35; vertical-align: bottom; }
  .inflow-table th:not(:first-child) { min-width: 64px; }
  .inflow-table th:first-child, .inflow-table td:first-child { min-width: 104px; position: sticky; left: 0; z-index: 1; background: var(--bg-card); }
  .inflow-table th:first-child, .inflow-table tr.inflow-total td:first-child { background: var(--table-header-bg); }
  .inflow-table tr.inflow-total td { font-weight: 700; background: var(--table-header-bg); }
  .inflow-delta.up { color: #047a38; }
  .inflow-delta.down { color: #b3202f; }
  [data-theme="dark"] .inflow-delta.up { color: #6ee7a0; }
  [data-theme="dark"] .inflow-delta.down { color: #ff9aa6; }
  .inflow-note { margin-top: 8px; font-size: 12px; color: var(--text-faint); line-height: 1.5; }

  /* ---- 유입경로 흐름(막대): 건수 많은 순 상위 5개 + 펼치기, 표는 맨 아래 '자세히 보기'에 접어 둠 ---- */
  .inflow-flow { container-type: inline-size; container-name: ifcard; }
  .inflow-flow .if-summary { margin: 0; font-size: 17px; font-weight: 700; line-height: 1.45; color: var(--text-primary); overflow-wrap: anywhere; }
  .inflow-flow .if-summary strong { color: var(--color-blue); }
  .inflow-flow .if-total { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 8px; margin-top: 6px; font-size: 13px; color: var(--text-secondary); }
  .inflow-flow[data-state="loading"] .if-body, .inflow-flow[data-state="error"] .if-body, .inflow-flow[data-state="empty"] .if-body { display: none; }
  .inflow-flow .if-share { display: flex; gap: 2px; height: 14px; margin: 14px 0 6px; border-radius: 7px; overflow: hidden; background: var(--if-track); }
  .inflow-flow .if-seg { flex: 1 1 0; min-width: 0; }
  .inflow-flow .if-seg.r1 { background: var(--if-bar-1); }
  .inflow-flow .if-seg.r2 { background: var(--if-bar-2); }
  .inflow-flow .if-seg.r3 { background: var(--if-bar-3); }
  .inflow-flow .if-list { list-style: none; margin: 0; padding: 0; }
  .inflow-flow .if-row { display: grid; grid-template-columns: minmax(0, 1fr) auto; grid-template-areas: "name nums" "track track" "sub sub"; align-items: baseline; gap: 4px 10px; padding: 12px 0; border-top: 1px solid var(--border-light); }
  .inflow-flow .if-list > .if-row:first-child { border-top: 0; }
  .inflow-flow .if-name { grid-area: name; min-width: 0; font-size: 14px; font-weight: 600; color: var(--text-primary); overflow-wrap: anywhere; }
  .inflow-flow .if-nums { grid-area: nums; display: flex; align-items: baseline; justify-content: flex-end; gap: 8px; font-variant-numeric: tabular-nums; }
  .inflow-flow .if-count { font-size: 15px; font-weight: 700; color: var(--text-primary); white-space: nowrap; }
  .inflow-flow .if-chip { display: inline-block; padding: 1px 8px; border-radius: 999px; border: 1px solid var(--border-input); font-size: 12px; font-weight: 600; line-height: 1.5; white-space: nowrap; color: var(--text-secondary); font-variant-numeric: tabular-nums; }
  .inflow-flow .if-chip.up { color: var(--if-up); border-color: var(--if-up); }
  .inflow-flow .if-chip.down { color: var(--if-down); border-color: var(--if-down); }
  .inflow-flow .if-chip.new { color: var(--color-blue); border-color: var(--color-blue); }
  .inflow-flow .if-chip.none { font-weight: 400; }
  .inflow-flow .if-track { grid-area: track; position: relative; display: block; height: 10px; margin: 6px 0; border-radius: 5px; background: var(--if-track); }
  .inflow-flow .if-bar { position: absolute; left: 0; top: 0; bottom: 0; border-radius: 5px; background: var(--if-bar-3); }
  .inflow-flow .if-bar.r1 { background: var(--if-bar-1); }
  .inflow-flow .if-bar.r2 { background: var(--if-bar-2); }
  .inflow-flow .if-tick { position: absolute; top: -4px; bottom: -4px; width: 2px; margin-left: -1px; border-radius: 1px; background: var(--text-primary); box-shadow: 0 0 0 1px var(--bg-card); }
  .inflow-flow .if-sub { grid-area: sub; display: flex; flex-wrap: wrap; gap: 2px 14px; font-size: 12px; color: var(--text-secondary); line-height: 1.5; }
  .inflow-flow .if-level { display: inline-flex; align-items: center; gap: 5px; color: var(--text-secondary); }
  .inflow-flow .lv-mark { display: inline-block; flex: none; box-sizing: border-box; width: 9px; height: 9px; border-radius: 50%; border: 1.5px solid var(--text-secondary); }
  .inflow-flow .if-level.high .lv-mark { background: var(--text-secondary); }
  .inflow-flow .if-level.same .lv-mark { background: linear-gradient(90deg, var(--text-secondary) 50%, transparent 50%); }
  .inflow-flow .if-more, .inflow-flow .if-detail > summary { box-sizing: border-box; display: flex; align-items: center; justify-content: center; gap: 6px; width: 100%; min-height: 44px; margin-top: 4px; padding: 0 12px; border: 0; border-radius: 10px; background: var(--detail-btn-bg); color: var(--text-secondary); font: inherit; font-size: 13px; font-weight: 600; cursor: pointer; touch-action: manipulation; transition: background-color 150ms ease-out, transform 120ms ease-out; }
  .inflow-flow .if-more[hidden] { display: none; }
  .inflow-flow .if-more:hover, .inflow-flow .if-detail > summary:hover { background: var(--detail-btn-bg-hover); }
  .inflow-flow .if-more:active, .inflow-flow .if-detail > summary:active { transform: scale(0.98); }
  .inflow-flow .if-more:focus-visible, .inflow-flow .if-detail > summary:focus-visible { outline: 2px solid var(--color-blue); outline-offset: 2px; }
  .inflow-flow .if-rest[hidden] { display: none; }
  .inflow-flow .if-legend { display: flex; flex-wrap: wrap; gap: 4px 16px; margin-top: 12px; font-size: 12px; color: var(--text-secondary); line-height: 1.5; }
  .inflow-flow .if-legend span { display: inline-flex; align-items: center; gap: 6px; }
  .inflow-flow .lg-bar { display: inline-block; width: 18px; height: 8px; border-radius: 4px; background: var(--if-bar-1); }
  .inflow-flow .lg-tick { display: inline-block; width: 2px; height: 14px; border-radius: 1px; background: var(--text-primary); box-shadow: 0 0 0 1px var(--bg-card); }
  .inflow-flow .if-detail { margin-top: 12px; }
  .inflow-flow .inflow-note { color: var(--text-secondary); }
  .inflow-flow .if-detail > summary { list-style: none; }
  .inflow-flow .if-detail > summary::-webkit-details-marker { display: none; }
  .inflow-flow .if-detail > summary::after { content: ""; width: 6px; height: 6px; border-right: 2px solid currentColor; border-bottom: 2px solid currentColor; transform: rotate(45deg) translateY(-2px); transition: transform 150ms ease-out; }
  .inflow-flow .if-detail[open] > summary::after { transform: rotate(-135deg) translateY(-2px); }
  .inflow-flow .if-detail .table-scroll { margin-top: 10px; }
  @container ifcard (min-width: 700px) {
    .inflow-flow .if-row { grid-template-columns: minmax(150px, 210px) minmax(0, 1fr) 150px minmax(170px, 230px); grid-template-areas: "name track nums sub"; align-items: center; gap: 0 16px; padding: 10px 0; }
    .inflow-flow .if-track { margin: 0; }
    .inflow-flow .if-sub { flex-direction: column; gap: 0; }
  }
  @media (prefers-reduced-motion: reduce) {
    .inflow-flow .if-more, .inflow-flow .if-detail > summary, .inflow-flow .if-detail > summary::after { transition: none; }
    .inflow-flow .if-more:active, .inflow-flow .if-detail > summary:active { transform: none; }
  }
  .chart-box-timeline { height: 280px; }
  .donut-wrap { position: relative; height: 200px; }
  .nr-bar { display: flex; width: 100%; height: 34px; border-radius: 8px; overflow: hidden; }
  .nr-bar-segment { display: flex; align-items: center; justify-content: center; color: white; font-size: 13px; font-weight: 700; white-space: nowrap; transition: width 0.3s ease; }
  .nr-bar-segment.nr-new { background: #3b4ecb; }
  .nr-bar-segment.nr-returning { background: #03c75a; }
  .nr-legend { display: flex; gap: 20px; margin-top: 12px; font-size: 13px; color: var(--text-secondary); flex-wrap: wrap; }
  .nr-legend-item { display: flex; align-items: center; gap: 6px; }
  .nr-dot { width: 10px; height: 10px; border-radius: 50%; display: inline-block; flex-shrink: 0; }
  .nr-dot.nr-new-dot { background: #3b4ecb; }
  .nr-dot.nr-returning-dot { background: #03c75a; }
  .page-header { display: flex; justify-content: space-between; align-items: flex-start; flex-wrap: wrap; gap: 12px; margin-bottom: 16px; }
  .compare-toggle { display: flex; gap: 6px; flex-shrink: 0; margin-left: auto; align-items: stretch; }
  .compare-toggle a { text-decoration: none; padding: 6px 14px; border-radius: 8px; font-size: 13px; color: var(--text-secondary); background: var(--bg-card); box-shadow: var(--card-shadow); display: flex; align-items: center; }
  .compare-toggle a.active { background: #3b4ecb; color: white; font-weight: 700; }
  .compare-date-form { display: flex; }
  .date-picker-btn {
    position: relative;
    display: flex;
    align-items: center;
    padding: 6px 14px;
    border-radius: 8px;
    font-size: 13px;
    color: var(--text-secondary);
    background: var(--bg-card);
    box-shadow: var(--card-shadow);
    border: 1px solid var(--border-input);
    cursor: pointer;
    white-space: nowrap;
  }
  .date-picker-btn.active {
    background: #3b4ecb;
    color: white;
    font-weight: 700;
    border-color: #3b4ecb;
  }
  .date-picker-btn input[type="date"] {
    position: absolute;
    left: 0;
    top: 0;
    width: 100%;
    height: 100%;
    margin: 0;
    padding: 0;
    opacity: 0;
    cursor: pointer;
    border: none;
    -webkit-appearance: none;
  }
  .table-scroll { overflow-x: auto; -webkit-overflow-scrolling: touch; border-radius: 12px; box-shadow: var(--card-shadow); }
  .table-scroll table { box-shadow: none; border-radius: 0; min-width: 560px; }

  .theme-toggle-wrap {
    position: fixed;
    left: 16px;
    bottom: 16px;
    z-index: 900;
  }
  .theme-toggle {
    display: inline-flex;
    align-items: center;
    width: 56px;
    height: 30px;
    border-radius: 999px;
    background: var(--bg-card);
    box-shadow: var(--card-shadow);
    border: 1px solid var(--border-input);
    cursor: pointer;
    padding: 3px;
    box-sizing: border-box;
  }
  .theme-toggle-knob {
    width: 22px;
    height: 22px;
    border-radius: 50%;
    background: #3b4ecb;
    display: flex;
    align-items: center;
    justify-content: center;
    color: white;
    font-size: 12px;
    transition: transform 0.2s ease;
    transform: translateX(0);
  }
  [data-theme="dark"] .theme-toggle-knob { transform: translateX(26px); background: #5b6ee8; }

  @media (max-width: 900px) {
    .chart-row { grid-template-columns: 1fr; }
  }

  @media (max-width: 480px) {
    body { padding: 12px; }
    h1 { font-size: 17px; }
    .updated { font-size: 11px; }
    .formula-boxes { gap: 4px; }
    .formula-box { min-width: 60px; padding: 4px 6px; }
    .formula-box-label { font-size: 10px; }
    .formula-box-value { font-size: 16px; }
    .formula-op { font-size: 15px; }
    .compare-toggle a { padding: 5px 8px; font-size: 12px; }
    .compare-toggle .date-label { display: none; }
    .date-picker-btn {
      padding: 5px 8px;
      font-size: 12px;
    }
    .nav-row { gap: 6px; margin-bottom: 16px; }
    body .top-tab-bar { margin: -12px -12px 16px -12px; }
    .cards { gap: 10px; margin-bottom: 20px; }
    .card { min-width: 0; flex: 1 1 calc(50% - 5px); padding: 14px 16px; }
    .card.forecast { flex: 1 1 100%; max-width: none; }
    .card .label { font-size: 11px; }
    .card .value { font-size: 22px; }
    .card .value .value-num { font-size: 26px; }
    .card.settlement .value { font-size: 18px; }
    .card.settlement .value .value-num { font-size: 22px; }
    .card .count { font-size: 11px; }
    .card.total .sub { font-size: 11px; }
    .compare-badge { font-size: 11px; padding: 2px 8px; }
    /* 최근 30분 화면: 윗부분 카드를 한 줄에 2장씩 (마지막 1장은 가로 전체).
       예전 규칙(flex 50%)은 안쪽 여백이 폭에 더해져 2장이 안 들어가 1장씩 쌓였음 -> border-box로 맞춤 */
    .cards-recent .card { box-sizing: border-box; flex: 0 0 calc(50% - 5px); min-width: 0; padding: 12px; word-break: keep-all; overflow-wrap: anywhere; }
    .cards-recent .card.visitor-stats { flex-basis: 100%; }
    /* 보기 좋은 짝: [30분 총매출 | 취소 금액] [이번 시간대 | 현재 시점 누적] [30분 방문자 - 전체 폭] */
    .cards-recent .card.cancel { order: 2 !important; }
    .cards-recent .card.currenthour { order: 3 !important; }
    .cards-recent .card.realtime { order: 4 !important; }
    .cards-recent .card .label { font-size: 10.5px; }
    .cards-recent .live-badge.small { font-size: 8.5px; padding: 2px 6px; gap: 3px; margin-left: 4px; }
    .cards-recent .card .value { font-size: 20px; }
    .cards-recent .card .value .value-num { font-size: 24px; }
    .cards-recent .card.total .sub { font-size: 10.5px; }
    .cards-recent .compare-badge { font-size: 10.5px; padding: 2px 7px; line-height: 1.35; }
    section { margin-bottom: 20px; }
    h2 { font-size: 13px; }
    .chart-box { padding: 12px; }
    th, td { padding: 8px 10px; font-size: 12px; }
    .product-name { max-width: 140px; }
    .chart-box-timeline { height: 340px; }
  }

  /* 아주 좁은 화면(360px 이하): 최근 30분 카드의 LIVE 글자는 숨기고 점만 표시 */
  @media (max-width: 360px) {
    .cards-recent .live-badge.small { font-size: 0; gap: 0; padding: 4px 6px; }
  }

  /* 상단 탭 바 - 오늘/최근30분/요약/판매량 통계 페이지 이동을 모든 페이지에서
     동일한 위치·스타일로 통일 (예전엔 페이지마다 상단 탭, 하단 버튼, 뒤로가기
     링크 등으로 제각각이었음). body의 좌우/상단 패딩을 음수 마진으로 상쇄해서
     화면 맨 위 가장자리까지 꽉 차게 붙임. */
  .top-tab-bar {
    position: sticky;
    top: 0;
    z-index: 950;
    display: flex;
    background: var(--nav-bg);
    border-bottom: 1px solid var(--border-light);
    box-shadow: 0 2px 10px rgba(0,0,0,0.08);
    padding: calc(6px + env(safe-area-inset-top, 0px)) 4px 6px 4px;
    margin: -24px -24px 20px -24px;
  }
  [data-theme="dark"] .top-tab-bar { box-shadow: 0 2px 10px rgba(0,0,0,0.35); }
  .top-tab-bar a {
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 2px;
    padding: 6px 2px;
    margin: 0 2px;
    border-radius: 10px;
    text-decoration: none;
    color: var(--text-muted);
    font-size: 11px;
    font-weight: 600;
  }
  .top-tab-bar a .tab-icon { font-size: 18px; line-height: 1; }
  .top-tab-bar a.active { color: #03c75a; background: rgba(3,199,90,0.1); }
  [data-theme="dark"] .top-tab-bar a.active { color: #4ade80; background: rgba(3,199,90,0.18); }
  .alert-ctl { display: flex; align-items: center; flex-wrap: wrap; gap: 6px; margin-top: 8px; }
  .alert-btn { font: inherit; font-size: 12px; padding: 4px 10px; border-radius: 999px; border: 1px solid var(--border-input); background: var(--bg-card); color: var(--text-muted); cursor: pointer; touch-action: manipulation; }
  .alert-btn:hover { background: var(--detail-btn-bg); }
  .alert-btn:focus-visible, .order-toast-close:focus-visible { outline: 2px solid #03c75a; outline-offset: 2px; }
  .alert-btn.is-on { border-color: #03c75a; color: #047a38; background: rgba(3,199,90,0.1); }
  [data-theme="dark"] .alert-btn.is-on { color: #6ee7a0; background: rgba(3,199,90,0.18); }
  .alert-hint { font-size: 11px; color: var(--text-faint); }
  .order-toasts { position: fixed; top: 64px; right: 16px; z-index: 1200; display: flex; flex-direction: column; gap: 8px; width: min(340px, calc(100vw - 24px)); pointer-events: none; }
  .order-toast { position: relative; pointer-events: auto; background: var(--bg-card); border: 1px solid #03c75a; border-radius: 10px; box-shadow: var(--modal-shadow); padding: 10px 32px 10px 14px; animation: order-toast-in 220ms cubic-bezier(0.23, 1, 0.32, 1); }
  .order-toast.quiet { border-color: var(--border-input); }
  .order-toast-title { font-size: 14px; font-weight: 700; color: var(--text-primary); }
  .order-toast-sub { font-size: 12px; color: var(--text-muted); margin-top: 2px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .order-toast-close { position: absolute; top: 4px; right: 4px; width: 24px; height: 24px; padding: 0; border: 0; border-radius: 6px; background: transparent; color: var(--text-muted); font-size: 18px; line-height: 1; cursor: pointer; }
  .order-toast-close:hover { background: var(--detail-btn-bg); }
  @keyframes order-toast-in { from { opacity: 0; transform: translateY(-8px); } to { opacity: 1; transform: translateY(0); } }
  .card.total, .card.realtime, .card.currenthour { position: relative; }
  .card.order-flash::after { content: ''; position: absolute; inset: 0; border-radius: 12px; background: rgba(3,199,90,0.18); pointer-events: none; animation: order-flash 1.4s ease-out forwards; }
  @keyframes order-flash { from { opacity: 1; } to { opacity: 0; } }
  @media (prefers-reduced-motion: reduce) { .order-toast { animation: none; } .card.order-flash::after { animation: none; } }
  @media (max-width: 480px) { .order-toasts { top: 56px; right: 12px; } }
</style>
</head>
<body>
  <div class="top-tab-bar">
    <a href="/today" class="{{ 'active' if page == 'today' else '' }}"><span class="tab-icon">🏠</span>오늘 기준</a>
    <a href="/recent" class="{{ 'active' if page == 'recent' else '' }}"><span class="tab-icon">⏱️</span>최근 30분</a>
    <a href="/summary" class="{{ 'active' if page == 'summary' else '' }}"><span class="tab-icon">📈</span>요약</a>
    <a href="/sales-stats" class="{{ 'active' if page == 'sales-stats' else '' }}"><span class="tab-icon">📊</span>판매량 통계</a>
    <a href="/ads" class="{{ 'active' if page == 'ads' else '' }}"><span class="tab-icon">📣</span>광고·순위</a>
  </div>

  <div class="page-header">
    <div>
      <h1>호구다 매출 현황</h1>
      <div class="updated">마지막 동기화: <span id="lastSyncText">{{ last_sync }}</span> · 자동 실시간 갱신 · 기준: 결제일시(payment_date)
        {% if page == 'today' %} · 오늘 집계는 정시 단위로 갱신됩니다 (다음 갱신: <span id="nextUpdateText">{{ next_update }}</span>){% endif %}
      </div>
      {% if page == 'recent' %}
      <div class="alert-ctl" id="alertCtl">
        <button type="button" class="alert-btn is-on" id="alertToggle" aria-pressed="true">새 주문 알림 켬</button>
        <button type="button" class="alert-btn" id="soundToggle" aria-pressed="false">소리 끔</button>
        <span class="alert-hint" id="alertHint"></span>
      </div>
      <div class="order-toasts" id="orderToasts" role="status" aria-live="polite"></div>
      {% endif %}
    </div>
  </div>

  {% if page == 'today' %}
  <div class="nav-row">
    <div class="compare-toggle">
      <form method="get" action="/today" class="compare-date-form">
        <input type="hidden" name="compare" value="custom">
        {% if settle_date_label != '오늘' %}<input type="hidden" name="settle_date" value="{{ settle_date_value }}">{% endif %}
        <div class="date-picker-btn {{ 'active' if compare_mode == 'custom' else '' }}">
          <span>{% if compare_mode == 'custom' %}{{ compare_label }} 비교{% else %}직접 선택{% endif %}</span>
          <input
            type="date"
            name="date"
            value="{{ compare_date_value }}"
            max="{{ today_str }}"
            onchange="this.form.submit()"
          >
        </div>
      </form>
      <a href="/today?compare=yesterday{% if settle_date_label != '오늘' %}&settle_date={{ settle_date_value }}{% endif %}" class="{{ 'active' if compare_mode == 'yesterday' else '' }}">어제 <span class="date-label">({{ yesterday_date_label }})</span> 비교</a>
      <a href="/today?compare=week{% if settle_date_label != '오늘' %}&settle_date={{ settle_date_value }}{% endif %}" class="{{ 'active' if compare_mode == 'week' else '' }}">1주일 전 <span class="date-label">({{ week_ago_date_label }})</span> 비교</a>
    </div>
  </div>
  {% endif %}

  {% if page == 'recent' %}<div class="recent-top">{% endif %}
  <div class="cards{% if page == 'recent' %} cards-recent{% endif %}">
    <div class="card total"{% if page == 'recent' %} style="order: 1;"{% endif %}>
      <div class="label"><span class="js-period">{{ period_label }}</span> 총매출{% if page == 'recent' %} <span class="live-badge small"><span class="live-dot"></span>LIVE</span>{% endif %}</div>
      <div class="value" id="totalValue" data-value="{{ summary.total_gross }}">{{ fmt_won(summary.total_gross) }}</div>
      <div class="count" id="totalCount" data-value="{{ summary.total_count }}">{{ summary.total_count }}건</div>
      {% if page == 'today' %}
      <div class="sub">참고 · 취소/반품 반영 매출: <span id="netValue" data-value="{{ summary.net_amount_with_returns }}">{{ "{:,}".format(summary.net_amount_with_returns) }}원</span></div>
      {% else %}
      <div class="sub">참고 · 취소 반영 매출: <span id="netValue" data-value="{{ summary.net_amount }}">{{ "{:,}".format(summary.net_amount) }}원</span></div>
      {% endif %}
      {% if page == 'today' and aov %}
      <div class="sub" id="aovSubLine">참고 · 평균 객단가: {{ "{:,}".format(aov.avg_value) }}원 (주문 {{ aov.order_count }}건 기준)</div>
      {% endif %}
      {% if page == 'today' and comparison_total_yesterday %}
      <div id="badge-total-yesterday" class="compare-badge {{ 'up' if comparison_total_yesterday.diff >= 0 else 'down' }}">
        {{ comparison_total_yesterday.label }} {{ comparison_total_yesterday.cutoff_label }}까지 대비 {{ comparison_total_yesterday.pct_str }} ({{ comparison_total_yesterday.diff_str }}원)
      </div>
      {% endif %}
      {% if page == 'today' and comparison_total_week %}
      <div id="badge-total-week" class="compare-badge week {{ 'up' if comparison_total_week.diff >= 0 else 'down' }}">
        {{ comparison_total_week.label }} {{ comparison_total_week.cutoff_label }}까지 대비 {{ comparison_total_week.pct_str }} ({{ comparison_total_week.diff_str }}원)
      </div>
      {% endif %}
      {% if page == 'today' and comparison_total_custom %}
      <div id="badge-total-custom" class="compare-badge custom {{ 'up' if comparison_total_custom.diff >= 0 else 'down' }}">
        {{ comparison_total_custom.label }} {{ comparison_total_custom.cutoff_label }}까지 대비 {{ comparison_total_custom.pct_str }} ({{ comparison_total_custom.diff_str }}원)
      </div>
      {% endif %}
    </div>
    {% if page == 'today' %}
    <div class="card forecast" id="forecastCard" data-state="loading">
      <div class="label">오늘 마감 예상 매출 <span class="forecast-tag">예상</span></div>
      <div class="value" id="forecastValue">-</div>
      <div class="count" id="forecastRange">계산 중…</div>
      <div class="fc-meter" id="forecastMeter">
        <div class="fc-bar" aria-hidden="true"><div class="fc-done" id="fcDone"></div><div class="fc-exp" id="fcExp"></div></div>
        <div class="fc-marker" aria-hidden="true"><span class="fc-line" id="fcLine"></span><span class="fc-tick" id="fcTickLow"></span><span class="fc-tick" id="fcTickHigh"></span><span class="fc-dot" id="fcDot"></span></div>
        <div class="fc-legend">
          <span class="fc-item"><span class="fc-swatch done" aria-hidden="true"></span><span id="fcDoneText"></span></span>
          <span class="fc-item"><span class="fc-swatch exp" aria-hidden="true"></span><span id="fcExpText"></span></span>
        </div>
        <div class="fc-rangetext" id="fcRangeText"></div>
      </div>
      <div id="forecastBadges"></div>
      <div class="forecast-note" id="forecastNote"></div>
    </div>
    {% endif %}
    {% if page == 'today' %}
    <div class="card cancel-return">
      <div class="label"><span class="js-period">{{ period_label }}</span> 환불 금액</div>
      <div class="value" id="cancelReturnValue">{{ fmt_won(summary.cancel_amount + summary.return_amount) }}</div>
      <div class="count" id="cancelReturnCount">{{ summary.cancel_count + summary.return_count }}건</div>
      <div class="cancel-return-line cancel-line">
        <span id="cancelLine">취소 · {{ "{:,}".format(summary.cancel_amount) }}원 ({{ summary.cancel_count }}건)</span>
        <button type="button" class="detail-btn" onclick="showRefundDetails('cancel')">상세</button>
      </div>
      <div class="cancel-return-line return-line">
        <span id="returnLine">반품완료 · {{ "{:,}".format(summary.return_amount) }}원 ({{ summary.return_count }}건)</span>
        <button type="button" class="detail-btn" onclick="showRefundDetails('return')">상세</button>
      </div>
      <div class="count" style="margin-top:6px;">반품완료는 처리 시각 기준 (원 주문일과 무관)</div>
    </div>
    <div class="card visitor-stats">
      <div class="label">오늘 누적 방문자</div>
      <div class="value" id="todayVisitorValue">{% if today_visitor_stats and today_visitor_stats.today_visit is not none %}{{ fmt_count(today_visitor_stats.today_visit) }}{% else %}-{% endif %}</div>
      <div class="count" id="todayVisitorCount">{% if today_visitor_stats %}확인: {{ today_visitor_stats.checked_at }}{% else %}아직 수집된 데이터가 없어요{% endif %}</div>
      {% if visitor_comparison_yesterday %}
      <div id="badge-visitor-yesterday" class="compare-badge {{ 'up' if visitor_comparison_yesterday.diff >= 0 else 'down' }}">
        {{ visitor_comparison_yesterday.label }} 대비 {{ visitor_comparison_yesterday.pct_str }} ({{ visitor_comparison_yesterday.diff_str }}명)
      </div>
      {% endif %}
      {% if visitor_comparison_week %}
      <div id="badge-visitor-week" class="compare-badge week {{ 'up' if visitor_comparison_week.diff >= 0 else 'down' }}">
        {{ visitor_comparison_week.label }} 대비 {{ visitor_comparison_week.pct_str }} ({{ visitor_comparison_week.diff_str }}명)
      </div>
      {% endif %}
    </div>
    {% else %}
    <div class="card cancel" style="order: 4;">
      <div class="label">취소 금액 <span class="live-badge small"><span class="live-dot"></span>LIVE</span></div>
      <div class="value" id="cancelValue" data-value="{{ summary.cancel_amount }}">{{ fmt_won(summary.cancel_amount) }}</div>
      <div class="count" id="cancelCount" data-value="{{ summary.cancel_count }}">{{ summary.cancel_count }}건</div>
    </div>
    <div class="card visitor-stats" style="order: 5;">
      <div class="label">30분간 방문자수</div>
      <div class="value" id="recentVisitorValue">{% if recent_visitor_stats and recent_visitor_stats.recent_count is not none %}{{ fmt_count(recent_visitor_stats.recent_count) }}{% else %}-{% endif %}</div>
      <div class="count" id="recentVisitorCount">{% if recent_visitor_stats and recent_visitor_stats.recent_count is not none %}확인: {{ recent_visitor_stats.checked_at }}{% elif recent_visitor_stats and recent_visitor_stats.stale %}방문자 수집이 늦어지고 있어요 (마지막 확인: {{ recent_visitor_stats.checked_at }}){% elif recent_visitor_stats %}기준 데이터가 아직 부족해요{% else %}아직 수집된 데이터가 없어요{% endif %}</div>
      {% if visitor_window_comparison_yesterday %}
      <div id="badge-visitor-window-yesterday" class="compare-badge {{ 'up' if visitor_window_comparison_yesterday.diff >= 0 else 'down' }}">
        {{ visitor_window_comparison_yesterday.label }} 대비 {{ visitor_window_comparison_yesterday.pct_str }} ({{ visitor_window_comparison_yesterday.diff_str }}명)
      </div>
      {% endif %}
      {% if visitor_window_comparison_week %}
      <div id="badge-visitor-window-week" class="compare-badge week {{ 'up' if visitor_window_comparison_week.diff >= 0 else 'down' }}">
        {{ visitor_window_comparison_week.label }} 대비 {{ visitor_window_comparison_week.pct_str }} ({{ visitor_window_comparison_week.diff_str }}명)
      </div>
      {% endif %}
    </div>
    {% endif %}
    {% if page == 'today' and settlement_info %}
    <div class="card settlement">
      <div class="label" id="settlementLabel">{{ settlement_info.settle_day_label }} 정산 예정금</div>
      <div class="value" id="settlementValue">{{ fmt_won_precise(settlement_info.amount) }}</div>
      <div class="settle-breakdown" id="settlementBreakdown">
        기준금액 {{ "{:,}".format(settlement_info.pay_settle_amount) }}원
        (수수료 {{ "{:,}".format(settlement_info.commission) }} · 쿠폰할인 {{ "{:,}".format(settlement_info.benefit) }} · 반품안심케어 {{ "{:,}".format(settlement_info.return_care) }})
      </div>
      <div class="settle-today-complete">
        <div class="settle-date-row">
          <span class="settle-date-title" id="settleDateTitle">{{ settle_date_label }} 정산완료</span>
          <form method="get" action="/today" class="settle-date-form">
            <input type="hidden" name="compare" value="{{ compare_mode }}">
            {% if compare_mode == 'custom' %}<input type="hidden" name="date" value="{{ compare_date_value }}">{% endif %}
            <div class="date-picker-btn small {{ 'active' if settle_date_label != '오늘' else '' }}">
              <span>날짜 선택</span>
              <input
                type="date"
                name="settle_date"
                value="{{ settle_date_value }}"
                max="{{ today_str }}"
                onchange="this.form.submit()"
              >
            </div>
          </form>
        </div>
        <div id="todayCompletedContent">
        {% if today_completed_settlement %}
        {{ "{:,}".format(today_completed_settlement.amount) }}원
        <div class="settle-breakdown">
          기준금액 {{ "{:,}".format(today_completed_settlement.pay_settle_amount) }}원
          (수수료 {{ "{:,}".format(today_completed_settlement.commission) }} · 쿠폰할인 {{ "{:,}".format(today_completed_settlement.benefit) }} · 반품안심케어 {{ "{:,}".format(today_completed_settlement.return_care) }})
        </div>
        {% else %}
        완료된 정산 없음
        {% endif %}
        </div>
      </div>
    </div>
    {% endif %}
    {% if page == 'recent' %}
    <div class="card realtime" style="order: 3;">
      <div class="label">현재 시점 누적 총매출 <span class="live-badge small"><span class="live-dot"></span>LIVE</span></div>
      <div class="value" id="realtimeValue">{{ fmt_won(realtime_today_total) }}</div>
      <div class="count">오늘 00:00 ~ 지금</div>
      {% if realtime_comparison_yesterday %}
      <div id="badge-realtime-yesterday" class="compare-badge {{ 'up' if realtime_comparison_yesterday.diff >= 0 else 'down' }}">
        {{ realtime_comparison_yesterday.label }} 대비 {{ realtime_comparison_yesterday.pct_str }} ({{ realtime_comparison_yesterday.diff_str }}원)
      </div>
      {% endif %}
      {% if realtime_comparison_week %}
      <div id="badge-realtime-week" class="compare-badge week {{ 'up' if realtime_comparison_week.diff >= 0 else 'down' }}">
        {{ realtime_comparison_week.label }} 대비 {{ realtime_comparison_week.pct_str }} ({{ realtime_comparison_week.diff_str }}원)
      </div>
      {% endif %}
    </div>
    <div class="card currenthour{% if current_hour.total >= 300000 %} fever-5{% elif current_hour.total >= 250000 %} fever-4{% elif current_hour.total >= 200000 %} fever-3{% elif current_hour.total >= 150000 %} fever-2{% elif current_hour.total >= 100000 %} fever-1{% endif %}" id="currentHourCard" style="order: 2;">
      <div class="label">이번 시간대 누적 매출 <span class="live-badge small"><span class="live-dot"></span>LIVE</span></div>
      <div class="value" id="currentHourValue">{{ fmt_won(current_hour.total) }}</div>
      <div class="count" id="currentHourLabel">{{ current_hour.label }}</div>
      {% if current_hour_comparison_yesterday %}
      <div id="badge-currenthour-yesterday" class="compare-badge {{ 'up' if current_hour_comparison_yesterday.diff >= 0 else 'down' }}">
        {{ current_hour_comparison_yesterday.label }} 대비 {{ current_hour_comparison_yesterday.pct_str }} ({{ current_hour_comparison_yesterday.diff_str }}원)
      </div>
      {% endif %}
      {% if current_hour_comparison_week %}
      <div id="badge-currenthour-week" class="compare-badge week {{ 'up' if current_hour_comparison_week.diff >= 0 else 'down' }}">
        {{ current_hour_comparison_week.label }} 대비 {{ current_hour_comparison_week.pct_str }} ({{ current_hour_comparison_week.diff_str }}원)
      </div>
      {% endif %}
    </div>
    {% endif %}
  </div>

  {% if page == 'today' %}
  <section>
    <h2><span class="js-period">{{ period_label }}</span> 시간대별 매출/환불</h2>
    <div class="usual-line" id="usualLine" data-level="loading">
      <span class="pace-badge"><span class="pace-dot" aria-hidden="true"></span><span id="usualBadge">불러오는 중…</span></span>
      <span class="usual-text" id="usualText"></span>
    </div>
    <div class="usual-note" id="usualNote"></div>
    <div class="chart-box chart-box-timeline">
      <canvas id="hourlyChart"></canvas>
    </div>
  </section>

  <div class="chart-row">
    <section>
      <h2><span class="js-period">{{ period_label }}</span> 판매 상품 TOP 10 (매출 기준)</h2>
      <div class="chart-box">
        <canvas id="topProductsChart"></canvas>
      </div>
    </section>
    <section>
      <h2>시간대별 방문자수 (오늘 vs {{ compare_label }})</h2>
      <div class="chart-box">
        <canvas id="visitorHourlyChart"></canvas>
      </div>
    </section>
  </div>

  <div class="chart-row chart-row-flow">
    <section>
      <h2><span class="js-period">{{ period_label }}</span> 카테고리별 매출 (상품명 키워드 추정)</h2>
      <div class="chart-box">
        <canvas id="categoryChart"></canvas>
      </div>
    </section>

    <section aria-labelledby="inflowStatsTitle">
      <h2 id="inflowStatsTitle"><span class="js-period">{{ period_label }}</span> 유입경로별 주문 흐름</h2>
      <div class="chart-box inflow-flow" id="inflowFlow" data-state="loading">
        <p class="if-summary" id="ifSummary">불러오는 중…</p>
        <div class="if-total" id="ifTotal"></div>
        <div class="if-body">
          <div class="if-share" id="ifShare" aria-hidden="true"></div>
          <ol class="if-list" id="ifList"></ol>
          <button type="button" class="if-more" id="ifMore" aria-expanded="false" aria-controls="ifRest" hidden></button>
          <ol class="if-list if-rest" id="ifRest" hidden></ol>
          <div class="if-legend" id="ifLegend">
            <span><i class="lg-bar" aria-hidden="true"></i>오늘 건수</span>
            <span><i class="lg-tick" aria-hidden="true"></i><span id="ifLegendCmp">비교일 같은 시각 건수</span></span>
            <span>주문이 5건 미만인 경로는 변화와 건당 금액을 판단하지 않아요</span>
          </div>
          <details class="if-detail" id="inflowDetail">
            <summary>자세히 보기: 매출·건당 금액 표</summary>
            <div class="table-scroll">
              <table class="inflow-table">
                <thead><tr><th>유입경로</th><th>주문 건수</th><th>매출</th><th id="inflowSameHead">비교일 같은 시각 매출</th><th>건당 금액</th><th id="inflowCompareHead">비교일 건당 금액</th></tr></thead>
                <tbody id="inflowStatsBody"><tr><td colspan="6">불러오는 중…</td></tr></tbody>
              </table>
            </div>
            <div class="inflow-note">건수는 주문번호 기준(평균 객단가와 같은 방식)입니다. 위 막대의 눈금은 비교일의 같은 시각(정시)까지의 건수이고, 변화가 10% 미만이거나 3건 미만이면 '비슷'으로 봅니다. '건당 금액'의 높음·낮음은 오늘 전체 평균보다 10% 이상 높거나 낮은 경우예요. 표의 '같은 시각 매출'은 비교일의 오늘과 같은 시각(정시)까지의 매출이라 지금까지의 오늘 매출과 바로 맞대어 볼 수 있고(괄호는 오늘 매출의 증감률), '비교일 건당 금액'만 하루 전체 기준입니다. 주문이 5건 미만인 경로는 증감률을 표시하지 않습니다. 한 주문 안의 상품들이 서로 다른 경로로 잡히면 경로별로 각각 세어져서, 경로별 건수의 합이 '전체'보다 몇 건 많을 수 있어요.</div>
          </details>
        </div>
      </div>
    </section>
  </div>
  <section>
    <h2><span class="js-period">{{ period_label }}</span> 신규/재구매 고객비율</h2>
    <div class="chart-box">
      <div class="nr-bar" id="nrBar">
        <div class="nr-bar-segment nr-new" id="nrBarNew" style="width: {{ new_returning.new_count_pct }}%;">{% if new_returning.new_count_pct >= 12 %}신규 {{ new_returning.new_count_pct }}%{% endif %}</div>
        <div class="nr-bar-segment nr-returning" id="nrBarReturning" style="width: {{ new_returning.returning_count_pct }}%;">{% if new_returning.returning_count_pct >= 12 %}재구매 {{ new_returning.returning_count_pct }}%{% endif %}</div>
      </div>
      <div class="nr-legend">
        <span class="nr-legend-item"><span class="nr-dot nr-new-dot"></span>신규 <span id="nrNewCount">{{ new_returning.new_count }}</span>명 (<span id="nrNewPct">{{ new_returning.new_count_pct }}</span>%)</span>
        <span class="nr-legend-item"><span class="nr-dot nr-returning-dot"></span>재구매 <span id="nrReturningCount">{{ new_returning.returning_count }}</span>명 (<span id="nrReturningPct">{{ new_returning.returning_count_pct }}</span>%)</span>
      </div>
      <div class="nr-stats" id="nrRevenueStats">매출액 비중: 신규 {{ new_returning.new_revenue_pct }}% · 재구매 {{ new_returning.returning_revenue_pct }}%</div>
    </div>
  </section>

  {#
    기종별 매출 TOP10 섹션은 일단 숨김 (대시보드가 너무 길어져서, 나중에 재검토)
    로직/데이터 수집은 그대로 유지 - 다시 켤 때는 아래 주석만 풀면 됩니다.
  <section>
    <h2>{{ period_label }} 기종별 매출 TOP 10 (적용모델 기준)</h2>
    <div class="chart-box">
      <canvas id="modelChart"></canvas>
    </div>
  </section>
  #}

  <section class="rkp" id="rkPinSection" aria-labelledby="rkPinTitle" hidden>
    <h2 id="rkPinTitle">관심 키워드 순위<span class="rkp-asof" id="rkPinAsOf"></span></h2>
    <p class="rkp-note" id="rkPinNote" role="status" hidden></p>
    <div class="table-scroll">
      <table class="rkp-table">
        <colgroup><col class="k1"><col class="k2"><col class="k3"><col class="k4 rkp-hide-m"></colgroup>
        <thead><tr><th scope="col"><span class="rkp-h-long">현재 (어제 대비)</span><span class="rkp-h-short">현재</span></th><th scope="col">키워드</th><th scope="col" class="c">최근 24시간</th><th scope="col" class="r rkp-hide-m">24시간 범위</th></tr></thead>
        <tbody id="rkPinBody"></tbody>
      </table>
    </div>
    <p class="rkp-foot" id="rkPinFoot"></p>
  </section>

  <section>
    <h2>발송기준 매출 (예상 기준금액 계산기) <span class="live-badge"><span class="live-dot"></span>LIVE</span></h2>
    <div class="chart-box predicted-settlement-box" id="predictedSettlementBox">
      <div class="predicted-settlement-period">{{ window_revenue.window_start_label }} ~ {{ window_revenue.window_end_label }} 결제분 · 환불금액 (취소/반품) 반영</div>
      <div class="settle-breakdown">{{ window_revenue.count }}건</div>
      <div class="formula-boxes" id="windowFormula">
        <div class="formula-box gross">
          <div class="formula-box-label">총매출</div>
          <div class="formula-box-value">{{ "{:,}".format(window_revenue.gross) }}원</div>
        </div>
        <div class="formula-op">−</div>
        <div class="formula-box refund">
          <div class="formula-box-label">환불금액</div>
          <div class="formula-box-value">{{ "{:,}".format(window_revenue.refund_amount) }}원</div>
        </div>
        <div class="formula-op">=</div>
        <div class="formula-box base">
          <div class="formula-box-label">기준금액</div>
          <div class="formula-box-value">{{ "{:,}".format(window_revenue.revenue) }}원</div>
        </div>
      </div>
      <div class="settle-today-complete">
        <div class="settle-date-title">이전 구간 발송기준 매출</div>
        <div id="prevWindowContent">
          <div class="prev-window-date">{{ prev_window_revenue.window_start_label }} ~ {{ prev_window_revenue.window_end_label }}</div>
          <div class="prev-window-amount">{{ "{:,}".format(prev_window_revenue.revenue) }}원 <span class="prev-window-count">({{ prev_window_revenue.count }}건)</span></div>
          <div class="prev-window-formula" id="prevWindowFormula">총매출 {{ "{:,}".format(prev_window_revenue.gross) }}원 - 환불금액 {{ "{:,}".format(prev_window_revenue.refund_amount) }}원 (취소/반품)</div>
        </div>
      </div>
      <div class="predicted-settlement-warning">
        수수료/쿠폰할인은 반영 안 됨 (최종 정산액은 위 "정산 예정금" 카드 참고)
      </div>
    </div>
  </section>
  {% endif %}


  {% if page == 'recent' %}
  <div class="rkh-wrap" id="rkHintWrap" hidden>
    <div class="pace-card rkh" id="rkHint" data-level="notice" role="status" aria-live="polite">
      <div class="rkh-head">
        <span class="pace-badge"><span class="pace-dot" aria-hidden="true"></span><span id="rkHintBadge"></span></span>
        <span class="rkh-title" id="rkHintHeadline"></span>
        <span class="rkh-week" id="rkHintWeek"></span>
      </div>
      <div class="rkh-verdict" id="rkHintVerdict"></div>
      <div class="rkh-chips" id="rkHintChips"></div>
      <div class="rkh-foot"><span><span id="rkHintAsof"></span><span class="rkh-how" id="rkHintBasis"></span></span><a class="rkh-link" href="/rank?pins=1">키워드 순위 보기</a></div>
    </div>
  </div>
  <section aria-labelledby="paceTitle" role="region">
    <h2 id="paceTitle">판매 속도 점검</h2>
    <div class="pace-grid pace-grid-hm">
      <div class="pace-card" id="paceCard" data-level="loading">
        <div class="pace-head">
          <span class="pace-badge"><span class="pace-dot" aria-hidden="true"></span><span id="paceBadge">불러오는 중…</span></span>
          <span class="pace-title">최근 30분 판매 속도</span>
        </div>
        <div class="pace-row"><div class="pace-main" id="paceMain">-</div><div class="pace-now" id="paceNow"></div></div>
        <div class="pace-sub" id="paceSub"></div>
        <div class="pace-hint" id="paceHint"></div>
      </div>
      <div class="pace-card" id="gapCard" data-level="loading">
        <div class="pace-head">
          <span class="pace-badge"><span class="pace-dot" aria-hidden="true"></span><span id="gapBadge">불러오는 중…</span></span>
          <span class="pace-title">마지막 결제 후 경과 시간</span>
        </div>
        <div class="pace-row"><div class="pace-main" id="gapMain">-</div><div class="pace-now" id="gapNow"></div></div>
        <div class="pace-sub" id="gapSub"></div>
        <div class="pace-hint" id="gapHint"></div>
      </div>
      <div class="pace-card hm-card" id="hotCard" data-level="loading">
        <div class="hm-head">
          <span class="pace-badge"><span class="pace-dot" aria-hidden="true"></span><span id="hotBadge">불러오는 중…</span></span>
          <span class="pace-title">인기 기종 TOP5 (최근 3시간)</span>
        </div>
        <div class="hm-range" id="hotRange"></div>
        <ol class="hm-list" id="hotList" aria-label="최근 3시간 인기 기종 순위"></ol>
        <p class="hm-empty" id="hotEmpty"></p>
        <div class="hm-note" id="hotNote"></div>
      </div>
    </div>
    <div class="pace-foot" id="paceFoot">평소 = 지난 4주 같은 요일·같은 시각의 30분 중간값이에요.</div>
    <div class="sr-only" role="status" aria-live="polite" id="paceLive"></div>
  </section>
  </div>
  {% endif %}

  {% if page == 'recent' %}
  <section>
    <h2>최근 30분 결제 추이 (1분 단위)</h2>
    <div class="chart-box chart-box-timeline">
      <canvas id="minuteChart"></canvas>
    </div>
  </section>

  <section>
    <h2>{{ period_label }} 판매 상품 TOP 10 (매출 기준)</h2>
    <div class="chart-box">
      <canvas id="topProductsChart"></canvas>
    </div>
  </section>

  <div class="chart-row">
    <section>
      <h2>{{ period_label }} 카테고리별 매출 (상품명 키워드 추정)</h2>
      <div class="chart-box">
        <canvas id="categoryChart"></canvas>
      </div>
    </section>

    <section>
      <h2>{{ period_label }} 유입경로 TOP 10 (매출 기준)</h2>
      <div class="chart-box">
        <canvas id="topInflowChart"></canvas>
      </div>
    </section>
  </div>

  {#
    기종별 매출 TOP10 섹션은 일단 숨김 (대시보드가 너무 길어져서, 나중에 재검토)
    로직/데이터 수집은 그대로 유지 - 다시 켤 때는 아래 주석만 풀면 됩니다.
  <section>
    <h2>{{ period_label }} 기종별 매출 TOP 10 (적용모델 기준)</h2>
    <div class="chart-box">
      <canvas id="modelChart"></canvas>
    </div>
  </section>
  #}

  <section>
    <h2>{{ period_label }} 신규/재구매 고객비율</h2>
    <div class="chart-box">
      <div class="nr-bar" id="nrBar">
        <div class="nr-bar-segment nr-new" id="nrBarNew" style="width: {{ new_returning.new_count_pct }}%;">{% if new_returning.new_count_pct >= 12 %}신규 {{ new_returning.new_count_pct }}%{% endif %}</div>
        <div class="nr-bar-segment nr-returning" id="nrBarReturning" style="width: {{ new_returning.returning_count_pct }}%;">{% if new_returning.returning_count_pct >= 12 %}재구매 {{ new_returning.returning_count_pct }}%{% endif %}</div>
      </div>
      <div class="nr-legend">
        <span class="nr-legend-item"><span class="nr-dot nr-new-dot"></span>신규 <span id="nrNewCount">{{ new_returning.new_count }}</span>명 (<span id="nrNewPct">{{ new_returning.new_count_pct }}</span>%)</span>
        <span class="nr-legend-item"><span class="nr-dot nr-returning-dot"></span>재구매 <span id="nrReturningCount">{{ new_returning.returning_count }}</span>명 (<span id="nrReturningPct">{{ new_returning.returning_count_pct }}</span>%)</span>
      </div>
      <div class="nr-stats" id="nrRevenueStats">매출액 비중: 신규 {{ new_returning.new_revenue_pct }}% · 재구매 {{ new_returning.returning_revenue_pct }}%</div>
    </div>
  </section>
  {% endif %}

  <section>
    <h2><span class="js-period">{{ period_label }}</span> 결제 건 - 최근 변경분 20건</h2>
    <div class="table-scroll">
    <table>
      <tr><th>상품명</th><th>수량</th><th>결제금액</th><th>상태</th><th>결제일시</th></tr>
      <tbody id="recentOrdersBody">
      {% for row in recent_orders %}
      <tr class="{{ 'row-canceled' if row[3] == 'CANCELED' else '' }}">
        <td class="product-name">{{ row[0] }}</td>
        <td>{{ row[1] }}</td>
        <td>{{ "{:,}".format(row[2] or 0) }}원</td>
        <td class="status-cell"><span class="status-badge {{ 'status-canceled' if row[3] == 'CANCELED' else '' }}">{{ row[4] }}</span></td>
        <td>{{ row[5] }}</td>
      </tr>
      {% endfor %}
      {% if not recent_orders %}
      <tr><td colspan="5" style="color:#999;">해당 기간에 결제된 주문이 없습니다.</td></tr>
      {% endif %}
      </tbody>
    </table>
    </div>
  </section>

  {% if page == 'today' or page == 'recent' %}
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
  {% endif %}

  {% if page == 'today' %}
  <script>
    const compareLabel = {{ compare_label | tojson }};

    // 카드에 쓰는 축약 표기(fmt_won)와 같은 규칙이지만, Chart.js 툴팁/축은 순수
    // 텍스트만 받아서(HTML 태그를 못 그림) span 태그 없이 텍스트만 반환하는 버전.
    function formatCompactWonPlain(amount) {
      amount = Math.trunc(amount);
      const sign = amount < 0 ? '-' : '';
      const abs = Math.abs(amount);
      const gap = '\u2009';
      function fmt(val) { return (val % 1 === 0) ? val.toFixed(0) : val.toFixed(1); }
      let numberStr, unitStr;
      if (abs < 1000) {
        numberStr = sign + abs.toLocaleString(); unitStr = '원';
      } else if (abs < 100000000) {
        if (abs < 10000) {
          const val = Math.floor(abs / 100) / 10; numberStr = sign + fmt(val); unitStr = '천원';
        } else if (abs < 1000000) {
          const val = Math.floor(abs / 1000) / 10; numberStr = sign + fmt(val); unitStr = '만원';
        } else {
          const man = Math.floor(abs / 10000); numberStr = sign + man.toLocaleString(); unitStr = '만원';
        }
      } else {
        const val = Math.floor(abs / 10000000) / 10; numberStr = sign + fmt(val); unitStr = '억원';
      }
      return numberStr + gap + unitStr;
    }

    // 시간대별 그래프의 각 시간 근처에 '그 시간 동안의 매출'을 짧게(예: 5천, 5만) 표시하는 플러그인.
    // - 오늘: 파란 누적 매출 선의 점 근처에 파란 글씨. 값은 '시간당 매출' 데이터(datasets[2]).
    // - 비교일(어제/1주일 전): 회색 누적 매출 선(datasets[4])의 점 근처에 회색 글씨(조금 작게).
    //   값은 그 데이터셋의 hourlyValues(비교일의 시간당 매출).
    // - 그래프가 실시간 갱신되어도 그릴 때마다 현재 데이터를 읽으므로 자동 반영됨.
    // - 매출이 0인 시간은 표시하지 않음. 범례에서 해당 선을 끄면 그 라벨도 같이 사라짐.
    // - 자리 찾는 규칙(값이 큰 라벨을 우선하지 않고, 늘 같은 규칙으로 정해서 일관되게 나옴):
    //   1) 오늘 라벨을 왼쪽 시간부터 차례로 놓고, 비교일 라벨은 그 다음에 남는 자리에 놓음.
    //   2) 라벨은 자기 점의 위쪽(두 선 중 위쪽 선) 또는 아래쪽(아래쪽 선)에 놓고, 옆 시간 라벨과 겹치면
    //      한 줄씩 바깥으로 올려서 놓음. 좁은 화면에서는 이웃 시간끼리 위아래로 번갈아 놓이게 됨.
    //   3) 오늘 라벨은 언제나 모두 놓음(필요하면 최대 4줄까지 바깥으로). 비교일 라벨은 화면이 넓을 때(한 시간 칸 17px 이상)만 놓음.
    //      좁은 화면에서 일부만 보이는 들쭉날쭉한 모양을 만들지 않으려고, 데이터와 상관없이 화면 폭으로만 정함.
    // - 표기: 소수 없이 반올림(17.3만 -> 17만, 4.9천 -> 5천). 글자 폭이 줄어야 더 많은 라벨이 들어감. 정확한 값은 툴팁.
    function formatHourlyLabel(amount) {
      const n = Math.trunc(amount);
      if (n < 1000) return n.toLocaleString();
      if (n < 10000) { const c = Math.round(n / 1000); return c >= 10 ? '1만' : c + '천'; }
      if (n < 100000000) return Math.round(n / 10000).toLocaleString() + '만';
      const eok = Math.floor(n / 10000000) / 10;
      return ((eok % 1 === 0) ? eok.toFixed(0) : eok.toFixed(1)) + '억';
    }

    const hourlyRevenueLabelPlugin = {
      id: 'hourlyRevenueLabels',
      afterDatasetsDraw(chart) {
        const showToday = chart.isDatasetVisible(0);
        const showCompare = chart.isDatasetVisible(4);
        if (!showToday && !showCompare) return;

        const todayPts = chart.getDatasetMeta(0).data || [];
        const comparePts = showCompare ? (chart.getDatasetMeta(4).data || []) : [];
        const todayVals = chart.data.datasets[2] ? chart.data.datasets[2].data : [];
        const compareVals = (chart.data.datasets[4] && chart.data.datasets[4].hourlyValues) || [];

        const isDark = document.documentElement.getAttribute('data-theme') === 'dark';
        const todayColor = isDark ? '#9fb0ff' : '#3b4ecb';
        const compareColor = isDark ? '#b4b4c0' : '#767680';
        const haloColor = (getComputedStyle(document.documentElement).getPropertyValue('--bg-card') || '').trim() || (isDark ? '#1e1e2e' : '#ffffff');
        // 화면이 좁을수록 글자를 줄임 (휴대폰 세로 폭 < 420px: 9/8, 600px 미만: 10/9, 그 외 11/10)
        const todaySize = chart.width < 420 ? 9 : (chart.width < 600 ? 10 : 11);
        const compareSize = todaySize - 1;
        const family = Chart.defaults.font.family || 'sans-serif';
        const ctx = chart.ctx;
        const area = chart.chartArea;
        const GAP = 7;   // 점과 글자 사이 간격(px)
        const COMPARE_LABEL_MIN_SLOT = 17;   // 비교일 라벨을 보이는 최소 '한 시간 칸' 너비(px). 0으로 하면 좁아도 항상 시도
        const hourSlot = (area.right - area.left) / Math.max(1, chart.data.labels.length);

        function makeItem(kind, point, rawValue) {
          const value = Number(rawValue);
          if (!point || point.skip || !isFinite(value) || value <= 0 || !isFinite(point.x) || !isFinite(point.y)) return null;
          const size = kind === 'today' ? todaySize : compareSize;
          ctx.font = '600 ' + size + 'px ' + family;
          const text = formatHourlyLabel(value);
          const width = ctx.measureText(text).width;
          // 가장자리 점의 라벨이 화면 밖으로 잘리거나 왼쪽 축 글자(0 원, 50 만원...) 위로 겹치지 않도록
          // 글자 가운데 위치(lx)를 '그래프 영역 왼쪽 ~ 캔버스 오른쪽' 안으로 밀어 넣음. 점(x)은 그대로.
          const minX = area.left + width / 2 + 1;
          const maxX = chart.width - width / 2 - 2;
          const lx = Math.min(Math.max(point.x, minX), Math.max(minX, maxX));
          return {
            kind: kind, value: value, text: text, size: size, x: point.x, lx: lx, py: point.y,
            width: width, color: kind === 'today' ? todayColor : compareColor
          };
        }
        function boxAt(item, baseline) {
          return { left: item.lx - item.width / 2, right: item.lx + item.width / 2, top: baseline - item.size, bottom: baseline + 3 };
        }
        function fits(box) { return box.top >= area.top && box.bottom <= area.bottom + 1; }
        function entry(item, baseline) { return { item: item, baseline: baseline, box: boxAt(item, baseline) }; }

        const entries = [];
        const taken = [];      // 이미 자리를 잡은 라벨 상자 (자리를 찾을 때 겹침 확인용)
        const placed = [];     // 그릴 때 한 번 더 확인하는 용도 (정상이면 걸러지는 것 없음)
        function overlaps(a, b) {
          return a.left < b.right + 2 && a.right > b.left - 2 && a.top < b.bottom + 1 && a.bottom > b.top - 1;
        }

        // 라벨 하나가 놓일 수 있는 자리(글자 기준선)를 점에 가까운 순서로 나열:
        // 바깥쪽(위쪽 선은 위, 아래쪽 선은 아래)으로 outer줄, 그래도 없으면 반대쪽으로 inner줄.
        function candidates(item, preferAbove, outer, inner) {
          const step = item.size + 4;      // 줄 간격 = 글자 높이 + 여백
          const above = (k) => item.py - GAP - k * step;
          const below = (k) => item.py + GAP + item.size + k * step;
          const list = [];
          for (let k = 0; k < outer; k++) list.push(preferAbove ? above(k) : below(k));
          for (let k = 0; k < inner; k++) list.push(preferAbove ? below(k) : above(k));
          return list;
        }
        function place(item, preferAbove, outer, inner) {
          const list = candidates(item, preferAbove, outer, inner);
          for (let k = 0; k < list.length; k++) {
            const e = entry(item, list[k]);
            if (!fits(e.box)) continue;
            if (taken.some(p => overlaps(p, e.box))) continue;
            taken.push(e.box);
            entries.push(e);
            return true;
          }
          return false;
        }
        function pointY(pts, i) { const p = pts[i]; return (p && isFinite(p.y)) ? p.y : null; }

        const hourCount = Math.max(todayPts.length, comparePts.length);
        const todayAt = [], compareAt = [];
        for (let i = 0; i < hourCount; i++) {
          todayAt.push(showToday ? makeItem('today', todayPts[i], todayVals[i]) : null);
          compareAt.push(showCompare ? makeItem('compare', comparePts[i], compareVals[i]) : null);
        }
        // 오늘 라벨을 먼저(왼쪽 시간부터) 놓음. 자리가 모자라면 줄을 바깥으로 올려서라도 모두 놓음(최대 4줄).
        for (let i = 0; i < hourCount; i++) {
          if (!todayAt[i]) continue;
          const cy = showCompare ? pointY(comparePts, i) : null;
          place(todayAt[i], cy === null || todayAt[i].py <= cy, 4, 4);
        }
        // 비교일 라벨은 한 시간 칸이 넉넉할 때(태블릿·PC)만 놓음. 휴대폰처럼 좁으면 2줄이 겹겹이 쌓여
        // 읽기 어렵고, 일부만 보이면 들쭉날쭉해지므로 아예 놓지 않음(값은 그래프를 눌렀을 때 나오는 툴팁에서 확인).
        // 데이터가 아니라 화면 폭으로만 정하므로 시간대·날짜와 상관없이 늘 같은 모양으로 나옴.
        // (글자가 넓어지는 값 - 시간당 100만 이상 - 이 있으면 더 넓은 칸이 필요함)
        const compareMaxWidth = compareAt.reduce((m, it) => it ? Math.max(m, it.width) : m, 0);
        if (hourSlot >= COMPARE_LABEL_MIN_SLOT && hourSlot >= compareMaxWidth - 1) {
          for (let i = 0; i < hourCount; i++) {
            if (!compareAt[i]) continue;
            const ty = showToday ? pointY(todayPts, i) : null;
            place(compareAt[i], ty === null || compareAt[i].py < ty, 4, 4);
          }
        }

        ctx.save();
        ctx.textAlign = 'center';
        ctx.textBaseline = 'alphabetic';
        ctx.lineJoin = 'round';
        ctx.lineWidth = 3;
        ctx.strokeStyle = haloColor;
        entries.forEach((e) => {
          if (placed.some(p => overlaps(p, e.box))) return;
          placed.push(e.box);
          ctx.font = '600 ' + e.item.size + 'px ' + family;
          ctx.fillStyle = e.item.color;
          ctx.strokeText(e.item.text, e.item.lx, e.baseline);
          ctx.fillText(e.item.text, e.item.lx, e.baseline);
        });
        ctx.restore();
      }
    };

    function renderCombinedHourlyChart(canvasId, revenueToday, revenueCompare, cancelToday, cancelCompare) {
      // 비교일(어제/1주일 전)은 하루 전체(0~23시)라 오늘 데이터보다 길 수 있음 -> 더 긴 쪽으로 라벨 생성
      const labelSource = revenueCompare.length >= revenueToday.length ? revenueCompare : revenueToday;
      const labels = labelSource.map(d => d.hour + '시');

      const revenueBar = revenueToday.map(d => d.revenue);
      const revenueCum = revenueToday.map(d => d.cumulative);
      const revenueCompareCum = revenueCompare.map(d => d.cumulative);

      const cancelBar = cancelToday.map(d => d.revenue);
      const cancelCum = cancelToday.map(d => d.cumulative);
      const cancelCompareCum = cancelCompare.map(d => d.cumulative);

      return new Chart(document.getElementById(canvasId), {
        data: {
          labels: labels,
          datasets: [
            {
              type: 'line',
              label: '누적 매출',
              data: revenueCum,
              borderColor: '#3b4ecb',
              backgroundColor: 'rgba(59, 78, 203, 0.08)',
              tension: 0.3,
              fill: true,
              yAxisID: 'y',
              order: 1,
            },
            {
              type: 'line',
              label: '누적 환불',
              data: cancelCum,
              borderColor: '#e0475a',
              backgroundColor: 'rgba(0,0,0,0)',
              borderWidth: 1.5,
              tension: 0.3,
              fill: false,
              yAxisID: 'y',
              order: 2,
            },
            {
              type: 'bar',
              label: '시간당 매출',
              data: revenueBar,
              backgroundColor: 'rgba(3, 199, 90, 0.55)',
              yAxisID: 'y',
              order: 3,
            },
            {
              type: 'bar',
              label: '시간당 환불',
              data: cancelBar,
              backgroundColor: 'rgba(224, 71, 90, 0.55)',
              yAxisID: 'y',
              order: 4,
            },
            {
              type: 'line',
              label: compareLabel + ' 누적 매출',
              data: revenueCompareCum,
              hourlyValues: revenueCompare.map(d => d.revenue),   // 비교일 시간당 매출 (라벨 표시용)
              borderColor: '#aaaaaa',
              backgroundColor: 'rgba(0,0,0,0)',
              borderDash: [6, 4],
              tension: 0.3,
              fill: false,
              yAxisID: 'y',
              order: 5,
            },
            {
              type: 'line',
              label: compareLabel + ' 누적 환불',
              data: cancelCompareCum,
              borderColor: '#f0aab1',
              backgroundColor: 'rgba(0,0,0,0)',
              borderDash: [3, 3],
              borderWidth: 1.5,
              tension: 0.3,
              fill: false,
              yAxisID: 'y',
              order: 6,
            },
            {
              // 평소 범위 띠 (위쪽 경계). 아래쪽 경계(바로 다음 데이터셋)와의 사이를 칠함. 서버가 값을 못 주면 비어 있어 아무것도 안 그려짐
              type: 'line',
              label: '평소 범위 (같은 요일 최근 4번)',
              data: [],
              borderColor: 'rgba(123, 102, 217, 0.4)',
              backgroundColor: 'rgba(123, 102, 217, 0.16)',    // 범례 칸 색 (띠 색과 같게)
              borderWidth: 1,
              pointRadius: 0,
              pointHoverRadius: 0,
              tension: 0.3,
              fill: false,
              yAxisID: 'y',
              order: 20,
            },
            {
              type: 'line',
              label: '평소 범위 하한',
              data: [],
              borderColor: 'rgba(123, 102, 217, 0.4)',
              backgroundColor: 'rgba(123, 102, 217, 0.16)',
              borderWidth: 1,
              pointRadius: 0,
              pointHoverRadius: 0,
              tension: 0.3,
              fill: '-1',
              yAxisID: 'y',
              order: 21,
            }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          interaction: { mode: 'index', intersect: false },
          scales: {
            y: {
              beginAtZero: true,
              ticks: { color: getChartThemeColors().tick, callback: (v) => formatCompactWonPlain(v) },
              grid: { color: getChartThemeColors().grid }
            },
            x: {
              ticks: { color: getChartThemeColors().tick },
              grid: { color: getChartThemeColors().grid }
            }
          },
          plugins: {
            legend: {
              position: 'top',
              labels: {
                color: getChartThemeColors().legend,
                filter: (item) => item.datasetIndex !== 7,    // 띠는 범례에 한 줄로만 표시
              },
              onClick: function (e, item, legend) {
                const ch = legend.chart;
                if (item.datasetIndex === 6) {                // 띠를 켜고 끌 때는 위·아래 경계를 함께
                  const show = !ch.isDatasetVisible(6);
                  ch.setDatasetVisibility(6, show);
                  ch.setDatasetVisibility(7, show);
                  ch.update();
                  return;
                }
                Chart.defaults.plugins.legend.onClick.call(this, e, item, legend);
              }
            },
            tooltip: {
              filter: (item) => item.datasetIndex !== 7,
              callbacks: {
                label: (ctx) => {
                  if (ctx.datasetIndex === 6) {
                    const lowSet = ctx.chart.data.datasets[7].data;
                    const lo = lowSet ? lowSet[ctx.dataIndex] : null;
                    if (lo === null || lo === undefined) return ctx.dataset.label;
                    return '평소 범위: ' + formatCompactWonPlain(lo) + ' ~ ' + formatCompactWonPlain(ctx.parsed.y);
                  }
                  return ctx.dataset.label + ': ' + formatCompactWonPlain(ctx.parsed.y);
                },
                labelTextColor: (ctx) => ctx.dataset.label.includes('환불') ? '#f8b4c4' : '#ffffff'
              }
            }
          }
        },
        plugins: [hourlyRevenueLabelPlugin]
      });
    }

    window.hourlyChartInstance = renderCombinedHourlyChart(
      'hourlyChart',
      {{ hourly_json | safe }},
      {{ compare_hourly_json | safe }},
      {{ cancel_hourly_json | safe }},
      {{ compare_cancel_hourly_json | safe }}
    );
  </script>
  {% endif %}

  {% if page == 'today' or page == 'recent' %}
  <script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-datalabels@2"></script>
  <script>
    // 상품명이 너무 길면 축에서 잘라 보여주고, 전체 이름은 툴팁에서 확인
    // 그래프 왼쪽 글자: 서버가 만든 요약('short' = [케이스 종류, 기종])이 있으면 두 줄로, 없으면 기존처럼 긴 이름을 잘라서
    function chartLabelOf(d) {
      if (Array.isArray(d.short) && d.short.length) return d.short.slice(0, 2).map(String);
      const n = String(d.name);
      return n.length > 40 ? n.slice(0, 40) + '…' : n;
    }

    // 항목 하나가 차지하는 높이(px): 두 줄 요약 라벨이 하나라도 있으면 글자가 붙지 않게 더 넉넉히
    function chartRowHeight(data, isCompare) {
      const twoLine = data.some(d => Array.isArray(d.short) && d.short.length > 1);
      if (twoLine) return 42;
      return isCompare ? 38 : 30;
    }

    function renderTopProductsChart(canvasId, data) {
      const isCompare = data.length > 0 && data[0].today_revenue !== undefined;
      const fullNames = data.map(d => d.name);
      const shortNames = data.map(chartLabelOf);

      // 항목 개수에 맞춰 세로 폭을 압축 (비교 막대는 2개라 항목당 높이를 좀 더 줌)
      const rowHeight = chartRowHeight(data, isCompare); // 막대 1(또는 2)개당 높이(px). 라벨이 겹치면 chartRowHeight의 값을 늘리면 됩니다.
      const canvas = document.getElementById(canvasId);
      canvas.parentElement.style.height = Math.max(data.length * rowHeight + 30, 70) + 'px';

      const datasets = isCompare
        ? [
            {
              label: '오늘',
              data: data.map(d => d.today_revenue),
              backgroundColor: 'rgba(59, 78, 203, 0.75)',
              borderRadius: 4,
              barThickness: 9,
            },
            {
              label: {{ compare_label | tojson }},
              data: data.map(d => d.compare_revenue),
              backgroundColor: 'rgba(170, 170, 170, 0.5)',
              borderRadius: 4,
              barThickness: 9,
            }
          ]
        : [
            {
              label: '매출',
              data: data.map(d => d.revenue),
              backgroundColor: 'rgba(59, 78, 203, 0.55)',
              borderRadius: 4,
              barThickness: 10,
            }
          ];

      return new Chart(canvas, {
        type: 'bar',
        data: {
          labels: shortNames,
          datasets: datasets
        },
        plugins: [ChartDataLabels],
        options: {
          indexAxis: 'y',
          responsive: true,
          maintainAspectRatio: false,
          layout: { padding: { right: 60 } },  // 막대 끝 금액 라벨이 잘리지 않도록 여백 확보
          scales: {
            x: {
              beginAtZero: true,
              ticks: { color: getChartThemeColors().tick, callback: (v) => v.toLocaleString() + '원' },
              grid: { color: getChartThemeColors().grid }
            },
            y: {
              ticks: {
                autoSkip: false,  // 공간이 좁아도 카테고리명 라벨이 임의로 생략되지 않게 함
                color: getChartThemeColors().tick,
                font: { size: 11 }
              },
              grid: { color: getChartThemeColors().grid }
            }
          },
          plugins: {
            legend: { display: isCompare, position: 'top', labels: { color: getChartThemeColors().legend } },
            tooltip: {
              callbacks: {
                title: (items) => fullNames[items[0].dataIndex],
                label: (ctx) => ctx.dataset.label + ': ' + ctx.parsed.x.toLocaleString() + '원'
              }
            },
            datalabels: {
              anchor: 'end',
              align: 'end',
              clamp: true,
              color: (ctx) => (isCompare && ctx.datasetIndex === 1) ? '#999999' : '#3b4ecb',
              font: { size: 10, weight: '600' },
              formatter: (v) => v.toLocaleString() + '원'
            }
          }
        }
      });
    }

    function renderVisitorHourlyChart(canvasId, todayData, compareData) {
      const canvas = document.getElementById(canvasId);
      if (!canvas) return null;
      const labelSource = compareData.length >= todayData.length ? compareData : todayData;
      return new Chart(canvas, {
        data: {
          labels: labelSource.map((d) => d.hour + '시'),
          datasets: [
            {
              type: 'line',
              label: '오늘 누적 방문자',
              data: todayData.map((d) => d.cumulative),
              borderColor: '#17a2b8',
              backgroundColor: 'rgba(23, 162, 184, 0.08)',
              tension: 0.3,
              fill: true,
              yAxisID: 'y',
              order: 1,
            },
            {
              type: 'bar',
              label: '오늘 시간당 방문자',
              data: todayData.map((d) => d.visitors),
              backgroundColor: 'rgba(23, 162, 184, 0.55)',
              yAxisID: 'y',
              order: 2,
            },
            {
              type: 'line',
              label: {{ compare_label | tojson }} + ' 누적 방문자',
              data: compareData.map((d) => d.cumulative),
              borderColor: '#aaaaaa',
              backgroundColor: 'rgba(0,0,0,0)',
              borderDash: [6, 4],
              tension: 0.3,
              fill: false,
              yAxisID: 'y',
              order: 3,
            }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          interaction: { mode: 'index', intersect: false },
          scales: {
            y: { beginAtZero: true, ticks: { color: getChartThemeColors().tick, callback: (v) => v.toLocaleString() + '명' }, grid: { color: getChartThemeColors().grid } },
            x: { ticks: { color: getChartThemeColors().tick }, grid: { color: getChartThemeColors().grid } }
          },
          plugins: {
            legend: { position: 'top', labels: { color: getChartThemeColors().legend } },
            tooltip: {
              callbacks: {
                label: (ctx) => ctx.dataset.label + ': ' + (ctx.parsed.y === null ? '데이터 없음' : (ctx.parsed.y.toLocaleString() + '명'))
              }
            }
          }
        }
      });
    }

    window.topProductsChartInstance = renderTopProductsChart('topProductsChart', {{ top_products_json | safe }});
    window.categoryChartInstance = renderTopProductsChart('categoryChart', {{ category_json | safe }});
    window.topInflowChartInstance = document.getElementById('topInflowChart')
      ? renderTopProductsChart('topInflowChart', {{ top_inflow_json | safe }}) : null;   // 오늘 화면에는 이 그래프가 없음(주문 흐름 카드로 대체)
    window.visitorHourlyChartInstance = renderVisitorHourlyChart(
      'visitorHourlyChart', {{ visitor_hourly_json | safe }}, {{ compare_visitor_hourly_json | safe }}
    );

    // 판매상품TOP10은 항목 수에 따라 높이가 동적으로 늘어나는데, 옆에 나란히 놓인
    // 방문자 그래프는 고정 높이라 둘의 높이가 안 맞았음 - TOP10 쪽 높이를 그대로 이어받음
    function syncVisitorChartHeight() {
      const topProductsCanvas = document.getElementById('topProductsChart');
      const visitorCanvas = document.getElementById('visitorHourlyChart');
      if (!topProductsCanvas || !visitorCanvas) return;
      const targetHeight = topProductsCanvas.parentElement.style.height;
      if (targetHeight) {
        visitorCanvas.parentElement.style.height = targetHeight;
        if (window.visitorHourlyChartInstance) window.visitorHourlyChartInstance.resize();
      }
    }
    syncVisitorChartHeight();

    // 기종별 TOP10 / 신규재구매 도넛차트는 화면에서 숨겨서 대상 캔버스가 없음 - 주석 처리
    // 다시 켤 때는 위 HTML 주석과 함께 이 부분도 풀면 됩니다.
    {#
    renderTopProductsChart('modelChart', {{ model_json | safe }});

    // 신규/재구매 고객 비율 도넛차트
    (function () {
      const newCount = {{ new_returning.new_count }};
      const returningCount = {{ new_returning.returning_count }};

      new Chart(document.getElementById('newReturningChart'), {
        type: 'doughnut',
        data: {
          labels: ['신규', '재구매'],
          datasets: [{
            data: [newCount, returningCount],
            backgroundColor: ['#03c75a', '#3b4ecb'],
            borderWidth: 0,
          }]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          plugins: {
            legend: { position: 'right' },
            tooltip: {
              callbacks: {
                label: (ctx) => ctx.label + ': ' + ctx.parsed.toLocaleString() + '명'
              }
            }
          }
        }
      });
    })();
    #}
  </script>
  {% endif %}

  {% if page == 'recent' %}
  <script>
    const minuteData = {{ minute_json | safe }};
    const minuteLabels = minuteData.map(d => d.minute);
    const minuteRevenues = minuteData.map(d => d.revenue);

    window.minuteChartInstance = new Chart(document.getElementById('minuteChart'), {
      type: 'bar',
      data: {
        labels: minuteLabels,
        datasets: [
          {
            label: '분당 매출',
            data: minuteRevenues,
            backgroundColor: 'rgba(59, 78, 203, 0.55)',
            borderRadius: 4,
          }
        ]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: { mode: 'index', intersect: false },
        scales: {
          y: {
            beginAtZero: true,
            // 고정 max를 주지 않아 매출 최대값에 따라 축이 자동으로 늘어남
            ticks: { color: getChartThemeColors().tick, callback: (v) => v.toLocaleString() + '원' },
            grid: { color: getChartThemeColors().grid }
          },
          x: {
            ticks: { color: getChartThemeColors().tick },
            grid: { color: getChartThemeColors().grid }
          }
        },
        plugins: {
          legend: { display: false },
          tooltip: {
            callbacks: {
              label: (ctx) => '매출: ' + ctx.parsed.y.toLocaleString() + '원'
            }
          }
        }
      }
    });
  </script>
  <script>
    // 새로고침될 때마다 이전 값에서 현재 값으로 숫자가 올라가는 효과
    // (localStorage에 직전 값을 저장해뒀다가, 이번 로드 때 그 값에서 시작해 애니메이션)

    // 카드 상단 큰 금액 전용 축약 표기 (파이썬 fmt_won과 동일 로직 - 반올림 아니고 항상 내림)
    function formatCompactWon(amount) {
      amount = Math.trunc(amount);
      const sign = amount < 0 ? '-' : '';
      const abs = Math.abs(amount);
      const gap = '\u2009'; // thin space - 일반 스페이스보다 좁음

      function fmt(val) {
        return (val % 1 === 0) ? val.toFixed(0) : val.toFixed(1);
      }

      let numberStr, unitStr;
      if (abs < 1000) {
        numberStr = sign + abs.toLocaleString();
        unitStr = '원';
      } else if (abs < 100000000) {
        if (abs < 10000) {
          const val = Math.floor(abs / 100) / 10;
          numberStr = sign + fmt(val);
          unitStr = '천원';
        } else if (abs < 1000000) {
          const val = Math.floor(abs / 1000) / 10;
          numberStr = sign + fmt(val);
          unitStr = '만원';
        } else {
          // 100만원 이상부터는 만원 단위 소수자리까지 절삭 (정수 만원만)
          const man = Math.floor(abs / 10000);
          numberStr = sign + man.toLocaleString();
          unitStr = '만원';
        }
      } else {
        const val = Math.floor(abs / 10000000) / 10;
        numberStr = sign + fmt(val);
        unitStr = '억원';
      }
      return '<span class="value-num">' + numberStr + '</span>' + gap + unitStr;
    }

    function formatWon(amount) {
      return Math.round(amount).toLocaleString() + '원';
    }

    function formatCount(amount) {
      return Math.round(amount).toLocaleString() + '건';
    }

    function animateValue(el, start, end, formatFn, duration) {
      if (!el) return;
      if (start === end) {
        el.innerHTML = formatFn(end);
        return;
      }
      const startTime = performance.now();
      function step(now) {
        const progress = Math.min((now - startTime) / duration, 1);
        const eased = 1 - Math.pow(1 - progress, 3); // ease-out
        const current = start + (end - start) * eased;
        el.innerHTML = formatFn(current);
        if (progress < 1) requestAnimationFrame(step);
      }
      requestAnimationFrame(step);
    }

    function animateCard(elId, formatFn) {
      const el = document.getElementById(elId);
      if (!el) return;
      const endVal = parseInt(el.dataset.value, 10) || 0;
      const storeKey = 'hoguda_recent_' + elId;
      const startVal = parseInt(localStorage.getItem(storeKey) || '0', 10);
      animateValue(el, startVal, endVal, formatFn, 900);
      localStorage.setItem(storeKey, endVal);
    }

    window.addEventListener('DOMContentLoaded', () => {
      animateCard('totalValue', formatCompactWon);
      animateCard('totalCount', formatCount);
      animateCard('netValue', formatWon);
      animateCard('cancelValue', formatCompactWon);
      animateCard('cancelCount', formatCount);
    });
  </script>
  {% endif %}

  {% if page == 'today' or page == 'recent' %}
  <script>
    // 페이지 전체를 다시 그리지 않고, 숫자/그래프만 조용히 갱신 (깜빡임 방지)
    // TOP10/정산카드 등은 여기 포함 안 됨 - 그건 위쪽 메타 새로고침(저빈도)이 담당
    (function () {
      const PAGE = {{ page | tojson }};
      const REFRESH_MS = {{ refresh_seconds }} * 1000;
      {% if page == 'today' %}
      const PAGE_DATE = {{ today_str | tojson }};   // 이 화면을 연 날짜
      const COMPARE_SHORT_LABEL = {{ compare_label | tojson }};
      const COMPARE_PHRASE = {{ ('1주일 전' if compare_mode == 'week' else ('어제' if compare_mode == 'yesterday' else compare_label)) | tojson }};
      const API_URL = '/api/today?compare=' + encodeURIComponent({{ compare_mode | tojson }}) + '&date=' + encodeURIComponent({{ compare_date_value | tojson }}) + '&settle_date=' + encodeURIComponent({{ settle_date_value | tojson }});
      {% else %}
      const API_URL = '/api/recent';
      {% endif %}

      function formatCompactWonHTML(amount) {
        amount = Math.trunc(amount);
        const sign = amount < 0 ? '-' : '';
        const abs = Math.abs(amount);
        const gap = '\u2009';
        function fmt(val) { return (val % 1 === 0) ? val.toFixed(0) : val.toFixed(1); }
        let numberStr, unitStr;
        if (abs < 1000) {
          numberStr = sign + abs.toLocaleString(); unitStr = '원';
        } else if (abs < 100000000) {
          if (abs < 10000) {
            const val = Math.floor(abs / 100) / 10; numberStr = sign + fmt(val); unitStr = '천원';
          } else if (abs < 1000000) {
            const val = Math.floor(abs / 1000) / 10; numberStr = sign + fmt(val); unitStr = '만원';
          } else {
            const man = Math.floor(abs / 10000); numberStr = sign + man.toLocaleString(); unitStr = '만원';
          }
        } else {
          const val = Math.floor(abs / 10000000) / 10; numberStr = sign + fmt(val); unitStr = '억원';
        }
        return '<span class="value-num">' + numberStr + '</span>' + gap + unitStr;
      }

      function formatWonPreciseHTML(amount) {
        const gap = '\u2009';
        return '<span class="value-num">' + Math.round(amount).toLocaleString() + '</span>' + gap + '원';
      }

      function formatCountHTML(count, unit) {
        const gap = '\u2009';
        return '<span class="value-num">' + Math.round(count).toLocaleString() + '</span>' + gap + (unit || '명');
      }

      function flashValueChange(el) {
        el.classList.remove('value-flash');
        void el.offsetWidth;  // 강제 리플로우 - 연속 갱신 시에도 애니메이션이 매번 재시작되게 하는 트릭
        el.classList.add('value-flash');
      }

      // 대표 큰 숫자(총매출, 방문자수 등)용 카운트업 애니메이션. 화면에 보이는
      // "7.4만원" 텍스트를 직접 움직이는 게 아니라, 그 뒤의 실제 원 단위 숫자를
      // 이전 값 -> 새 값으로 보간하면서 매 프레임마다 포맷 함수를 다시 호출함 -
      // 이렇게 해야 애니메이션 도중 만원/억원처럼 단위가 바뀌는 구간을 지나가도
      // 항상 정확하게 표기됨. 각 요소의 "마지막으로 그렸던 실제 값"을 기억해뒀다가
      // 다음 갱신 때 그 값에서부터 새 값까지 움직임.
      const lastKnownRawValues = {};

      function animateValueTo(id, newValue, formatterFn) {
        const el = document.getElementById(id);
        if (!el) return;
        const oldValue = lastKnownRawValues[id];
        lastKnownRawValues[id] = newValue;

        let startValue;
        if (oldValue === undefined) {
          // 페이지가 막 로드된 직후 첫 표시 - 0에서부터 실제 값까지 올라가는 효과로 시작
          startValue = 0;
        } else if (oldValue === newValue) {
          return;  // 값이 그대로면 아무 효과 없음
        } else {
          startValue = oldValue;
        }

        const duration = 850;
        const startTime = performance.now();
        const maxScale = 0.12;  // 숫자가 가장 부풀어 오를 때 최대 12% 확대

        function frame(now) {
          const progress = Math.min((now - startTime) / duration, 1);
          const eased = 1 - Math.pow(1 - progress, 3);  // ease-out: 처음엔 빠르게, 끝에서 느려짐
          const current = startValue + (newValue - startValue) * eased;
          el.innerHTML = formatterFn(current);

          // 숨쉬는 느낌: 사인파로 시작(1배) -> 중간(가장 크게) -> 끝(1배) 부드럽게 오르내림
          const scale = 1 + Math.sin(progress * Math.PI) * maxScale;
          const numEl = el.querySelector('.value-num');
          if (numEl) {
            numEl.style.display = 'inline-block';
            numEl.style.transform = 'scale(' + scale.toFixed(3) + ')';
          }

          if (progress < 1) {
            requestAnimationFrame(frame);
          } else {
            el.innerHTML = formatterFn(newValue);  // 마지막은 정확히 최종값으로 마무리 (스케일도 자연히 1배로 리셋)
          }
        }
        requestAnimationFrame(frame);
      }

      function updateFeverCard(total) {
        const card = document.getElementById('currentHourCard');
        if (!card) return;
        card.classList.remove('fever-1', 'fever-2', 'fever-3', 'fever-4', 'fever-5');
        if (total >= 300000) {
          card.classList.add('fever-5');
        } else if (total >= 250000) {
          card.classList.add('fever-4');
        } else if (total >= 200000) {
          card.classList.add('fever-3');
        } else if (total >= 150000) {
          card.classList.add('fever-2');
        } else if (total >= 100000) {
          card.classList.add('fever-1');
        }
      }
      function setText(id, text) {
        const el = document.getElementById(id);
        if (!el) return;
        if (el.textContent === text) return;  // 값이 그대로면 반짝임 없이 조용히 넘어감
        el.textContent = text;
        flashValueChange(el);
      }
      function setHTML(id, html) {
        const el = document.getElementById(id);
        if (!el) return;
        if (el.innerHTML === html) return;
        el.innerHTML = html;
        flashValueChange(el);
      }
      function updateBadge(id, comp, withCutoff) {
        const el = document.getElementById(id);
        if (!el || !comp) return;
        el.classList.remove('up', 'down');
        el.classList.add(comp.diff >= 0 ? 'up' : 'down');
        const cutoffPart = withCutoff ? (' ' + comp.cutoff_label + '까지') : '';
        const newText = comp.label + cutoffPart + ' 대비 ' + comp.pct_str + ' (' + comp.diff_str + '원)';
        if (el.textContent === newText) return;
        el.textContent = newText;
        flashValueChange(el);
      }

      function updateCountBadge(id, comp) {
        const el = document.getElementById(id);
        if (!el || !comp) return;
        el.classList.remove('up', 'down');
        el.classList.add(comp.diff >= 0 ? 'up' : 'down');
        const newText = comp.label + ' 대비 ' + comp.pct_str + ' (' + comp.diff_str + '명)';
        if (el.textContent === newText) return;
        el.textContent = newText;
        flashValueChange(el);
      }

      function updateHourlyChart(chart, revenueToday, revenueCompare, cancelToday, cancelCompare) {
        if (!chart) return;
        const labelSource = revenueCompare.length >= revenueToday.length ? revenueCompare : revenueToday;
        const labels = labelSource.map(d => d.hour + '시');
        chart.data.labels = labels;
        chart.data.datasets[0].data = revenueToday.map(d => d.cumulative);       // 오늘 누적 매출
        chart.data.datasets[1].data = cancelToday.map(d => d.cumulative);        // 오늘 누적 취소
        chart.data.datasets[2].data = revenueToday.map(d => d.revenue);          // 오늘 시간당 매출
        chart.data.datasets[3].data = cancelToday.map(d => d.revenue);           // 오늘 시간당 취소
        chart.data.datasets[4].data = revenueCompare.map(d => d.cumulative);     // {비교일} 누적 매출
        chart.data.datasets[4].hourlyValues = revenueCompare.map(d => d.revenue); // {비교일} 시간당 매출 (라벨용)
        chart.data.datasets[5].data = cancelCompare.map(d => d.cumulative);      // {비교일} 누적 취소
        chart.update();
      }

      // ===== 평소 범위 띠 + 한 줄 판단 (오늘 화면) =====
      function updateUsualRange(u) {
        const lineEl = document.getElementById('usualLine');
        if (!lineEl) return;
        const chart = window.hourlyChartInstance;
        if (!u) {
          setCardLevel('usualLine', 'unknown');
          setText('usualBadge', '계산 불가');
          setText('usualText', '평소 범위를 계산하지 못했어요. 다른 화면은 정상이에요.');
          setText('usualNote', '');
          if (chart) { chart.data.datasets[6].data = []; chart.data.datasets[7].data = []; chart.update(); }
          return;
        }
        // 주의: 띠를 넣거나 빼면 y축 최대값이 바뀌므로 '애니메이션 없는 갱신'을 쓰면 안 됨.
        //       페이지를 막 열었을 때 선·막대는 아직 움직이는 중이라, 그 움직임이 옛 축 기준 위치에서 끝나
        //       눈금보다 높게 그려짐(다음 자동 갱신 때까지 최대 2분). 일반 갱신은 움직이는 중인 선도 새 축으로 다시 맞춤.
        if (chart) {
          const band = u.band || [];
          chart.data.datasets[6].data = band.map(b => b.high);
          chart.data.datasets[7].data = band.map(b => b.low);
          chart.data.datasets[6].label = '평소 범위 (같은 요일 최근 ' + (u.n_days || 4) + '번)';
          chart.update();
        }
        setCardLevel('usualLine', u.level);
        setText('usualBadge', u.label);
        let text = '';
        if (u.state === 'unknown') {
          text = '같은 요일 기록이 3번 이상 쌓이면 표시돼요.';
        } else if (u.state === 'early') {
          text = '아직 하루 매출이 거의 쌓이지 않아 비교하지 않아요. (평소 이 시각엔 하루의 ' + u.share_pct + '%)';
        } else {
          text = '지금까지 ' + compactWonText(u.today_cum) + ' · 평소 ' + compactWonText(u.low) + ' ~ ' + compactWonText(u.high);
          if (u.vs_median_pct !== null && u.vs_median_pct !== undefined) {
            text += ' (중간값 ' + compactWonText(u.median) + ' 대비 ' + (u.vs_median_pct > 0 ? '+' : '') + u.vs_median_pct + '%)';
          }
          if (u.state === 'stale') text = '동기화가 늦어져 판단을 보류했어요. ' + text;
        }
        setText('usualText', text);
        let note = '';
        if (u.state !== 'unknown') {
          note = '평소 = 같은 요일 최근 ' + u.n_days + '번의 같은 시각까지 누적 매출 (차트의 연보라 띠). 행사·명절 기간엔 평소와 달라질 수 있어요.';
          if (u.wide) note += ' 최근 ' + u.n_days + '번의 하루 매출 차이가 커서 띠가 넓어요.';
        }
        setText('usualNote', note);
      }

      // ===== 인기 기종 TOP5 + 지금 뜨는 기종 (30분 화면) =====
      let lastHotNames = null;
      function hotVsText(r) {
        if (r.vs === null || r.vs === undefined || r.ratio === null || r.ratio === undefined) return '';
        if (r.vs === 'same') return '평소 수준';
        if (r.ratio >= 10) return '평소의 10배 이상';
        return '평소의 ' + r.ratio.toFixed(1) + '배';
      }
      function hotChangeInfo(ch) {
        if (!ch) return { text: '', label: '', cls: '' };
        if (ch.dir === 'up') return { text: '▲' + ch.n, label: '순위 ' + ch.n + '계단 상승', cls: 'up' };
        if (ch.dir === 'down') return { text: '▼' + ch.n, label: '순위 ' + ch.n + '계단 하락', cls: 'down' };
        if (ch.dir === 'new') return { text: '신규', label: '직전 3시간에는 순위 밖이었음', cls: 'new' };
        return { text: '–', label: '순위 변동 없음', cls: '' };
      }
      function hotRow(r, maxCount, hotWindowMin) {
        const li = document.createElement('li');
        li.className = 'hm-row' + (r.hot ? ' is-hot' : '');
        const rank = document.createElement('span');
        rank.className = 'hm-rank';
        rank.textContent = (r.rank === null || r.rank === undefined) ? '-' : String(r.rank);
        const name = document.createElement('span');
        name.className = 'hm-name';
        name.setAttribute('translate', 'no');
        name.appendChild(document.createTextNode(r.model));
        if (r.hot) {
          const pill = document.createElement('span');
          pill.className = 'hm-hot';
          pill.textContent = '급증';
          name.appendChild(pill);
        }
        const count = document.createElement('span');
        count.className = 'hm-count';
        count.appendChild(document.createTextNode(String(r.count)));
        const unit = document.createElement('small');
        unit.textContent = '건';
        count.appendChild(unit);
        const bar = document.createElement('span');
        bar.className = 'hm-bar';
        bar.setAttribute('aria-hidden', 'true');
        const fill = document.createElement('i');
        fill.style.width = (maxCount > 0 ? Math.max(3, Math.round(r.count / maxCount * 100)) : 0) + '%';
        bar.appendChild(fill);
        const vs = document.createElement('span');
        vs.className = 'hm-vs' + (r.vs === 'more' ? ' more' : '');
        vs.textContent = hotVsText(r);
        const info = hotChangeInfo(r.change);
        const chg = document.createElement('span');
        chg.className = 'hm-chg' + (info.cls ? ' ' + info.cls : '');
        chg.textContent = info.text;
        if (info.label) chg.setAttribute('aria-label', info.label);
        li.appendChild(rank);
        li.appendChild(name);
        li.appendChild(count);
        li.appendChild(bar);
        li.appendChild(vs);
        li.appendChild(chg);
        if (r.hot) {
          const meta = document.createElement('div');
          meta.className = 'hm-meta';
          // 두 토막으로 나눠 담아, 칸이 좁으면 쉼표 뒤에서만 줄이 바뀌게 한다
          const m1 = document.createElement('span');
          m1.textContent = '최근 ' + hotWindowMin + '분 ' + r.hot.count + '건,';
          const m2 = document.createElement('span');
          m2.textContent = '평소 시간당 약 ' + r.hot.expected + '건(약 ' + Math.round(r.hot.ratio) + '배)';
          meta.append(m1, ' ', m2);
          li.appendChild(meta);
        }
        return li;
      }
      // 카드의 안내 문구는 설명일 뿐이라 값이 바뀔 때의 반짝임(setText) 없이 조용히 바꾼다
      function hotTexts(emptyText, noteText) {
        [['hotEmpty', emptyText], ['hotNote', noteText]].forEach(pair => {
          const el = document.getElementById(pair[0]);
          if (el && el.textContent !== pair[1]) el.textContent = pair[1];
        });
      }
      function updateHotModels(h) {
        const card = document.getElementById('hotCard');
        if (!card) return;
        const list = document.getElementById('hotList');
        const range = document.getElementById('hotRange');
        list.textContent = '';
        range.textContent = '';
        if (!h || !h.rank) {
          setCardLevel('hotCard', 'unknown');
          setText('hotBadge', '계산 불가');
          hotTexts('인기 기종을 계산하지 못했어요. 다른 화면은 정상이에요.', '');
          return;
        }
        const rk = h.rank;
        if (h.state === 'stale' || rk.state === 'stale') {
          setCardLevel('hotCard', 'stale');
          setText('hotBadge', '동기화 지연');
          hotTexts('마지막 동기화가 늦어져서 판단을 보류했어요.', '');
          return;
        }
        const rows = rk.rows || [];
        const extra = rk.extra || [];
        const isHot = h.state === 'hot';
        const held = rk.state === 'few' || rk.state === 'flat';

        const s1 = document.createElement('span');
        s1.textContent = rk.start + ' ~ ' + rk.end;
        range.appendChild(s1);
        const s2 = document.createElement('span');
        s2.textContent = '기종 주문 ' + rk.total + '건' + (rows.length ? ' 중 상위 ' + rows.length + '개' : '');
        range.appendChild(s2);

        if (isHot) {
          setCardLevel('hotCard', 'fast');
          setText('hotBadge', '평소보다 급증');
        } else if (held) {
          setCardLevel('hotCard', 'unknown');
          setText('hotBadge', '순위 보류');
        } else if (h.state === 'unknown') {
          setCardLevel('hotCard', 'unknown');
          setText('hotBadge', '비교 자료 부족');
        } else {
          setCardLevel('hotCard', 'quiet');
          setText('hotBadge', '평소 수준');
        }

        const shown = rows.concat(extra);
        const maxCount = shown.reduce((m, r) => Math.max(m, r.count), 0);
        list.classList.toggle('no-chg', !shown.some(r => r.change));   // 순위 변화가 하나도 없으면 그 칸을 접는다(넓은 화면)
        shown.forEach((r, idx) => {
          const li = hotRow(r, maxCount, h.window_min);
          if (rows.length && idx === rows.length) li.classList.add('is-extra-start');   // 순위표 밖에서 따로 붙인 급증 기종의 시작 줄
          list.appendChild(li);
        });

        const notes = [];
        let emptyText = '';
        if (rk.state === 'few') {
          if (!shown.length) emptyText = '최근 3시간 기종 주문이 ' + rk.total + '건뿐이라 순위를 매기기엔 적어요.';
          notes.push('기종 주문이 ' + rk.min_orders + '건 이상 쌓이면 순위가 표시돼요.' + (shown.length ? ' 그동안은 급증한 기종만 보여드려요.' : ''));
          if (!shown.length) notes.push('오늘 누적 기종별 판매는 판매량 통계 페이지에서 볼 수 있어요.');
        } else if (rk.state === 'flat') {
          emptyText = '같은 기종이 2건 이상 팔린 경우가 없어서 순위를 매기기 어려워요.';
        }
        if (isHot) notes.push('재고가 충분한지 확인해 보세요.');
        if (h.more > 0) notes.push('그 밖에 ' + h.more + '개 기종도 평소보다 늘었어요.');
        if (!held) {
          if (h.state === 'unknown') notes.push('기록이 일주일 이상 쌓이면 평소 대비와 급증 표시가 나와요.');
          else notes.push('평소는 지난 28일 같은 시각대 기준이에요(최근 7일이 더 높으면 그쪽).');
          if (rows.some(r => r.change)) notes.push('순위 변화는 직전 3시간(' + rk.prev_start + ' ~ ' + rk.prev_end + ')과 비교했어요.');
          notes.push('같은 주문번호는 1건으로 셉니다.');
        }
        hotTexts(emptyText, notes.join(' '));

        if (isHot) {
          const names = h.items.map(it => it.model);
          if (lastHotNames !== null) {
            const fresh = names.filter(n => lastHotNames.indexOf(n) < 0);
            const live = document.getElementById('paceLive');
            if (fresh.length && live) live.textContent = '지금 뜨는 기종: ' + fresh.join(', ');
          }
          lastHotNames = names;
        } else {
          lastHotNames = [];
        }
      }

      function updateMinuteChart(chart, minuteData) {
        if (!chart) return;
        chart.data.labels = minuteData.map(d => d.minute);
        chart.data.datasets[0].data = minuteData.map(d => d.revenue);
        chart.update();
      }

      function updateTopChart(chart, canvasId, items) {
        if (!chart) return;
        const isCompare = items.length > 0 && items[0].today_revenue !== undefined;
        const fullNames = items.map(d => d.name);
        const shortNames = items.map(chartLabelOf);

        const rowHeight = chartRowHeight(items, isCompare);
        const canvas = document.getElementById(canvasId);
        if (canvas && canvas.parentElement) {
          canvas.parentElement.style.height = Math.max(items.length * rowHeight + 30, 70) + 'px';
        }

        chart.data.labels = shortNames;
        if (isCompare) {
          chart.data.datasets[0].data = items.map(d => d.today_revenue);
          if (chart.data.datasets[1]) {
            chart.data.datasets[1].data = items.map(d => d.compare_revenue);
          }
        } else {
          chart.data.datasets[0].data = items.map(d => d.revenue);
        }
        // 툴팁 타이틀 콜백이 생성 시점의 fullNames를 클로저로 물고 있어서, 갱신 시 다시 연결해줘야 함
        if (chart.options.plugins && chart.options.plugins.tooltip) {
          chart.options.plugins.tooltip.callbacks.title = (dataItems) => fullNames[dataItems[0].dataIndex];
        }
        chart.update();
      }

      function updateAov(aov) {
        if (!aov) return;
        setText('aovSubLine', '참고 · 평균 객단가: ' + aov.avg_value.toLocaleString() + '원 (주문 ' + aov.order_count.toLocaleString() + '건 기준)');
      }

      function updateSettlementInfo(info) {
        if (!info) return;
        setText('settlementLabel', info.settle_day_label + ' 정산 예정금');
        animateValueTo('settlementValue', info.amount, formatWonPreciseHTML);
        setText(
          'settlementBreakdown',
          '기준금액 ' + info.pay_settle_amount.toLocaleString() + '원 (수수료 ' + info.commission.toLocaleString() +
          ' · 쿠폰할인 ' + info.benefit.toLocaleString() + ' · 반품안심케어 ' + info.return_care.toLocaleString() + ')'
        );
      }

      function updateTodayCompleted(settleDateLabel, completed) {
        setText('settleDateTitle', settleDateLabel + ' 정산완료');
        const el = document.getElementById('todayCompletedContent');
        if (!el) return;
        if (completed) {
          el.innerHTML = completed.amount.toLocaleString() + '원' +
            '<div class="settle-breakdown">기준금액 ' + completed.pay_settle_amount.toLocaleString() + '원 (수수료 ' +
            completed.commission.toLocaleString() + ' · 쿠폰할인 ' + completed.benefit.toLocaleString() +
            ' · 반품안심케어 ' + completed.return_care.toLocaleString() + ')</div>';
        } else {
          el.textContent = '완료된 정산 없음';
        }
      }

      function updatePredictedSettlement(w, prevW) {
        const el = document.getElementById('predictedSettlementBox');
        if (!el || !w) return;
        let prevHTML = '';
        if (prevW) {
          prevHTML =
            '<div class="settle-today-complete">' +
              '<div class="settle-date-title">이전 구간 발송기준 매출</div>' +
              '<div id="prevWindowContent">' +
                '<div class="prev-window-date">' + prevW.window_start_label + ' ~ ' + prevW.window_end_label + '</div>' +
                '<div class="prev-window-amount">' + prevW.revenue.toLocaleString() + '원 <span class="prev-window-count">(' + prevW.count + '건)</span></div>' +
                '<div class="prev-window-formula">총매출 ' + prevW.gross.toLocaleString() +
                '원 - 환불금액 ' + prevW.refund_amount.toLocaleString() + '원 (취소/반품)</div>' +
              '</div>' +
            '</div>';
        }
        const formulaHTML =
          '<div class="formula-boxes" id="windowFormula">' +
            '<div class="formula-box gross">' +
              '<div class="formula-box-label">총매출</div>' +
              '<div class="formula-box-value">' + w.gross.toLocaleString() + '원</div>' +
            '</div>' +
            '<div class="formula-op">−</div>' +
            '<div class="formula-box refund">' +
              '<div class="formula-box-label">환불금액</div>' +
              '<div class="formula-box-value">' + w.refund_amount.toLocaleString() + '원</div>' +
            '</div>' +
            '<div class="formula-op">=</div>' +
            '<div class="formula-box base">' +
              '<div class="formula-box-label">기준금액</div>' +
              '<div class="formula-box-value">' + w.revenue.toLocaleString() + '원</div>' +
            '</div>' +
          '</div>';
        el.innerHTML =
          '<div class="predicted-settlement-period">' + w.window_start_label + ' ~ ' + w.window_end_label + ' 결제분 · 환불금액 (취소/반품) 반영</div>' +
          '<div class="settle-breakdown">' + w.count + '건</div>' +
          formulaHTML +
          prevHTML +
          '<div class="predicted-settlement-warning">수수료/쿠폰할인은 반영 안 됨 (최종 정산액은 위 "정산 예정금" 카드 참고)</div>';
      }

      function escapeHTML(str) {
        const div = document.createElement('div');
        div.textContent = str == null ? '' : str;
        // innerHTML은 따옴표를 바꾸지 않아서, 속성값(title·aria-label 등)에 쓰면 따옴표로 속성을 빠져나갈 수 있음 -> 따옴표도 바꿈
        return div.innerHTML.replace(/"/g, '&quot;').replace(/'/g, '&#39;');
      }

      function updateRecentOrders(rows) {
        const tbody = document.getElementById('recentOrdersBody');
        if (!tbody) return;
        if (!rows || rows.length === 0) {
          tbody.innerHTML = '<tr><td colspan="5" style="color:#999;">해당 기간에 결제된 주문이 없습니다.</td></tr>';
          return;
        }
        let html = '';
        rows.forEach(row => {
          const isCanceled = row[3] === 'CANCELED';
          html += '<tr class="' + (isCanceled ? 'row-canceled' : '') + '">' +
            '<td class="product-name">' + escapeHTML(row[0]) + '</td>' +
            '<td>' + row[1] + '</td>' +
            '<td>' + (row[2] || 0).toLocaleString() + '원</td>' +
            '<td class="status-cell"><span class="status-badge ' + (isCanceled ? 'status-canceled' : '') + '">' + escapeHTML(row[4]) + '</span></td>' +
            '<td>' + row[5] + '</td>' +
            '</tr>';
        });
        tbody.innerHTML = html;
      }

      // ---- 관심 키워드 순위 (순위 화면에서 ★로 지정한 키워드만, 읽기 전용 표시) ----
      let RANK_PINS = {{ rank_pins_json | safe }};
      let RANK_HINT = {{ rank_hint_json | safe }};
      let rkHintSig = '';
      // 30분 화면: 방문자가 어제 같은 시간보다 20% 이상 늘거나 줄었을 때만 서버가 값을 보냄. 값이 없으면 띠를 숨김.
      function rkRenderHint() {
        const wrap = document.getElementById('rkHintWrap');
        if (!wrap) return;
        const h = RANK_HINT;
        if (!h || !h.show) { wrap.hidden = true; rkHintSig = ''; return; }
        const sig = JSON.stringify(h);
        if (sig === rkHintSig && !wrap.hidden) return;                  // 같은 내용이면 다시 그리지 않음(읽어 주는 기능이 되풀이해서 읽지 않게)
        rkHintSig = sig;
        document.getElementById('rkHint').setAttribute('data-level', h.level || 'notice');
        document.getElementById('rkHintBadge').textContent = h.badge || '';
        document.getElementById('rkHintHeadline').textContent = h.headline || '';
        document.getElementById('rkHintWeek').textContent = h.week_text || '';
        document.getElementById('rkHintVerdict').textContent = h.verdict || '';
        const lab = c => (c && c.o) ? '200위 밖' : (c ? c.r + '위' : '측정 없음');
        let chips = (h.items || []).map(it =>
          '<a class="rkh-chip" href="/rank?open=' + encodeURIComponent(it.id) + '" aria-label="' + escapeHTML(it.keyword + ' ' + lab(it.a) + '에서 ' + lab(it.b) + '으로 세부 보기') + '">' +
          '<span class="rkh-kw">' + escapeHTML(it.keyword) + '</span>' + rkPill(it.a, 'sm') + '<span class="rkh-arrow" aria-hidden="true">→</span>' + rkPill(it.b, 'sm') + '</a>').join('');
        if (h.more > 0) chips += '<span class="rkh-more">외 ' + h.more + '개</span>';
        document.getElementById('rkHintChips').innerHTML = chips;
        document.getElementById('rkHint').classList.toggle('has-chips', (h.items || []).length > 0);
        document.getElementById('rkHintAsof').textContent = h.as_of_label ? h.as_of_label + ' 순위 기준' : '';
        document.getElementById('rkHintBasis').textContent = (h.as_of_label ? ', ' : '') + (h.basis || '') + (h.measured < h.total ? ' (측정된 ' + h.measured + '개만)' : '');
        wrap.hidden = false;
      }

      // 순위 구간 5단계 (키워드 순위 화면과 같은 규칙): 1~3 순조로움 / 4~12 작은 경고 / 13~20 중간 경고 / 21~40 위험 / 41~ 심각
      const RK_TIER_NAMES = ['순조로움', '작은 경고', '중간 경고', '위험', '심각'];
      const RK_TIER_RANGES = ['1~3위', '4~12위', '13~20위', '21~40위', '41위부터·200위 밖'];
      function rkTier(r) { return r <= 3 ? 1 : r <= 12 ? 2 : r <= 20 ? 3 : r <= 40 ? 4 : 5; }
      function rkPill(c, extra) {
        const x = extra ? ' ' + extra : '';
        if (!c) return '<span class="rk-pill t0' + x + '">측정 없음</span>';
        const n = c.o ? 5 : rkTier(c.r), tip = RK_TIER_NAMES[n - 1] + ' (' + RK_TIER_RANGES[n - 1] + ')';
        if (c.o) return '<span class="rk-pill t5 out' + x + '" title="' + tip + '">200위 밖</span>';
        return '<span class="rk-pill t' + n + x + '" title="' + tip + '">' + c.r + '<small>위</small></span>';
      }
      // 어제 같은 시각 대비 (순위 화면과 같은 규칙: 좋아지면 ▲ 빨강, 나빠지면 ▼ 파랑, 200위 밖이 끼면 계단 수 대신 글자)
      function rkDeltaInfo(c, p) {
        if (!c || !p) return { t: '-', cls: 'flat', label: '비교할 어제 값 없음' };
        if (c.o && p.o) return { t: '권외 유지', cls: 'flat', label: '200위 밖 유지' };
        if (!c.o && p.o) return { t: '▲ 권외탈출', cls: 'up', label: '200위 밖에서 ' + c.r + '위로 상승' };
        if (c.o && !p.o) return { t: '▼ 권외', cls: 'down', label: p.r + '위에서 200위 밖으로 하락' };
        const d = p.r - c.r;
        if (d > 0) return { t: '▲ ' + d, cls: 'up', label: d + '계단 상승' };
        if (d < 0) return { t: '▼ ' + (-d), cls: 'down', label: (-d) + '계단 하락' };
        return { t: '유지', cls: 'flat', label: '어제와 같은 순위' };
      }
      // 월 검색수(모바일, 검색광고 키워드 도구): 1만 이상은 '1.2만', 아주 적으면 '10 미만'. 값이 없으면 빈 글자
      function rkVolText(v) {
        if (!v) return '';
        if (v.m != null) {
          if (v.m >= 10000) { const t = Math.floor(v.m / 1000), f = t % 10; return Math.floor(t / 10) + (f ? '.' + f : '') + '만'; }
          return Math.round(v.m).toLocaleString('ko-KR');
        }
        return v.ml ? '10 미만' : '';
      }
      function rkRangeText(it) {
        const hasBest = it.best != null;
        if (!hasBest && !it.out_n) return '-';
        const lo = hasBest ? it.best + '위' : '200위 밖';
        const hi = it.out_n ? '200위 밖' : (it.worst != null ? it.worst + '위' : lo);
        return lo === hi ? lo : (lo + '~' + hi);
      }
      // 최근 24시간 그래프: 위쪽일수록 높은 순위. 최소 4계단 폭으로 그려서 1위와 2위 같은 작은 변동이 크게 보이지 않게 함. 빨간 점 = 200위 밖, 끊긴 곳 = 측정 없음
      function rkSpark(it) {
        const s = it.spark || [], n = s.length, W = 240, H = 30, padX = 5, padY = 5;
        const nums = s.filter(x => x > 0), hasOut = s.some(x => x < 0);
        if (!nums.length && !hasOut) return '<span class="rkp-sub">기록 없음</span>';
        const lo = nums.length ? Math.min.apply(null, nums) : 1, hi = nums.length ? Math.max.apply(null, nums) : 1;
        const span = Math.max(hi - lo, 4), off = (span - (hi - lo)) / 2;
        const X = k => n > 1 ? padX + k * (W - 2 * padX) / (n - 1) : W / 2;
        const Y = v => padY + (v - lo + off) / span * (H - 2 * padY);
        let path = '', pen = false, dots = '', lastI = -1;
        for (let i = 0; i < n; i++) {
          const v = s[i];
          if (v > 0) { path += (pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(v).toFixed(1); pen = true; lastI = i; }
          else { pen = false; if (v < 0) dots += '<path class="sp-out" d="M' + X(i).toFixed(1) + ' ' + (H - padY) + 'l0.01 0"/>'; }
        }
        const tn = it.cur ? (it.cur.o ? 5 : rkTier(it.cur.r)) : 0;
        const last = lastI >= 0 ? '<path class="sp-last' + (tn ? ' t' + tn : '') + '" d="M' + X(lastI).toFixed(1) + ' ' + Y(s[lastI]).toFixed(1) + 'l0.01 0"/>' : '';
        // 그래프를 누르면 키워드 순위 화면의 이 키워드 세부(시간별 그래프·날짜별 표)로 이동. 읽어 주는 글자는 링크가 맡고 그림은 숨김
        const svg = '<svg class="rkp-sp" viewBox="0 0 ' + W + ' ' + H + '" preserveAspectRatio="none" aria-hidden="true" focusable="false"><path d="' + path + '"/>' + dots + last + '</svg>';
        return '<a class="rkp-sparklink" href="/rank?open=' + encodeURIComponent(it.id) + '" aria-label="' + escapeHTML(it.keyword + ' 세부 보기, 최근 24시간 범위 ' + rkRangeText(it)) + '" title="눌러서 세부 보기">' + svg + '</a>';
      }
      function rkRenderPins() {
        const sec = document.getElementById('rkPinSection'); if (!sec) return;
        const p = RANK_PINS;
        if (!p || !p.show) { sec.hidden = true; return; }
        document.getElementById('rkPinAsOf').textContent = p.as_of_label ? (p.as_of_label + ' 기준') : '';
        const items = p.items || [];
        const warn = !!(p.level && p.level !== 'ok');
        let noteText = '';
        if (!items.length) noteText = p.message || '아직 쌓인 순위가 없습니다.';
        else if (warn && p.message) noteText = p.message;
        const note = document.getElementById('rkPinNote');
        note.textContent = noteText; note.hidden = !noteText; note.className = 'rkp-note' + (warn ? ' warn' : '');
        let html = '';
        // 상품 묶음이 둘 이상이면 묶음마다 소제목 줄을 넣음(묶음 순서·묶음 안 순서는 서버가 정해서 줌). 하나뿐이면 예전 모양 그대로
        const groupCount = {};
        (p.groups || []).forEach(g => { groupCount[g.name] = g.n; });
        const grouped = (p.groups || []).length > 1;
        let lastGroup = null;
        items.forEach(it => {
          if (grouped && it.grp !== lastGroup) {
            lastGroup = it.grp;
            html += '<tr class="rkp-gh"><th colspan="3">' + escapeHTML(it.grp || '') +
              (groupCount[it.grp] ? '<span class="rkp-gn">' + groupCount[it.grp] + '개</span>' : '') + '</th><th class="rkp-hide-m"></th></tr>';
          }
          const d = rkDeltaInfo(it.cur, it.d24);
          const curNote = it.cur_label ? '<span class="rkp-sub">' + escapeHTML(it.cur_label) + ' 값</span>' : '';
          html += '<tr>' +
            '<td class="rkp-rk"><div class="rkp-rkbox">' + rkPill(it.cur) +
              '<span class="rk-dl ' + d.cls + '" aria-label="' + escapeHTML(d.label) + '">' + escapeHTML(d.t) + '</span></div>' + curNote + '</td>' +
            '<td class="rkp-kw"><a class="rkp-kwlink" href="/rank?open=' + encodeURIComponent(it.id) + '">' + escapeHTML(it.keyword) + '</a>' +
              (rkVolText(it.vol)
                ? '<span class="rkp-line"><span class="rkp-vol" title="네이버 전체 검색 기준, 최근 한 달 모바일 검색수">월 ' + escapeHTML(rkVolText(it.vol)) + '</span>' + (it.name ? '<span class="rkp-pname" title="' + escapeHTML(it.name) + '">' + escapeHTML(it.name) + '</span>' : '') + '</span>'
                : (it.name ? '<span class="rkp-pname" title="' + escapeHTML(it.name) + '">' + escapeHTML(it.name) + '</span>' : '')) + '</td>' +
            '<td class="c rkp-gc">' + rkSpark(it) + '</td>' +
            '<td class="r rkp-hide-m"><span class="rkp-range">' + escapeHTML(rkRangeText(it)) + '</span></td></tr>';
        });
        document.getElementById('rkPinBody').innerHTML = html;
        sec.querySelector('.table-scroll').hidden = !items.length;
        document.getElementById('rkPinFoot').innerHTML = '순위는 1시간마다 갱신됩니다(측정 후 약 20분 뒤 반영). 그래프를 누르면 그 키워드의 세부(시간별 그래프·날짜별 표)로 넘어갑니다.' + (grouped ? ' 키워드는 상품 묶음(통계의 카테고리 기준)별로 나뉘고 묶음 순서는 순위 시트 순서입니다.' : '') + (p.by_vol ? (grouped ? ' 묶음 안에서는' : '') + ' 월 검색수(네이버 전체, 최근 한 달 모바일)가 많은 키워드가 위에 나옵니다.' : '') + ' 보여 줄 키워드는 순위 화면의 ★로 최대 ' + (p.max || 10) + '개까지 고릅니다.' +
          (p.missing > 0 ? ' 추적이 끝난 키워드 ' + p.missing + '개는 표시하지 않았습니다.' : '') + ' <a href="/rank?pins=1">키워드 순위 화면 열기</a>';
        sec.hidden = false;
      }

      function updateVisitorStats(stats) {
        const valueEl = document.getElementById('recentVisitorValue');
        const countEl = document.getElementById('recentVisitorCount');
        if (!valueEl || !countEl) return;

        if (!stats) {
          valueEl.textContent = '-';
          countEl.textContent = '아직 수집된 데이터가 없어요';
          return;
        }
        if (stats.recent_count === null || stats.recent_count === undefined) {
          valueEl.textContent = '-';
          countEl.textContent = stats.stale ? '방문자 수집이 늦어지고 있어요 (마지막 확인: ' + stats.checked_at + ')' : '기준 데이터가 아직 부족해요';
          return;
        }
        animateValueTo('recentVisitorValue', stats.recent_count, formatCountHTML);
        countEl.textContent = '확인: ' + stats.checked_at;
      }

      function updateTodayVisitorStats(stats) {
        const valueEl = document.getElementById('todayVisitorValue');
        const countEl = document.getElementById('todayVisitorCount');
        if (!valueEl || !countEl) return;

        if (!stats || stats.today_visit === null || stats.today_visit === undefined) {
          valueEl.textContent = '-';
          countEl.textContent = '아직 수집된 데이터가 없어요';
          return;
        }
        animateValueTo('todayVisitorValue', stats.today_visit, formatCountHTML);
        countEl.textContent = '확인: ' + stats.checked_at;
      }

      function updateNewReturningBar(data) {
        const barNew = document.getElementById('nrBarNew');
        const barReturning = document.getElementById('nrBarReturning');
        if (!barNew || !barReturning || !data) return;

        barNew.style.width = data.new_count_pct + '%';
        barNew.textContent = data.new_count_pct >= 12 ? ('신규 ' + data.new_count_pct + '%') : '';
        barReturning.style.width = data.returning_count_pct + '%';
        barReturning.textContent = data.returning_count_pct >= 12 ? ('재구매 ' + data.returning_count_pct + '%') : '';

        setText('nrNewCount', data.new_count.toLocaleString());
        setText('nrNewPct', data.new_count_pct);
        setText('nrReturningCount', data.returning_count.toLocaleString());
        setText('nrReturningPct', data.returning_count_pct);
        setText('nrRevenueStats', '매출액 비중: 신규 ' + data.new_revenue_pct + '% · 재구매 ' + data.returning_revenue_pct + '%');
      }

      function updateVisitorHourlyChart(chart, todayData, compareData) {
        if (!chart || !todayData || !compareData) return;
        const labelSource = compareData.length >= todayData.length ? compareData : todayData;
        chart.data.labels = labelSource.map((d) => d.hour + '시');
        chart.data.datasets[0].data = todayData.map((d) => d.cumulative);   // 오늘 누적 방문자
        chart.data.datasets[1].data = todayData.map((d) => d.visitors);     // 오늘 시간당 방문자
        chart.data.datasets[2].data = compareData.map((d) => d.cumulative); // {비교일} 누적 방문자
        chart.update();
      }

      // ===== 추가 카드: 판매 속도 점검(30분) / 마감 예상·유입경로 건당 금액(오늘) =====
      // 각 카드는 서버에서 계산에 실패하면 null이 와도 그 카드만 '계산 불가'로 표시하고 나머지 화면은 그대로 둡니다.
      function compactWonText(n) {
        const tmp = document.createElement('div');
        tmp.innerHTML = formatCompactWonHTML(n);
        return tmp.textContent;
      }

      function setCardLevel(id, level) {
        const el = document.getElementById(id);
        if (el) el.setAttribute('data-level', level || 'unknown');
      }

      function formatElapsed(totalSeconds) {
        const sec = Math.max(0, Math.floor(totalSeconds));
        const h = Math.floor(sec / 3600);
        const m = Math.floor((sec % 3600) / 60);
        const s = sec % 60;
        if (h > 0) return h + '시간 ' + m + '분';
        return m + '분 ' + (s < 10 ? '0' + s : s) + '초';
      }

      let gapState = null;  // {elapsed: 서버가 알려준 경과 초, at: 받은 시각(performance.now)}
      function renderGapElapsed() {
        const el = document.getElementById('gapMain');
        if (!el || !gapState || gapState.elapsed === null) return;
        el.textContent = formatElapsed(gapState.elapsed + (performance.now() - gapState.at) / 1000);
      }
      setInterval(renderGapElapsed, 1000);

      const lastPaceLevels = {};
      function announceLevel(key, label, level) {
        // 판단이 나빠졌을 때만 화면 낭독기에 알림 (30초마다 같은 말을 반복하지 않게)
        if (lastPaceLevels[key] === level) return;
        const first = lastPaceLevels[key] === undefined;
        lastPaceLevels[key] = level;
        if (first || !['slow', 'very_slow', 'notice', 'alert'].includes(level)) return;
        const live = document.getElementById('paceLive');
        if (live) live.textContent = label + ' 상태가 되었어요';
      }

      function updateSalesPace(p) {
        if (!document.getElementById('paceCard')) return;
        if (!p) {
          setCardLevel('paceCard', 'unknown');
          setText('paceBadge', '계산 불가');
          setText('paceMain', '-');
          setText('paceNow', '');
          setText('paceSub', '');
          setText('paceHint', '판매 속도를 계산하지 못했어요. 다른 화면은 정상이에요.');
          return;
        }
        setCardLevel('paceCard', p.level);
        setText('paceBadge', p.label);
        setText('paceMain', p.ratio_pct === null ? '-' : ('평소의 ' + p.ratio_pct + '%'));
        setText('paceNow', '최근 30분 ' + p.cur_count.toLocaleString() + '건 · ' + p.cur_amount.toLocaleString() + '원');
        let sub = '';
        if (p.base_count !== null && p.base_amount !== null) {
          sub = '평소 약 ' + p.base_count + '건 · ' + p.base_amount.toLocaleString() + '원';
        }
        setText('paceSub', sub);
        if (p.weeks) setText('paceFoot', '평소 = 지난 ' + p.weeks + '주 같은 요일·같은 시각의 30분 중간값이에요.');
        setText('paceHint', p.hint || '');
        announceLevel('pace', '판매 속도 ' + p.label, p.level);
      }

      function updateLastPayment(g) {
        if (!document.getElementById('gapCard')) return;
        if (!g) {
          gapState = null;
          setCardLevel('gapCard', 'unknown');
          setText('gapBadge', '계산 불가');
          setText('gapMain', '-');
          setText('gapNow', '');
          setText('gapSub', '');
          setText('gapHint', '마지막 결제 시각을 계산하지 못했어요. 다른 화면은 정상이에요.');
          return;
        }
        setCardLevel('gapCard', g.level);
        setText('gapBadge', g.label);
        gapState = { elapsed: g.elapsed_seconds, at: performance.now() };
        const mainEl = document.getElementById('gapMain');
        if (mainEl) {
          if (g.elapsed_seconds === null) mainEl.textContent = '-';
          else renderGapElapsed();
        }
        let now = '마지막 결제 ' + g.last_time_label;
        if (g.product_name) now += ' · ' + g.amount.toLocaleString() + '원';
        setText('gapNow', now);
        setText('gapSub', g.product_name || '');
        setText('gapHint', g.hint || '');
        announceLevel('gap', '무판매 ' + g.label, g.level);
      }

      function updateForecast(f) {
        const valueEl = document.getElementById('forecastValue');
        if (!valueEl) return;
        const rangeEl = document.getElementById('forecastRange');
        const noteEl = document.getElementById('forecastNote');
        function setNoteLines(lines) {
          noteEl.textContent = '';
          lines.forEach((t) => { const line = document.createElement('div'); line.textContent = t; noteEl.appendChild(line); });
        }
        const badgesEl = document.getElementById('forecastBadges');
        const cardEl = document.getElementById('forecastCard');
        function setState(s) { if (cardEl) cardEl.setAttribute('data-state', s); }
        badgesEl.textContent = '';
        noteEl.removeAttribute('title');
        if (!f || f.state === 'unknown') {
          setState('unknown');
          valueEl.textContent = '-';
          rangeEl.textContent = f ? '비교할 과거 기록이 부족해요' : '계산하지 못했어요 (다른 화면은 정상이에요)';
          setNoteLines([]);
          return;
        }
        if (f.state === 'early') {
          setState('early');
          valueEl.textContent = '-';
          rangeEl.textContent = '아직 예측이 불안정해요';
          setNoteLines(['평소 이 시각엔 하루 매출의 ' + f.share_pct + '%만 쌓여 있어요.', '하루의 20% 이상이 쌓이는 시각부터 표시돼요.']);
          return;
        }
        setState('ok');
        // 이미 확정된 금액보다 낮은 값은 의미가 없어서 범위의 아래쪽은 지금까지 매출에서 끊음
        const low = Math.max(f.low, f.today_cum);
        const high = Math.max(f.high, low);
        const est = Math.max(f.estimate, f.today_cum);
        valueEl.innerHTML = '<span class="fc-approx">≈ </span>' + formatCompactWonHTML(est);
        rangeEl.textContent = '';
        // 막대: 확정(꽉 찬 막대) + 앞으로 예상되는 부분(빗금), 아래에 예상 범위 눈금
        const scale = Math.max(high, est) * 1.04;
        const pct = (n) => Math.max(0, Math.min(100, n / scale * 100));
        document.getElementById('fcDone').style.width = pct(f.today_cum) + '%';
        document.getElementById('fcExp').style.width = Math.max(0, pct(est) - pct(f.today_cum)) + '%';
        const lineEl = document.getElementById('fcLine');
        lineEl.style.left = pct(low) + '%';
        lineEl.style.width = Math.max(0, pct(high) - pct(low)) + '%';
        document.getElementById('fcTickLow').style.left = pct(low) + '%';
        document.getElementById('fcTickHigh').style.left = 'calc(' + pct(high) + '% - 2px)';
        document.getElementById('fcDot').style.left = pct(est) + '%';
        setText('fcDoneText', f.as_of + ' 확정 ' + compactWonText(f.today_cum));
        setText('fcExpText', '예상 +' + compactWonText(Math.max(0, est - f.today_cum)));
        setText('fcRangeText', '예상 범위 ' + compactWonText(low) + ' ~ ' + compactWonText(high));
        function addBadge(text, pct, isWeek) {
          if (pct === null || pct === undefined) return;
          const b = document.createElement('div');
          b.className = 'compare-badge ' + (isWeek ? 'week ' : '') + (pct >= 0 ? 'up' : 'down');
          b.textContent = text + ' ' + (pct >= 0 ? '+' : '') + pct + '%';
          badgesEl.appendChild(b);
        }
        addBadge('어제 마감(' + compactWonText(f.yesterday_total) + ') 대비', f.yesterday_pct, false);
        addBadge('1주일 전 마감(' + compactWonText(f.week_total) + ') 대비', f.week_pct, true);
        // 한 줄만 보이게 하고, 자세한 기준은 마우스를 올렸을 때(title) 보여줌. 비교 기간이 평소(같은 요일 4번)와 다를 때만 줄을 덧붙임
        const lines = ['평소 이 시각엔 하루의 약 ' + f.share_pct + '%'];
        if (String(f.basis_label || '').indexOf('최근') === 0) lines.push('(' + f.basis_label + ')');
        setNoteLines(lines);
        noteEl.title = f.as_of + ' 기준 · ' + (f.basis_label || '') + '으로 비교한 예상이에요. 실제 마감 매출과 다를 수 있어요.';
      }

      // ----- 유입경로 흐름(막대) -----
      const IF_TOP_COUNT = 5;   // 처음 보이는 경로 수(건수 많은 순). 나머지는 '펼치기'
      const IF_LEVEL_TEXT = { high: '건당 금액 평균보다 높음', same: '건당 금액 평균과 비슷', low: '건당 금액 평균보다 낮음' };

      function ifEl(tag, cls, text) {
        const e = document.createElement(tag);
        if (cls) e.className = cls;
        if (text !== undefined && text !== null) e.textContent = text;
        return e;
      }

      // 비교일 같은 시각 대비 건수 변화 칩 (색만으로 구분하지 않고 ▲▼·글자도 함께)
      function ifTrendChip(trend, pct, emptyText) {
        if (!trend) return emptyText ? ifEl('span', 'if-chip none', emptyText) : null;
        const chip = ifEl('span', 'if-chip ' + trend);
        if (trend === 'up' || trend === 'down') {
          const n = Math.round(Math.abs(pct));
          chip.textContent = (trend === 'up' ? '▲ ' : '▼ ') + (n > 999 ? '999%+' : n + '%');
        } else if (trend === 'flat') {
          chip.textContent = '비슷';
        } else {
          chip.textContent = '새로 생김';
        }
        return chip;
      }

      function ifRow(it, idx, scaleMax) {
        const li = ifEl('li', 'if-row');
        li.appendChild(ifEl('span', 'if-name', it.other ? '기타 (' + it.n_routes + '개 경로)' : it.name));
        const nums = ifEl('span', 'if-nums');
        nums.appendChild(ifEl('span', 'if-count', it.orders.toLocaleString() + '건'));
        const chip = ifTrendChip(it.trend, it.orders_pct, '5건 미만');
        if (chip) {
          chip.title = COMPARE_PHRASE + ' 같은 시각 ' + it.cmp_orders.toLocaleString() + '건과 비교';
          nums.appendChild(chip);
        }
        li.appendChild(nums);
        const track = ifEl('span', 'if-track');
        track.setAttribute('aria-hidden', 'true');
        const bar = ifEl('span', 'if-bar r' + Math.min(idx + 1, 3));
        bar.style.width = Math.min(100, Math.max(2, it.orders / scaleMax * 100)) + '%';
        track.appendChild(bar);
        if (it.cmp_orders > 0) {
          const tick = ifEl('span', 'if-tick');
          tick.style.left = Math.min(100, it.cmp_orders / scaleMax * 100) + '%';
          track.appendChild(tick);
        }
        li.appendChild(track);
        const sub = ifEl('span', 'if-sub');
        if (it.avg_level && IF_LEVEL_TEXT[it.avg_level]) {
          const lv = ifEl('span', 'if-level ' + it.avg_level);
          const mark = ifEl('i', 'lv-mark');
          mark.setAttribute('aria-hidden', 'true');
          lv.appendChild(mark);
          lv.appendChild(document.createTextNode(IF_LEVEL_TEXT[it.avg_level]));
          sub.appendChild(lv);
        }
        sub.appendChild(ifEl('span', 'if-cmp', COMPARE_PHRASE + ' 같은 시각 ' + it.cmp_orders.toLocaleString() + '건'));
        li.appendChild(sub);
        return li;
      }

      function renderInflowFlow(data) {
        const box = document.getElementById('inflowFlow');
        if (!box) return;
        const sum = document.getElementById('ifSummary');
        const tot = document.getElementById('ifTotal');
        const share = document.getElementById('ifShare');
        const list = document.getElementById('ifList');
        const rest = document.getElementById('ifRest');
        const more = document.getElementById('ifMore');
        [sum, tot, share, list, rest].forEach((n) => { n.textContent = ''; });
        const lg = document.getElementById('ifLegendCmp');
        if (lg) lg.textContent = COMPARE_PHRASE + ' 같은 시각 건수';
        if (!data) {
          box.dataset.state = 'error';
          sum.textContent = '계산하지 못했어요 (다른 화면은 정상이에요)';
          return;
        }
        const flow = data.flow;
        const total = flow ? flow.total_orders : data.total.orders;
        const items = flow ? flow.items : [];
        if (!total || !items.length) {
          box.dataset.state = 'empty';
          sum.textContent = total ? '경로별 흐름을 계산하지 못했어요' : '아직 결제가 없어요';
          return;
        }
        box.dataset.state = 'ok';

        // 한 줄 요약: 가장 많은 경로의 비중
        const first = items[0];
        sum.appendChild(document.createTextNode('주문의 ' + Math.round(first.share_pct) + '%가 '));
        sum.appendChild(ifEl('strong', null, first.other ? '기타 경로' : first.name));
        sum.appendChild(document.createTextNode('에서 들어왔어요'));

        // 전체 건수 + 비교일 같은 시각 대비
        tot.appendChild(ifEl('span', null, '전체 ' + total.toLocaleString() + '건'));
        const tChip = ifTrendChip(data.total.trend, data.total.orders_pct, null);
        if (tChip) tot.appendChild(tChip);
        if (flow && flow.cmp_total_orders !== null && flow.cmp_total_orders !== undefined) {
          tot.appendChild(ifEl('span', null, COMPARE_PHRASE + ' 같은 시각 ' + flow.cmp_total_orders.toLocaleString() + '건'));
        }

        // 점유 막대: 1위 / 2위 / 나머지
        const o1 = items[0].orders;
        const o2 = items.length > 1 ? items[1].orders : 0;
        const segs = [[o1, 'r1'], [o2, 'r2'], [Math.max(total - o1 - o2, 0), 'r3']];
        segs.forEach((sg) => {
          if (sg[0] <= 0) return;
          const seg = ifEl('span', 'if-seg ' + sg[1]);
          seg.style.flexGrow = String(sg[0]);
          share.appendChild(seg);
        });

        // 막대 길이 기준: 오늘·비교일 건수 중 가장 큰 값
        let scaleMax = 1;
        items.forEach((it) => { scaleMax = Math.max(scaleMax, it.orders, it.cmp_orders || 0); });
        items.slice(0, IF_TOP_COUNT).forEach((it, i) => list.appendChild(ifRow(it, i, scaleMax)));
        const others = items.slice(IF_TOP_COUNT);
        if (!others.length) {
          rest.hidden = true;
          more.hidden = true;
        } else {
          others.forEach((it, i) => rest.appendChild(ifRow(it, IF_TOP_COUNT + i, scaleMax)));
          let nRoutes = 0, nOrders = 0;
          others.forEach((it) => { nRoutes += it.other ? it.n_routes : 1; nOrders += it.orders; });
          more.hidden = false;
          more.dataset.closedLabel = '나머지 ' + nRoutes + '개 경로(' + nOrders.toLocaleString() + '건) 펼치기';
          more.textContent = rest.hidden ? more.dataset.closedLabel : '접기';
          more.setAttribute('aria-expanded', rest.hidden ? 'false' : 'true');
          if (!more.dataset.bound) {
            more.dataset.bound = '1';
            more.addEventListener('click', () => {
              rest.hidden = !rest.hidden;
              more.textContent = rest.hidden ? more.dataset.closedLabel : '접기';
              more.setAttribute('aria-expanded', rest.hidden ? 'false' : 'true');
            });
          }
        }
      }

      function renderInflowTable(data, compareLabel) {
        const body = document.getElementById('inflowStatsBody');
        if (!body) return;
        body.textContent = '';
        if (!data) {
          const tr = document.createElement('tr');
          const td = document.createElement('td');
          td.colSpan = 6;
          td.textContent = '계산하지 못했어요 (다른 화면은 정상이에요)';
          tr.appendChild(td);
          body.appendChild(tr);
          return;
        }
        const head = document.getElementById('inflowCompareHead');
        if (head) head.textContent = (compareLabel ? compareLabel + ' ' : '비교일 ') + '건당 금액';
        const sameHead = document.getElementById('inflowSameHead');
        if (sameHead) sameHead.textContent = (compareLabel ? compareLabel + ' ' : '비교일 ') + '같은 시각 매출';
        function addRow(r, isTotal) {
          const tr = document.createElement('tr');
          if (isTotal) tr.className = 'inflow-total';
          const cells = [
            r.name,
            r.orders.toLocaleString() + '건',
            r.revenue.toLocaleString() + '원',
          ];
          cells.forEach((text) => {
            const td = document.createElement('td');
            td.textContent = text;
            tr.appendChild(td);
          });
          // 비교일의 오늘과 같은 시각(정시)까지의 매출 — 하루 전체가 아니라 같은 시간 길이끼리 맞댄 값
          const tdSame = document.createElement('td');
          if (r.cmp_revenue === null || r.cmp_revenue === undefined) {
            tdSame.textContent = '-';
          } else {
            tdSame.textContent = r.cmp_revenue.toLocaleString() + '원';
            if (r.revenue_pct !== null && r.revenue_pct !== undefined) {
              const d = document.createElement('span');
              d.className = 'inflow-delta ' + (r.revenue_pct > 0 ? 'up' : (r.revenue_pct < 0 ? 'down' : ''));
              d.textContent = ' (' + (r.revenue_pct > 0 ? '▲ +' : (r.revenue_pct < 0 ? '▼ ' : '± ')) + r.revenue_pct + '%)';
              tdSame.appendChild(d);
            }
          }
          tr.appendChild(tdSame);
          const tdAvg = document.createElement('td');
          tdAvg.textContent = r.avg === null ? '-' : r.avg.toLocaleString() + '원';
          tr.appendChild(tdAvg);
          const tdCmp = document.createElement('td');
          if (r.compare_avg === null || r.compare_avg === undefined) {
            tdCmp.textContent = '-';
          } else {
            tdCmp.textContent = r.compare_avg.toLocaleString() + '원';
            if (r.avg_pct !== null && r.avg_pct !== undefined) {
              const delta = document.createElement('span');
              delta.className = 'inflow-delta ' + (r.avg_pct >= 0 ? 'up' : 'down');
              delta.textContent = ' (' + (r.avg_pct >= 0 ? '▲ +' : '▼ ') + r.avg_pct + '%)';
              tdCmp.appendChild(delta);
            }
          }
          tr.appendChild(tdCmp);
          body.appendChild(tr);
        }
        addRow(data.total, true);
        if (data.rows.length === 0) {
          const tr = document.createElement('tr');
          const td = document.createElement('td');
          td.colSpan = 6;
          td.textContent = '아직 결제가 없어요';
          tr.appendChild(td);
          body.appendChild(tr);
        }
        data.rows.forEach((r) => addRow(r, false));
      }

      function updateInflowStats(data, compareLabel) {
        renderInflowFlow(data);
        renderInflowTable(data, compareLabel);
      }

      // ===== 새 주문 알림 (최근 30분 화면) =====
      // 서버가 준 '최근 1시간 결제 목록'에서 처음 보는 상품주문번호가 나타나면 새 주문으로 알림.
      // 페이지를 처음 열었을 때의 목록은 기준으로만 저장하고 알리지 않음.
      const ALERT_PREF_KEY = 'hoguda.newOrderAlert.v1';
      const ALERT_AWAY_MS = 5 * 60 * 1000;   // 이 시간 넘게 갱신이 끊겼다 돌아오면(절전 등) 소리·반짝임 없이 조용히 알림
      const ALERT_TOAST_MS = 15000;
      const ALERT_TOAST_MAX = 3;
      const ALERT_SEEN_MAX = 600;
      const alertPrefs = { on: true, sound: false };
      try {
        const saved = JSON.parse(localStorage.getItem(ALERT_PREF_KEY) || 'null');
        if (saved && typeof saved === 'object') {
          if (typeof saved.on === 'boolean') alertPrefs.on = saved.on;
          if (typeof saved.sound === 'boolean') alertPrefs.sound = saved.sound;
        }
      } catch (e) { /* 저장소를 못 써도 기본값으로 동작 */ }
      function saveAlertPrefs() {
        try { localStorage.setItem(ALERT_PREF_KEY, JSON.stringify(alertPrefs)); } catch (e) { /* 무시 */ }
      }

      const seenOrderKeys = new Set();
      let alertSeeded = false;
      let alertLastFeedAt = 0;
      let alertAudio = null;
      let unseenWhileHidden = 0;
      const baseTitle = document.title;

      function getAlertAudio() {
        try {
          if (!alertAudio) {
            const Ctor = window.AudioContext || window.webkitAudioContext;
            if (!Ctor) return null;
            alertAudio = new Ctor();
            alertAudio.onstatechange = updateAlertControls;
          }
          return alertAudio;
        } catch (e) { return null; }
      }

      // 브라우저는 사용자가 화면을 한 번 클릭해야 소리를 허용함. 소리를 켜 둔 상태면 첫 클릭/키 입력에서 허용 처리.
      function unlockAlertAudio() {
        if (!alertPrefs.sound) return;
        const ctx = getAlertAudio();
        if (ctx && ctx.state === 'suspended') { try { ctx.resume(); } catch (e) { /* 무시 */ } }
      }

      function playChime() {
        const ctx = getAlertAudio();
        if (!ctx || ctx.state !== 'running') return false;
        const t0 = ctx.currentTime;
        [[880, 0], [1320, 0.12]].forEach((pair) => {
          const osc = ctx.createOscillator();
          const gain = ctx.createGain();
          osc.type = 'sine';
          osc.frequency.value = pair[0];
          gain.gain.setValueAtTime(0.0001, t0 + pair[1]);
          gain.gain.exponentialRampToValueAtTime(0.18, t0 + pair[1] + 0.02);
          gain.gain.exponentialRampToValueAtTime(0.0001, t0 + pair[1] + 0.5);
          osc.connect(gain);
          gain.connect(ctx.destination);
          osc.start(t0 + pair[1]);
          osc.stop(t0 + pair[1] + 0.55);
        });
        return true;
      }

      function updateAlertControls() {
        const onBtn = document.getElementById('alertToggle');
        const sndBtn = document.getElementById('soundToggle');
        const hint = document.getElementById('alertHint');
        if (!onBtn || !sndBtn) return;
        onBtn.textContent = '새 주문 알림 ' + (alertPrefs.on ? '켬' : '끔');
        onBtn.setAttribute('aria-pressed', alertPrefs.on ? 'true' : 'false');
        onBtn.classList.toggle('is-on', alertPrefs.on);
        sndBtn.textContent = '소리 ' + (alertPrefs.sound ? '켬' : '끔');
        sndBtn.setAttribute('aria-pressed', alertPrefs.sound ? 'true' : 'false');
        sndBtn.classList.toggle('is-on', alertPrefs.sound);
        const locked = alertPrefs.on && alertPrefs.sound && !(alertAudio && alertAudio.state === 'running');
        if (hint) hint.textContent = locked ? '화면을 한 번 클릭하면 소리가 켜져요' : '';
      }

      function initAlertControls() {
        const onBtn = document.getElementById('alertToggle');
        const sndBtn = document.getElementById('soundToggle');
        if (!onBtn || !sndBtn) return;
        onBtn.addEventListener('click', () => {
          alertPrefs.on = !alertPrefs.on;
          saveAlertPrefs();
          updateAlertControls();
        });
        sndBtn.addEventListener('click', () => {
          alertPrefs.sound = !alertPrefs.sound;
          saveAlertPrefs();
          if (alertPrefs.sound) {
            // 켜는 순간 한 번 울려서 소리가 나는지 바로 확인할 수 있게 함
            const ctx = getAlertAudio();
            if (ctx) Promise.resolve(ctx.resume()).then(() => { playChime(); updateAlertControls(); }).catch(() => {});
          }
          updateAlertControls();
        });
        document.addEventListener('pointerdown', unlockAlertAudio, { passive: true });
        document.addEventListener('keydown', unlockAlertAudio);
        document.addEventListener('visibilitychange', () => {
          if (!document.hidden) { unseenWhileHidden = 0; document.title = baseTitle; }
        });
        updateAlertControls();
      }

      function showOrderToast(title, sub, quiet) {
        const box = document.getElementById('orderToasts');
        if (!box) return;
        const el = document.createElement('div');
        el.className = 'order-toast' + (quiet ? ' quiet' : '');
        const titleEl = document.createElement('div');
        titleEl.className = 'order-toast-title';
        titleEl.textContent = title;
        const subEl = document.createElement('div');
        subEl.className = 'order-toast-sub';
        subEl.textContent = sub;
        const closeBtn = document.createElement('button');
        closeBtn.type = 'button';
        closeBtn.className = 'order-toast-close';
        closeBtn.setAttribute('aria-label', '알림 닫기');
        closeBtn.textContent = '\u00d7';
        closeBtn.addEventListener('click', () => el.remove());
        el.appendChild(titleEl);
        el.appendChild(subEl);
        el.appendChild(closeBtn);
        box.insertBefore(el, box.firstChild);
        while (box.children.length > ALERT_TOAST_MAX) box.removeChild(box.lastChild);
        setTimeout(() => el.remove(), ALERT_TOAST_MS);
      }

      function flashOrderCards() {
        document.querySelectorAll('.card.total, .card.realtime, .card.currenthour').forEach((el) => {
          el.classList.remove('order-flash');
          void el.offsetWidth;   // 같은 카드가 연속으로 반짝일 때 애니메이션을 처음부터 다시 시작
          el.classList.add('order-flash');
          setTimeout(() => el.classList.remove('order-flash'), 1500);
        });
      }

      function handleNewOrders(feed) {
        // 서버가 목록을 못 줬을 때(null)는 아무 것도 건드리지 않음 - 다음 갱신에서 이어서 처리
        if (!Array.isArray(feed)) return;
        const nowMs = Date.now();
        const fresh = feed.filter((o) => o && !seenOrderKeys.has(o.id));
        feed.forEach((o) => { if (o) seenOrderKeys.add(o.id); });
        while (seenOrderKeys.size > ALERT_SEEN_MAX) {
          seenOrderKeys.delete(seenOrderKeys.values().next().value);
        }
        const away = alertLastFeedAt > 0 && (nowMs - alertLastFeedAt) > ALERT_AWAY_MS;
        alertLastFeedAt = nowMs;
        if (!alertSeeded) { alertSeeded = true; return; }   // 처음 열었을 때 보이던 주문은 기준으로만 저장
        if (fresh.length === 0 || !alertPrefs.on) return;

        // 같은 주문번호에 묶인 상품들은 한 건으로 셈
        const groups = new Map();
        fresh.forEach((o) => {
          const key = o.order_id || o.id;
          let g = groups.get(key);
          if (!g) { g = { name: o.name, items: 0, amount: 0, time: o.time }; groups.set(key, g); }
          g.items += 1;
          g.amount += (o.amount || 0);
        });
        const list = Array.from(groups.values());
        const total = list.reduce((sum, g) => sum + g.amount, 0);
        const latest = list[0];
        let title;
        let sub;
        if (away) {
          title = '화면을 보지 않는 동안 ' + list.length + '건이 들어왔어요';
          sub = '합계 ' + total.toLocaleString() + '원 · 가장 최근 ' + latest.time;
        } else if (list.length === 1) {
          title = '새 주문 1건 · ' + total.toLocaleString() + '원';
          sub = latest.name + (latest.items > 1 ? ' 외 ' + (latest.items - 1) + '개' : '') + ' · ' + latest.time;
        } else {
          title = '새 주문 ' + list.length + '건 · 합계 ' + total.toLocaleString() + '원';
          sub = '가장 최근: ' + latest.name + ' · ' + latest.time;
        }
        showOrderToast(title, sub, away);
        if (!away) {
          flashOrderCards();
          if (alertPrefs.sound) playChime();
        }
        if (document.hidden) {
          unseenWhileHidden += list.length;
          document.title = '(새 주문 ' + unseenWhileHidden + '건) ' + baseTitle;
        }
      }

      function safeUpdate(fn) {
        // 한 카드의 표시 오류가 다른 카드/차트 갱신을 막지 않게 격리
        try { fn(); } catch (e) { console.warn('추가 카드 갱신 오류:', e); }
      }

      safeUpdate(rkRenderPins);   // 처음 화면: 서버가 실어 보낸 정보로 한 번 그림
      safeUpdate(rkRenderHint);

      {% if page == 'today' %}
      // "오늘 (16:00 기준)" 표기: 금액과 같은 응답에 실려 온 글자를 제목들과 창 제목에 함께 반영
      function updatePeriodLabel(label) {
        if (!label) return;
        document.querySelectorAll('.js-period').forEach(el => {
          if (el.textContent !== label) el.textContent = label;
        });
        const title = '호구다 매출 현황 - ' + label;
        if (document.title !== title) document.title = title;
      }

      // 정각이 되면 2분 주기를 기다리지 않고 바로 새로 받음. 남은 시간은 서버가 알려줘서 보는 기기의 시계가 틀려도 맞음.
      // 여러 기기가 같은 순간에 몰리지 않게 0~2초를 더함.
      let hourTimer = null;
      function scheduleHourRefresh(sec) {
        if (typeof sec !== 'number' || !(sec > 0)) return;
        clearTimeout(hourTimer);
        hourTimer = setTimeout(() => refreshWithRetry(), (sec + Math.random() * 2) * 1000);
      }

      // 자정이 지나면 '어제 (12/23)', '오늘 vs 12/23' 같은 날짜 표기가 모두 달라지므로 이때만 화면을 한 번 새로 엶
      let dayReloading = false;
      function reloadIfDayChanged(date) {
        if (!date || date === PAGE_DATE || dayReloading) return;
        dayReloading = true;
        setTimeout(() => { dayReloading = false; }, 60000);
        tryFullReload();
      }
      {% endif %}

      async function refresh() {
        // 서버가 느려졌을 때 응답 없는 요청이 쌓이지 않도록 20초가 넘으면 포기하고 재시도 흐름으로 넘김
        const ctrl = new AbortController();
        const abortTimer = setTimeout(() => ctrl.abort(), 20000);
        let res;
        try {
          res = await fetch(API_URL, { credentials: 'same-origin', signal: ctrl.signal });
        } finally {
          clearTimeout(abortTimer);
        }
        if (!res.ok) throw new Error('응답 오류: ' + res.status);
        const data = await res.json();

        setText('lastSyncText', data.last_sync);
        animateValueTo('totalValue', data.total_gross, formatCompactWonHTML);
        setText('totalCount', data.total_count.toLocaleString() + '건');
          setText('netValue', data.net_amount.toLocaleString() + '원');

          updateTopChart(window.topProductsChartInstance, 'topProductsChart', data.top_products);
          updateTopChart(window.categoryChartInstance, 'categoryChart', data.category);
          updateTopChart(window.topInflowChartInstance, 'topInflowChart', data.top_inflow);
          updateRecentOrders(data.recent_orders);
          RANK_PINS = data.rank_pins || null;
          safeUpdate(rkRenderPins);

          if (PAGE === 'today') {
            setText('nextUpdateText', data.next_update);
            updatePeriodLabel(data.period_label);
            animateValueTo('cancelReturnValue', data.cancel_amount + data.return_amount, formatCompactWonHTML);
            setText('cancelReturnCount', (data.cancel_count + data.return_count).toLocaleString() + '건');
            setText('cancelLine', '취소 · ' + data.cancel_amount.toLocaleString() + '원 (' + data.cancel_count + '건)');
            setText('returnLine', '반품완료 · ' + data.return_amount.toLocaleString() + '원 (' + data.return_count + '건)');
            updateBadge('badge-total-yesterday', data.comparison_total_yesterday, true);
            updateBadge('badge-total-week', data.comparison_total_week, true);
            updateBadge('badge-total-custom', data.comparison_total_custom, true);
            updateHourlyChart(
              window.hourlyChartInstance, data.hourly, data.compare_hourly, data.cancel_hourly, data.compare_cancel_hourly
            );
            updateAov(data.aov);
            updateSettlementInfo(data.settlement_info);
            updateTodayCompleted(data.settle_date_label, data.today_completed_settlement);
            updatePredictedSettlement(data.window_revenue, data.prev_window_revenue);
            updateTodayVisitorStats(data.today_visitor_stats);
            updateCountBadge('badge-visitor-yesterday', data.visitor_comparison_yesterday);
            updateCountBadge('badge-visitor-week', data.visitor_comparison_week);
            updateVisitorHourlyChart(window.visitorHourlyChartInstance, data.visitor_hourly, data.compare_visitor_hourly);
            updateNewReturningBar(data.new_returning);
            safeUpdate(() => updateForecast(data.day_forecast));
            safeUpdate(() => updateUsualRange(data.usual_range));
            safeUpdate(() => updateInflowStats(data.inflow_stats, COMPARE_SHORT_LABEL));
            syncVisitorChartHeight();
            scheduleHourRefresh(data.next_refresh_in);
            reloadIfDayChanged(data.page_date);
          } else if (PAGE === 'recent') {
            animateValueTo('cancelValue', data.cancel_amount, formatCompactWonHTML);
            setText('cancelCount', data.cancel_count.toLocaleString() + '건');
            animateValueTo('realtimeValue', data.realtime_today_total, formatCompactWonHTML);
            animateValueTo('currentHourValue', data.current_hour.total, formatCompactWonHTML);
            setText('currentHourLabel', data.current_hour.label);
            updateFeverCard(data.current_hour.total);
            updateBadge('badge-realtime-yesterday', data.realtime_comparison_yesterday, false);
            updateBadge('badge-realtime-week', data.realtime_comparison_week, false);
            updateBadge('badge-currenthour-yesterday', data.current_hour_comparison_yesterday, false);
            updateBadge('badge-currenthour-week', data.current_hour_comparison_week, false);
            updateMinuteChart(window.minuteChartInstance, data.minute);
            updateVisitorStats(data.recent_visitor_stats);
            updateCountBadge('badge-visitor-window-yesterday', data.visitor_window_comparison_yesterday);
            updateCountBadge('badge-visitor-window-week', data.visitor_window_comparison_week);
            RANK_HINT = data.rank_hint || null;
            safeUpdate(rkRenderHint);
            updateNewReturningBar(data.new_returning);
            safeUpdate(() => updateSalesPace(data.sales_pace));
            safeUpdate(() => updateLastPayment(data.last_payment));
            safeUpdate(() => updateHotModels(data.hot_models));
            safeUpdate(() => handleNewOrders(data.new_orders));
          }
      }

      // 전체 새로고침은 더 이상 "시간이 됐으니 무조건"이 아니라, 부분갱신이
      // 계속(재시도까지 다 실패해서) 여러 사이클 연속으로 실패했을 때만 최후
      // 수단으로 시도함. 평소(정상 작동 중)에는 화면이 통째로 안 바뀌고 부분
      // 갱신만 조용히 계속됨 - 문제가 실제로 있을 때만 리로드가 개입함.
      let consecutiveFailedCycles = 0;
      const MAX_FAILED_CYCLES_BEFORE_RELOAD = 3;

      // 이전 갱신(재시도 포함)이 아직 끝나지 않았으면 주기 타이머가 새 요청을 또 보내지 않음.
      // (서버가 느릴 때 요청이 겹쳐 쌓이면서 더 느려지는 악순환 방지)
      let refreshInFlight = false;

      async function refreshWithRetry(retriesLeft) {
        if (retriesLeft === undefined) {
          if (refreshInFlight) return;
          retriesLeft = 2;
        }
        refreshInFlight = true;
        try {
          await refresh();
          consecutiveFailedCycles = 0;
          refreshInFlight = false;
        } catch (e) {
          console.warn('실시간 갱신 실패, ' + (retriesLeft > 0 ? '4초 후 재시도' : '이 사이클 최종 실패') + ':', e);
          if (retriesLeft > 0) {
            setTimeout(() => refreshWithRetry(retriesLeft - 1), 4000);
            return;
          }
          refreshInFlight = false;
          consecutiveFailedCycles += 1;
          console.warn('연속 실패 사이클: ' + consecutiveFailedCycles + '/' + MAX_FAILED_CYCLES_BEFORE_RELOAD);
          if (consecutiveFailedCycles >= MAX_FAILED_CYCLES_BEFORE_RELOAD) {
            consecutiveFailedCycles = 0;  // 리로드 시도 자체는 한 번만 트리거되게 리셋
            console.warn('부분갱신이 계속 실패해서, 전체 새로고침을 시도합니다.');
            tryFullReload();
          }
        }
      }

      if (PAGE === 'recent') initAlertControls();

      // 페이지가 막 열렸을 때(새로고침, 다른 페이지에서 이동 포함)도 숫자가 0에서부터
      // 올라가는 생동감 있는 효과를 바로 보여주기 위해, 주기적 폴링과 별개로 페이지
      // 로드 직후 지연 없이 바로 한 번 더 갱신함.
      refreshWithRetry();
      setInterval(refreshWithRetry, REFRESH_MS);

      // 네트워크가 살아있는지 먼저 확인한 뒤에만 실제로 페이지를 넘김. 무작정
      // 새로고침하면 그 순간 네트워크가 끊겨있을 때 브라우저 자체 오류 페이지로
      // 넘어가버릴 수 있어서, 실패하면 몇 초 뒤 다시 확인하는 방식으로 안전하게 처리.
      function tryFullReload(retriesLeft) {
        if (retriesLeft === undefined) retriesLeft = 5;
        fetch('/ping', { method: 'GET', cache: 'no-store' })
          .then((res) => {
            if (res.ok) {
              window.location.reload();
            } else {
              throw new Error('응답 오류: ' + res.status);
            }
          })
          .catch((e) => {
            console.warn('전체 새로고침 확인 실패, ' + (retriesLeft > 0 ? '5초 후 재시도' : '재시도 소진') + ':', e);
            if (retriesLeft > 0) {
              setTimeout(() => tryFullReload(retriesLeft - 1), 5000);
            }
          });
      }
    })();
  </script>
  {% endif %}

  {% if page == 'today' %}
  <div class="modal-overlay" id="refundModalOverlay" onclick="if(event.target===this) closeRefundModal()">
    <div class="modal-box">
      <div class="modal-header">
        <h3 id="refundModalTitle">상세 내역</h3>
        <button type="button" class="modal-close" onclick="closeRefundModal()">×</button>
      </div>
      <div id="refundModalBody">
        <div class="modal-empty">불러오는 중...</div>
      </div>
    </div>
  </div>
  <script>
    function closeRefundModal() {
      document.getElementById('refundModalOverlay').classList.remove('open');
    }

    function escapeRefundHTML(str) {
      const div = document.createElement('div');
      div.textContent = str == null ? '' : str;
      return div.innerHTML;
    }

    function formatRefundDate(s) {
      if (!s) return '-';
      return s.replace('T', ' ').substring(0, 19);
    }

    async function showRefundDetails(type) {
      const overlay = document.getElementById('refundModalOverlay');
      const title = document.getElementById('refundModalTitle');
      const body = document.getElementById('refundModalBody');
      title.textContent = type === 'cancel' ? '취소 상세 내역' : '반품완료 상세 내역';
      body.innerHTML = '<div class="modal-empty">불러오는 중...</div>';
      overlay.classList.add('open');

      try {
        const res = await fetch('/api/refund-details?type=' + type, { credentials: 'same-origin' });
        if (!res.ok) throw new Error('응답 오류: ' + res.status);
        const data = await res.json();
        const details = data.details || [];

        if (details.length === 0) {
          body.innerHTML = '<div class="modal-empty">내역이 없습니다.</div>';
          return;
        }

        let html = '<div class="table-scroll"><table><tr><th>상품명</th><th>주문일</th><th>환불일</th><th>사유</th><th>금액</th></tr>';
        details.forEach((d) => {
          html += '<tr>' +
            '<td class="product-name">' + escapeRefundHTML(d.product_name) + '</td>' +
            '<td>' + formatRefundDate(d.order_date) + '</td>' +
            '<td>' + formatRefundDate(d.refund_date) + '</td>' +
            '<td>' + escapeRefundHTML(d.reason || '-') + '</td>' +
            '<td>' + (d.amount || 0).toLocaleString() + '원</td>' +
            '</tr>';
        });
        html += '</table></div>';
        body.innerHTML = html;
      } catch (e) {
        body.innerHTML = '<div class="modal-empty">불러오지 못했습니다. 잠시 후 다시 시도해주세요.</div>';
        console.warn('환불 상세 조회 실패:', e);
      }
    }

    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') closeRefundModal();
    });
  </script>
  {% endif %}

  <div class="theme-toggle-wrap">
    <button type="button" class="theme-toggle" id="themeToggleBtn" aria-label="라이트/다크 모드 전환" title="라이트/다크 모드 전환">
      <span class="theme-toggle-knob" id="themeToggleKnob">&#9728;</span>
    </button>
  </div>
  <script>
    (function () {
      const btn = document.getElementById('themeToggleBtn');
      const knob = document.getElementById('themeToggleKnob');
      if (!btn || !knob) return;

      function updateKnobIcon() {
        const theme = document.documentElement.getAttribute('data-theme');
        knob.innerHTML = theme === 'dark' ? '&#9789;' : '&#9728;';
      }
      updateKnobIcon();

      btn.addEventListener('click', function () {
        const current = document.documentElement.getAttribute('data-theme');
        const next = current === 'dark' ? 'light' : 'dark';
        localStorage.setItem('theme', next);
        document.documentElement.setAttribute('data-theme', next);
        // 차트(Chart.js)는 생성 시점 색상이 고정돼서 CSS 변수 변경을 실시간으로
        // 못 따라감 - 테마를 바꾼 뒤엔 새로고침해서 모든 차트를 새 테마 색상으로
        // 다시 그림 (저장된 테마가 유지되니 깜빡임 없이 바로 새 테마로 뜸)
        location.reload();
      });

      // 사용자가 직접 고른 테마가 없는 상태에서 시스템 설정이 바뀌면 자동으로 따라감
      window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', function (e) {
        if (!localStorage.getItem('theme')) {
          document.documentElement.setAttribute('data-theme', e.matches ? 'dark' : 'light');
          location.reload();
        }
      });
    })();
  </script>

  <div style="text-align: right; margin-top: 24px;">
    <a href="/admin/update" style="font-size: 12px; color: #bbb; text-decoration: none;">업데이트{% if app_version %} (v{{ app_version }}){% endif %}</a>
    <span style="font-size: 12px; color: #bbb;"> · </span>
    <a href="/logout" style="font-size: 12px; color: #bbb; text-decoration: none;">로그아웃</a>
  </div>
</body>
</html>
"""


SALES_STATS_TEMPLATE = """
<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>판매량 통계 - 호구다</title>
<link rel="icon" type="image/png" href="/static/favicon-v2.png">
<script>
  (function () {
    const saved = localStorage.getItem('theme');
    const theme = (saved === 'light' || saved === 'dark')
      ? saved
      : (window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
    document.documentElement.setAttribute('data-theme', theme);
  })();
</script>
<style>
  :root, [data-theme="light"] {
    --bg-page: #f5f6f8;
    --text-primary: #222;
    --text-secondary: #555;
    --text-muted: #888;
    --text-faint: #999;
    --bg-card: #ffffff;
    --card-shadow: 0 1px 3px rgba(0,0,0,0.08);
    --border-light: #eee;
    --border-input: #e5e5e5;
    --table-header-bg: #fafafa;
    --nav-bg: #ffffff;
    --row-hover: #f5f6fb;
  }
  [data-theme="dark"] {
    --bg-page: #14141f;
    --text-primary: #e4e4ea;
    --text-secondary: #b8b8c4;
    --text-muted: #8a8a98;
    --text-faint: #8a8a98;
    --bg-card: #1e1e2e;
    --card-shadow: 0 1px 3px rgba(0,0,0,0.4);
    --border-light: #2e2e42;
    --border-input: #3a3a4e;
    --table-header-bg: #24243a;
    --nav-bg: #1e1e2e;
    --row-hover: #26263a;
  }
  body { font-family: 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif; background: var(--bg-page); margin: 0; padding: 24px; color: var(--text-primary); }
  h1 { font-size: 20px; margin-bottom: 16px; }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; margin-bottom: 12px; }
  .controls-label { font-size: 13px; color: var(--text-muted); flex-shrink: 0; }
  .range-sep { color: var(--text-faint); font-size: 13px; }
  .controls-summary { font-size: 12px; color: var(--text-faint); margin-bottom: 20px; }
  .date-btn {
    padding: 7px 14px; border-radius: 8px; font-size: 13px; color: var(--text-secondary);
    background: var(--bg-card); box-shadow: var(--card-shadow); border: 1px solid var(--border-input);
    position: relative; cursor: pointer; white-space: nowrap;
  }
  .date-btn input[type="date"] { position: absolute; inset: 0; opacity: 0; cursor: pointer; border: none; }
  .compare-toggle { display: flex; gap: 6px; }
  .compare-toggle a, .compare-toggle .date-btn.small {
    text-decoration: none; padding: 7px 14px; border-radius: 8px; font-size: 13px; color: var(--text-secondary);
    background: var(--bg-card); box-shadow: var(--card-shadow);
  }
  .compare-toggle a.active { background: #3b4ecb; color: white; font-weight: 700; }
  .category-tabs { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 20px; }
  .export-row { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 8px; margin-bottom: 10px; }
  .export-btn {
    padding: 7px 14px; border-radius: 8px; font-size: 12px; font-weight: 600; cursor: pointer;
    background: var(--bg-card); color: var(--text-secondary); box-shadow: var(--card-shadow); border: 1px solid var(--border-input);
  }
  .export-btn:hover:not(:disabled) { background: #3b4ecb; color: white; border-color: #3b4ecb; }
  .export-btn:disabled { opacity: 0.45; cursor: not-allowed; }
  .category-tab {
    padding: 8px 16px; border-radius: 999px; font-size: 13px; font-weight: 600; cursor: pointer;
    background: var(--bg-card); color: var(--text-secondary); box-shadow: var(--card-shadow); border: none;
  }
  .category-tab.active { background: #3b4ecb; color: white; }
  .stats-summary { font-size: 13px; color: var(--text-muted); margin-bottom: 12px; }
  .totals-row { display: flex; gap: 12px; margin-bottom: 20px; flex-wrap: wrap; }
  .total-card { background: var(--bg-card); border-radius: 12px; padding: 16px 22px; box-shadow: var(--card-shadow); min-width: 180px; flex: 1; }
  .total-label { font-size: 13px; color: var(--text-muted); margin-bottom: 6px; }
  .total-value { font-size: 26px; font-weight: 700; color: #3b4ecb; }
  .total-compare { font-size: 12px; color: var(--text-faint); margin-top: 4px; }
  table { width: 100%; border-collapse: collapse; background: var(--bg-card); border-radius: 12px; overflow: hidden; box-shadow: var(--card-shadow); }
  th, td { padding: 10px 14px; text-align: right; border-bottom: 1px solid var(--border-light); font-size: 14px; color: var(--text-primary); }
  th:first-child, td:first-child { text-align: left; }
  th:nth-child(2), td:nth-child(2) { text-align: left; }
  th { background: var(--table-header-bg); color: var(--text-secondary); font-weight: 600; cursor: pointer; user-select: none; white-space: nowrap; }
  th .sort-arrow { font-size: 10px; color: var(--text-faint); margin-left: 3px; }
  tr:last-child td { border-bottom: none; }
  tr:hover td { background: var(--row-hover); }
  .empty-row td { text-align: center; color: var(--text-faint); padding: 30px; }
  .col-compare { color: var(--text-muted); font-size: 13px; }
  /* 판매건수↔증감%, 판매매출↔증감% 는 서로 밀접한 짝이라 간격을 좁히고,
     두 그룹(건수 그룹 vs 매출 그룹) 사이는 여백을 둬서 시각적으로 구분되게 함 */
  th:nth-child(3), td:nth-child(3) { padding-right: 4px; }
  th:nth-child(4), td:nth-child(4) { padding-left: 4px; padding-right: 24px; text-align: center; }
  th:nth-child(5), td:nth-child(5) { padding-right: 4px; }
  th:nth-child(6), td:nth-child(6) { padding-left: 4px; padding-right: 24px; text-align: center; }
  .change-badge { display: inline-block; padding: 2px 8px; border-radius: 6px; font-size: 12px; font-weight: 700; white-space: nowrap; }
  .change-badge.up { background: #ffe1e1; color: #d92b2b; }
  .change-badge.down { background: #e1ecff; color: #2b5cd9; }
  .change-badge.flat { background: var(--table-header-bg); color: var(--text-faint); }
  [data-theme="dark"] .change-badge.up { background: rgba(217,43,43,0.18); color: #ff6b6b; }
  [data-theme="dark"] .change-badge.down { background: rgba(43,92,217,0.2); color: #6b9bff; }
  @media (max-width: 640px) {
    body { padding: 12px; }
    .controls, .category-tabs { gap: 6px; }
    .date-btn, .compare-toggle a, .category-tab { padding: 6px 10px; font-size: 12px; }
    th, td { padding: 8px 8px; font-size: 12px; }
    .table-scroll { overflow-x: auto; -webkit-overflow-scrolling: touch; border-radius: 12px; box-shadow: var(--card-shadow); }
    .table-scroll table { box-shadow: none; border-radius: 0; }
  }

  /* 상단 탭 바 - 오늘/최근30분/요약/판매량 통계 페이지 이동을 모든 페이지에서
     동일한 위치·스타일로 통일 */
  .top-tab-bar {
    position: sticky;
    top: 0;
    z-index: 950;
    display: flex;
    background: var(--nav-bg);
    border-bottom: 1px solid var(--border-light);
    box-shadow: 0 2px 10px rgba(0,0,0,0.08);
    padding: calc(6px + env(safe-area-inset-top, 0px)) 4px 6px 4px;
    margin: -24px -24px 20px -24px;
  }
  [data-theme="dark"] .top-tab-bar { box-shadow: 0 2px 10px rgba(0,0,0,0.35); }
  .top-tab-bar a {
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 2px;
    padding: 6px 2px;
    margin: 0 2px;
    border-radius: 10px;
    text-decoration: none;
    color: var(--text-muted);
    font-size: 11px;
    font-weight: 600;
  }
  .top-tab-bar a .tab-icon { font-size: 18px; line-height: 1; }
  .top-tab-bar a.active { color: #03c75a; background: rgba(3,199,90,0.1); }
  [data-theme="dark"] .top-tab-bar a.active { color: #4ade80; background: rgba(3,199,90,0.18); }
  @media (max-width: 640px) {
    .top-tab-bar { margin: -12px -12px 16px -12px; }
  }

  /* 라이트/다크 테마 스위치 - 모든 페이지에서 동일한 위치(좌하단 고정)·동일한 모양 */
  .theme-toggle-wrap { position: fixed; left: 16px; bottom: 16px; z-index: 900; }
  .theme-toggle {
    display: inline-flex; align-items: center; width: 56px; height: 30px; border-radius: 999px;
    background: var(--bg-card); box-shadow: var(--card-shadow); border: 1px solid var(--border-input);
    cursor: pointer; padding: 3px; box-sizing: border-box;
  }
  .theme-toggle-knob {
    width: 22px; height: 22px; border-radius: 50%; background: #3b4ecb; display: flex;
    align-items: center; justify-content: center; color: white; font-size: 12px;
    transition: transform 0.2s ease; transform: translateX(0);
  }
  [data-theme="dark"] .theme-toggle-knob { transform: translateX(26px); background: #5b6ee8; }
</style>
</head>
<body>
  <div class="top-tab-bar">
    <a href="/today" class="{{ 'active' if page == 'today' else '' }}"><span class="tab-icon">🏠</span>오늘 기준</a>
    <a href="/recent" class="{{ 'active' if page == 'recent' else '' }}"><span class="tab-icon">⏱️</span>최근 30분</a>
    <a href="/summary" class="{{ 'active' if page == 'summary' else '' }}"><span class="tab-icon">📈</span>요약</a>
    <a href="/sales-stats" class="{{ 'active' if page == 'sales-stats' else '' }}"><span class="tab-icon">📊</span>판매량 통계</a>
    <a href="/ads" class="{{ 'active' if page == 'ads' else '' }}"><span class="tab-icon">📣</span>광고·순위</a>
  </div>

  <h1>판매량 통계</h1>

  <div class="controls">
    <span class="controls-label">조회 기간:</span>
    <div class="date-btn">
      {{ start_date }}
      <input type="date" id="startDateInput" value="{{ start_date }}">
    </div>
    <span class="range-sep">~</span>
    <div class="date-btn">
      {{ end_date }}
      <input type="date" id="endDateInput" value="{{ end_date }}">
    </div>
    <div class="compare-toggle quick-range">
      <a href="{{ quick_yesterday_href }}" class="{{ 'active' if quick_active == 'yesterday' else '' }}">전날</a>
      <a href="{{ quick_week_href }}" class="{{ 'active' if quick_active == 'week' else '' }}">최근 1주일</a>
    </div>
  </div>

  <div class="controls">
    <span class="controls-label">비교:</span>
    <div class="compare-toggle">
      <a href="#" data-compare="auto" class="{{ 'active' if compare_mode == 'auto' else '' }}">직전 동일기간 ({{ auto_label }})</a>
      <a href="#" data-compare="week" class="{{ 'active' if compare_mode == 'week' else '' }}">1주일 전 동일기간 ({{ week_label }})</a>
    </div>
    <span class="controls-label" style="margin-left: 4px;">직접선택:</span>
    <div class="date-btn small">
      {{ compare_start_date }}
      <input type="date" id="compareStartInput" value="{{ compare_start_date }}">
    </div>
    <span class="range-sep">~</span>
    <div class="date-btn small">
      {{ compare_end_date }}
      <input type="date" id="compareEndInput" value="{{ compare_end_date }}">
    </div>
  </div>

  <div class="controls-summary">{{ target_label }} 조회 · {{ compare_label }}와 비교 중</div>

  <div class="category-tabs" id="categoryTabs"></div>

  <div class="totals-row">
    <div class="total-card">
      <div class="total-label" id="totalQtyLabel">총 판매건수</div>
      <div class="total-value" id="totalQtyValue">-</div>
      <div class="total-compare" id="totalQtyCompare"></div>
    </div>
    <div class="total-card">
      <div class="total-label" id="totalRevenueLabel">총 판매매출</div>
      <div class="total-value" id="totalRevenueValue">-</div>
      <div class="total-compare" id="totalRevenueCompare"></div>
    </div>
  </div>

  <div class="export-row">
    <button type="button" class="export-btn" id="exportCurrentBtn" title="지금 선택된 카테고리 탭의 표를 CSV로 저장">⬇ CSV 내보내기 (현재 카테고리)</button>
    <button type="button" class="export-btn" id="exportAllBtn" title="조회된 모든 카테고리를 CSV 하나로 저장">⬇ CSV 내보내기 (전체)</button>
  </div>

  <div class="table-scroll">
  <table>
    <thead>
      <tr>
        <th data-sort="product_id">상품ID <span class="sort-arrow"></span></th>
        <th data-sort="model">모델명 <span class="sort-arrow"></span></th>
        <th data-sort="today_qty">판매건수 <span class="sort-arrow"></span></th>
        <th data-sort="qty_change_pct">증감% <span class="sort-arrow"></span></th>
        <th data-sort="today_revenue">판매매출 <span class="sort-arrow"></span></th>
        <th data-sort="revenue_change_pct">증감% <span class="sort-arrow"></span></th>
        <th data-sort="compare_qty" class="col-compare">{{ compare_label }} 건수 <span class="sort-arrow"></span></th>
        <th data-sort="compare_revenue" class="col-compare">{{ compare_label }} 매출 <span class="sort-arrow"></span></th>
      </tr>
    </thead>
    <tbody id="statsBody"></tbody>
  </table>
  </div>

  <script>
    const ALL_STATS = {{ stats_json | safe }};
    const CATEGORIES = {{ categories_json | safe }};

    let currentCategory = CATEGORIES[0];
    let sortKey = 'today_qty';
    let sortDir = 'desc';

    function renderTabs() {
      const wrap = document.getElementById('categoryTabs');
      wrap.innerHTML = '';
      CATEGORIES.forEach((cat) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'category-tab' + (cat === currentCategory ? ' active' : '');
        btn.textContent = cat;
        btn.addEventListener('click', () => {
          currentCategory = cat;
          renderTabs();
          renderTable();
        });
        wrap.appendChild(btn);
      });
    }

    function fmtWon(n) {
      return (n || 0).toLocaleString() + '원';
    }

    function compareText(current, compare, unit) {
      if (current === 0 && compare === 0) return '비교 데이터 없음';
      const diff = current - compare;
      const sign = diff > 0 ? '▲' : diff < 0 ? '▼' : '-';
      const pctText = compare === 0 ? '' : ' (' + Math.abs(diff / compare * 100).toFixed(1) + '%)';
      return '비교 대비 ' + sign + ' ' + Math.abs(diff).toLocaleString() + unit + pctText;
    }

    function changePctValue(current, compare) {
      // 정렬용 순수 숫자값. 비교값이 0이면 나눗셈이 안 되니, 신규 등장은 맨 위로
      // 가도록 아주 큰 값을, 변화 없음(둘 다 0)은 0을 줌
      if (compare === 0) return current === 0 ? 0 : 999999;
      return (current - compare) / compare * 100;
    }

    function changeBadge(current, compare) {
      if (current === compare) return '<span class="change-badge flat">-</span>';
      if (compare === 0) return '<span class="change-badge up">신규</span>';
      if (current === 0) return '<span class="change-badge down">▼ 100%</span>';
      const pct = (current - compare) / compare * 100;
      const cls = pct > 0 ? 'up' : 'down';
      const arrow = pct > 0 ? '▲' : '▼';
      return '<span class="change-badge ' + cls + '">' + arrow + ' ' + Math.abs(pct).toFixed(1) + '%</span>';
    }

    function sortedRowsFor(category) {
      const rows = ALL_STATS.filter((r) => r.category === category).map((r) => Object.assign({}, r, {
        qty_change_pct: changePctValue(r.today_qty, r.compare_qty),
        revenue_change_pct: changePctValue(r.today_revenue, r.compare_revenue),
      }));
      rows.sort((a, b) => {
        let av = a[sortKey], bv = b[sortKey];
        if (typeof av === 'string') {
          return sortDir === 'asc' ? av.localeCompare(bv) : bv.localeCompare(av);
        }
        return sortDir === 'asc' ? av - bv : bv - av;
      });
      return rows;
    }

    function renderTable() {
      const rows = sortedRowsFor(currentCategory);
      updateExportButtons();

      const totalQty = rows.reduce((s, r) => s + r.today_qty, 0);
      const totalRevenue = rows.reduce((s, r) => s + r.today_revenue, 0);
      const compareTotalQty = rows.reduce((s, r) => s + r.compare_qty, 0);
      const compareTotalRevenue = rows.reduce((s, r) => s + r.compare_revenue, 0);

      document.getElementById('totalQtyLabel').textContent = currentCategory + ' 총 판매건수 (' + rows.length + '개 모델)';
      document.getElementById('totalQtyValue').textContent = totalQty.toLocaleString() + '건';
      document.getElementById('totalQtyCompare').textContent = compareText(totalQty, compareTotalQty, '건');

      document.getElementById('totalRevenueLabel').textContent = currentCategory + ' 총 판매매출';
      document.getElementById('totalRevenueValue').textContent = fmtWon(totalRevenue);
      document.getElementById('totalRevenueCompare').textContent = compareText(totalRevenue, compareTotalRevenue, '원');

      const tbody = document.getElementById('statsBody');
      if (rows.length === 0) {
        tbody.innerHTML = '<tr class="empty-row"><td colspan="8">이 카테고리에는 데이터가 없습니다.</td></tr>';
        return;
      }
      tbody.innerHTML = rows.map((r) => (
        '<tr>' +
          '<td>' + (r.product_id || '-') + '</td>' +
          '<td>' + r.model + '</td>' +
          '<td>' + r.today_qty.toLocaleString() + '건</td>' +
          '<td>' + changeBadge(r.today_qty, r.compare_qty) + '</td>' +
          '<td>' + fmtWon(r.today_revenue) + '</td>' +
          '<td>' + changeBadge(r.today_revenue, r.compare_revenue) + '</td>' +
          '<td class="col-compare">' + r.compare_qty.toLocaleString() + '건</td>' +
          '<td class="col-compare">' + fmtWon(r.compare_revenue) + '</td>' +
        '</tr>'
      )).join('');

      document.querySelectorAll('th[data-sort]').forEach((th) => {
        const arrow = th.querySelector('.sort-arrow');
        if (th.dataset.sort === sortKey) {
          arrow.textContent = sortDir === 'asc' ? '▲' : '▼';
        } else {
          arrow.textContent = '';
        }
      });
    }

    document.querySelectorAll('th[data-sort]').forEach((th) => {
      th.addEventListener('click', () => {
        const key = th.dataset.sort;
        if (sortKey === key) {
          sortDir = sortDir === 'asc' ? 'desc' : 'asc';
        } else {
          sortKey = key;
          sortDir = key === 'model' ? 'asc' : 'desc';
        }
        renderTable();
      });
    });

    document.getElementById('startDateInput').addEventListener('change', function () {
      const url = new URL(window.location.href);
      url.searchParams.set('start_date', this.value);
      url.searchParams.delete('date');
      window.location.href = url.toString();
    });

    document.getElementById('endDateInput').addEventListener('change', function () {
      const url = new URL(window.location.href);
      url.searchParams.set('end_date', this.value);
      url.searchParams.delete('date');
      window.location.href = url.toString();
    });

    document.getElementById('compareStartInput').addEventListener('change', function () {
      const url = new URL(window.location.href);
      url.searchParams.set('compare', 'custom');
      url.searchParams.set('compare_start', this.value);
      if (!url.searchParams.get('compare_end')) url.searchParams.set('compare_end', this.value);
      window.location.href = url.toString();
    });

    document.getElementById('compareEndInput').addEventListener('change', function () {
      const url = new URL(window.location.href);
      url.searchParams.set('compare', 'custom');
      url.searchParams.set('compare_end', this.value);
      if (!url.searchParams.get('compare_start')) url.searchParams.set('compare_start', this.value);
      window.location.href = url.toString();
    });

    document.querySelectorAll('.compare-toggle a[data-compare]').forEach((a) => {
      a.addEventListener('click', function (e) {
        e.preventDefault();
        const url = new URL(window.location.href);
        url.searchParams.set('compare', this.dataset.compare);
        url.searchParams.delete('compare_start');
        url.searchParams.delete('compare_end');
        window.location.href = url.toString();
      });
    });

    // ---------------- CSV 내보내기 ----------------
    const EXPORT_PERIOD = {{ target_period_text | tojson }};
    const EXPORT_COMPARE_PERIOD = {{ compare_period_text | tojson }};

    function csvCell(v) {
      if (v === null || v === undefined) return '';
      if (typeof v === 'number') return String(v);
      let t = String(v);
      // 엑셀에서 수식으로 해석될 수 있는 시작 문자는 앞에 ' 를 붙여 막음 (CSV 인젝션 방지)
      if (/^[=+@-]/.test(t) || t.charCodeAt(0) === 9 || t.charCodeAt(0) === 13) t = "'" + t;
      return '"' + t.replace(/"/g, '""') + '"';
    }

    function pctOrBlank(current, compare) {
      // 증감률(%): 비교값이 0이면 계산 불가라 빈칸 (엑셀에서 숫자 열로 쓰기 쉽게 숫자만 넣음)
      if (compare === 0) return '';
      return Math.round((current - compare) / compare * 1000) / 10;
    }

    function buildCsv(categories) {
      const header = ['카테고리', '상품ID', '모델명', '판매건수', '판매건수 증감(%)', '판매매출(원)', '판매매출 증감(%)',
                      '비교기간 판매건수', '비교기간 판매매출(원)', '조회기간', '비교기간'];
      const lines = [header.map(csvCell).join(',')];
      categories.forEach((cat) => {
        sortedRowsFor(cat).forEach((r) => {
          lines.push([
            cat, r.product_id || '', r.model,
            r.today_qty, pctOrBlank(r.today_qty, r.compare_qty),
            r.today_revenue, pctOrBlank(r.today_revenue, r.compare_revenue),
            r.compare_qty, r.compare_revenue,
            EXPORT_PERIOD, EXPORT_COMPARE_PERIOD,
          ].map(csvCell).join(','));
        });
      });
      return lines.join(String.fromCharCode(13, 10));
    }

    function downloadCsv(categories, nameSuffix) {
      const csv = String.fromCharCode(0xFEFF) + buildCsv(categories);   // BOM: 엑셀에서 한글이 깨지지 않게
      const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = '판매량통계_' + {{ start_date | tojson }}.replace(/-/g, '') + '-' + {{ end_date | tojson }}.replace(/-/g, '') + '_' + nameSuffix + '.csv';
      document.body.appendChild(a);
      a.click();
      document.body.removeChild(a);
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    }

    function updateExportButtons() {
      document.getElementById('exportCurrentBtn').disabled = ALL_STATS.filter((r) => r.category === currentCategory).length === 0;
      document.getElementById('exportAllBtn').disabled = ALL_STATS.length === 0;
    }

    document.getElementById('exportCurrentBtn').addEventListener('click', () => downloadCsv([currentCategory], currentCategory));
    document.getElementById('exportAllBtn').addEventListener('click', () => downloadCsv(CATEGORIES, '전체'));

    renderTabs();
    renderTable();
  </script>

  <div class="theme-toggle-wrap">
    <button type="button" class="theme-toggle" id="themeToggleBtn" aria-label="라이트/다크 모드 전환" title="라이트/다크 모드 전환">
      <span class="theme-toggle-knob" id="themeToggleKnob">&#9728;</span>
    </button>
  </div>
  <script>
    (function () {
      const btn = document.getElementById('themeToggleBtn');
      const knob = document.getElementById('themeToggleKnob');
      if (!btn || !knob) return;

      function updateKnobIcon() {
        const theme = document.documentElement.getAttribute('data-theme');
        knob.innerHTML = theme === 'dark' ? '&#9789;' : '&#9728;';
      }
      updateKnobIcon();

      btn.addEventListener('click', function () {
        const current = document.documentElement.getAttribute('data-theme');
        const next = current === 'dark' ? 'light' : 'dark';
        localStorage.setItem('theme', next);
        document.documentElement.setAttribute('data-theme', next);
        // 차트(Chart.js)는 생성 시점 색상이 고정돼서 CSS 변수 변경을 실시간으로
        // 못 따라감 - 테마를 바꾼 뒤엔 새로고침해서 새 테마 색상으로 다시 그림
        location.reload();
      });

      // 사용자가 직접 고른 테마가 없는 상태에서 시스템 설정이 바뀌면 자동으로 따라감
      window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', function (e) {
        if (!localStorage.getItem('theme')) {
          document.documentElement.setAttribute('data-theme', e.matches ? 'dark' : 'light');
          location.reload();
        }
      });
    })();
  </script>
</body>
</html>
"""


SUMMARY_TEMPLATE = """{% macro cmp_badges(c) %}<div class="compare-group">
  <div class="compare-badge {{ 'up' if c.day.diff > 0 else ('down' if c.day.diff < 0 else 'flat') }}"><span class="cmp-tag">전날</span>{{ card_day_label }} 대비 {{ c.day.pct_str }}</div>
  <div class="compare-badge {{ 'up' if c.week.diff > 0 else ('down' if c.week.diff < 0 else 'flat') }}"><span class="cmp-tag">일주일전</span>{{ card_week_label }} 대비 {{ c.week.pct_str }}</div>
</div>{% endmacro %}
<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>요약 - 호구다</title>
<link rel="icon" type="image/png" href="/static/favicon-v2.png">
<script>
  (function () {
    const saved = localStorage.getItem('theme');
    const theme = (saved === 'light' || saved === 'dark')
      ? saved
      : (window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
    document.documentElement.setAttribute('data-theme', theme);
  })();

  function getChartThemeColors() {
    const isDark = document.documentElement.getAttribute('data-theme') === 'dark';
    return {
      tick: isDark ? '#b8b8c4' : '#666666',
      grid: isDark ? 'rgba(255,255,255,0.1)' : 'rgba(0,0,0,0.08)',
      legend: isDark ? '#e4e4ea' : '#333333',
    };
  }
</script>
<style>
  :root, [data-theme="light"] {
    --bg-page: #f5f6f8;
    --text-primary: #222;
    --text-secondary: #555;
    --text-muted: #888;
    --text-faint: #999;
    --bg-card: #ffffff;
    --card-shadow: 0 1px 3px rgba(0,0,0,0.08);
    --border-light: #eee;
    --border-input: #e5e5e5;
    --nav-bg: #ffffff;
  }
  [data-theme="dark"] {
    --bg-page: #14141f;
    --text-primary: #e4e4ea;
    --text-secondary: #b8b8c4;
    --text-muted: #8a8a98;
    --text-faint: #8a8a98;
    --bg-card: #1e1e2e;
    --card-shadow: 0 1px 3px rgba(0,0,0,0.4);
    --border-light: #2e2e42;
    --border-input: #3a3a4e;
    --nav-bg: #1e1e2e;
  }
  body { font-family: 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif; background: var(--bg-page); margin: 0; padding: 24px; color: var(--text-primary); }
  h1 { font-size: 20px; margin-bottom: 4px; }
  h2 { font-size: 16px; margin: 0 0 14px; color: var(--text-primary); }
  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; margin-bottom: 6px; }
  .controls-label { font-size: 13px; color: var(--text-muted); flex-shrink: 0; }
  .range-sep { color: var(--text-faint); font-size: 13px; }
  .controls-summary { font-size: 12px; color: var(--text-faint); margin-bottom: 24px; }
  .date-btn {
    padding: 7px 14px; border-radius: 8px; font-size: 13px; color: var(--text-secondary);
    background: var(--bg-card); box-shadow: var(--card-shadow); border: 1px solid var(--border-input);
    position: relative; cursor: pointer; white-space: nowrap;
  }
  .date-btn input[type="date"] { position: absolute; inset: 0; opacity: 0; cursor: pointer; border: none; }
  .quick-range { display: flex; gap: 6px; }
  .quick-range a {
    text-decoration: none; padding: 7px 12px; border-radius: 8px; font-size: 12px; color: var(--text-secondary);
    background: var(--bg-card); box-shadow: var(--card-shadow);
  }
  .quick-range a.active { background: #3b4ecb; color: white; font-weight: 700; }
  .section { margin-bottom: 36px; }
  .cards { display: flex; gap: 16px; flex-wrap: wrap; }
  .card { background: var(--bg-card); border-radius: 12px; padding: 18px 22px; box-shadow: var(--card-shadow); min-width: 200px; flex: 1 1 200px; }
  .card .label { font-size: 13px; color: var(--text-muted); margin-bottom: 6px; }
  .card .value { font-size: 24px; font-weight: 700; }
  .card .sub-name { font-size: 13px; color: var(--text-secondary); margin-top: 2px; }
  .compare-badge { display: inline-block; margin-top: 8px; padding: 3px 10px; border-radius: 6px; font-size: 12px; font-weight: 700; }
  .compare-badge.up { background: #ffe1e5; color: #e0475a; }
  .compare-badge.down { background: #e6f0ff; color: #2b5cd9; }
  .compare-badge.flat { background: var(--border-light); color: var(--text-faint); }
  [data-theme="dark"] .compare-badge.up { background: rgba(224,71,90,0.18); color: #ff8a95; }
  [data-theme="dark"] .compare-badge.down { background: rgba(43,92,217,0.2); color: #6b9bff; }
  .compare-group { display: flex; flex-direction: column; align-items: flex-start; gap: 4px; margin-top: 8px; }
  .compare-group .compare-badge { margin-top: 0; }
  .compare-badge .cmp-tag { font-weight: 600; opacity: 0.7; margin-right: 6px; }
  .chart-card { background: var(--bg-card); border-radius: 12px; padding: 20px 22px; box-shadow: var(--card-shadow); }
  .chart-wrap { position: relative; height: 320px; }
  /* 라이트/다크 테마 스위치 - 모든 페이지에서 동일한 위치(좌하단 고정)·동일한 모양 */
  .theme-toggle-wrap { position: fixed; left: 16px; bottom: 16px; z-index: 900; }
  .theme-toggle {
    display: inline-flex; align-items: center; width: 56px; height: 30px; border-radius: 999px;
    background: var(--bg-card); box-shadow: var(--card-shadow); border: 1px solid var(--border-input);
    cursor: pointer; padding: 3px; box-sizing: border-box;
  }
  .theme-toggle-knob {
    width: 22px; height: 22px; border-radius: 50%; background: #3b4ecb; display: flex;
    align-items: center; justify-content: center; color: white; font-size: 12px;
    transition: transform 0.2s ease; transform: translateX(0);
  }
  [data-theme="dark"] .theme-toggle-knob { transform: translateX(26px); background: #5b6ee8; }
  @media (max-width: 640px) {
    body { padding: 12px; }
    .controls { gap: 6px; }
    .date-btn, .quick-range a { padding: 6px 10px; font-size: 12px; }
    .card { min-width: 0; flex: 1 1 calc(50% - 8px); padding: 14px 16px; }
    .card .value { font-size: 19px; }
    .chart-wrap { height: 260px; }
    body .top-tab-bar { margin: -12px -12px 16px -12px; }
  }

  /* 상단 탭 바 - 오늘/최근30분/요약/판매량 통계 페이지 이동을 모든 페이지에서
     동일한 위치·스타일로 통일 */
  .top-tab-bar {
    position: sticky;
    top: 0;
    z-index: 950;
    display: flex;
    background: var(--nav-bg);
    border-bottom: 1px solid var(--border-light);
    box-shadow: 0 2px 10px rgba(0,0,0,0.08);
    padding: calc(6px + env(safe-area-inset-top, 0px)) 4px 6px 4px;
    margin: -24px -24px 20px -24px;
  }
  [data-theme="dark"] .top-tab-bar { box-shadow: 0 2px 10px rgba(0,0,0,0.35); }
  .top-tab-bar a {
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 2px;
    padding: 6px 2px;
    margin: 0 2px;
    border-radius: 10px;
    text-decoration: none;
    color: var(--text-muted);
    font-size: 11px;
    font-weight: 600;
  }
  .top-tab-bar a .tab-icon { font-size: 18px; line-height: 1; }
  .top-tab-bar a.active { color: #03c75a; background: rgba(3,199,90,0.1); }
  [data-theme="dark"] .top-tab-bar a.active { color: #4ade80; background: rgba(3,199,90,0.18); }
</style>
</head>
<body>
  <div class="top-tab-bar">
    <a href="/today" class="{{ 'active' if page == 'today' else '' }}"><span class="tab-icon">🏠</span>오늘 기준</a>
    <a href="/recent" class="{{ 'active' if page == 'recent' else '' }}"><span class="tab-icon">⏱️</span>최근 30분</a>
    <a href="/summary" class="{{ 'active' if page == 'summary' else '' }}"><span class="tab-icon">📈</span>요약</a>
    <a href="/sales-stats" class="{{ 'active' if page == 'sales-stats' else '' }}"><span class="tab-icon">📊</span>판매량 통계</a>
    <a href="/ads" class="{{ 'active' if page == 'ads' else '' }}"><span class="tab-icon">📣</span>광고·순위</a>
  </div>

  <h1>요약</h1>

  <div class="controls">
    <span class="controls-label">데이터 구간:</span>
    <div class="date-btn">
      {{ start_date }}
      <input type="date" id="startDateInput" value="{{ start_date }}" max="{{ today_str }}">
    </div>
    <span class="range-sep">~</span>
    <div class="date-btn">
      {{ end_date }}
      <input type="date" id="endDateInput" value="{{ end_date }}" max="{{ today_str }}">
    </div>
    <div class="quick-range">
      <a href="/summary?days=7" class="{{ 'active' if range_days == 7 else '' }}">최근 7일</a>
      <a href="/summary?days=14" class="{{ 'active' if range_days == 14 else '' }}">최근 14일</a>
      <a href="/summary?days=30" class="{{ 'active' if range_days == 30 else '' }}">최근 30일</a>
    </div>
  </div>
  <div class="controls-summary">{{ target_label }} · 카드는 구간 내 가장 최근일({{ card_date_label }}) 기준 · 비교 대상: 전날 {{ card_day_label }} / 일주일전 {{ card_week_label }}</div>

  <div class="section">
    <h2>전자상거래 요약 <span style="font-size: 12px; color: var(--text-faint); font-weight: 400;">({{ card_date_label }} 기준)</span></h2>
    <div class="cards">
      <div class="card">
        <div class="label">결제 금액</div>
        <div class="value">{{ fmt_won(cards.payment_amount.value) }}</div>
        {{ cmp_badges(cards.payment_amount.compare) }}
      </div>
      <div class="card">
        <div class="label">결제 건수</div>
        <div class="value">{{ "{:,}".format(cards.payment_count.value) }}건</div>
        {{ cmp_badges(cards.payment_count.compare) }}
      </div>
      <div class="card">
        <div class="label">결제 상품수량</div>
        <div class="value">{{ "{:,}".format(cards.payment_qty.value) }}개</div>
        {{ cmp_badges(cards.payment_qty.compare) }}
      </div>
      <div class="card">
        <div class="label">최고 카테고리 (금액)</div>
        <div class="value">{{ fmt_won(cards.top_category_amount.value) }}</div>
        <div class="sub-name">{{ cards.top_category_amount.name }}</div>
        {{ cmp_badges(cards.top_category_amount.compare) }}
      </div>
      <div class="card">
        <div class="label">최고 카테고리 (수량)</div>
        <div class="value">{{ "{:,}".format(cards.top_category_qty.value) }}개</div>
        <div class="sub-name">{{ cards.top_category_qty.name }}</div>
        {{ cmp_badges(cards.top_category_qty.compare) }}
      </div>
      <div class="card">
        <div class="label">유입수</div>
        <div class="value">{% if cards.inflow.has_data %}{{ "{:,}".format(cards.inflow.value) }}명{% else %}-{% endif %}</div>
        {{ cmp_badges(cards.inflow.compare) }}
      </div>
      <div class="card">
        <div class="label">최고 채널 (유입경로)</div>
        <div class="value">{{ fmt_won(cards.top_channel.value) }}</div>
        <div class="sub-name">{{ cards.top_channel.name }}</div>
        {{ cmp_badges(cards.top_channel.compare) }}
      </div>
      <div class="card">
        <div class="label">환불 금액 (취소+반품)</div>
        <div class="value">{{ fmt_won(cards.refund_amount.value) }}</div>
        {{ cmp_badges(cards.refund_amount.compare) }}
      </div>
      <div class="card">
        <div class="label">환불 수량 (취소+반품)</div>
        <div class="value">{{ "{:,}".format(cards.refund_qty.value) }}개</div>
        {{ cmp_badges(cards.refund_qty.compare) }}
      </div>
    </div>
  </div>

  <div class="section">
    <h2>판매성과 <span style="font-size: 12px; color: var(--text-faint); font-weight: 400;">일별 결제금액 + 7일간 평균</span></h2>
    <div class="chart-card">
      <div class="chart-wrap"><canvas id="salesPerfChart"></canvas></div>
    </div>
  </div>

  <div class="section">
    <h2>유입성과 <span style="font-size: 12px; color: var(--text-faint); font-weight: 400;">일별 총 유입량(방문자수 기준) + 7일간 평균</span></h2>
    <div class="chart-card">
      <div class="chart-wrap"><canvas id="inflowPerfChart"></canvas></div>
    </div>
  </div>

  <div class="theme-toggle-wrap">
    <button type="button" class="theme-toggle" id="themeToggleBtn" aria-label="라이트/다크 모드 전환" title="라이트/다크 모드 전환">
      <span class="theme-toggle-knob" id="themeToggleKnob">&#9728;</span>
    </button>
  </div>
  <script>
    (function () {
      const btn = document.getElementById('themeToggleBtn');
      const knob = document.getElementById('themeToggleKnob');
      if (!btn || !knob) return;

      function updateKnobIcon() {
        const theme = document.documentElement.getAttribute('data-theme');
        knob.innerHTML = theme === 'dark' ? '&#9789;' : '&#9728;';
      }
      updateKnobIcon();

      btn.addEventListener('click', function () {
        const current = document.documentElement.getAttribute('data-theme');
        const next = current === 'dark' ? 'light' : 'dark';
        localStorage.setItem('theme', next);
        document.documentElement.setAttribute('data-theme', next);
        // 차트(Chart.js)는 생성 시점 색상이 고정돼서 CSS 변수 변경을 실시간으로
        // 못 따라감 - 테마를 바꾼 뒤엔 새로고침해서 새 테마 색상으로 다시 그림
        location.reload();
      });

      // 사용자가 직접 고른 테마가 없는 상태에서 시스템 설정이 바뀌면 자동으로 따라감
      window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', function (e) {
        if (!localStorage.getItem('theme')) {
          document.documentElement.setAttribute('data-theme', e.matches ? 'dark' : 'light');
          location.reload();
        }
      });
    })();
  </script>

  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
  <script>
    function formatCompactWonPlain(amount) {
      amount = Math.trunc(amount);
      const sign = amount < 0 ? '-' : '';
      const abs = Math.abs(amount);
      const gap = ' ';
      function fmt(val) { return (val % 1 === 0) ? val.toFixed(0) : val.toFixed(1); }
      let numberStr, unitStr;
      if (abs < 1000) {
        numberStr = sign + abs.toLocaleString(); unitStr = '원';
      } else if (abs < 100000000) {
        if (abs < 10000) {
          const val = Math.floor(abs / 100) / 10; numberStr = sign + fmt(val); unitStr = '천원';
        } else if (abs < 1000000) {
          const val = Math.floor(abs / 1000) / 10; numberStr = sign + fmt(val); unitStr = '만원';
        } else {
          const man = Math.floor(abs / 10000); numberStr = sign + man.toLocaleString(); unitStr = '만원';
        }
      } else {
        const val = Math.floor(abs / 10000000) / 10; numberStr = sign + fmt(val); unitStr = '억원';
      }
      return numberStr + gap + unitStr;
    }

    function shortDateLabel(iso) {
      const parts = iso.split('-');
      return parts[1] + '/' + parts[2];
    }

    function renderTrendChart(canvasId, series, options) {
      const labels = series.map(d => shortDateLabel(d.date));
      const values = series.map(d => d.value);
      const avg7 = series.map(d => d.avg7);
      return new Chart(document.getElementById(canvasId), {
        data: {
          labels: labels,
          datasets: [
            {
              type: 'bar',
              label: options.barLabel,
              data: values,
              backgroundColor: options.barColor,
              order: 2,
            },
            {
              type: 'line',
              label: '7일간 평균',
              data: avg7,
              borderColor: options.lineColor,
              backgroundColor: 'rgba(0,0,0,0)',
              borderDash: [6, 4],
              tension: 0,
              fill: false,
              pointRadius: 0,
              spanGaps: false,
              order: 1,
            },
          ],
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          interaction: { mode: 'index', intersect: false },
          scales: {
            y: {
              beginAtZero: true,
              ticks: { color: getChartThemeColors().tick, callback: (v) => options.yFormat(v) },
              grid: { color: getChartThemeColors().grid },
            },
            x: {
              ticks: { color: getChartThemeColors().tick },
              grid: { color: getChartThemeColors().grid },
            },
          },
          plugins: {
            legend: {
              position: 'top',
              labels: {
                color: getChartThemeColors().legend,
                // 기본 범례는 order(1=평균, 2=결제금액/유입량)로 정렬해서 평균이 먼저
                // 나옴 - 대신 데이터셋 정의 순서(막대가 먼저, 평균은 후순위)대로
                // 직접 나열함. order 값 자체는 그대로 둬서(평균선이 막대 위에
                // 그려지는 z-순서는 유지) 시각적으로는 안 바뀜.
                generateLabels: (chart) => chart.data.datasets.map((ds, i) => ({
                  text: ds.label,
                  fillStyle: ds.type === 'line' ? ds.borderColor : ds.backgroundColor,
                  strokeStyle: ds.borderColor || ds.backgroundColor,
                  lineWidth: ds.type === 'line' ? 2 : 0,
                  hidden: !chart.isDatasetVisible(i),
                  datasetIndex: i,
                })),
              },
            },
            tooltip: {
              filter: (ctx) => ctx.raw !== null && ctx.raw !== undefined,
              itemSort: (a, b) => a.datasetIndex - b.datasetIndex,
              callbacks: {
                label: (ctx) => ctx.dataset.label + ': ' + options.yFormat(ctx.parsed.y),
              },
            },
          },
        },
      });
    }

    renderTrendChart('salesPerfChart', {{ sales_trend_json | safe }}, {
      barLabel: '일별 결제금액',
      barColor: 'rgba(59, 78, 203, 0.55)',
      lineColor: '#3b4ecb',
      yFormat: formatCompactWonPlain,
    });

    renderTrendChart('inflowPerfChart', {{ inflow_trend_json | safe }}, {
      barLabel: '일별 유입량 (방문자수)',
      barColor: 'rgba(3, 199, 90, 0.55)',
      lineColor: '#03c75a',
      yFormat: (v) => Math.round(v).toLocaleString() + '명',
    });

    document.getElementById('startDateInput').addEventListener('change', function () {
      const url = new URL(window.location.href);
      url.searchParams.set('start_date', this.value);
      url.searchParams.delete('days');
      window.location.href = url.toString();
    });
    document.getElementById('endDateInput').addEventListener('change', function () {
      const url = new URL(window.location.href);
      url.searchParams.set('end_date', this.value);
      url.searchParams.delete('days');
      window.location.href = url.toString();
    });

  </script>

  <div style="text-align: right; margin-top: 24px;">
    <a href="/admin/update" style="font-size: 12px; color: #bbb; text-decoration: none;">업데이트{% if app_version %} (v{{ app_version }}){% endif %}</a>
    <span style="font-size: 12px; color: #bbb;"> · </span>
    <a href="/logout" style="font-size: 12px; color: #bbb; text-decoration: none;">로그아웃</a>
  </div>
</body>
</html>
"""


def get_period_range(period: str, now: datetime = None):
    """집계 구간과 화면 표기. 호출한 쪽이 now를 넘기면 그 시각을 그대로 써서, 정각을 걸치는 순간에도
    금액·시간 표기·비교 배지가 서로 다른 시각을 기준으로 잡히지 않게 합니다."""
    if now is None:
        now = datetime.now(KST)
    if period == "recent":
        start = now - timedelta(minutes=RECENT_MINUTES)
        end = now
        label = f"최근 {RECENT_MINUTES}분"
    else:  # today - 진행 중인 현재 시간은 제외하고 "정시까지"만 집계
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        end = now.replace(minute=0, second=0, microsecond=0)
        label = f"오늘 ({end.strftime('%H:%M')} 기준)"
    return start.strftime(FMT), end.strftime(FMT), label


COMPETITOR_VISITS_DB_PATH = "competitor_visits.db"


VISITOR_SYNC_MIN_INTERVAL_SECONDS = 30
_visitor_sync_lock = threading.Lock()
_visitor_sync_last_run = 0.0   # time.monotonic() 기준, 마지막으로 실제 동기화를 시도한 시각


def sync_visitor_snapshots():
    """외부 DB 동기화를 최소 30초 간격으로만 실제 실행함 (요청마다 외부 DB를 열고 쓰는 비용 제거).
    - 30초 안에 이미 실행했다면 바로 건너뜀 (이전 동기화 결과가 그대로 쓰임)
    - 다른 스레드가 지금 동기화 중이어도 기다리지 않고 건너뜀 (스레드가 줄줄이 막히지 않게)
    - 동기화에 실패해도 30초 간격은 유지해서, 외부 DB 문제로 매 요청마다 재시도하며 느려지는 일이 없게 함"""
    global _visitor_sync_last_run
    if not _visitor_sync_lock.acquire(blocking=False):
        return
    try:
        now = time.monotonic()
        if _visitor_sync_last_run and now - _visitor_sync_last_run < VISITOR_SYNC_MIN_INTERVAL_SECONDS:
            return
        _visitor_sync_last_run = now
        _sync_visitor_snapshots_impl()
    finally:
        _visitor_sync_lock.release()


def _sync_visitor_snapshots_impl():
    """competitor_visits.db(사용자가 직접 주기적으로 채워넣는 외부 DB)에서
    아직 우리 쪽(orders.db의 visitor_snapshots)에 없는 새 기록만 복사해옴.
    외부 DB 파일이 없으면 조용히 넘어감 (에러 없음).

    이렇게 우리 쪽에 독립적으로 이력을 쌓아두는 이유: competitor_visits.db는
    사용자가 직접 관리하는 파일이라 보존 기간을 저희가 통제할 수 없음 - 비교
    그래프(어제/1주일전) 등을 위해 장기 이력이 필요한데, 외부 파일에만
    의존하면 나중에 그 파일이 정리되거나 초기화됐을 때 이력이 통째로
    사라질 수 있음."""
    if not os.path.exists(COMPETITOR_VISITS_DB_PATH):
        return

    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT MAX(checked_at) FROM visitor_snapshots")
    row = cur.fetchone()
    last_synced = row[0] if row and row[0] else "2000-01-01T00:00:00"

    try:
        ext_conn = sqlite3.connect(COMPETITOR_VISITS_DB_PATH, timeout=5)
        ext_cur = ext_conn.cursor()
        ext_cur.execute(
            "SELECT checked_at, today_visit, total_visit FROM visits WHERE checked_at > ? ORDER BY checked_at ASC",
            (last_synced,),
        )
        new_rows = ext_cur.fetchall()
        ext_conn.close()
    except sqlite3.Error:
        conn.close()
        return

    if new_rows:
        cur.executemany(
            "INSERT OR IGNORE INTO visitor_snapshots (checked_at, today_visit, total_visit) VALUES (?, ?, ?)",
            new_rows,
        )
        conn.commit()
    conn.close()


def get_recent_visitor_stats(window_minutes: int = 30) -> dict:
    """우리 쪽 visitor_snapshots(외부 DB에서 동기화해둔 이력)에서, 가장 최근에 수집이 끝난
    window_minutes분 구간 사이 늘어난 방문자수를 계산.
    (스토어명은 무시 - 지금은 호구다 데이터만 들어온다고 가정. 경쟁사 비교는
    나중에 재설계 예정) 이력이 아직 없으면 None 반환.

    구간은 '지금 시각 기준 30분 전'이 아니라 '가장 최근에 실제로 들어온 기록'과 그 30분 전 기록으로 잡습니다.
    방문자 기록은 정각보다 몇 초~1분쯤 늦게 들어오므로, 지금 시각 기준으로 잡으면 새 기록이 들어오기 직전
    약 1분 동안 시작과 끝이 같은 기록이 되어 '0명'으로 보이기 때문입니다(_settled_visitor_window 참고).
    수집이 오래 끊겼으면(stale) recent_count는 None이고 stale=True 로 알립니다.

    자정을 넘나드는 구간이어도 안전하도록, 매일 리셋되는 today_visit이 아니라
    계속 누적되기만 하는 total_visit의 차이로 증가분을 계산합니다.
    checked_at·today_visit·total_visit 은 항상 가장 최근 기록의 값입니다('오늘 누적 방문자' 카드가 이 값을 씀)."""
    sync_visitor_snapshots()

    conn = get_connection()
    cur = conn.cursor()

    cur.execute("SELECT checked_at, today_visit, total_visit FROM visitor_snapshots ORDER BY checked_at DESC LIMIT 1")
    latest = cur.fetchone()
    if not latest:
        conn.close()
        return None
    latest_checked_at, latest_today, latest_total = latest

    win = _settled_visitor_window(cur, datetime.now(KST).replace(tzinfo=None), window_minutes)
    conn.close()

    recent_count = None
    if win["status"] == "ok":
        recent_count = max(win["end_total"] - win["start_total"], 0)

    return {
        "checked_at": latest_checked_at,
        "recent_count": recent_count,
        "today_visit": latest_today,
        "total_visit": latest_total,
        "stale": win["status"] == "stale",
    }


def get_visitor_snapshot_before(target_dt: datetime) -> dict:
    """target_dt 이전(포함) 가장 최근 visitor_snapshots 기록 하나를 반환.
    없으면 None."""
    conn = get_connection()
    cur = conn.cursor()
    target_str = target_dt.strftime("%Y-%m-%dT%H:%M:%S")
    cur.execute(
        "SELECT checked_at, today_visit, total_visit FROM visitor_snapshots "
        "WHERE checked_at <= ? ORDER BY checked_at DESC LIMIT 1",
        (target_str,),
    )
    row = cur.fetchone()
    conn.close()
    if not row:
        return None
    return {"checked_at": row[0], "today_visit": row[1] or 0, "total_visit": row[2] or 0}


def get_visitor_cumulative_comparison(now: datetime, days_ago: int, label: str) -> dict:
    """'오늘 누적 방문자' 카드용: N일 전 같은 시각까지의 누적 방문자수와 비교.
    _build_comparison(매출 비교 배지용으로 이미 있던 함수)을 그대로 재사용."""
    current = get_visitor_snapshot_before(now)
    if not current:
        return None
    target = get_visitor_snapshot_before(now - timedelta(days=days_ago))
    if not target:
        return None
    return _build_comparison(current["today_visit"], target["today_visit"], label)


def get_visitor_window_comparison(now: datetime, window_minutes: int, days_ago: int, label: str) -> dict:
    """'N분간 방문자수' 카드용: D일 전 같은 칸의 같은 폭(window_minutes) 증가량과 비교.
    '순위 힌트'와 같은 값이 나오도록 같은 계산(get_settled_visitor_comparison)에 맡깁니다."""
    return get_settled_visitor_comparison(now, days_ago, label, window_minutes)


# ---------------------------------------------------------------- 수집이 끝난 30분 구간만으로 하는 방문자 비교 ('30분간 방문자수' 카드와 '순위 힌트'가 함께 씀)
# 방문자 기록은 정각(:00·:30)보다 몇 초~1분쯤 늦게 들어옵니다. 지금 시각 기준으로 "30분 전"을 잡으면, 새 기록이 들어오기 직전
# 약 1분 동안 시작과 끝이 같은 기록이 되어 '0명 / 어제보다 100% 적음'이 되고(어제는 완성된 구간), 순위 하락 멘트까지 잘못 뜹니다.
# 그래서 지금 시각이 아니라 '가장 최근에 실제로 들어온 기록'을 기준으로 앞뒤 구간을 잡고, 어제·1주일 전도 같은 칸을 찾아 비교합니다.
HINT_VISIT_MAX_AGE_MIN = 45     # 가장 최근 방문자 기록이 이보다 오래됐으면(수집이 끊김) 판단하지 않음 - 낡은 값으로 원인을 말하면 오해를 부름
HINT_VISIT_SPAN_TOL_MIN = 5     # 구간 양 끝 기록이 정확히 30분 간격이 아니어도 이 정도까지는 같은 구간으로 봄
HINT_VISIT_CMP_TOL_MIN = 10     # 어제·1주일 전에서 '같은 칸' 기록을 찾을 때 허용하는 어긋남
HINT_VISIT_END_CANDIDATES = 6   # 맨 끝 기록이 손으로 한 번 더 수집한 것처럼 칸이 아닐 때를 위해, 최근 몇 개까지 끝 기록 후보로 봄


def _parse_visit_dt(text):
    try:
        return datetime.strptime(str(text), "%Y-%m-%dT%H:%M:%S")
    except (TypeError, ValueError):
        return None


def _nearest_visitor_snapshot(cur, target, tol_minutes):
    """target(한국 시각, 시간대 없음)에 가장 가까운 방문자 기록 (시각, 누적 방문자). 허용 범위 밖이면 None."""
    lo = (target - timedelta(minutes=tol_minutes)).strftime("%Y-%m-%dT%H:%M:%S")
    hi = (target + timedelta(minutes=tol_minutes)).strftime("%Y-%m-%dT%H:%M:%S")
    cur.execute("SELECT checked_at, total_visit FROM visitor_snapshots WHERE checked_at >= ? AND checked_at <= ?", (lo, hi))
    best = None
    for checked_at, total in cur.fetchall():
        at = _parse_visit_dt(checked_at)
        if at is None:
            continue
        gap = abs((at - target).total_seconds())
        if best is None or gap < best[0]:
            best = (gap, at, total or 0)
    return (best[1], best[2]) if best else None


def _settled_visitor_window(cur, now_naive, window_minutes):
    """가장 최근에 수집이 끝난 window_minutes분 구간. 돌려주는 값은 status 와(ok일 때) 구간 끝 기록의 시각·누적, 시작 기록의 누적.
      ok     : 구간을 찾음
      none   : 방문자 기록이 하나도 없음
      stale  : 가장 최근 기록이 HINT_VISIT_MAX_AGE_MIN분보다 오래됨(수집이 끊김)
      short  : 최근 기록들 중 window_minutes분 전 기록이 있는 것이 없음(구간이 길어져 방문자가 부풀려 보이는 것을 막으려고 계산하지 않음)"""
    cur.execute("SELECT checked_at, total_visit FROM visitor_snapshots ORDER BY checked_at DESC LIMIT ?", (HINT_VISIT_END_CANDIDATES,))
    candidates = cur.fetchall()
    if not candidates:
        return {"status": "none"}
    newest_dt = _parse_visit_dt(candidates[0][0])
    if newest_dt is not None and (now_naive - newest_dt).total_seconds() / 60.0 > HINT_VISIT_MAX_AGE_MIN:
        return {"status": "stale"}                            # 가장 최근 기록부터 낡았으면 수집이 끊긴 것
    for checked_at, end_total in candidates:
        end_dt = _parse_visit_dt(checked_at)
        if end_dt is None:
            continue
        if (now_naive - end_dt).total_seconds() / 60.0 > HINT_VISIT_MAX_AGE_MIN:
            break                                             # 이보다 오래된 후보로는 '최근 30분'을 말할 수 없음
        start = _nearest_visitor_snapshot(cur, end_dt - timedelta(minutes=window_minutes), HINT_VISIT_SPAN_TOL_MIN)
        if not start:
            continue                                          # 이 기록은 칸이 아님(손으로 한 번 더 수집 등) -> 한 칸 앞의 기록으로
        return {"status": "ok", "end_dt": end_dt, "end_total": end_total or 0, "start_total": start[1]}
    return {"status": "short"}


def get_settled_visitor_comparison(now: datetime, days_ago: int, label: str, window_minutes: int = 30) -> dict:
    """가장 최근에 수집이 끝난 window_minutes분 구간의 방문자수를 days_ago일 전 같은 칸과 비교.
    (label·diff·diff_str·pct_str + base·pct) 모양으로 돌려주며, 아래에 해당하면 None(판단 보류):
      - 방문자 기록이 없거나, 가장 최근 기록이 HINT_VISIT_MAX_AGE_MIN분보다 오래됨(수집이 끊김)
      - 그 기록의 window_minutes분 전 기록이 없음
      - 비교일의 같은 칸 기록이 없음"""
    sync_visitor_snapshots()
    now_naive = now.replace(tzinfo=None)
    conn = get_connection()
    try:
        cur = conn.cursor()
        win = _settled_visitor_window(cur, now_naive, window_minutes)
        if win["status"] != "ok":
            return None
        current_value = max(win["end_total"] - win["start_total"], 0)
        t_end = _nearest_visitor_snapshot(cur, win["end_dt"] - timedelta(days=days_ago), HINT_VISIT_CMP_TOL_MIN)
        if not t_end:
            return None
        t_start = _nearest_visitor_snapshot(cur, t_end[0] - timedelta(minutes=window_minutes), HINT_VISIT_SPAN_TOL_MIN)
        if not t_start:
            return None
        target_value = max(t_end[1] - t_start[1], 0)
    finally:
        conn.close()
    comp = _build_comparison(current_value, target_value, label)
    comp["base"] = target_value        # 비교 기준(그날 같은 칸 30분 방문자수)과 증감률 숫자: '순위 힌트' 판단에 씀
    comp["pct"] = round(comp["diff"] / target_value * 100, 1) if target_value > 0 else None
    return comp


def get_hourly_visitor_breakdown(target_date: "date", max_hour: int = 23) -> list:
    """target_date 하루치, 시간대별 방문자 증가량(그 시간대 동안 늘어난 수).
    30분 간격 스냅샷 중 각 시간대의 마지막 관측값을 뽑아서, 그 앞 시간대
    마지막 관측값과의 차이(total_visit 기준, 자정 넘나들어도 안전)로 계산.
    max_hour까지만 반환 (그 이후 시간대는 아직 안 끝났거나 필요 없는 부분이라 제외).

    수집이 자정부터가 아니라 하루 중간(예: 새벽 2시)에 시작된 경우를 위한 보정:
    자정 이전 관측값이 아예 없으면(=그날의 진짜 첫 관측이면), 그 첫 관측 시점의
    today_visit(네이버가 자정부터 그 시점까지 이미 계산해준 값)을 그대로 누적
    시작값으로 사용합니다 - 그냥 None으로 건너뛰면 수집 시작 전 쌓인 방문자가
    누적선에서 통째로 빠져서, 카드에 표시되는 today_visit과 그래프 누적값이
    어긋나게 됩니다.

    우리 쪽 visitor_snapshots에 이력이 아직 없으면 전부 빈 값으로 반환."""
    sync_visitor_snapshots()

    day_start = datetime.combine(target_date, datetime.min.time()).replace(tzinfo=KST)
    day_end = day_start + timedelta(days=1)
    day_start_str = day_start.strftime("%Y-%m-%dT%H:%M:%S")
    day_end_str = day_end.strftime("%Y-%m-%dT%H:%M:%S")

    conn = get_connection()
    cur = conn.cursor()

    # target_date 자정 직전 마지막 관측값 (0시 구간 증가분을 계산할 기준점)
    cur.execute(
        "SELECT total_visit FROM visitor_snapshots WHERE checked_at < ? ORDER BY checked_at DESC LIMIT 1",
        (day_start_str,),
    )
    baseline_row = cur.fetchone()
    prev_value = baseline_row[0] if baseline_row else None
    has_baseline = prev_value is not None  # 자정 이전 기준점이 애초에 있었는지 (없으면 첫 관측에서 보정 필요)

    cur.execute(
        "SELECT checked_at, today_visit, total_visit FROM visitor_snapshots WHERE checked_at >= ? AND checked_at < ? ORDER BY checked_at ASC",
        (day_start_str, day_end_str),
    )
    rows = cur.fetchall()
    conn.close()

    # 각 시간대의 "마지막" 관측값만 남김
    hourly_last = {}
    for checked_at, today_visit, total_visit in rows:
        try:
            dt = datetime.strptime(checked_at, "%Y-%m-%dT%H:%M:%S")
        except ValueError:
            continue
        hourly_last[dt.hour] = (today_visit, total_visit)

    result = []
    cumulative = 0
    for h in range(0, max_hour + 1):
        if h in hourly_last:
            today_visit_val, current_value = hourly_last[h]
            if not has_baseline and prev_value is None:
                # 자정 이전 기준점이 없던 상태에서 만난 '그날의 진짜 첫 관측' ->
                # today_visit(네이버가 이미 계산해준 자정~지금 누적)을 그대로 시작값으로 씀
                visitors = today_visit_val
                cumulative = today_visit_val or 0
            else:
                visitors = None if prev_value is None else max(current_value - prev_value, 0)
                if visitors is not None:
                    cumulative += visitors
            result.append({"hour": h, "visitors": visitors, "cumulative": cumulative})
            prev_value = current_value
        else:
            result.append({"hour": h, "visitors": None, "cumulative": cumulative})

    return result


def get_cancel_details(start_iso: str, end_iso: str) -> list:
    """취소 상세 내역 (결제일 기준 - 환불 금액 카드의 '취소' 집계와 동일한 조건).
    주문일/환불일/사유/금액을 반환."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT product_name, payment_date, cancel_completed_date, cancel_reason, {ADJUSTED_AMOUNT_SQL}
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status = 'CANCELED'
        ORDER BY cancel_completed_date DESC
        """,
        (start_iso, end_iso),
    )
    rows = cur.fetchall()
    conn.close()
    return [
        {
            "product_name": name,
            "order_date": order_date,
            "refund_date": refund_date,
            "reason": _translate_reason(reason),
            "amount": amount or 0,
        }
        for name, order_date, refund_date, reason, amount in rows
    ]


def get_return_details(start_iso: str, end_iso: str) -> list:
    """반품완료 상세 내역 (last_changed_date 기준 - 환불 금액 카드의 '반품완료' 집계와
    동일한 조건, 원 주문일은 이 구간 밖이어도 포함됨). 주문일/환불일/사유/금액을 반환."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT product_name, payment_date, return_completed_date, return_reason, {ADJUSTED_AMOUNT_SQL}
        FROM product_orders
        WHERE last_changed_date >= ? AND last_changed_date < ? AND product_order_status = 'RETURNED'
        ORDER BY return_completed_date DESC
        """,
        (start_iso, end_iso),
    )
    rows = cur.fetchall()
    conn.close()
    return [
        {
            "product_name": name,
            "order_date": order_date,
            "refund_date": refund_date,
            "reason": _translate_reason(reason),
            "amount": amount or 0,
        }
        for name, order_date, refund_date, reason, amount in rows
    ]


def get_period_summary(start_iso: str, end_iso: str) -> dict:
    conn = get_connection()
    cur = conn.cursor()

    cur.execute(
        f"""
        SELECT COUNT(*), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        """,
        (start_iso, end_iso),
    )
    total_count, total_gross = cur.fetchone()

    cur.execute(
        f"""
        SELECT COUNT(*), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status = 'CANCELED'
        """,
        (start_iso, end_iso),
    )
    cancel_count, cancel_amount = cur.fetchone()

    cur.execute(
        f"""
        SELECT COUNT(*), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE last_changed_date >= ? AND last_changed_date < ? AND product_order_status = 'RETURNED'
        """,
        (start_iso, end_iso),
    )
    return_count, return_amount = cur.fetchone()

    # "취소/반품 반영 매출" 참고값: remain_payment_amount(취소 반영)에서
    # 이 기간에 반품완료 처리된 금액(return_amount, last_changed_date 기준)까지 추가로
    # 차감해서, 취소뿐 아니라 반품까지 반영한 값으로 보정합니다.
    cur.execute(
        """
        SELECT COALESCE(SUM(remain_payment_amount), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        """,
        (start_iso, end_iso),
    )
    (net_amount,) = cur.fetchone()
    net_amount_with_returns = net_amount - return_amount

    cur.execute(
        f"""
        SELECT product_name, quantity, {ADJUSTED_AMOUNT_SQL}, product_order_status, {STATUS_LABEL_CASE},
               REPLACE(substr(payment_date, 1, 19), 'T', ' ') AS payment_date_display
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        ORDER BY payment_date DESC
        LIMIT 20
        """,
        (start_iso, end_iso),
    )
    recent_orders = cur.fetchall()

    cur.execute(
        "SELECT REPLACE(substr(MAX(finished_at), 1, 19), 'T', ' ') FROM sync_log WHERE status = 'SUCCESS'"
    )
    last_sync_row = cur.fetchone()
    last_sync = last_sync_row[0] if last_sync_row and last_sync_row[0] else "아직 동기화 이력 없음"

    conn.close()

    return {
        "total_count": total_count,
        "total_gross": total_gross,
        "cancel_count": cancel_count,
        "cancel_amount": cancel_amount,
        "return_count": return_count,
        "return_amount": return_amount,
        "net_amount": net_amount,
        "net_amount_with_returns": net_amount_with_returns,
        "recent_orders": recent_orders,
        "last_sync": last_sync,
    }


def get_hourly_breakdown(start_iso: str, end_iso: str, max_hour: int, status_filter: str = None) -> list:
    """start_iso~end_iso 구간을 1시간 단위로 잘라서 매출을 반환.
    max_hour까지만 채우므로, 오늘/비교일 그래프를 같은 시각 범위로 맞출 때 씁니다.
    status_filter를 주면 해당 상태(예: CANCELED)만 집계 (취소금액 시간대별 그래프에 사용)."""
    conn = get_connection()
    cur = conn.cursor()
    if status_filter:
        cur.execute(
            f"""
            SELECT CAST(substr(payment_date, 12, 2) AS INTEGER) AS hr,
                   COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
            FROM product_orders
            WHERE payment_date >= ? AND payment_date < ? AND product_order_status = ?
            GROUP BY hr
            """,
            (start_iso, end_iso, status_filter),
        )
    else:
        cur.execute(
            f"""
            SELECT CAST(substr(payment_date, 12, 2) AS INTEGER) AS hr,
                   COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
            FROM product_orders
            WHERE payment_date >= ? AND payment_date < ?
            GROUP BY hr
            """,
            (start_iso, end_iso),
        )
    rows = {hr: rev for hr, rev in cur.fetchall()}
    conn.close()

    hourly = []
    cumulative = 0
    for h in range(0, max_hour + 1):
        rev = rows.get(h, 0)
        cumulative += rev
        hourly.append({"hour": h, "revenue": rev, "cumulative": cumulative})
    return hourly


def get_hourly_breakdown_cancel_return(start_iso: str, end_iso: str, max_hour: int) -> list:
    """시간대별 '취소+반품' 통합 집계 (그래프의 취소/반품 계열용).
    - 취소: payment_date의 시간대 기준 (결제된 시각)
    - 반품완료: last_changed_date(반품완료로 전환된 시각)의 시간대 기준
    서로 다른 날짜컬럼 기준으로 각각 집계한 뒤 시간대별로 합산합니다."""
    conn = get_connection()
    cur = conn.cursor()

    cur.execute(
        f"""
        SELECT CAST(substr(payment_date, 12, 2) AS INTEGER) AS hr,
               COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status = 'CANCELED'
        GROUP BY hr
        """,
        (start_iso, end_iso),
    )
    cancel_rows = {hr: rev for hr, rev in cur.fetchall()}

    cur.execute(
        f"""
        SELECT CAST(substr(last_changed_date, 12, 2) AS INTEGER) AS hr,
               COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE last_changed_date >= ? AND last_changed_date < ? AND product_order_status = 'RETURNED'
        GROUP BY hr
        """,
        (start_iso, end_iso),
    )
    return_rows = {hr: rev for hr, rev in cur.fetchall()}
    conn.close()

    hourly = []
    cumulative = 0
    for h in range(0, max_hour + 1):
        rev = cancel_rows.get(h, 0) + return_rows.get(h, 0)
        cumulative += rev
        hourly.append({"hour": h, "revenue": rev, "cumulative": cumulative})
    return hourly


def get_minute_breakdown(start_dt: datetime, end_dt: datetime) -> list:
    """start_dt~end_dt 구간을 1분 단위로 잘라서 분당 매출을 반환 (최근 30분 그래프용)"""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT substr(payment_date, 12, 5) AS minute_key,
               COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        GROUP BY minute_key
        """,
        (start_dt.strftime(FMT), end_dt.strftime(FMT)),
    )
    rows = {mk: rev for mk, rev in cur.fetchall()}
    conn.close()

    cursor_dt = start_dt.replace(second=0, microsecond=0)
    total_minutes = int((end_dt - cursor_dt).total_seconds() // 60) + 1

    minutes = []
    for i in range(total_minutes):
        t = cursor_dt + timedelta(minutes=i)
        if t > end_dt:
            break
        key = t.strftime("%H:%M")
        minutes.append({"minute": key, "revenue": rows.get(key, 0)})
    return minutes


def get_category_breakdown(start_iso: str, end_iso: str) -> list:
    """카테고리(키워드 추정) 기준 매출 집계. 반환 구조가 get_top_products와
    동일해서 같은 차트 렌더 함수를 재사용합니다."""
    conn = get_connection()
    cur = conn.cursor()
    case_sql = _category_case_sql()
    cur.execute(
        f"""
        SELECT {case_sql} AS category, COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        GROUP BY category
        ORDER BY revenue DESC
        """,
        (start_iso, end_iso),
    )
    rows = cur.fetchall()
    conn.close()
    return [{"name": name, "revenue": rev} for name, rev in rows]


def get_top_models(start_iso: str, end_iso: str, limit: int = 10) -> list:
    """구간 내 매출 기준 상위 N개 기종(적용모델, standardPurchaseOptions 기반 - 정확한 구조화 데이터).
    반환 구조가 get_top_products와 동일해서 같은 차트 렌더 함수를 재사용합니다."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT COALESCE(model_name, '(모델 미지정)'), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        GROUP BY model_name
        ORDER BY revenue DESC
        LIMIT ?
        """,
        (start_iso, end_iso, limit),
    )
    rows = cur.fetchall()
    conn.close()
    return [{"name": name, "revenue": rev} for name, rev in rows]


def get_new_vs_returning(start_iso: str, end_iso: str) -> dict:
    """이 기간에 결제한 고객들을, DB 전체 이력 기준으로 신규/재구매로 분류.
    - '신규' = 이 고객의 가장 이른 결제일이 이 기간 시작 이후 (= 우리 DB에서 이번이 처음 결제)
    - '재구매' = 이 기간 이전에도 결제 이력이 있음
    주의: 우리가 수집을 시작한 시점 이전의 과거 구매 이력은 알 수 없어서,
    실제로는 재구매 고객인데 '신규'로 잡힐 수 있습니다 (DB 축적 기간이 짧을수록 오차가 큼)."""
    conn = get_connection()
    cur = conn.cursor()

    # 고객 수 기준
    cur.execute(
        """
        WITH period_customers AS (
            SELECT DISTINCT orderer_hash
            FROM product_orders
            WHERE payment_date >= ? AND payment_date < ? AND orderer_hash IS NOT NULL
        ),
        first_seen AS (
            SELECT orderer_hash, MIN(payment_date) AS first_date
            FROM product_orders
            WHERE orderer_hash IN (SELECT orderer_hash FROM period_customers)
            GROUP BY orderer_hash
        )
        SELECT
            SUM(CASE WHEN first_date >= ? THEN 1 ELSE 0 END),
            SUM(CASE WHEN first_date < ? THEN 1 ELSE 0 END)
        FROM first_seen
        """,
        (start_iso, end_iso, start_iso, start_iso),
    )
    new_count, returning_count = cur.fetchone()
    new_count = new_count or 0
    returning_count = returning_count or 0

    # 매출액 기준 (재구매 고객이 매출에서 차지하는 비중 - 고객수 비율과 다를 수 있음)
    cur.execute(
        f"""
        WITH period_customers AS (
            SELECT DISTINCT orderer_hash
            FROM product_orders
            WHERE payment_date >= ? AND payment_date < ? AND orderer_hash IS NOT NULL
        ),
        first_seen AS (
            SELECT orderer_hash, MIN(payment_date) AS first_date
            FROM product_orders
            WHERE orderer_hash IN (SELECT orderer_hash FROM period_customers)
            GROUP BY orderer_hash
        ),
        period_revenue AS (
            SELECT orderer_hash, SUM({ADJUSTED_AMOUNT_SQL}) AS revenue
            FROM product_orders
            WHERE payment_date >= ? AND payment_date < ? AND orderer_hash IS NOT NULL
            GROUP BY orderer_hash
        )
        SELECT
            SUM(CASE WHEN fs.first_date >= ? THEN pr.revenue ELSE 0 END),
            SUM(CASE WHEN fs.first_date < ? THEN pr.revenue ELSE 0 END)
        FROM period_revenue pr
        JOIN first_seen fs ON pr.orderer_hash = fs.orderer_hash
        """,
        (start_iso, end_iso, start_iso, end_iso, start_iso, start_iso),
    )
    new_revenue, returning_revenue = cur.fetchone()
    new_revenue = new_revenue or 0
    returning_revenue = returning_revenue or 0

    conn.close()

    total_count = new_count + returning_count
    total_revenue = new_revenue + returning_revenue

    return {
        "new_count": new_count,
        "returning_count": returning_count,
        "new_count_pct": round(new_count / total_count * 100, 1) if total_count else 0,
        "returning_count_pct": round(returning_count / total_count * 100, 1) if total_count else 0,
        "new_revenue": new_revenue,
        "returning_revenue": returning_revenue,
        "new_revenue_pct": round(new_revenue / total_revenue * 100, 1) if total_revenue else 0,
        "returning_revenue_pct": round(returning_revenue / total_revenue * 100, 1) if total_revenue else 0,
    }


# ---- 상품명 요약(그래프 라벨용): 긴 상품명에서 '케이스 종류+수량'과 '기종'만 뽑음 ----
_MODEL_WORD_RE = re.compile(r"(아이폰|갤럭시|아이패드|갤탭)")


def summarize_product_name(name):
    """긴 상품명 -> (종류, 기종) 두 줄 라벨. 예) '1+1 방탄 범퍼 젤리케이스 투명, 갤럭시Z 플립7 지플립7' -> ('방탄범퍼1+1', 'Z플립7').
    알아보지 못하는 이름(액세서리 등)은 None을 돌려줘서 화면이 원래 이름을 그대로 쓰게 합니다. 틀리게 줄이는 것보다 안 줄이는 쪽이 안전합니다."""
    if not isinstance(name, str):
        return None
    s = " ".join(name.split())
    if not s:
        return None
    left, right = (s.rsplit(", ", 1) if ", " in s else (s, ""))
    qty = None
    m = re.fullmatch(r"(\d+)\s*매\s*입?", right)
    if m:
        qty, right = m.group(1) + "매", ""
    elif re.fullmatch(r"\d+\s*개\s*입?", right):
        return None                                     # '20개입' 같은 낱개 상품은 요약하지 않음
    template, model_raw = left, right
    if not model_raw:                                   # 기종이 상품명 안에 들어 있는 경우(강화유리·아이폰 전용 케이스)
        mm = _MODEL_WORD_RE.search(left)
        if mm:
            template, model_raw = left[:mm.start()], left[mm.start():]
    elif not _MODEL_WORD_RE.search(model_raw):
        return None                                     # 쉼표 뒤가 기종이 아니면 건드리지 않음
    t = template.replace(" ", "")
    hinge = "힌지보호" in t
    # --- 종류 ---
    if "강화유리" in t or "우레탄" in t:
        core = "우레탄필름" if "우레탄" in t else ("외부액정 강화유리" if "외부액정" in t else "강화유리")
        if qty is None:
            mq = re.search(r"(\d+)매", t)
            qty = (mq.group(1) + "매") if mq else None
        kind = core + (qty or "")
    else:
        if "방탄" in t and "범퍼" in t:
            core = "맥세이프 방탄범퍼" if "맥세이프" in t else "방탄범퍼"
        elif "리얼슬림" in t:
            core = "리얼슬림"
        elif "카드" in t:
            core = "카드수납 젤리"
        elif "슬림" in t and "젤리" in t:
            core = "슬림젤리"
        elif "슬림" in t and "하드" in t:
            core = "생폰 슬림하드" if "생폰" in t else "슬림하드"
        elif "젤리" in t:
            core = "젤리"
        elif "맥세이프" in t and "케이스" in t:
            core = "맥세이프 케이스"
        else:
            return None
        prefix = ""
        if core in ("방탄범퍼", "맥세이프 방탄범퍼") and "렌즈" in t:
            prefix = "렌즈보호 "
        elif core == "슬림젤리" and "풀커버" in t:
            prefix = "풀커버 "
        elif core == "맥세이프 케이스":
            mb = re.search(r"2배자[력석]", t)
            prefix = (mb.group(0) + " ") if mb else ""
        kind = prefix + core + ("1+1" if "1+1" in t else "")
    # --- 기종 ---
    extras = []
    mdl = model_raw
    if mdl and "(외부액정)" in mdl and kind.startswith("강화유리"):
        kind = "외부액정 " + kind                           # '… 폴드8 (외부액정)' 처럼 기종 쪽에 적힌 경우
        mdl = mdl.replace("(외부액정)", " ")
    if mdl:
        if re.match(r"^\(렌즈개방\s*일반형\)", mdl):
            mdl = re.sub(r"^\(렌즈개방\s*일반형\)\s*", "", mdl)
            extras.append("렌즈개방")
        if "힌지보호" in mdl:
            mdl = re.sub(r"\(?힌지보호형?\)?", " ", mdl)
            hinge = True
        mdl = re.sub(r"\s*지(?:폴드|플립)\S*", "", mdl)      # 'Z 폴드7 지폴드7'의 뒤쪽 별칭
        mdl = re.sub(r"^갤럭시\s*Z\s*", "Z", mdl)             # '갤럭시Z 플립7' -> 'Z플립7'
        mdl = " ".join(mdl.split())
        if not mdl:
            return None
    else:
        mdl = "기종 선택" if "케이스선택기종" in t or "선택기종" in t else ""
    if hinge:
        extras.append("힌지보호")
    model = (mdl + (" " + " ".join(extras) if extras else "")).strip()
    return kind, model


def attach_short_names(items):
    """상품 그래프 항목마다 짧은 라벨 'short': [종류, 기종]을 붙임(그래프 왼쪽 글자가 잘리지 않게). 원래 이름 'name'은 그대로 둡니다(툴팁용).
    요약하지 못했거나, 같은 그래프 안에서 서로 다른 상품이 똑같은 요약이 되면 요약을 붙이지 않아 원래 이름이 쓰입니다(헷갈리지 않게)."""
    shorts = []
    for it in items:
        r = summarize_product_name(it.get("name")) if it.get("name") != "기타" else None
        shorts.append(r)
    count = {}
    for r in shorts:
        if r is not None:
            count[r] = count.get(r, 0) + 1
    for it, r in zip(items, shorts):
        if r is not None and count[r] == 1:
            it["short"] = [x for x in r if x]
    return items


def get_top_products(start_iso: str, end_iso: str, limit: int = 10) -> list:
    """구간 내 매출 기준 상위 N개 상품 (상품명 기준 그룹핑)"""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT product_name, COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        GROUP BY product_name
        ORDER BY revenue DESC
        LIMIT ?
        """,
        (start_iso, end_iso, limit),
    )
    rows = cur.fetchall()
    conn.close()
    return attach_short_names([{"name": name, "revenue": rev} for name, rev in rows])


def get_top_inflow_paths(start_iso: str, end_iso: str, limit: int = 10) -> list:
    """구간 내 매출 기준 상위 N개 유입경로 (inflow_path 기준 그룹핑)
    반환 구조가 get_top_products와 동일해서 같은 차트 렌더 함수를 재사용합니다."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT COALESCE(inflow_path, '(알 수 없음)'), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        GROUP BY inflow_path
        ORDER BY revenue DESC
        LIMIT ?
        """,
        (start_iso, end_iso, limit),
    )
    rows = cur.fetchall()
    conn.close()
    return [{"name": name, "revenue": rev} for name, rev in rows]


def get_top_grouped_with_compare(
    group_expr: str, start_iso: str, end_iso: str, compare_start_iso: str, compare_end_iso: str,
    limit: int = 10, others_label: str = "기타"
) -> list:
    """오늘 기준 상위 limit개 + '기타'(나머지 합계)로 묶고, 비교일도 같은 항목
    기준(오늘 top N에 해당하는 이름들)으로 나란히 반환. 비교일의 '기타'는
    비교일 전체 매출에서 비교일의 top N 해당분을 뺀 나머지 전부입니다
    (비교일 자체의 상위 항목이 오늘과 다르더라도, 항상 '오늘 기준 TOP N'을
    기준으로 비교하는 방식 - 그래야 두 막대 세트가 같은 항목을 가리킴).
    group_expr: SQL 그룹핑 표현식 (예: 'product_name', "COALESCE(inflow_path, '(알 수 없음)')")"""
    conn = get_connection()
    cur = conn.cursor()

    cur.execute(
        f"""
        SELECT {group_expr} AS grp, COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        GROUP BY grp
        ORDER BY revenue DESC
        """,
        (start_iso, end_iso),
    )
    all_today = cur.fetchall()

    top_rows = all_today[:limit]
    others_today = sum(rev for _, rev in all_today[limit:])
    top_names = [name for name, _ in top_rows]

    compare_map = {}
    if top_names:
        placeholders = ",".join("?" * len(top_names))
        cur.execute(
            f"""
            SELECT {group_expr} AS grp, COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
            FROM product_orders
            WHERE payment_date >= ? AND payment_date < ? AND {group_expr} IN ({placeholders})
            GROUP BY grp
            """,
            (compare_start_iso, compare_end_iso, *top_names),
        )
        compare_map = dict(cur.fetchall())

    cur.execute(
        f"""
        SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        """,
        (compare_start_iso, compare_end_iso),
    )
    (compare_total,) = cur.fetchone()
    conn.close()

    compare_top_sum = sum(compare_map.get(name, 0) for name in top_names)
    others_compare = max((compare_total or 0) - compare_top_sum, 0)

    items = [
        {"name": name, "today_revenue": rev, "compare_revenue": compare_map.get(name, 0)}
        for name, rev in top_rows
    ]
    items.append({"name": others_label, "today_revenue": others_today, "compare_revenue": others_compare})
    if group_expr == "product_name":
        attach_short_names(items)
    return items


def get_category_breakdown_with_compare(
    start_iso: str, end_iso: str, compare_start_iso: str, compare_end_iso: str
) -> list:
    """카테고리는 항목 수가 적은 고정된 소수 종류라 TOP-N/기타 자르기 없이,
    오늘과 비교일에 등장한 카테고리 전체(합집합)를 나란히 반환."""
    conn = get_connection()
    cur = conn.cursor()
    case_sql = _category_case_sql()

    cur.execute(
        f"""
        SELECT {case_sql} AS category, COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders WHERE payment_date >= ? AND payment_date < ? GROUP BY category
        """,
        (start_iso, end_iso),
    )
    today_map = dict(cur.fetchall())

    cur.execute(
        f"""
        SELECT {case_sql} AS category, COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders WHERE payment_date >= ? AND payment_date < ? GROUP BY category
        """,
        (compare_start_iso, compare_end_iso),
    )
    compare_map = dict(cur.fetchall())
    conn.close()

    all_names = set(today_map) | set(compare_map)
    items = [
        {"name": name, "today_revenue": today_map.get(name, 0), "compare_revenue": compare_map.get(name, 0)}
        for name in all_names
    ]
    items.sort(key=lambda x: x["today_revenue"], reverse=True)
    return items


def get_amount_for_range(start_dt: datetime, end_dt: datetime) -> int:
    """임의의 시각 구간(start_dt~end_dt)의 매출 합계"""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) FROM product_orders WHERE payment_date >= ? AND payment_date < ?",
        (start_dt.strftime(FMT), end_dt.strftime(FMT)),
    )
    (total,) = cur.fetchone()
    conn.close()
    return total


def _build_comparison(current_value: int, target_value: int, label: str) -> dict:
    diff = current_value - target_value
    diff_str = "{:+,}".format(diff)
    if target_value > 0:
        pct_str = "{:+.1f}%".format(diff / target_value * 100)
    else:
        pct_str = "비교 불가"
    return {"label": label, "diff": diff, "diff_str": diff_str, "pct_str": pct_str}


def get_realtime_comparison(now: datetime, current_total: int, days_ago: int, label: str) -> dict:
    """'현재 시점 누적 총매출' 카드용: 선택된 비교대상(어제 또는 1주일 전)의 같은 시각까지 누적과 비교"""
    target_now = now - timedelta(days=days_ago)
    target_start = target_now.replace(hour=0, minute=0, second=0, microsecond=0)
    target_value = get_amount_for_range(target_start, target_now)
    return _build_comparison(current_total, target_value, label)


def get_current_hour_comparison(now: datetime, current_total: int, days_ago: int, label: str) -> dict:
    """'이번 시간대 누적 매출' 카드용: 선택된 비교대상의 같은 시간대(같은 분까지)와 비교"""
    hour_start = now.replace(minute=0, second=0, microsecond=0)
    target_hour_start = hour_start - timedelta(days=days_ago)
    target_now = now - timedelta(days=days_ago)
    target_value = get_amount_for_range(target_hour_start, target_now)
    return _build_comparison(current_total, target_value, label)


def get_realtime_today_total(now: datetime) -> int:
    """오늘 00:00부터 '지금 이 순간'까지의 누적 총매출 (정시로 자르지 않은 진짜 실시간 값)"""
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) FROM product_orders WHERE payment_date >= ? AND payment_date < ?",
        (today_start.strftime(FMT), now.strftime(FMT)),
    )
    (total,) = cur.fetchone()
    conn.close()
    return total


def get_current_hour_total(now: datetime) -> dict:
    """이번 시간대(예: 8:00~지금)의 누적 매출"""
    hour_start = now.replace(minute=0, second=0, microsecond=0)
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) FROM product_orders WHERE payment_date >= ? AND payment_date < ?",
        (hour_start.strftime(FMT), now.strftime(FMT)),
    )
    (total,) = cur.fetchone()
    conn.close()
    label = f"{hour_start.hour}:00 ~ {now.hour}:{now.minute:02d}"
    return {"total": total, "label": label}


def previous_business_day(d: date) -> date:
    """d(날짜)로부터 하루씩 거슬러 올라가 가장 가까운 이전 영업일(주말 제외)을 반환.
    주의: 공휴일은 반영하지 않음(주말만 제외) - 공휴일 다음날은 실제와 며칠 차이날 수 있음."""
    prev = d - timedelta(days=1)
    while prev.weekday() >= 5:  # 5=토요일, 6=일요일
        prev -= timedelta(days=1)
    return prev


def get_settlement_estimate(target_date: date) -> dict:
    """target_date(정산 예정일)에 정산될 것으로 추정되는 금액.
    빠른정산 기준: 집화(발송)처리일 + 1영업일 = 정산일
    -> target_date의 '기준 집화일'은 target_date 바로 이전 영업일.
    (공휴일은 미반영이라 실제 네이버 정산액과 다를 수 있는 추정치입니다)"""
    pickup_day = previous_business_day(target_date)
    day_start_str = pickup_day.strftime("%Y-%m-%d") + "T00:00:00.000+09:00"
    day_end_str = (pickup_day + timedelta(days=1)).strftime("%Y-%m-%d") + "T00:00:00.000+09:00"

    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(expected_settlement_amount), 0)
        FROM product_orders
        WHERE pickup_date >= ? AND pickup_date < ?
          AND product_order_status NOT IN ('CANCELED', 'RETURNED')
        """,
        (day_start_str, day_end_str),
    )
    count, amount = cur.fetchone()
    conn.close()

    return {
        "pickup_day": pickup_day,
        "pickup_day_label": f"{pickup_day.month}/{pickup_day.day}",
        "settle_day_label": f"{target_date.month}/{target_date.day}",
        "count": count,
        "amount": amount,
    }


def get_real_settlement_info():
    """settlements 테이블에서 아직 완료되지 않은(=예정) 가장 가까운 정산 건을 가져옴.
    settlement_sync.py가 sync_orders.py 주기로 채워주는 실제 네이버 정산API 데이터라
    추정치가 아니라 네이버가 직접 계산한 정확한 금액입니다."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT settle_expect_date, settle_amount, settle_basis_start_date, settle_basis_end_date,
               pay_settle_amount, commission_settle_amount, benefit_settle_amount, return_care_settle_amount
        FROM settlements
        WHERE settle_complete_date IS NULL
        ORDER BY settle_expect_date ASC
        LIMIT 1
        """
    )
    row = cur.fetchone()
    conn.close()

    if not row:
        return None

    (expect_date, amount, basis_start, basis_end,
     pay_settle_amount, commission, benefit, return_care) = row
    try:
        d = datetime.strptime(expect_date, "%Y-%m-%d")
        label = f"{d.month}/{d.day}"
    except ValueError:
        label = expect_date

    return {
        "settle_day_label": label,
        "amount": amount or 0,
        "basis_start": basis_start,
        "basis_end": basis_end,
        "pay_settle_amount": pay_settle_amount or 0,
        "commission": commission or 0,
        "benefit": benefit or 0,
        "return_care": return_care or 0,
    }


def get_completed_settlement_for_date(date_str: str):
    """지정한 날짜(date_str, YYYY-MM-DD)에 실제 정산 완료(settle_complete_date=date_str)
    처리된 건이 있으면 금액과 세부 내역(기준금액/수수료/쿠폰할인/반품안심케어)을 반환.
    없으면 None (해당 날짜에 정산이 완료되지 않았거나, 정산 처리일이 아님 - 주말 등)."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT settle_amount, pay_settle_amount, commission_settle_amount,
               benefit_settle_amount, return_care_settle_amount
        FROM settlements WHERE settle_complete_date = ?
        """,
        (date_str,),
    )
    row = cur.fetchone()
    conn.close()

    if not row:
        return None

    amount, pay_settle_amount, commission, benefit, return_care = row
    return {
        "amount": amount or 0,
        "pay_settle_amount": pay_settle_amount or 0,
        "commission": commission or 0,
        "benefit": benefit or 0,
        "return_care": return_care or 0,
    }


SETTLE_CUTOFF_HOUR = 17
SETTLE_CUTOFF_MINUTE = 30  # 배송마감시간 (호구다 기준)


def get_business_day_after(target_date: "date"):
    """target_date(어제)가 속한 정산 배치(기준시작~기준종료 구간 안에 target_date가 있는 것)를
    찾아서, 그 배치의 정산예정일(settle_expect_date)을 반환.
    (네이버가 이미 계산해둔 영업일 판단을 그대로 재사용 - 어제가 금요일이면
    주말을 낀 배치의 정산예정일이 월요일로 잡혀있으므로, 저희가 따로 공휴일
    캘린더를 관리할 필요가 없음)
    못 찾으면 None (그 경우 호출부에서 캘린더상 오늘로 대체)."""
    target_str = target_date.strftime("%Y-%m-%d")
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT settle_expect_date FROM settlements
        WHERE settle_basis_start_date <= ? AND settle_basis_end_date >= ?
        ORDER BY settle_expect_date DESC LIMIT 1
        """,
        (target_str, target_str),
    )
    row = cur.fetchone()
    conn.close()
    return row[0] if row else None


def get_window_revenue_for_anchor(anchor_date: "date") -> dict:
    """anchor_date 17:31 부터, anchor_date가 속한 정산 배치의 정산예정일 17:30까지의
    기준금액을 계산. (오늘이 휴일이면 자동으로 다음 영업일까지 구간이 넓어짐 - 예:
    anchor_date가 금요일이면 끝점은 월요일이 됨, 주말을 통째로 흡수)
    정산 데이터로 끝점을 못 찾으면(데이터가 아직 없는 경우 등) anchor_date+1일로 대체.

    기준금액 = 총매출 - 환불금액(취소+반품완료)
    - 총매출: 이 구간에 결제된 전체 금액 (상태 무관)
    - 취소: 이 구간에 결제되고 현재 취소 상태인 것 (결제일 기준)
    - 반품완료: 이 구간에 반품완료 처리된 것 (last_changed_date 기준, 원 결제일은 무관)"""
    window_start = datetime.combine(anchor_date, datetime.min.time()).replace(
        hour=SETTLE_CUTOFF_HOUR, minute=SETTLE_CUTOFF_MINUTE + 1, tzinfo=KST
    )

    expect_date_str = get_business_day_after(anchor_date)
    if expect_date_str:
        try:
            end_ref_date = datetime.strptime(expect_date_str, "%Y-%m-%d").date()
        except ValueError:
            end_ref_date = anchor_date + timedelta(days=1)
    else:
        end_ref_date = anchor_date + timedelta(days=1)  # 정산 데이터로 못 찾으면 그냥 다음날로 대체

    window_end = datetime.combine(end_ref_date, datetime.min.time()).replace(
        hour=SETTLE_CUTOFF_HOUR, minute=SETTLE_CUTOFF_MINUTE, tzinfo=KST
    )

    window_start_str = window_start.strftime(FMT)
    window_end_str = window_end.strftime(FMT)

    conn = get_connection()
    cur = conn.cursor()

    # 총매출: 이 구간에 결제된 전체 금액 (상태 무관)
    cur.execute(
        "SELECT COUNT(*), COALESCE(SUM(total_payment_amount), 0) FROM product_orders "
        "WHERE payment_date >= ? AND payment_date < ?",
        (window_start_str, window_end_str),
    )
    count, gross = cur.fetchone()

    # 취소: 이 구간에 결제되고 현재 취소 상태인 것 (결제일 기준)
    cur.execute(
        "SELECT COALESCE(SUM(total_payment_amount), 0) FROM product_orders "
        "WHERE payment_date >= ? AND payment_date < ? AND product_order_status = 'CANCELED'",
        (window_start_str, window_end_str),
    )
    (cancel_amount,) = cur.fetchone()

    # 반품완료: 이 구간에 반품완료 처리된 것 (last_changed_date 기준, 원 결제일은 구간 밖이어도 포함)
    cur.execute(
        "SELECT COALESCE(SUM(total_payment_amount), 0) FROM product_orders "
        "WHERE last_changed_date >= ? AND last_changed_date < ? AND product_order_status = 'RETURNED'",
        (window_start_str, window_end_str),
    )
    (return_amount,) = cur.fetchone()

    conn.close()

    refund_amount = (cancel_amount or 0) + (return_amount or 0)
    revenue = (gross or 0) - refund_amount

    return {
        "window_start_label": f"{window_start.month}/{window_start.day} {window_start.strftime('%H:%M')}",
        "window_end_label": f"{window_end.month}/{window_end.day} {window_end.strftime('%H:%M')}",
        "gross": gross or 0,
        "refund_amount": refund_amount,
        "revenue": revenue or 0,
        "count": count or 0,
    }


def get_last_known_basis_ends() -> tuple:
    """settlements 테이블에 기록된 정산 배치 중, '이 페이지 기준 17:30 마감을
    실제로 지난' 가장 최근 두 개의 기준종료일을 반환 (정산예정일 기준 최신순).
    시작점 계산에 씀 - 캘린더상 '어제'를 그냥 쓰면, 어제가 이미 그 전 배치(예:
    주말이 낀 금요일 배치)에 흡수된 날일 때 배치 중간을 잘라버리는 문제가
    생겨서, 실제 배치 경계를 그대로 이어받는 방식으로 계산합니다.

    '완료(settle_complete_date)' 여부가 아니라 '17:30 마감을 지났는지'로
    판단합니다 - 네이버 내부 완료 처리가 이 페이지의 17:30 마감 기준보다
    더 일찍 일어날 수 있어서(예: 오늘 배치가 아직 17:30 전인데 오전 중에
    이미 완료 처리됨), 완료 여부만 보면 아직 진행 중인 구간을 '이미 지나간
    배치'로 착각해 다음 앵커를 미래 날짜로 잘못 계산하는 문제가 생깁니다.
    데이터가 없으면 (None, None)."""
    now = datetime.now(KST)
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT settle_basis_end_date, settle_expect_date FROM settlements "
        "WHERE settle_basis_end_date IS NOT NULL AND settle_expect_date IS NOT NULL "
        "ORDER BY settle_expect_date DESC LIMIT 10"
    )
    rows = cur.fetchall()
    conn.close()

    dates = []
    for basis_end_str, expect_date_str in rows:
        try:
            expect_date = datetime.strptime(expect_date_str, "%Y-%m-%d").date()
        except ValueError:
            continue
        expect_cutoff = datetime.combine(expect_date, datetime.min.time()).replace(
            hour=17, minute=30, tzinfo=KST
        )
        if now < expect_cutoff:
            continue  # 이 배치의 17:30 마감이 아직 안 지났으면, 아직 '진행 중'인 구간이라 제외
        try:
            dates.append(datetime.strptime(basis_end_str, "%Y-%m-%d").date())
        except ValueError:
            continue
        if len(dates) >= 2:
            break

    while len(dates) < 2:
        dates.append(None)
    return dates[0], dates[1]


def get_fixed_window_revenue() -> dict:
    """'직전 배치 종료일+1일 17:31 ~ 오늘 17:30' 구간 (지금 한창 쌓이고 있는,
    아직 안 끝난 구간). 시작점은 settlements 테이블의 가장 최근 배치 경계를
    그대로 이어받아서(get_business_day_after와 같은 소스), 주말이 이미
    앞 배치에 흡수되어 있어도 배치 중간을 자르지 않습니다.
    - 지금이 끝점 17:30 이전이면: 아직 안 일어난 미래 시각까지는 결제 데이터가
      없어서 자연히 '지금까지' 결제된 것만 집계됨.
    - 17:30을 넘기면: 그 시점부터는 완전히 확정된 값으로 고정됨."""
    now = datetime.now(KST)
    latest_end, _ = get_last_known_basis_ends()
    if latest_end is None:
        anchor_date = (now - timedelta(days=1)).date()  # 정산 데이터가 아직 없으면 캘린더상 어제로 대체
    else:
        anchor_date = latest_end + timedelta(days=1)
    return get_window_revenue_for_anchor(anchor_date)


def get_previous_finalized_window_revenue() -> dict:
    """get_fixed_window_revenue()가 보여주는 구간의 '바로 직전' 구간.
    settlements 테이블에서 그 전전 배치의 기준종료일을 이어받아 시작점을 잡습니다."""
    now = datetime.now(KST)
    _, second_end = get_last_known_basis_ends()
    if second_end is None:
        anchor_date = (now - timedelta(days=2)).date()  # 정산 데이터가 부족하면 캘린더상 그저께로 대체
    else:
        anchor_date = second_end + timedelta(days=1)
    return get_window_revenue_for_anchor(anchor_date)


def get_model_sales_stats(start_iso: str, end_iso: str, compare_start_iso: str, compare_end_iso: str) -> list:
    """'판매량 통계' 페이지용: 전체 카테고리 x 모델별 판매수량/매출을 오늘/비교일
    나란히 반환. 카테고리 필터링은 프론트에서 처리(탭 전환 시 재조회 없이 즉시
    전환되도록, 하루치 전체를 한 번에 내려줌).

    상품ID: 같은 모델명이 여러 상품 등록건(product_id)에 나눠 올라가 있을 수
    있어서, 해당 모델의 판매 건에서 나온 상품ID를 전부(콤마 구분) 반환함 -
    오늘/비교일 양쪽에서 나온 상품ID를 합집합으로 합침.

    취소된 주문은 제외(실제로 판매가 안 된 것), 반품은 포함(일단 판매는
    됐던 물량이라 재고/생산 계획 참고용으로 남겨둠) - 매출 계산 기준은
    대시보드 다른 카드들과 동일(ADJUSTED_AMOUNT_SQL)."""
    conn = get_connection()
    cur = conn.cursor()
    case_sql = _category_case_sql()

    def fetch(s, e):
        cur.execute(
            f"""
            SELECT {case_sql} AS category, COALESCE(model_name, '미분류') AS model,
                   COALESCE(SUM(quantity), 0) AS qty,
                   COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue,
                   GROUP_CONCAT(DISTINCT product_id) AS product_ids
            FROM product_orders
            WHERE payment_date >= ? AND payment_date < ? AND product_order_status != 'CANCELED'
            GROUP BY category, model
            """,
            (s, e),
        )
        return {(row[0], row[1]): (row[2], row[3], row[4]) for row in cur.fetchall()}

    today_map = fetch(start_iso, end_iso)
    compare_map = fetch(compare_start_iso, compare_end_iso)
    conn.close()

    all_keys = set(today_map) | set(compare_map)
    result = []
    for category, model in all_keys:
        today_qty, today_revenue, today_pids = today_map.get((category, model), (0, 0, None))
        compare_qty, compare_revenue, compare_pids = compare_map.get((category, model), (0, 0, None))

        pid_set = set()
        if today_pids:
            pid_set.update(today_pids.split(","))
        if compare_pids:
            pid_set.update(compare_pids.split(","))
        product_id_display = ", ".join(sorted(pid_set)) if pid_set else "-"

        result.append(
            {
                "category": category,
                "model": model,
                "product_id": product_id_display,
                "today_qty": today_qty,
                "today_revenue": today_revenue,
                "compare_qty": compare_qty,
                "compare_revenue": compare_revenue,
            }
        )
    result.sort(key=lambda x: -x["today_qty"])
    return result


def get_average_order_value(start_iso: str, end_iso: str, total_revenue: int) -> dict:
    """평균 객단가 = 전체 매출 / 고유 주문번호(order_id) 개수
    (하나의 order_id 아래 상품주문(product_order_id)이 여러 개 묶여있을 수 있어서
     product_order_id 건수가 아니라 order_id 기준 distinct 카운트를 씁니다)"""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(DISTINCT order_id) FROM product_orders WHERE payment_date >= ? AND payment_date < ?",
        (start_iso, end_iso),
    )
    (order_count,) = cur.fetchone()
    conn.close()

    avg_value = round(total_revenue / order_count) if order_count > 0 else 0
    return {"avg_value": avg_value, "order_count": order_count}


# ===================== 요약 페이지 (전자상거래 요약 / 판매성과 / 유입성과) =====================

def _day_iso_range(d: date):
    """특정 날짜(하루) 00:00~24:00 KST를 (start_iso, end_iso)로 변환."""
    start = datetime.combine(d, datetime.min.time()).replace(tzinfo=KST)
    end = start + timedelta(days=1)
    return start.strftime(FMT), end.strftime(FMT)


def _single_day_totals(start_iso: str, end_iso: str) -> dict:
    """하루치 결제금액/결제건수/결제수량 + 환불(취소+반품)금액/수량."""
    conn = get_connection()
    cur = conn.cursor()

    cur.execute(
        f"""
        SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0), COUNT(DISTINCT order_id),
               COALESCE(SUM(CASE WHEN product_order_status != 'CANCELED' THEN quantity ELSE 0 END), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        """,
        (start_iso, end_iso),
    )
    payment_amount, payment_count, payment_qty = cur.fetchone()

    cur.execute(
        f"""
        SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0), COALESCE(SUM(quantity), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status = 'CANCELED'
        """,
        (start_iso, end_iso),
    )
    cancel_amount, cancel_qty = cur.fetchone()

    cur.execute(
        f"""
        SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0), COALESCE(SUM(quantity), 0)
        FROM product_orders
        WHERE last_changed_date >= ? AND last_changed_date < ? AND product_order_status = 'RETURNED'
        """,
        (start_iso, end_iso),
    )
    return_amount, return_qty = cur.fetchone()

    conn.close()
    return {
        "payment_amount": payment_amount or 0,
        "payment_count": payment_count or 0,
        "payment_qty": payment_qty or 0,
        "refund_amount": (cancel_amount or 0) + (return_amount or 0),
        "refund_qty": (cancel_qty or 0) + (return_qty or 0),
    }


def _top_category_for_day(start_iso: str, end_iso: str, order_by: str = "revenue"):
    """order_by='revenue'면 금액 기준, 'qty'면 수량 기준 1위 카테고리와 그 값 반환."""
    conn = get_connection()
    cur = conn.cursor()
    case_sql = _category_case_sql()
    metric_sql = f"COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)" if order_by == "revenue" else "COALESCE(SUM(quantity), 0)"
    cur.execute(
        f"""
        SELECT {case_sql} AS category, {metric_sql} AS metric
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status != 'CANCELED'
        GROUP BY category
        ORDER BY metric DESC
        LIMIT 1
        """,
        (start_iso, end_iso),
    )
    row = cur.fetchone()
    conn.close()
    if not row:
        return None, 0
    return row[0], row[1] or 0


def _value_for_category_on_day(category_name: str, start_iso: str, end_iso: str, order_by: str = "revenue") -> int:
    """다른 날의, 특정 카테고리 이름 하나에 대한 금액/수량 (증감률 비교용)."""
    if not category_name:
        return 0
    conn = get_connection()
    cur = conn.cursor()
    case_sql = _category_case_sql()
    metric_sql = f"COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)" if order_by == "revenue" else "COALESCE(SUM(quantity), 0)"
    cur.execute(
        f"""
        SELECT {metric_sql}
        FROM (SELECT *, {case_sql} AS category FROM product_orders)
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status != 'CANCELED' AND category = ?
        """,
        (start_iso, end_iso, category_name),
    )
    (value,) = cur.fetchone()
    conn.close()
    return value or 0


def _top_channel_for_day(start_iso: str, end_iso: str):
    """유입경로(inflow_path) 기준 매출 1위 채널과 그 매출."""
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT COALESCE(inflow_path, '(알 수 없음)') AS channel, COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status != 'CANCELED'
        GROUP BY channel
        ORDER BY revenue DESC
        LIMIT 1
        """,
        (start_iso, end_iso),
    )
    row = cur.fetchone()
    conn.close()
    if not row:
        return None, 0
    return row[0], row[1] or 0


def _value_for_channel_on_day(channel_name: str, start_iso: str, end_iso: str) -> int:
    if not channel_name:
        return 0
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ? AND product_order_status != 'CANCELED'
              AND COALESCE(inflow_path, '(알 수 없음)') = ?
        """,
        (start_iso, end_iso, channel_name),
    )
    (value,) = cur.fetchone()
    conn.close()
    return value or 0


def get_ecommerce_summary_cards(target_date: date) -> dict:
    """'전자상거래 요약' 카드 9종: target_date(하루) 기준 값 + 두 가지 비교(전날 / 일주일전, 즉 target_date-1일,
    target_date-7일) 대비 증감률. 각 카드의 "compare"는 {"day": 전날 대비, "week": 일주일전 대비}.
    1) 결제금액 2) 결제건수 3) 결제상품수량 4) 최고 카테고리(금액 기준) 5) 최고 카테고리(수량 기준)
    6) 유입수(방문자수) 7) 최고 채널(유입경로, 매출 기준) 8) 환불금액 9) 환불수량"""
    day_date = target_date - timedelta(days=1)
    week_date = target_date - timedelta(days=7)

    start_iso, end_iso = _day_iso_range(target_date)
    day_start_iso, day_end_iso = _day_iso_range(day_date)
    week_start_iso, week_end_iso = _day_iso_range(week_date)

    today = _single_day_totals(start_iso, end_iso)
    day_totals = _single_day_totals(day_start_iso, day_end_iso)
    week_totals = _single_day_totals(week_start_iso, week_end_iso)

    def cmp(current, day_value, week_value):
        return {
            "day": _build_comparison(current, day_value, "전날"),
            "week": _build_comparison(current, week_value, "일주일전"),
        }

    top_cat_amount_name, top_cat_amount_value = _top_category_for_day(start_iso, end_iso, "revenue")
    top_cat_qty_name, top_cat_qty_value = _top_category_for_day(start_iso, end_iso, "qty")
    top_channel_name, top_channel_value = _top_channel_for_day(start_iso, end_iso)

    # 유입수: visitor_snapshots 기반 그날 방문자수 (기록이 없는 날은 None)
    visitor_map = get_daily_visitor_totals(week_date, target_date)
    inflow_value = visitor_map.get(target_date.strftime("%Y-%m-%d"))
    inflow_day = visitor_map.get(day_date.strftime("%Y-%m-%d"))
    inflow_week = visitor_map.get(week_date.strftime("%Y-%m-%d"))
    inflow_compare = cmp(inflow_value or 0, inflow_day or 0, inflow_week or 0)
    if inflow_value is None:
        inflow_compare["day"]["pct_str"] = "비교 불가"
        inflow_compare["week"]["pct_str"] = "비교 불가"

    return {
        "target_date": target_date.strftime("%Y-%m-%d"),
        "day_date": day_date.strftime("%Y-%m-%d"),
        "week_date": week_date.strftime("%Y-%m-%d"),
        "payment_amount": {
            "value": today["payment_amount"],
            "compare": cmp(today["payment_amount"], day_totals["payment_amount"], week_totals["payment_amount"]),
        },
        "payment_count": {
            "value": today["payment_count"],
            "compare": cmp(today["payment_count"], day_totals["payment_count"], week_totals["payment_count"]),
        },
        "payment_qty": {
            "value": today["payment_qty"],
            "compare": cmp(today["payment_qty"], day_totals["payment_qty"], week_totals["payment_qty"]),
        },
        "top_category_amount": {
            "name": top_cat_amount_name or "-",
            "value": top_cat_amount_value,
            "compare": cmp(
                top_cat_amount_value,
                _value_for_category_on_day(top_cat_amount_name, day_start_iso, day_end_iso, "revenue"),
                _value_for_category_on_day(top_cat_amount_name, week_start_iso, week_end_iso, "revenue"),
            ),
        },
        "top_category_qty": {
            "name": top_cat_qty_name or "-",
            "value": top_cat_qty_value,
            "compare": cmp(
                top_cat_qty_value,
                _value_for_category_on_day(top_cat_qty_name, day_start_iso, day_end_iso, "qty"),
                _value_for_category_on_day(top_cat_qty_name, week_start_iso, week_end_iso, "qty"),
            ),
        },
        "inflow": {
            "has_data": inflow_value is not None,
            "value": inflow_value or 0,
            "compare": inflow_compare,
        },
        "top_channel": {
            "name": top_channel_name or "-",
            "value": top_channel_value,
            "compare": cmp(
                top_channel_value,
                _value_for_channel_on_day(top_channel_name, day_start_iso, day_end_iso),
                _value_for_channel_on_day(top_channel_name, week_start_iso, week_end_iso),
            ),
        },
        "refund_amount": {
            "value": today["refund_amount"],
            "compare": cmp(today["refund_amount"], day_totals["refund_amount"], week_totals["refund_amount"]),
        },
        "refund_qty": {
            "value": today["refund_qty"],
            "compare": cmp(today["refund_qty"], day_totals["refund_qty"], week_totals["refund_qty"]),
        },
    }


def _daily_values(start_date: date, end_date: date, metric_sql: str, date_column: str = "payment_date", extra_where: str = "") -> list:
    """[start_date, end_date] 구간의 일별 원값 리스트 (평균 계산 없이 그 날짜의 값만)."""
    start_iso, _ = _day_iso_range(start_date)
    _, end_iso = _day_iso_range(end_date)

    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT substr({date_column}, 1, 10) AS d, {metric_sql} AS metric
        FROM product_orders
        WHERE {date_column} >= ? AND {date_column} < ? {extra_where}
        GROUP BY d
        """,
        (start_iso, end_iso),
    )
    rows = dict(cur.fetchall())
    conn.close()

    result = []
    cursor_d = start_date
    while cursor_d <= end_date:
        key = cursor_d.strftime("%Y-%m-%d")
        result.append({"date": key, "value": rows.get(key, 0) or 0})
        cursor_d += timedelta(days=1)
    return result


def _recent_n_day_avg(end_date: date, metric_sql: str, date_column: str, extra_where: str, days: int = 7) -> int:
    """end_date를 포함해 '최근 days일'만의 하루 평균값 (그래프 전체가 아니라 가장 최근 구간만 반영).
    데이터가 없는 날은 0으로 잡고 달력일 기준(days)으로 나눕니다."""
    window_start = end_date - timedelta(days=days - 1)
    start_iso, _ = _day_iso_range(window_start)
    _, end_iso = _day_iso_range(end_date)

    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT COALESCE(SUM(sub.metric), 0) FROM (
            SELECT substr({date_column}, 1, 10) AS d, {metric_sql} AS metric
            FROM product_orders
            WHERE {date_column} >= ? AND {date_column} < ? {extra_where}
            GROUP BY d
        ) sub
        """,
        (start_iso, end_iso),
    )
    (total,) = cur.fetchone()
    conn.close()
    return round((total or 0) / days)


def _attach_recent_avg_window(values: list, end_date: date, avg_value: int, window_days: int = 7) -> list:
    """avg7 값을, 그래프 전체 날짜가 아니라 실제로 평균을 계산한 구간(끝 날짜 기준 최근
    window_days일)에 해당하는 항목에만 채워 넣고 나머지는 None으로 둡니다.
    (프론트에서 None인 지점은 선을 그리지 않아서, 대시선이 "9/13~9/19"처럼 실제 계산
    구간에만 걸쳐 보이고 그래프 전체를 가로지르는 것처럼 보이지 않게 됨)"""
    window_start_str = (end_date - timedelta(days=window_days - 1)).strftime("%Y-%m-%d")
    end_date_str = end_date.strftime("%Y-%m-%d")
    for item in values:
        item["avg7"] = avg_value if window_start_str <= item["date"] <= end_date_str else None
    return values


def get_sales_performance_trend(start_date: date, end_date: date) -> list:
    """'판매성과': 일별 결제금액(취소 제외) + '7일간 평균'(구간 끝 날짜 기준 최근 7일만의
    평균값). 이동평균이 아니라 최근 7일 구간 하나에 대해서만 계산한 단일 값이고,
    그래프에서도 그 7일 구간에만 선이 표시됩니다 (그래프 전체 평균이 아님)."""
    metric_sql = f"COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)"
    extra_where = "AND product_order_status != 'CANCELED'"
    values = _daily_values(start_date, end_date, metric_sql, "payment_date", extra_where)
    avg7 = _recent_n_day_avg(end_date, metric_sql, "payment_date", extra_where, days=7)
    return _attach_recent_avg_window(values, end_date, avg7, window_days=7)


def get_daily_visitor_totals(start_date: date, end_date: date) -> dict:
    """[start_date, end_date] 구간의 날짜별 순수 방문자수(유입량).
    visitor_snapshots(오늘/최근30분 페이지가 쓰는, 네이버가 집계한 실제 방문자수 이력)에서
    가져옵니다 - 주문건수 같은 대리 지표가 아니라 진짜 유입 데이터.

    today_visit은 자정마다 리셋되는 값이라 그대로 쓰면 수집 주기에 따라 들쭉날쭉할 수
    있어서, 계속 누적되는 total_visit의 전일 대비 증가분으로 계산합니다(시간대별
    방문자 그래프(get_hourly_visitor_breakdown)와 동일한 방식).

    반환: {'YYYY-MM-DD': 방문자수 or None(그 날 수집 기록이 아예 없음)}"""
    sync_visitor_snapshots()

    conn = get_connection()
    cur = conn.cursor()
    lookback_start = datetime.combine(start_date - timedelta(days=1), datetime.min.time()).strftime("%Y-%m-%dT%H:%M:%S")
    range_end = datetime.combine(end_date + timedelta(days=1), datetime.min.time()).strftime("%Y-%m-%dT%H:%M:%S")
    cur.execute(
        "SELECT checked_at, today_visit, total_visit FROM visitor_snapshots "
        "WHERE checked_at >= ? AND checked_at < ? ORDER BY checked_at ASC",
        (lookback_start, range_end),
    )
    rows = cur.fetchall()
    conn.close()

    # 날짜별 "그 날의 마지막 관측값"만 남김 (하루 동안 여러 번 기록되므로)
    last_of_day = {}
    for checked_at, today_visit, total_visit in rows:
        last_of_day[checked_at[:10]] = (today_visit or 0, total_visit or 0)

    result = {}
    prev_key = (start_date - timedelta(days=1)).strftime("%Y-%m-%d")
    prev_total = last_of_day.get(prev_key, (None, None))[1]

    cursor_d = start_date
    while cursor_d <= end_date:
        key = cursor_d.strftime("%Y-%m-%d")
        if key in last_of_day:
            today_visit, total_visit = last_of_day[key]
            if prev_total is not None:
                result[key] = max(total_visit - prev_total, 0)
            else:
                # 전날 기록이 없음(수집 시작 첫날 등) - 그날의 today_visit(네이버가 자정부터
                # 계산해준 값)을 그대로 사용
                result[key] = today_visit
            prev_total = total_visit
        else:
            result[key] = None  # 그 날은 수집 기록 자체가 없음
        cursor_d += timedelta(days=1)
    return result


def get_inflow_performance_trend(start_date: date, end_date: date) -> list:
    """'유입성과': 순수 방문자수(유입량) 데이터 - visitor_snapshots 기반 실제 방문자수.
    (예전엔 주문건수를 대리 지표로 썼으나, 실제 유입 이력이 있으므로 이걸 직접 사용)
    + '7일간 평균'(최근 7일만 계산, 그래프에서도 그 7일 구간에만 선이 표시됨)."""
    daily_map = get_daily_visitor_totals(start_date, end_date)

    values = []
    cursor_d = start_date
    while cursor_d <= end_date:
        key = cursor_d.strftime("%Y-%m-%d")
        values.append({"date": key, "value": daily_map.get(key)})
        cursor_d += timedelta(days=1)

    recent_7 = [v["value"] for v in values[-7:] if v["value"] is not None]
    avg7 = round(sum(recent_7) / len(recent_7)) if recent_7 else None
    return _attach_recent_avg_window(values, end_date, avg7, window_days=7)


def get_day_comparison(
    now: datetime, today_total: int, days_ago: int, label: str, status_filter: str = None,
    date_column: str = "payment_date"
) -> dict:
    """오늘 total(today_total)과, days_ago일 전 같은 시각(정시)까지의 매출을 비교.
    status_filter를 주면 해당 상태(예: CANCELED)만 집계 (취소금액 비교에 사용).
    date_column을 'last_changed_date'로 주면 결제일이 아니라 상태변경일 기준으로 비교
    (반품완료처럼 원 결제일과 무관하게 "그 시점에 확정된 것"을 봐야 할 때 사용)."""
    cutoff = now.replace(minute=0, second=0, microsecond=0)
    target_start = (now - timedelta(days=days_ago)).replace(hour=0, minute=0, second=0, microsecond=0)
    target_cutoff = cutoff - timedelta(days=days_ago)

    conn = get_connection()
    cur = conn.cursor()
    if status_filter:
        cur.execute(
            f"""
            SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
            FROM product_orders
            WHERE {date_column} >= ? AND {date_column} < ? AND product_order_status = ?
            """,
            (target_start.strftime(FMT), target_cutoff.strftime(FMT), status_filter),
        )
    else:
        cur.execute(
            f"""
            SELECT COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
            FROM product_orders
            WHERE {date_column} >= ? AND {date_column} < ?
            """,
            (target_start.strftime(FMT), target_cutoff.strftime(FMT)),
        )
    (target_total,) = cur.fetchone()
    conn.close()

    diff = today_total - target_total
    diff_str = "{:+,}".format(diff)

    if target_total > 0:
        pct = diff / target_total * 100
        pct_str = "{:+.1f}%".format(pct)
    else:
        pct_str = "비교 불가(데이터 없음)"

    return {
        "label": label,
        "target_total": target_total,
        "diff": diff,
        "diff_str": diff_str,
        "pct_str": pct_str,
        "cutoff_label": cutoff.strftime("%H:%M"),
    }


def get_custom_day_comparison(now: datetime, today_total: int, compare_mode: str, target_date: date):
    """직접 고른 날짜와의 비교 배지. 직접 선택이 아니거나, 이미 있는 어제/1주일 전 배지와 같은 날이면 None."""
    days_ago = (now.date() - target_date).days
    if compare_mode != "custom" or days_ago in (1, 7):
        return None
    return get_day_comparison(now, today_total, days_ago, f"{target_date.month}/{target_date.day}")


# ===================== 판매 속도 점검 / 마감 예상 / 유입경로 건수 (오늘·최근30분 화면 추가 카드) =====================
# 이 블록의 함수들은 읽기 전용이고, 계산 중 문제가 생겨도 _safe_insight()가 그 카드만 건너뛰게 해서
# 기존 화면(매출·차트 등)에는 영향이 없도록 되어 있습니다.
_insight_logger = logging.getLogger("dashboard.insight")

SYNC_STALE_MINUTES = 5      # 동기화가 이 시간(분) 넘게 성공하지 않으면 '지연'으로 보고 판단을 보류 (평소 1분 간격)
PACE_WEEKS = 4              # '평소' 기준 = 지난 N주 같은 요일의 같은 시간대
FORECAST_MIN_SHARE = 0.20   # 평소 이 시각까지 하루 매출의 20%가 쌓이기 전에는 마감 예상을 표시하지 않음
PACE_MIN_BASE_COUNT = 3     # 평소 30분 건수가 이만큼 안 되는 시간대는 속도 판단을 하지 않음 (표본이 너무 작음)
PACE_OVERDISPERSION = 0.25  # 같은 시간대 건수가 주마다 달라지는 폭(25%)을 판단에 반영
INFLOW_MIN_ORDERS_FOR_DELTA = 5   # 유입경로별 건당 금액 증감률은 주문이 이 건수 이상일 때만 표시
INFLOW_FLOW_MAX_ITEMS = 20        # 흐름 막대 화면에 담는 경로 수(건수 많은 순). 이보다 많으면 나머지는 '기타'로 합침
INFLOW_FLAT_PCT = 10.0            # 비교일 같은 시각 대비 건수 변화가 이 % 미만이면 '비슷'
INFLOW_FLAT_ABS = 3               # 건수 차이가 이 건수 미만이어도 '비슷'(작은 건수의 출렁임을 크게 보이지 않게)
INFLOW_LEVEL_PCT = 10.0           # 경로 건당 금액이 전체 평균보다 이 % 이상 높으면 '높음', 이 % 이상 낮으면 '낮음'


def _median(values):
    vals = sorted(values)
    n = len(vals)
    if n == 0:
        return None
    mid = n // 2
    return vals[mid] if n % 2 else (vals[mid - 1] + vals[mid]) / 2


def _parse_kst(text):
    """DB의 '2026-12-11T11:45:23.574+09:00' 형태 문자열을 KST datetime으로 바꿈. 실패하면 None."""
    try:
        return datetime.strptime(str(text)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST)
    except (ValueError, TypeError):
        return None


def _safe_insight(name, fn, *args):
    try:
        return fn(*args)
    except Exception:
        _insight_logger.exception("%s 계산 실패 - 이 카드만 건너뜁니다", name)
        return None


def _range_stats(cur, start_dt, end_dt):
    """[start_dt, end_dt) 구간의 (결제 건수, 결제 금액) - 화면의 '총매출/건수'와 같은 기준."""
    cur.execute(
        f"""
        SELECT COUNT(*), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        """,
        (start_dt.strftime(FMT), end_dt.strftime(FMT)),
    )
    return cur.fetchone()


def _first_full_day(cur):
    """DB에 기록이 있는 첫 '온전한 하루'의 0시. (수집 시작 당일은 일부만 있어서 비교 기준에서 뺌)"""
    cur.execute("SELECT MIN(payment_date) FROM product_orders")
    row = cur.fetchone()
    first = _parse_kst(row[0]) if row and row[0] else None
    if first is None:
        return None
    return (first + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)


def get_sync_age_minutes(now):
    """마지막으로 성공한 동기화가 몇 분 전인지. 기록이 없으면 None."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT MAX(finished_at) FROM sync_log WHERE status = 'SUCCESS'")
        row = cur.fetchone()
    finally:
        conn.close()
    finished = _parse_kst(row[0]) if row and row[0] else None
    if finished is None:
        return None
    return max(0.0, (now - finished).total_seconds() / 60)


def get_sales_pace(now, sync_age_min):
    """[최근 30분 화면] 판매 속도 신호등.
    최근 30분 결제 건수를 '지난 4주 같은 요일·같은 시각의 30분' 중간값과 비교합니다.
    30분은 표본이 작아 건수가 원래 들쭉날쭉하므로, 단순 비율이 아니라 '평소 변동폭을 감안해도 유난히 적은지'로 판단합니다
    (최근 두 달 기록으로 보정: 평소 날에는 빨강 약 2~3%, 노랑 약 7%만 나오고, 건수가 30%로 줄면 약 80%가 노랑/빨강으로 잡힘)."""
    window = timedelta(minutes=RECENT_MINUTES)
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur_count, cur_amount = _range_stats(cur, now - window, now)
        first_full = _first_full_day(cur)
        hist = []
        for k in range(1, PACE_WEEKS + 1):
            t = now - timedelta(days=7 * k)
            if first_full is None or t - window < first_full:
                continue
            hist.append(_range_stats(cur, t - window, t))
    finally:
        conn.close()

    base_count = _median([c for c, _ in hist])
    base_amount = _median([a for _, a in hist])
    result = {
        "level": "unknown", "label": "비교 자료 부족", "hint": "같은 요일 기록이 2주 이상 쌓이면 표시돼요.",
        "ratio_pct": None, "cur_count": cur_count, "cur_amount": cur_amount,
        "base_count": None if base_count is None else round(base_count, 1),
        "base_amount": None if base_amount is None else int(round(base_amount)),
        "weeks": len(hist),
    }
    if sync_age_min is not None and sync_age_min > SYNC_STALE_MINUTES:
        result.update(
            level="stale", label="동기화 지연",
            hint=f"마지막 동기화가 {int(sync_age_min)}분 전이라 최근 판매가 덜 잡혔을 수 있어요.",
        )
        return result
    if len(hist) < 2:
        return result
    if base_count < PACE_MIN_BASE_COUNT:
        result.update(level="quiet", label="원래 한산한 시간",
                      hint=f"이 시간대는 평소에도 30분에 {PACE_MIN_BASE_COUNT}건이 안 돼서 속도 판단을 하지 않아요.")
        return result

    ratio = cur_count / base_count
    z = (cur_count - base_count) / math.sqrt(base_count + (PACE_OVERDISPERSION * base_count) ** 2)
    result["ratio_pct"] = int(round(ratio * 100))
    if z <= -1.7 and ratio < 0.6:
        result.update(level="very_slow", label="많이 느림",
                      hint="평소보다 확연히 적어요. 광고 중단·품절·상품 오류가 없는지 확인해 보세요.")
    elif z <= -1.2 and ratio < 0.8:
        result.update(level="slow", label="다소 느림",
                      hint="평소보다 느려요. 광고 노출·재고·가격 변경이 없었는지 확인해 보세요.")
    elif z >= 1.5 and ratio >= 1.3:
        result.update(level="fast", label="평소보다 빠름", hint="평소보다 빠르게 팔리고 있어요.")
    else:
        hint = "평소와 비슷한 속도예요." if ratio >= 0.9 else "평소보다 조금 적지만 정상 변동 범위예요."
        result.update(level="normal", label="순조로움", hint=hint)
    return result


def get_last_payment_status(now, sync_age_min):
    """[최근 30분 화면] 마지막 결제 후 경과 시간.
    '평소 같으면 이 시간 동안 몇 건이 들어왔을지'(지난 4주 같은 요일 같은 시각 구간의 중간값)를 기준으로,
    그보다 훨씬 조용하면 주의/경고를 띄웁니다. (밤처럼 원래 조용한 시간은 경고하지 않음)"""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT payment_date, product_name, {ADJUSTED_AMOUNT_SQL}
            FROM product_orders
            WHERE payment_date <= ?
            ORDER BY payment_date DESC
            LIMIT 1
            """,
            (now.strftime(FMT),),
        )
        row = cur.fetchone()
        if not row:
            return {"level": "unknown", "label": "결제 기록 없음", "hint": "", "elapsed_seconds": None,
                    "last_time_label": "-", "product_name": "", "amount": 0, "expected_count": None, "weeks": 0}
        last = _parse_kst(row[0])
        if last is None:
            return None
        first_full = _first_full_day(cur)
        expected = []
        for k in range(1, PACE_WEEKS + 1):
            t0 = last - timedelta(days=7 * k)
            t1 = now - timedelta(days=7 * k)
            if first_full is None or t0 < first_full:
                continue
            expected.append(_range_stats(cur, t0, t1)[0])
    finally:
        conn.close()

    elapsed = max(0, int((now - last).total_seconds()))
    elapsed_min = elapsed / 60
    if last.date() == now.date():
        last_label = last.strftime("%H:%M:%S")
    else:
        last_label = f"{last.month}/{last.day} {last.strftime('%H:%M:%S')}"
    exp = _median(expected)
    result = {
        "level": "unknown", "label": "비교 자료 부족", "hint": "같은 요일 기록이 2주 이상 쌓이면 판단해요.",
        "elapsed_seconds": elapsed, "last_time_label": last_label,
        "product_name": row[1] or "", "amount": row[2] or 0,
        "expected_count": None if exp is None else round(exp, 1), "weeks": len(expected),
    }
    if sync_age_min is not None and sync_age_min > SYNC_STALE_MINUTES:
        result.update(level="stale", label="동기화 지연",
                      hint=f"동기화가 {int(sync_age_min)}분째 멈춰 있어요. 실제로는 더 최근에 결제됐을 수 있어요.")
        return result
    if len(expected) < 2:
        return result
    exp_text = f"약 {int(round(exp))}건"
    if exp >= 8 and elapsed_min >= 30:
        result.update(level="alert", label="경고",
                      hint=f"평소 같으면 이 시간 동안 {exp_text}은 결제됐어요. 광고·재고·상품 상태를 확인해 보세요.")
    elif exp >= 5 and elapsed_min >= 15:
        result.update(level="notice", label="주의", hint=f"평소 같으면 이 시간 동안 {exp_text}은 결제됐어요.")
    elif exp < 2 and elapsed_min >= 15:
        result.update(level="quiet", label="한산한 시간", hint="평소에도 이 시간대에는 결제가 드문 편이에요.")
    else:
        hint = f"평소 같으면 이 시간 동안 {exp_text} 결제돼요." if exp >= 1 else "정상 간격이에요."
        result.update(level="ok", label="정상", hint=hint)
    return result


def get_day_end_forecast(now):
    """[오늘 화면] 오늘 마감 예상 매출.
    평소 '이 시각까지 하루 매출의 몇 %가 쌓였는지'를 같은 요일 최근 4일(부족하면 최근 7일)로 구해서
    지금까지 매출을 그 비율로 나눕니다. 범위는 비교한 날들 중 가장 낮은/높은 추정치."""
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    offset = now - today_start
    conn = get_connection()
    try:
        cur = conn.cursor()
        today_cum = _range_stats(cur, today_start, now)[1]
        first_full = _first_full_day(cur)

        def day_pair(day_start):
            cum = _range_stats(cur, day_start, day_start + offset)[1]
            tot = _range_stats(cur, day_start, day_start + timedelta(days=1))[1]
            return cum, tot

        def collect(offsets):
            out = []
            for k in offsets:
                ds = today_start - timedelta(days=k)
                if first_full is None or ds < first_full:
                    break
                cum, tot = day_pair(ds)
                if tot > 0:
                    out.append((cum, tot))
            return out

        pairs = collect([7 * k for k in range(1, 9)])[:PACE_WEEKS]
        basis = f"지난 {len(pairs)}번 같은 요일 기준"
        if len(pairs) < 3:
            pairs = collect(range(1, 8))
            basis = f"최근 {len(pairs)}일 기준"
        yesterday_total = _range_stats(cur, today_start - timedelta(days=1), today_start)[1]
        week_total = _range_stats(cur, today_start - timedelta(days=7), today_start - timedelta(days=6))[1]
    finally:
        conn.close()

    shares = [cum / tot for cum, tot in pairs if cum / tot > 0.01]
    result = {
        "state": "unknown", "estimate": None, "low": None, "high": None, "today_cum": today_cum,
        "share_pct": None, "n_days": len(shares), "basis_label": basis, "as_of": now.strftime("%H:%M"),
        "yesterday_total": yesterday_total, "yesterday_pct": None, "week_total": week_total, "week_pct": None,
    }
    if len(shares) < 2:
        return result
    median_share = _median(shares)
    result["share_pct"] = int(round(median_share * 100))
    if median_share < FORECAST_MIN_SHARE:
        result["state"] = "early"
        return result
    estimates = [today_cum / s for s in shares]
    result["state"] = "ok"
    result["estimate"] = int(round(today_cum / median_share))
    # 범위 = 비교한 날들의 최저~최고 추정치에 여유를 더한 값. 여유는 하루가 덜 지났을수록 크게
    # (최근 한 달 같은 시각 시험에서 실제 마감이 이 범위 안에 든 비율이 약 80~97%였음)
    margin = 0.03 + 0.12 * (1 - median_share)
    result["low"] = int(round(min(estimates) * (1 - margin)))
    result["high"] = int(round(max(estimates) * (1 + margin)))
    if yesterday_total > 0:
        result["yesterday_pct"] = round((result["estimate"] - yesterday_total) / yesterday_total * 100, 1)
    if week_total > 0:
        result["week_pct"] = round((result["estimate"] - week_total) / week_total * 100, 1)
    return result


# ---- 평소 범위 띠 (오늘 화면 시간대별 차트) / 지금 뜨는 기종 (30분 화면) 설정 ----
USUAL_MARGIN = 0.15          # 같은 요일 최근 4번의 최저~최고에 더하는 여유 (과거 두 달 시험에서 실제 값이 범위 안에 든 비율 약 88%)
USUAL_MIN_SHARE = 0.05       # 평소 이 시각까지 하루 매출의 5%가 쌓이기 전에는 '높다/낮다' 판단을 하지 않음
USUAL_WIDE_RATIO = 1.5       # 비교한 날들의 하루 매출이 최저 대비 이 배수 넘게 벌어지면 '편차가 커요' 표시
HOT_WINDOW_MIN = 60          # 지금 뜨는 기종: 최근 이 시간(분)의 기종별 주문 건수를 봄
HOT_BASE_DAYS = 28           # 평소 기준 = 지난 28일의 같은 시각대
HOT_RECENT_DAYS = 7          # 최근 7일이 더 높으면 그쪽을 평소로 봄 (요즘 원래 잘 팔리는 기종을 계속 '급증'으로 띄우지 않기 위해)
HOT_SMOOTH_MIN = 60          # 같은 시각대 앞뒤로 이만큼(분) 넓혀서 평균 (표본이 작아 들쭉날쭉한 것을 줄임)
HOT_MIN_COUNT = 3            # 최근 60분에 이 건수 이상이어야 후보
HOT_MIN_RATIO = 3.0          # 평소 시간당 건수의 이 배수 이상이어야 후보
HOT_MAX_P = 0.001            # 평소대로라면 이만큼 몰릴 확률이 0.1% 미만일 때만 표시 (과거 4주 시험: 하루 평균 약 0.3번)
HOT_RATE_FLOOR = 0.2         # 평소 시간당 건수가 이보다 작은 기종은 0.2건으로 계산 (거의 안 팔리던 기종의 우연한 몰림 방지)
HOT_MIN_BASE_DAYS = 7        # 평소 기준으로 쓸 날이 이 일수보다 적으면 판단 안 함
HOT_MAX_SHOW = 3
RANK_WINDOW_MIN = 180        # 인기 기종 순위: 최근 이 시간(분)의 기종별 주문 건수 (직전 같은 길이 구간과 비교해 순위 변화를 계산)
RANK_TOP = 5                 # 순위표에 보여주는 기종 수
RANK_MIN_COUNT = 2           # 이 건수 이상인 기종만 순위에 올림 (1건짜리는 순위라기보다 우연)
RANK_MIN_ORDERS = 30         # 구간 전체 기종 주문이 이보다 적으면 순위를 보류 (새벽 3시간 주문이 15~30건 수준이라 새벽엔 대개 보류)
RANK_VS_HIGH = 1.25          # 평소 대비 이 배수 이상이면 '평소보다 많음'
RANK_VS_LOW = 0.8            # 평소 대비 이 배수 이하이면 '평소보다 적음' (그 사이는 '평소 수준')


def get_usual_range(now, sync_age_min):
    """[오늘 화면] '평소 범위' 띠 + 지금까지 매출이 평소보다 높은지/낮은지 한 줄 판단.
    평소 = 같은 요일 최근 4번(마감 예상과 같은 기준). 시간대별 누적 매출의 중간값과 (최저~최고 + 여유) 범위를 줍니다."""
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    offset = now - today_start
    conn = get_connection()
    try:
        cur = conn.cursor()
        today_cum = _range_stats(cur, today_start, now)[1]
        first_full = _first_full_day(cur)
        days = []
        for k in range(1, 9):
            ds = today_start - timedelta(days=7 * k)
            if first_full is None or ds < first_full:
                break
            cur.execute(
                f"""
                SELECT CAST(substr(payment_date, 12, 2) AS INTEGER), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
                FROM product_orders WHERE payment_date >= ? AND payment_date < ?
                GROUP BY 1
                """,
                (ds.strftime(FMT), (ds + timedelta(days=1)).strftime(FMT)),
            )
            by_hour = {h: v for h, v in cur.fetchall() if h is not None}
            total = sum(by_hour.values())
            if total <= 0:
                continue
            cum_now = _range_stats(cur, ds, ds + offset)[1]
            days.append((by_hour, total, cum_now))
            if len(days) >= PACE_WEEKS:
                break
    finally:
        conn.close()

    result = {
        "state": "unknown", "level": "unknown", "label": "비교 자료 부족", "n_days": len(days),
        "band": [], "today_cum": today_cum, "low": None, "high": None, "median": None, "vs_median_pct": None,
        "share_pct": None, "wide": False, "stale": False,
    }
    if len(days) < 3:
        return result

    def margin_range(values):
        return (int(round(min(values) * (1 - USUAL_MARGIN))), int(round(max(values) * (1 + USUAL_MARGIN))),
                int(round(_median(values))))

    # 차트 띠: 0~23시 각 시각 '끝'까지의 누적 매출
    band = []
    run = [0] * len(days)
    for h in range(24):
        for i, (by_hour, _, _) in enumerate(days):
            run[i] += by_hour.get(h, 0)
        lo, hi, med = margin_range(run)
        band.append({"hour": h, "low": lo, "high": hi, "median": med})
    result["band"] = band

    totals = [t for _, t, _ in days]
    result["wide"] = min(totals) > 0 and max(totals) / min(totals) > USUAL_WIDE_RATIO

    shares = [c / t for _, t, c in days]
    median_share = _median(shares)
    result["share_pct"] = int(round(median_share * 100))
    if median_share < USUAL_MIN_SHARE:
        result.update(state="early", level="quiet", label="아직 비교 전")
        return result
    lo, hi, med = margin_range([c for _, _, c in days])
    result.update(low=lo, high=hi, median=med)
    if med > 0:
        result["vs_median_pct"] = int(round((today_cum - med) / med * 100))
    if sync_age_min is not None and sync_age_min > SYNC_STALE_MINUTES:
        result.update(state="stale", level="stale", label="동기화 지연", stale=True)
        return result
    if today_cum > hi:
        result.update(state="above", level="ok", label="평소보다 높아요")
    elif today_cum < lo:
        result.update(state="below", level="notice", label="평소보다 낮아요")
    else:
        result.update(state="within", level="normal", label="평소 범위 안")
    return result


def _poisson_tail(k, lam):
    """평균 lam인 포아송에서 k건 이상 나올 확률."""
    if lam <= 0:
        return 0.0
    term = math.exp(-lam)
    below = 0.0
    for i in range(int(k)):
        below += term
        term *= lam / (i + 1)
    return max(0.0, 1.0 - below)


def _rank_competition(counts):
    """{기종: 건수} -> [(순위, 기종, 건수)]. 건수 많은 순이고, 같은 건수는 같은 순위(1, 2, 2, 4).
    건수가 RANK_MIN_COUNT 미만인 기종은 순위에 올리지 않습니다. 건수가 같으면 이름순으로 고정해서 화면이 흔들리지 않게 합니다."""
    items = sorted(((m, c) for m, c in counts.items() if c >= RANK_MIN_COUNT), key=lambda x: (-x[1], x[0]))
    out = []
    last_count, rank = None, 0
    for i, (m, c) in enumerate(items, start=1):
        if c != last_count:
            rank, last_count = i, c
        out.append((rank, m, c))
    return out


def get_hot_models(now, sync_age_min):
    """[최근 30분 화면] 인기 기종 TOP5 + 지금 뜨는 기종.
    - 순위: 최근 3시간 기종별 주문 건수(같은 주문번호는 1건). 구간 전체 기종 주문이 RANK_MIN_ORDERS건 미만이면 순위를 보류합니다.
      각 줄에는 '평소 대비'(지난 28일 같은 시각대, 최근 7일이 더 높으면 그쪽)와 직전 3시간 대비 순위 변화를 붙입니다.
    - 급증: 최근 60분 건수를 같은 기준의 평소와 비교해서 '평소엔 거의 없는 몰림'만 골라냅니다.
      건수·배수·우연일 확률 세 조건을 모두 넘어야 하며(예전과 같은 판정), 순위표의 해당 줄에 표시를 붙입니다.
      급증한 기종이 순위 밖이면 순위표 아래에 따로 붙입니다(순위가 보류된 때도 급증은 보여줍니다)."""
    window = HOT_WINDOW_MIN
    rwin = RANK_WINDOW_MIN
    smooth = HOT_SMOOTH_MIN
    rank_info = {
        "state": "unknown", "window_min": rwin, "start": (now - timedelta(minutes=rwin)).strftime("%H:%M"),
        "end": now.strftime("%H:%M"), "prev_start": (now - timedelta(minutes=2 * rwin)).strftime("%H:%M"),
        "prev_end": (now - timedelta(minutes=rwin)).strftime("%H:%M"),
        "total": 0, "min_orders": RANK_MIN_ORDERS, "rows": [], "extra": [],
    }
    result = {
        "state": "unknown", "items": [], "more": 0, "window_min": window, "base_days": 0,
        "as_of": now.strftime("%H:%M"), "rank": rank_info,
    }
    if sync_age_min is not None and sync_age_min > SYNC_STALE_MINUTES:
        result["state"] = "stale"
        rank_info["state"] = "stale"
        return result

    span_start = now - timedelta(days=HOT_BASE_DAYS) - timedelta(minutes=max(window, rwin) + smooth)
    conn = get_connection()
    try:
        cur = conn.cursor()
        first_full = _first_full_day(cur)
        cur.execute(
            """
            SELECT payment_date, model_name, order_id
            FROM product_orders
            WHERE payment_date >= ? AND payment_date <= ? AND model_name IS NOT NULL AND model_name <> ''
            """,
            (span_start.strftime(FMT), now.strftime(FMT)),
        )
        rows = cur.fetchall()
    finally:
        conn.close()

    def _days_with_data(win):
        return [b for b in range(1, HOT_BASE_DAYS + 1)
                if first_full is not None and now - timedelta(days=b) - timedelta(minutes=win + smooth) >= first_full]

    valid_days = _days_with_data(window)           # 급증 판정용 평소 기준 날짜
    valid_days_r = _days_with_data(rwin)           # 순위의 '평소 대비'용 평소 기준 날짜
    valid_set, valid_set_r = set(valid_days), set(valid_days_r)
    n_days, n_days_r = len(valid_days), len(valid_days_r)
    have_base = n_days >= HOT_MIN_BASE_DAYS
    have_base_r = n_days_r >= HOT_MIN_BASE_DAYS
    result["base_days"] = n_days

    now_abs = now.toordinal() * 1440 + now.hour * 60 + now.minute + now.second / 60.0
    day_cache = {}
    cur_orders = {}      # 기종 -> 최근 60분 주문번호 집합 (급증 판정)
    rank_orders = {}     # 기종 -> 최근 3시간 주문번호 집합 (순위)
    prev_orders = {}     # 기종 -> 그 직전 3시간 주문번호 집합 (순위 변화)
    base28, base7, seen_base = {}, {}, set()      # 급증 판정의 평소 (60분 구간)
    rbase28, rbase7, seen_rbase = {}, {}, set()   # 순위 '평소 대비'의 평소 (3시간 구간)
    for payment_date, model, order_id in rows:
        text = str(payment_date)
        ordinal = day_cache.get(text[:10])
        if ordinal is None:
            try:
                ordinal = datetime.strptime(text[:10], "%Y-%m-%d").toordinal()
            except ValueError:
                continue
            day_cache[text[:10]] = ordinal
        try:
            minute_abs = ordinal * 1440 + int(text[11:13]) * 60 + int(text[14:16]) + int(text[17:19]) / 60.0
        except ValueError:
            continue
        delta = now_abs - minute_abs            # 지금으로부터 몇 분 전인지
        if 0 <= delta <= rwin:
            rank_orders.setdefault(model, set()).add(order_id)
            if delta <= window:
                cur_orders.setdefault(model, set()).add(order_id)
            continue
        if rwin < delta <= 2 * rwin:
            prev_orders.setdefault(model, set()).add(order_id)
            continue
        b = int((delta + smooth) // 1440)       # 며칠 전 같은 시각대인지 (기준 구간 = 같은 시각 N분 + 앞뒤 smooth분)
        if b < 1 or b > HOT_BASE_DAYS:
            continue
        if b in valid_set and delta <= b * 1440 + window + smooth:
            key = (model, order_id, b)
            if key not in seen_base:
                seen_base.add(key)
                base28[model] = base28.get(model, 0) + 1
                if b <= HOT_RECENT_DAYS:
                    base7[model] = base7.get(model, 0) + 1
        if b in valid_set_r and delta <= b * 1440 + rwin + smooth:
            key = (model, order_id, b)
            if key not in seen_rbase:
                seen_rbase.add(key)
                rbase28[model] = rbase28.get(model, 0) + 1
                if b <= HOT_RECENT_DAYS:
                    rbase7[model] = rbase7.get(model, 0) + 1

    # ---- 급증 판정 (예전과 같은 기준) ----
    hours_per_day = (window + 2 * smooth) / 60.0
    recent_days = min(HOT_RECENT_DAYS, max(1, sum(1 for b in valid_days if b <= HOT_RECENT_DAYS)))
    flagged = []
    if have_base:
        for model, orders in cur_orders.items():
            k = len(orders)
            if k < HOT_MIN_COUNT:
                continue
            rate28 = base28.get(model, 0) / n_days / hours_per_day
            rate7 = base7.get(model, 0) / recent_days / hours_per_day
            lam = max(rate28, rate7, HOT_RATE_FLOOR)
            if k < HOT_MIN_RATIO * lam:
                continue
            p = _poisson_tail(k, lam)
            if p >= HOT_MAX_P:
                continue
            flagged.append({"model": model, "count": k, "expected": round(lam, 1), "ratio": round(k / lam, 1), "p": p})
    flagged.sort(key=lambda x: (x["p"], -x["count"]))
    flag_by_model = {f["model"]: {k: v for k, v in f.items() if k not in ("model", "p")} for f in flagged}

    # ---- 인기 기종 순위 ----
    total = len(set().union(*rank_orders.values())) if rank_orders else 0
    rank_info["total"] = total
    counts_now = {m: len(o) for m, o in rank_orders.items()}
    if total < RANK_MIN_ORDERS:
        rank_info["state"] = "few"
        ranked = []
    else:
        ranked = _rank_competition(counts_now)
        rank_info["state"] = "ok" if ranked else "flat"

    prev_total = len(set().union(*prev_orders.values())) if prev_orders else 0
    prev_rank = None                                # 직전 3시간도 순위를 매길 만큼 주문이 있었을 때만 순위 변화를 계산
    if prev_total >= RANK_MIN_ORDERS:
        prev_rank = {m: rk for rk, m, _ in _rank_competition({m: len(o) for m, o in prev_orders.items()})}

    rhours_per_day = (rwin + 2 * smooth) / 60.0
    recent_days_r = min(HOT_RECENT_DAYS, max(1, sum(1 for b in valid_days_r if b <= HOT_RECENT_DAYS)))

    def _vs(model, k):
        """평소 대비 배수와 구분(more/same/less). 평소 자료가 부족하면 (None, None)."""
        if not have_base_r:
            return None, None
        r28 = rbase28.get(model, 0) / n_days_r / rhours_per_day
        r7 = rbase7.get(model, 0) / recent_days_r / rhours_per_day
        lam = max(r28, r7, HOT_RATE_FLOOR)
        ratio = k / (lam * rwin / 60.0)
        kind = "more" if ratio >= RANK_VS_HIGH else ("less" if ratio <= RANK_VS_LOW else "same")
        return round(ratio, 1), kind

    def _change(model, rk):
        if prev_rank is None or rk is None:
            return None
        if model not in prev_rank:
            return {"dir": "new", "n": 0}
        diff = prev_rank[model] - rk
        return {"dir": "up" if diff > 0 else ("down" if diff < 0 else "same"), "n": abs(diff)}

    def _row(rk, model, k):
        ratio, kind = _vs(model, k)
        return {"rank": rk, "model": model, "count": k, "ratio": ratio, "vs": kind,
                "change": _change(model, rk), "hot": flag_by_model.get(model)}

    shown = [_row(rk, m, c) for rk, m, c in ranked[:RANK_TOP]]
    shown_models = {r["model"] for r in shown}
    rank_of = {m: rk for rk, m, _ in ranked}
    extra = []
    for f in flagged:                               # 급증했는데 순위표에 없는 기종은 아래에 따로 붙임
        if f["model"] in shown_models or len(extra) >= HOT_MAX_SHOW:
            continue
        extra.append(_row(rank_of.get(f["model"]), f["model"], counts_now.get(f["model"], f["count"])))
    rank_info["rows"] = shown
    rank_info["extra"] = extra

    hot_shown = sum(1 for r in shown if r["hot"]) + len(extra)
    result["items"] = [{k: v for k, v in f.items() if k != "p"} for f in flagged[:HOT_MAX_SHOW]]
    result["more"] = max(0, len(flagged) - hot_shown)
    result["state"] = "hot" if flagged else ("calm" if have_base else "unknown")
    return result


def get_inflow_order_stats(start_iso, end_iso, compare_start_iso, compare_end_iso, limit=10, compare_same_end_iso=None):
    """[오늘 화면] 유입경로별 주문 건수·매출·건당 금액 (+ 비교일의 건당 금액).
    경로 이름은 유입경로 차트와 같은 기준(COALESCE(inflow_path, '(알 수 없음)'))입니다.
    건수는 평균 객단가와 같은 방식(order_id 중복 제거)이고, 비교일은 하루 전체의 '건당 금액'만 비교합니다
    (건수·매출은 하루가 다 지난 날과 진행 중인 오늘을 직접 비교할 수 없어서).

    compare_same_end_iso 를 주면(비교일의 '오늘과 같은 시각'까지) 흐름 막대 화면용 'flow' 도 함께 돌려줍니다:
    경로별 비교일 같은 시각까지의 건수(눈금), 건수 증감(up/down/flat/new/None), 오늘 전체 평균 건당 금액 대비 단계(high/same/low/None).
    표의 각 줄(rows·total)에도 비교일 같은 시각까지의 매출 'cmp_revenue' 와 매출 증감률 'revenue_pct'(주문이 5건 미만이면 None)를 붙입니다."""
    group_expr = "COALESCE(inflow_path, '(알 수 없음)')"
    sql = f"""
        SELECT {group_expr} AS grp, COUNT(DISTINCT order_id), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) AS revenue
        FROM product_orders
        WHERE payment_date >= ? AND payment_date < ?
        GROUP BY grp
        ORDER BY revenue DESC
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(sql, (start_iso, end_iso))
        today_rows = cur.fetchall()
        cur.execute(sql, (compare_start_iso, compare_end_iso))
        compare_map = {name: (orders, revenue) for name, orders, revenue in cur.fetchall()}
        # '전체' 줄은 경로별 건수를 더하지 않고 따로 셈 (한 주문의 상품들이 서로 다른 경로로 잡히면 경로별 합이 더 커지므로)
        total_sql = f"SELECT COUNT(DISTINCT order_id), COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0) FROM product_orders WHERE payment_date >= ? AND payment_date < ?"
        cur.execute(total_sql, (start_iso, end_iso))
        total_orders, total_revenue = cur.fetchone()
        cur.execute(total_sql, (compare_start_iso, compare_end_iso))
        c_total_orders, c_total_revenue = cur.fetchone()
        same_map, same_total_orders = None, None
        same_rev_map, same_total_revenue = {}, None
        if compare_same_end_iso:
            # 비교일의 같은 시각까지(예: 어제 00:00~20:00)의 경로별 건수·매출 — 오늘과 공정하게 맞대어 보기 위한 값
            cur.execute(sql, (compare_start_iso, compare_same_end_iso))
            same_rows = cur.fetchall()
            same_map = {name: orders for name, orders, _ in same_rows}
            same_rev_map = {name: revenue for name, _, revenue in same_rows}
            cur.execute(total_sql, (compare_start_iso, compare_same_end_iso))
            same_total_orders, same_total_revenue = cur.fetchone()
    finally:
        conn.close()

    def avg(orders, revenue):
        return int(round(revenue / orders)) if orders else None

    def pct(today_avg, compare_avg, orders):
        # 건수가 너무 적으면 건당 금액이 한두 건에 크게 흔들려서 증감률을 표시하지 않음
        if today_avg is None or not compare_avg or orders < INFLOW_MIN_ORDERS_FOR_DELTA:
            return None
        return round((today_avg - compare_avg) / compare_avg * 100, 1)

    def same_time(orders, revenue, s_orders, s_revenue):
        """비교일 같은 시각까지의 매출과 증감률. 같은 시각 자료를 받지 않았으면 키를 아예 붙이지 않음."""
        if same_map is None:
            return {}
        return {"cmp_revenue": int(s_revenue or 0), "revenue_pct": _inflow_revenue_pct(revenue, s_revenue, orders, s_orders)}

    top = today_rows[:limit]
    rest = today_rows[limit:]
    top_names = {name for name, _, _ in top}
    rows = []
    for name, orders, revenue in top:
        c_orders, c_revenue = compare_map.get(name, (0, 0))
        a, ca = avg(orders, revenue), avg(c_orders, c_revenue)
        rows.append({"name": name, "orders": orders, "revenue": revenue, "avg": a,
                     "compare_avg": ca, "avg_pct": pct(a, ca, orders),
                     **same_time(orders, revenue, (same_map or {}).get(name, 0), same_rev_map.get(name, 0))})
    if rest:
        orders = sum(o for _, o, _ in rest)
        revenue = sum(r for _, _, r in rest)
        c_orders = sum(o for n, (o, _) in compare_map.items() if n not in top_names)
        c_revenue = sum(r for n, (_, r) in compare_map.items() if n not in top_names)
        a, ca = avg(orders, revenue), avg(c_orders, c_revenue)
        s_orders = sum(o for n, o in (same_map or {}).items() if n not in top_names)
        s_revenue = sum(r for n, r in same_rev_map.items() if n not in top_names)
        rows.append({"name": "기타", "orders": orders, "revenue": revenue, "avg": a,
                     "compare_avg": ca, "avg_pct": pct(a, ca, orders),
                     **same_time(orders, revenue, s_orders, s_revenue)})

    t_avg, c_avg = avg(total_orders, total_revenue), avg(c_total_orders, c_total_revenue)
    total = {"name": "전체", "orders": total_orders, "revenue": total_revenue, "avg": t_avg,
             "compare_avg": c_avg, "avg_pct": pct(t_avg, c_avg, total_orders),
             **same_time(total_orders, total_revenue, same_total_orders, same_total_revenue)}
    result = {"total": total, "rows": rows}
    if same_map is not None:
        result["flow"] = _inflow_flow(today_rows, same_map, total_orders, same_total_orders, t_avg)
        total["cmp_orders"] = same_total_orders
        total["orders_pct"], total["trend"] = _inflow_trend(total_orders, same_total_orders)
    return result


def _inflow_trend(orders, cmp_orders):
    """비교일 같은 시각 대비 건수 변화 -> (증감률 %, 'up'|'down'|'flat'|'new'|None).
    양쪽 모두 5건 미만이면 None(너무 작아서 판단하지 않음), 비교일엔 없었는데 새로 생겼으면 'new',
    변화가 10% 미만이거나 3건 미만이면 'flat'."""
    orders, cmp_orders = int(orders or 0), int(cmp_orders or 0)
    if max(orders, cmp_orders) < INFLOW_MIN_ORDERS_FOR_DELTA:
        return None, None
    if cmp_orders == 0:
        return None, "new"
    diff = orders - cmp_orders
    pct = round(diff / cmp_orders * 100, 1)
    if abs(pct) < INFLOW_FLAT_PCT or abs(diff) < INFLOW_FLAT_ABS:
        return pct, "flat"
    return pct, ("up" if diff > 0 else "down")


def _inflow_revenue_pct(revenue, cmp_revenue, orders, cmp_orders):
    """비교일 같은 시각 대비 매출 증감률(%). 양쪽 주문이 모두 5건 미만이거나 비교 매출이 0이면 None(판단하지 않음)."""
    if max(int(orders or 0), int(cmp_orders or 0)) < INFLOW_MIN_ORDERS_FOR_DELTA or not cmp_revenue:
        return None
    return round((int(revenue or 0) - cmp_revenue) / cmp_revenue * 100, 1)


def _inflow_level(avg, total_avg, orders):
    """경로 건당 금액이 오늘 전체 평균과 비교해 높음/비슷/낮음. 주문이 5건 미만이면 None."""
    if avg is None or not total_avg or int(orders or 0) < INFLOW_MIN_ORDERS_FOR_DELTA:
        return None
    ratio = (avg - total_avg) / total_avg * 100
    if ratio >= INFLOW_LEVEL_PCT:
        return "high"
    if ratio <= -INFLOW_LEVEL_PCT:
        return "low"
    return "same"


def _inflow_flow(today_rows, same_map, total_orders, same_total_orders, total_avg):
    """흐름 막대 화면용 목록: 건수 많은 순(같으면 매출 많은 순)으로 경로를 세우고 경로마다 비교 정보를 붙임."""
    ordered = sorted(today_rows, key=lambda r: (-r[1], -r[2], r[0]))
    shown, extra = ordered[:INFLOW_FLOW_MAX_ITEMS], ordered[INFLOW_FLOW_MAX_ITEMS:]

    def item(name, orders, revenue, cmp_orders, is_other=False, n_routes=1):
        a = int(round(revenue / orders)) if orders else None
        pct, trend = _inflow_trend(orders, cmp_orders)
        share = round(min(orders / total_orders * 100, 100.0), 1) if total_orders else 0.0
        return {"name": name, "orders": orders, "share_pct": share, "cmp_orders": cmp_orders,
                "orders_pct": pct, "trend": trend, "avg": a, "avg_level": _inflow_level(a, total_avg, orders),
                "other": bool(is_other), "n_routes": n_routes}

    items = [item(name, orders, revenue, same_map.get(name, 0)) for name, orders, revenue in shown]
    if extra:
        names = {n for n, _, _ in extra}
        items.append(item("기타", sum(o for _, o, _ in extra), sum(r for _, _, r in extra),
                          sum(o for n, o in same_map.items() if n in names), True, len(extra)))
    return {"total_orders": total_orders, "cmp_total_orders": same_total_orders, "items": items}


NEW_ORDER_FEED_MINUTES = 60   # 새 주문 알림용 목록이 되돌아보는 시간(동기화가 잠깐 늦어져도 놓치지 않게 30분보다 넉넉히)
NEW_ORDER_FEED_LIMIT = 60     # 목록 최대 개수(최신순)


def get_new_order_feed(now):
    """[최근 30분 화면] 새 주문 알림용 결제 목록(최신순).
    화면은 상품주문번호를 기억해 두었다가, 처음 보는 번호가 나타나면 '새 주문'으로 알립니다.
    (결제 시각이 아니라 번호로 구분하므로 동기화가 늦게 들어온 주문도 놓치지 않습니다.)"""
    start = (now - timedelta(minutes=NEW_ORDER_FEED_MINUTES)).strftime(FMT)
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT product_order_id, order_id, product_name, quantity, {ADJUSTED_AMOUNT_SQL}, substr(payment_date, 12, 8)
            FROM product_orders
            WHERE payment_date >= ? AND payment_date <= ?
            ORDER BY payment_date DESC, product_order_id DESC
            LIMIT ?
            """,
            (start, now.strftime(FMT), NEW_ORDER_FEED_LIMIT),
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return [
        {
            "id": str(r[0]),
            "order_id": str(r[1]) if r[1] is not None else None,
            "name": r[2] or "",
            "qty": r[3] or 0,
            "amount": r[4] or 0,
            "time": r[5] or "",
        }
        for r in rows
    ]


try:
    import rank_pins
    import rank_stats as _rank_stats_mod
except ImportError:
    rank_pins = None
    _rank_stats_mod = None
_rank_pins_error_logged = False


def categorize_product_name(name):
    """상품명 하나의 카테고리(통계의 '카테고리별 매출'·판매량 탭과 똑같은 CATEGORY_RULES 규칙, 어디에도 안 걸리면 '기타')."""
    conn = sqlite3.connect(":memory:")
    try:
        return _category_of(conn, name)
    finally:
        conn.close()


def _category_of(conn, name):
    # 통계가 쓰는 SQL 규칙을 그대로 빌려 와서(규칙이 하나로만 관리되도록) 글자 하나에 적용
    sql = "SELECT " + _category_case_sql("product_name", "model_name") + " FROM (SELECT ? AS product_name, '' AS model_name)"
    return conn.execute(sql, (str(name or ""),)).fetchone()[0]


def get_rank_pins_panel():
    """오늘 화면의 '관심 키워드 순위' 구역에 실을 정보 (순위 화면에서 ★로 지정한 키워드만).
    키워드는 상품 묶음(통계의 카테고리 규칙)별로 나뉘고, 묶음은 순위 시트 순서대로, 묶음 안은 월 검색수 순입니다.
    지정이 없거나, 순위 수집이 아직 없거나, 읽는 중 문제가 생기면 None - 화면의 다른 부분에는 영향을 주지 않습니다."""
    global _rank_pins_error_logged
    if rank_pins is None or _rank_stats_mod is None:
        return None
    try:
        ids = rank_pins.load(_rank_stats_mod.rank_dir())
        if not ids:
            return None
        payload = _rank_stats_mod.cached_list(1)
        conn = sqlite3.connect(":memory:")
        try:
            return rank_pins.build_panel(ids, payload, _rank_stats_mod._short,
                                         group_fn=lambda nm: _category_of(conn, nm), last_group=CATEGORY_DEFAULT)
        finally:
            conn.close()
    except Exception as e:  # 순위 때문에 대시보드가 멈추면 안 되므로 모든 예외를 삼킴
        if not _rank_pins_error_logged:
            _rank_pins_error_logged = True
            print(f"관심 키워드 순위 꺼짐(읽기 오류): {type(e).__name__}")
        return None


_rank_hint_error_logged = False


def get_rank_hint(now):
    """30분 화면의 '방문자 변화 원인 힌트'. 방문자가 어제 같은 시간보다 20% 이상 늘거나 줄었을 때만 값이 있고,
    그 외(변화가 작음, 지정 키워드 없음, 순위 기록이 오래됨, 읽기 오류)에는 None - 화면의 다른 부분에는 영향을 주지 않습니다.
    방문자 비교는 화면 카드의 값을 빌려 쓰지 않고, 수집이 끝난 구간만으로 여기서 새로 계산합니다(get_settled_visitor_comparison):
    방문자 기록이 정각보다 늦게 들어오는 동안 '0명, 어제보다 100% 적음'으로 잘못 판단하는 일을 막기 위해서입니다."""
    global _rank_hint_error_logged
    if rank_pins is None:
        return None
    try:
        comp_yesterday = get_settled_visitor_comparison(now, 1, "어제")
        if not comp_yesterday or rank_pins.hint_trigger(comp_yesterday) is None:
            return None            # 방문자 변화가 작은 평소에는 순위 데이터를 읽지도 않음
        comp_week = get_settled_visitor_comparison(now, 7, "1주일 전")
        return rank_pins.build_hint(get_rank_pins_panel(), comp_yesterday, comp_week, now)
    except Exception as e:  # 힌트 때문에 대시보드가 멈추면 안 되므로 모든 예외를 삼킴
        if not _rank_hint_error_logged:
            _rank_hint_error_logged = True
            print(f"방문자 원인 힌트 꺼짐(계산 오류): {type(e).__name__}")
        return None


def pins_as_script_json(panel) -> str:
    """<script> 안에 그대로 넣어도 안전한 JSON (키워드·상품명에 </script> 같은 글자가 있어도 깨지지 않게)"""
    return (
        json.dumps(panel, ensure_ascii=False)
        .replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
        .replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")
    )


def get_live_snapshot(
    period: str, compare_mode: str = "yesterday", compare_date_str: str = None, settle_date_str: str = None
) -> dict:
    """자동 새로고침용 JSON 스냅샷. render_period_page와 별개의 가벼운 함수로,
    페이지 전체를 다시 그리지 않고 화면 요소들을 JS로 갱신할 때 씁니다."""
    now = datetime.now(KST)
    start_iso, end_iso, period_label = get_period_range(period, now)
    data = get_period_summary(start_iso, end_iso)

    result = {
        "period_label": period_label,               # 화면의 "오늘 (16:00 기준)" - 금액과 같은 응답에 실어 항상 함께 바뀌게 함
        "page_date": now.strftime("%Y-%m-%d"),      # 화면을 연 날과 달라지면(자정) 날짜 표기까지 새로 그리기 위함
        "last_sync": data["last_sync"],
        "total_gross": data["total_gross"],
        "total_count": data["total_count"],
        "cancel_amount": data["cancel_amount"],
        "cancel_count": data["cancel_count"],
        "net_amount": data["net_amount_with_returns"] if period == "today" else data["net_amount"],
        "return_amount": data["return_amount"],
        "return_count": data["return_count"],
        "recent_orders": data["recent_orders"],
    }

    if period == "today":
        max_hour = now.hour - 1
        result["hourly"] = get_hourly_breakdown(start_iso, end_iso, max_hour)
        result["cancel_hourly"] = get_hourly_breakdown_cancel_return(start_iso, end_iso, max_hour)

        yesterday_dt = now - timedelta(days=1)
        week_ago_dt = now - timedelta(days=7)
        if compare_mode == "custom" and compare_date_str:
            try:
                compare_target_date = datetime.strptime(compare_date_str, "%Y-%m-%d").date()
            except ValueError:
                compare_target_date = yesterday_dt.date()
        elif compare_mode == "week":
            compare_target_date = week_ago_dt.date()
        else:
            compare_target_date = yesterday_dt.date()

        compare_day_start = datetime.combine(compare_target_date, datetime.min.time()).replace(tzinfo=KST)
        compare_day_end = compare_day_start + timedelta(days=1)
        compare_start_str = compare_day_start.strftime(FMT)
        compare_end_str = compare_day_end.strftime(FMT)
        result["compare_hourly"] = get_hourly_breakdown(compare_start_str, compare_end_str, 23)
        result["compare_cancel_hourly"] = get_hourly_breakdown_cancel_return(compare_start_str, compare_end_str, 23)

        result["top_products"] = get_top_grouped_with_compare(
            "product_name", start_iso, end_iso, compare_start_str, compare_end_str
        )
        result["category"] = get_category_breakdown_with_compare(start_iso, end_iso, compare_start_str, compare_end_str)

        result["comparison_total_yesterday"] = get_day_comparison(now, data["total_gross"], 1, "어제")
        result["comparison_total_week"] = get_day_comparison(now, data["total_gross"], 7, "1주일 전")
        result["comparison_total_custom"] = get_custom_day_comparison(
            now, data["total_gross"], compare_mode, compare_target_date
        )
        # 취소/반품 비교 배지는 화면에서 뺐으니 여기서도 계산 생략

        # 평균 객단가
        result["aov"] = get_average_order_value(start_iso, end_iso, data["total_gross"])

        # 정산 예정금 (실데이터)
        result["settlement_info"] = get_real_settlement_info()

        # 오늘/직접 선택한 날짜의 정산완료
        today_str = now.strftime("%Y-%m-%d")
        settle_date_value = settle_date_str if settle_date_str else today_str
        try:
            settle_date_dt = datetime.strptime(settle_date_value, "%Y-%m-%d")
        except ValueError:
            settle_date_value = today_str
            settle_date_dt = now
        result["settle_date_label"] = "오늘" if settle_date_value == today_str else f"{settle_date_dt.month}/{settle_date_dt.day}"
        result["today_completed_settlement"] = get_completed_settlement_for_date(settle_date_value)

        # 다음 정산 예상 기준금액 (베타)
        result["window_revenue"] = get_fixed_window_revenue()
        result["prev_window_revenue"] = get_previous_finalized_window_revenue()
        result["today_visitor_stats"] = get_recent_visitor_stats()
        result["next_update"] = (now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)).strftime("%H:%M")
        result["visitor_comparison_yesterday"] = get_visitor_cumulative_comparison(now, 1, "어제")
        result["visitor_comparison_week"] = get_visitor_cumulative_comparison(now, 7, "1주일 전")
        result["visitor_hourly"] = get_hourly_visitor_breakdown(now.date(), now.hour)
        result["compare_visitor_hourly"] = get_hourly_visitor_breakdown(compare_target_date, 23)
        result["new_returning"] = get_new_vs_returning(start_iso, end_iso)
        result["day_forecast"] = _safe_insight("마감 예상", get_day_end_forecast, now)
        today_sync_age = _safe_insight("동기화 시각", get_sync_age_minutes, now)
        result["usual_range"] = _safe_insight("평소 범위", get_usual_range, now, today_sync_age)
        # 흐름 막대용: 비교일의 '오늘과 같은 시각'(정시)까지 — 오늘 00:00~정시와 같은 길이
        elapsed = now.replace(minute=0, second=0, microsecond=0) - now.replace(hour=0, minute=0, second=0, microsecond=0)
        compare_same_end_str = (compare_day_start + elapsed).strftime(FMT)
        result["inflow_stats"] = _safe_insight(
            "유입경로 건수", get_inflow_order_stats, start_iso, end_iso, compare_start_str, compare_end_str,
            10, compare_same_end_str
        )

    elif period == "recent":
        start_dt = now - timedelta(minutes=RECENT_MINUTES)
        result["minute"] = get_minute_breakdown(start_dt, now)

        realtime_today_total = get_realtime_today_total(now)
        current_hour = get_current_hour_total(now)
        result["realtime_today_total"] = realtime_today_total
        result["current_hour"] = current_hour
        result["realtime_comparison_yesterday"] = get_realtime_comparison(now, realtime_today_total, 1, "어제")
        result["realtime_comparison_week"] = get_realtime_comparison(now, realtime_today_total, 7, "1주일 전")
        result["current_hour_comparison_yesterday"] = get_current_hour_comparison(
            now, current_hour["total"], 1, "어제"
        )
        result["current_hour_comparison_week"] = get_current_hour_comparison(
            now, current_hour["total"], 7, "1주일 전"
        )
        result["top_products"] = get_top_products(start_iso, end_iso)
        result["top_inflow"] = get_top_inflow_paths(start_iso, end_iso)
        result["category"] = get_category_breakdown(start_iso, end_iso)
        result["recent_visitor_stats"] = get_recent_visitor_stats()
        result["visitor_window_comparison_yesterday"] = get_visitor_window_comparison(now, 30, 1, "어제")
        result["visitor_window_comparison_week"] = get_visitor_window_comparison(now, 30, 7, "1주일 전")
        result["new_returning"] = get_new_vs_returning(start_iso, end_iso)
        sync_age_min = _safe_insight("동기화 시각", get_sync_age_minutes, now)
        result["sales_pace"] = _safe_insight("판매 속도", get_sales_pace, now, sync_age_min)
        result["last_payment"] = _safe_insight("마지막 결제", get_last_payment_status, now, sync_age_min)
        result["new_orders"] = _safe_insight("새 주문 알림", get_new_order_feed, now)
        result["hot_models"] = _safe_insight("지금 뜨는 기종", get_hot_models, now, sync_age_min)

    return result


# ===================== 외부 도구용 읽기 전용 상품 내보내기 (/api/export/ad-products) =====================
# 광고 도구 같은 '별도 프로그램'이 상품 목록과 최근 판매 실적을 가져가기 위한 주소.
# - 로그인(세션)과 완전히 별개이며, 요청 머리글 X-Export-Token 이 .env의 EXPORT_TOKEN 과 같아야만 응답함.
# - 이 주소는 조회(GET)만 하고 DB에 아무것도 쓰지 않음. 토큰으로는 다른 어떤 주소/기능도 열리지 않음
#   (세션을 만들지 않고, 다른 라우트는 이 토큰을 아예 보지 않음).
# - 토큰은 주소창(쿼리스트링)이 아니라 머리글로만 받음 - 접속 기록/브라우저 기록에 남지 않게 하기 위함.
# - EXPORT_TOKEN 이 비어 있거나 24자 미만이면 이 기능은 꺼진 상태(누가 어떤 값을 보내도 401).
EXPORT_TOKEN = os.getenv("EXPORT_TOKEN", "").strip()
EXPORT_TOKEN_MIN_LENGTH = 24
# 상품 주소를 만들 때 쓰는 스토어 주소. 예) https://smartstore.naver.com/내스토어주소
# 비워두면 productUrl 은 null (스토어 주소를 추측해서 틀린 링크를 내보내지 않기 위함).
SMARTSTORE_URL_BASE = os.getenv("SMARTSTORE_URL_BASE", "").strip().rstrip("/")
_export_logger = logging.getLogger("dashboard.export")

# 네이버 커머스 API 상품 상태(statusType) -> 광고 도구에 내보낼 표기.
# 판매중(SALE)/품절(OUTOFSTOCK) 외의 모든 상태(판매중지, 판매종료, 승인대기, 금지 등)는
# '판매중지'로 묶음 - 어쨌든 지금 팔리지 않는 상품이라 광고 대상에서 빠져야 하므로.
_PRODUCT_STATUS_LABELS = {"SALE": "판매중", "OUTOFSTOCK": "품절"}
_PRODUCT_STATUS_OTHER = "판매중지"


def _export_token_ok() -> bool:
    if len(EXPORT_TOKEN) < EXPORT_TOKEN_MIN_LENGTH:
        return False
    provided = request.headers.get("X-Export-Token", "")
    return hmac.compare_digest(provided.encode("utf-8"), EXPORT_TOKEN.encode("utf-8"))


def _category_for_name(name, model=None) -> str:
    """상품명(+모델명)으로 카테고리 판정 - _category_case_sql()(판매량 통계에서 쓰는 SQL)과 같은 규칙을
    파이썬으로 옮긴 것. 주문 이력이 없는 상품(카탈로그에만 있는 상품)에도 같은 기준을 쓰기 위함."""
    text = name or ""
    model_text = model or ""
    for rule in CATEGORY_RULES:
        category, includes, excludes, brand_words = _unpack_category_rule(rule)
        if not all((any(k in text for k in kw) if isinstance(kw, (tuple, list)) else kw in text)
                   for kw in includes):
            continue
        if any(kw in text for kw in excludes):
            continue
        if brand_words and not any(kw in text or kw in model_text for kw in brand_words):
            continue
        return category
    return CATEGORY_DEFAULT


def _load_product_catalog(cur) -> dict:
    """products 테이블(스마트스토어 전체 상품 목록 - 별도 동기화 스크립트가 채움)이 있으면 읽어옴.
    아직 없으면(동기화 스크립트 도입 전) 빈 dict - 이 경우 주문 이력에 나온 상품만 내보냄."""
    cur.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'products'")
    if not cur.fetchone():
        return {}
    try:
        cur.execute("SELECT product_id, product_name, sale_price, status_type, product_url FROM products")
    except sqlite3.OperationalError:
        return {}
    catalog = {}
    for pid, name, price, status_type, url in cur.fetchall():
        if pid is None or str(pid).strip() == "":
            continue
        catalog[str(pid).strip()] = {
            "name": name,
            "price": price,
            "status_type": status_type,
            "url": url,
        }
    return catalog


def build_ad_products_export() -> dict:
    """광고 도구용 전체 상품 목록.
    - 대상: 카탈로그(products 테이블)의 모든 상품 + 주문 이력에 한 번이라도 나온 모든 상품(판매 여부 무관).
    - 한 줄 = (상품ID, 카테고리, 모델명). 판매량 통계와 같은 기준(취소 주문 제외, 결제금액 기준)으로
      같은 모델에 상품ID가 여러 개면 상품ID별로 따로 나옴.
    - sales7d/sales30d: 판매량 통계의 '최근 1주일'과 같은 기준 - 어제까지 완료된 7일/30일(오늘은 제외).
      count는 판매수량 합계, amount는 결제금액 합계."""
    now = datetime.now(KST)
    today = now.date()
    yesterday = today - timedelta(days=1)
    end_iso = _day_iso_range(today)[0]
    start7_iso = _day_iso_range(yesterday - timedelta(days=6))[0]
    start30_iso = _day_iso_range(yesterday - timedelta(days=29))[0]

    conn = get_connection()
    try:
        cur = conn.cursor()
        catalog = _load_product_catalog(cur)

        # 주문 이력에 나온 모든 상품의 '가장 최근 주문' 기준 상품명/모델명 (SQLite는 MAX()를 쓰면
        # 같은 줄의 다른 열 값을 그대로 돌려줌 - 한 번의 스캔으로 상품별 최신 행을 얻음)
        cur.execute(
            """
            SELECT product_id, product_name, model_name, MAX(payment_date)
            FROM product_orders
            WHERE product_id IS NOT NULL AND product_id != ''
            GROUP BY product_id
            """
        )
        latest = {str(r[0]): (r[1], r[2]) for r in cur.fetchall()}

        case_sql = _category_case_sql()
        cur.execute(
            f"""
            SELECT product_id, {case_sql} AS category, COALESCE(model_name, '미분류') AS model,
                   COALESCE(SUM(CASE WHEN payment_date >= ? THEN quantity ELSE 0 END), 0),
                   COALESCE(SUM(CASE WHEN payment_date >= ? THEN {ADJUSTED_AMOUNT_SQL} ELSE 0 END), 0),
                   COALESCE(SUM(quantity), 0),
                   COALESCE(SUM({ADJUSTED_AMOUNT_SQL}), 0)
            FROM product_orders
            WHERE product_id IS NOT NULL AND product_id != ''
              AND payment_date >= ? AND payment_date < ?
              AND product_order_status != 'CANCELED'
            GROUP BY product_id, category, model
            """,
            (start7_iso, start7_iso, start30_iso, end_iso),
        )
        sales = {}
        for pid, category, model, q7, a7, q30, a30 in cur.fetchall():
            sales.setdefault(str(pid), []).append((category, model, q7, a7, q30, a30))
    finally:
        conn.close()

    rows = []
    for pid in set(latest) | set(catalog):
        cat_info = catalog.get(pid)
        latest_name, latest_model = latest.get(pid, (None, None))
        product_name = (cat_info or {}).get("name") or latest_name or ""

        combos = sales.get(pid)
        if not combos:
            # 최근 30일 판매가 없는 상품도 목록에는 포함 - 가장 최근 주문 기준(없으면 상품명 기준)으로 분류
            combos = [(_category_for_name(latest_name or product_name, latest_model), latest_model or "미분류", 0, 0, 0, 0)]

        status = None
        sale_price = None
        url = None
        if cat_info:
            status_type = cat_info["status_type"]
            if status_type:
                status = _PRODUCT_STATUS_LABELS.get(str(status_type).upper(), _PRODUCT_STATUS_OTHER)
            sale_price = cat_info["price"]
            url = cat_info["url"]
        if not url and SMARTSTORE_URL_BASE:
            url = f"{SMARTSTORE_URL_BASE}/products/{pid}"

        for category, model, q7, a7, q30, a30 in combos:
            rows.append(
                {
                    "productId": pid,
                    "category": category,
                    "modelName": model,
                    "productName": product_name,
                    "salePrice": sale_price,
                    "status": status,
                    "productUrl": url,
                    "sales7d": {"count": int(q7), "amount": int(a7)},
                    "sales30d": {"count": int(q30), "amount": int(a30)},
                }
            )

    rows.sort(key=lambda r: (-r["sales30d"]["amount"], r["category"], r["modelName"], r["productId"]))
    return {"generatedAt": now.isoformat(timespec="seconds"), "products": rows}


@app.route("/api/export/ad-products", methods=["GET"])
def api_export_ad_products():
    headers = {
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
        "X-Robots-Tag": "noindex",
    }
    if not _export_token_ok():
        if len(EXPORT_TOKEN) < EXPORT_TOKEN_MIN_LENGTH:
            _export_logger.warning("광고 상품 내보내기 요청 거부(401): EXPORT_TOKEN 미설정 또는 %d자 미만 - 기능 꺼짐 (%s)",
                                   EXPORT_TOKEN_MIN_LENGTH, request.remote_addr)
        else:
            _export_logger.warning("광고 상품 내보내기 요청 거부(401): 토큰 불일치 (%s)", request.remote_addr)
        return Response('{"error":"unauthorized"}', status=401, mimetype="application/json", headers=headers)

    data = cached_api_result(("export-ad-products",), build_ad_products_export, ttl=300, max_stale=1800)
    body = json.dumps(data, ensure_ascii=False)
    return Response(body, status=200, mimetype="application/json", headers=headers)


@app.route("/ping")
def ping():
    """초경량 생존 확인용 - DB/로그인 없이 바로 응답. (브라우저 쪽 전체 새로고침 전 네트워크 확인용으로,
    예전엔 페이지 자체를 HEAD로 불러서 서버가 페이지 전체를 계산했었음)"""
    return "ok", 200, {"Cache-Control": "no-store"}


# 오늘 화면은 정시마다 집계가 넘어감. 정각 직전에 결제된 주문은 1분 주기 동기화를 거쳐 조금 늦게 들어오므로,
# 정각 직후에 한 번(시간 표기·금액 전환), 이 시간(초)이 지난 뒤 한 번 더(늦게 들어온 주문까지) 새로 계산합니다.
HOUR_SETTLE_SECONDS = 75
HOUR_REFRESH_MARGIN = 3   # 경계를 확실히 넘긴 뒤 요청하도록 두는 여유(초)


def _today_hour_phase(now: datetime):
    """(저장값 구분용 이름, 다음에 새로 요청할 때까지 남은 초). 이름이 바뀌면 이전 시간대의 저장값은 쓰이지 않음."""
    passed = now.minute * 60 + now.second
    if passed < HOUR_SETTLE_SECONDS:
        return now.strftime("%Y%m%d%H") + "a", HOUR_SETTLE_SECONDS - passed + HOUR_REFRESH_MARGIN
    return now.strftime("%Y%m%d%H") + "b", 3600 - passed + HOUR_REFRESH_MARGIN


@app.route("/api/today")
@login_required
def api_today():
    compare_mode = request.args.get("compare", "yesterday")
    if compare_mode not in ("yesterday", "week", "custom"):
        compare_mode = "yesterday"
    compare_date_str = request.args.get("date")
    settle_date_str = request.args.get("settle_date")
    hour_phase, next_refresh_in = _today_hour_phase(datetime.now(KST))
    snapshot = cached_api_result(
        ("today", hour_phase, compare_mode, compare_date_str, settle_date_str),
        lambda: get_live_snapshot(
            "today", compare_mode=compare_mode, compare_date_str=compare_date_str, settle_date_str=settle_date_str
        ),
    )
    # 관심 키워드 순위는 저장해 둔 스냅샷(최대 2분 묵음)에 넣지 않고 요청마다 새로 붙임:
    # 순위 화면에서 방금 지정·해제한 것이 오늘 화면을 열자마자 되돌아가 보이면 안 되므로
    out = dict(snapshot)
    out["rank_pins"] = get_rank_pins_panel()
    out["next_refresh_in"] = next_refresh_in
    return jsonify(out)


@app.route("/api/recent")
@login_required
def api_recent():
    snapshot = cached_api_result(("recent",), lambda: get_live_snapshot("recent"))
    out = dict(snapshot)
    out["rank_hint"] = get_rank_hint(datetime.now(KST))
    return jsonify(out)


@app.route("/api/refund-details")
@login_required
def api_refund_details():
    refund_type = request.args.get("type")
    if refund_type not in ("cancel", "return"):
        return jsonify({"error": "invalid type"}), 400

    start_iso, end_iso, _ = get_period_range("today")
    if refund_type == "cancel":
        details = get_cancel_details(start_iso, end_iso)
    else:
        details = get_return_details(start_iso, end_iso)
    return jsonify({"details": details})


def render_period_page(
    period: str, compare_mode: str = "yesterday", compare_date_str: str = None, settle_date_str: str = None
):
    now = datetime.now(KST)
    start_iso, end_iso, label = get_period_range(period, now)
    data = get_period_summary(start_iso, end_iso)

    hourly_json = "[]"
    compare_hourly_json = "[]"
    cancel_hourly_json = "[]"
    compare_cancel_hourly_json = "[]"
    next_update = ""
    minute_json = "[]"
    comparison_total_yesterday = None
    comparison_total_week = None
    comparison_cancel_yesterday = None
    comparison_cancel_week = None
    comparison_return_yesterday = None
    comparison_return_week = None
    comparison_total_custom = None
    comparison_cancel_custom = None
    aov = None
    settlement_info = None
    window_revenue = None
    prev_window_revenue = None
    today_visitor_stats = None
    visitor_comparison_yesterday = None
    visitor_comparison_week = None
    visitor_hourly_json = "[]"
    compare_visitor_hourly_json = "[]"
    recent_visitor_stats = None
    visitor_window_comparison_yesterday = None
    visitor_window_comparison_week = None
    today_completed_settlement = None
    settle_date_value = datetime.now(KST).strftime("%Y-%m-%d")
    settle_date_label = "오늘"
    realtime_today_total = 0
    current_hour = None
    realtime_comparison_yesterday = None
    realtime_comparison_week = None
    current_hour_comparison_yesterday = None
    current_hour_comparison_week = None

    # 어제/1주일 전 날짜 라벨 (빠른 버튼 표시용, 항상 계산)
    yesterday_dt = now - timedelta(days=1)
    week_ago_dt = now - timedelta(days=7)
    yesterday_date_label = f"{yesterday_dt.month}/{yesterday_dt.day}"
    week_ago_date_label = f"{week_ago_dt.month}/{week_ago_dt.day}"

    # 그래프 점선(비교일 누적) 전용 - 상단 토글이 결정. 카드 배지와는 이제 무관함.
    compare_date_value = ""  # 날짜 입력창에 채워둘 값 (custom일 때만)
    if compare_mode == "custom" and compare_date_str:
        try:
            compare_target_date = datetime.strptime(compare_date_str, "%Y-%m-%d").date()
            compare_date_value = compare_date_str
        except ValueError:
            compare_mode = "yesterday"
            compare_target_date = yesterday_dt.date()
    elif compare_mode == "week":
        compare_target_date = week_ago_dt.date()
    else:
        compare_mode = "yesterday"
        compare_target_date = yesterday_dt.date()

    compare_label = f"{compare_target_date.month}/{compare_target_date.day}"

    if period == "today":
        max_hour = now.hour - 1  # 진행 중인 현재 시간은 제외 (정시까지만)
        hourly_json = json.dumps(get_hourly_breakdown(start_iso, end_iso, max_hour))
        cancel_hourly_json = json.dumps(
            get_hourly_breakdown_cancel_return(start_iso, end_iso, max_hour)
        )
        next_update = (now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)).strftime("%H:%M")

        # 카드 배지: 토글과 무관하게 항상 어제/1주일 전 둘 다 계산
        comparison_total_yesterday = get_day_comparison(now, data["total_gross"], 1, "어제")
        comparison_total_week = get_day_comparison(now, data["total_gross"], 7, "1주일 전")
        # 취소/반품은 고객이 만드는 이벤트라 "예측 흐름"이 아니라서, 어제/1주일전 대비
        # 배지는 화면에서 뺐습니다 (카드가 지저분해지기만 함) - 계산도 같이 생략
        # comparison_cancel_yesterday = get_day_comparison(
        #     now, data["cancel_amount"], 1, "어제", status_filter="CANCELED"
        # )
        # comparison_cancel_week = get_day_comparison(
        #     now, data["cancel_amount"], 7, "1주일 전", status_filter="CANCELED"
        # )
        # comparison_return_yesterday = get_day_comparison(
        #     now, data["return_amount"], 1, "어제", status_filter="RETURNED", date_column="last_changed_date"
        # )
        # comparison_return_week = get_day_comparison(
        #     now, data["return_amount"], 7, "1주일 전", status_filter="RETURNED", date_column="last_changed_date"
        # )

        # 직접 선택한 날짜가 있으면(custom 모드), 어제/1주일전 고정 배지에 더해
        # 그 날짜 비교 배지도 추가로 계산 (어제/1주일전과 겹치는 날짜면 굳이 중복 표기 안 함)
        comparison_total_custom = get_custom_day_comparison(
            now, data["total_gross"], compare_mode, compare_target_date
        )
        # comparison_cancel_custom도 화면에서 안 쓰니 계산 생략

        aov = get_average_order_value(start_iso, end_iso, data["total_gross"])
        settlement_info = get_real_settlement_info()
        window_revenue = get_fixed_window_revenue()
        prev_window_revenue = get_previous_finalized_window_revenue()
        today_visitor_stats = get_recent_visitor_stats()
        visitor_comparison_yesterday = get_visitor_cumulative_comparison(now, 1, "어제")
        visitor_comparison_week = get_visitor_cumulative_comparison(now, 7, "1주일 전")
        visitor_hourly_json = json.dumps(get_hourly_visitor_breakdown(now.date(), now.hour))
        compare_visitor_hourly_json = json.dumps(get_hourly_visitor_breakdown(compare_target_date, 23))

        # 오늘 정산완료 조회 날짜 - 기본은 오늘, 직접 고른 날짜가 있으면 그 날짜로
        today_str = now.strftime("%Y-%m-%d")
        if settle_date_str:
            try:
                datetime.strptime(settle_date_str, "%Y-%m-%d")
                settle_date_value = settle_date_str
            except ValueError:
                settle_date_value = today_str
        else:
            settle_date_value = today_str
        settle_date_dt = datetime.strptime(settle_date_value, "%Y-%m-%d")
        settle_date_label = "오늘" if settle_date_value == today_str else f"{settle_date_dt.month}/{settle_date_dt.day}"
        today_completed_settlement = get_completed_settlement_for_date(settle_date_value)

        # 그래프 점선용 비교일 (상단 토글이 고른 날짜 - 어제/1주일전/직접선택)
        compare_day_start = datetime.combine(compare_target_date, datetime.min.time()).replace(tzinfo=KST)
        compare_day_end = compare_day_start + timedelta(days=1)
        # 비교일은 이미 끝난(또는 데이터가 없는) 하루라서 0~23시 전체를 다 보여줌
        # (데이터가 없는 날짜를 골라도 그냥 0으로 채워진 빈 그래프가 되어 자연스럽게 "데이터 없음"으로 보임)
        compare_hourly_json = json.dumps(
            get_hourly_breakdown(compare_day_start.strftime(FMT), compare_day_end.strftime(FMT), 23)
        )
        compare_cancel_hourly_json = json.dumps(
            get_hourly_breakdown_cancel_return(compare_day_start.strftime(FMT), compare_day_end.strftime(FMT), 23)
        )
    elif period == "recent":
        start_dt = now - timedelta(minutes=RECENT_MINUTES)
        minute_json = json.dumps(get_minute_breakdown(start_dt, now))
        realtime_today_total = get_realtime_today_total(now)
        current_hour = get_current_hour_total(now)
        # 카드 배지: 여기도 토글과 무관하게 항상 어제/1주일 전 둘 다 계산
        realtime_comparison_yesterday = get_realtime_comparison(now, realtime_today_total, 1, "어제")
        realtime_comparison_week = get_realtime_comparison(now, realtime_today_total, 7, "1주일 전")
        current_hour_comparison_yesterday = get_current_hour_comparison(now, current_hour["total"], 1, "어제")
        current_hour_comparison_week = get_current_hour_comparison(now, current_hour["total"], 7, "1주일 전")
        recent_visitor_stats = get_recent_visitor_stats()
        visitor_window_comparison_yesterday = get_visitor_window_comparison(now, 30, 1, "어제")
        visitor_window_comparison_week = get_visitor_window_comparison(now, 30, 7, "1주일 전")

    refresh_seconds = RECENT_REFRESH_SECONDS if period == "recent" else TODAY_REFRESH_SECONDS
    if period == "today":
        compare_start_str = compare_day_start.strftime(FMT)
        compare_end_str = compare_day_end.strftime(FMT)
        top_products_json = json.dumps(
            get_top_grouped_with_compare("product_name", start_iso, end_iso, compare_start_str, compare_end_str)
        )
        top_inflow_json = "[]"   # 오늘 화면의 '유입경로 TOP 10' 그래프는 '유입경로별 주문 흐름' 카드로 대체됨
        category_json = json.dumps(
            get_category_breakdown_with_compare(start_iso, end_iso, compare_start_str, compare_end_str)
        )
    else:
        top_products_json = json.dumps(get_top_products(start_iso, end_iso))
        top_inflow_json = json.dumps(get_top_inflow_paths(start_iso, end_iso))
        category_json = json.dumps(get_category_breakdown(start_iso, end_iso))
    # 기종별TOP10은 화면에서 계속 숨겨서 안 씀 - 쿼리도 생략 (함수는 그대로 유지)
    model_json = "[]"
    new_returning = get_new_vs_returning(start_iso, end_iso)

    return render_template_string(
        TEMPLATE,
        page=period,
        page_title=label,
        period_label=label,
        summary=data,
        recent_orders=data["recent_orders"],
        last_sync=data["last_sync"],
        hourly_json=hourly_json,
        compare_hourly_json=compare_hourly_json,
        cancel_hourly_json=cancel_hourly_json,
        compare_cancel_hourly_json=compare_cancel_hourly_json,
        compare_label=compare_label,
        compare_mode=compare_mode,
        minute_json=minute_json,
        top_products_json=top_products_json,
        top_inflow_json=top_inflow_json,
        category_json=category_json,
        model_json=model_json,
        new_returning=new_returning,
        comparison_total_yesterday=comparison_total_yesterday,
        comparison_total_week=comparison_total_week,
        comparison_cancel_yesterday=comparison_cancel_yesterday,
        comparison_cancel_week=comparison_cancel_week,
        comparison_return_yesterday=comparison_return_yesterday,
        comparison_return_week=comparison_return_week,
        comparison_total_custom=comparison_total_custom,
        comparison_cancel_custom=comparison_cancel_custom,
        aov=aov,
        settlement_info=settlement_info,
        window_revenue=window_revenue,
        prev_window_revenue=prev_window_revenue,
        today_completed_settlement=today_completed_settlement,
        settle_date_value=settle_date_value,
        settle_date_label=settle_date_label,
        yesterday_date_label=yesterday_date_label,
        today_str=now.strftime("%Y-%m-%d"),
        compare_date_value=compare_date_value,
        week_ago_date_label=week_ago_date_label,
        realtime_today_total=realtime_today_total,
        current_hour=current_hour,
        realtime_comparison_yesterday=realtime_comparison_yesterday,
        realtime_comparison_week=realtime_comparison_week,
        current_hour_comparison_yesterday=current_hour_comparison_yesterday,
        current_hour_comparison_week=current_hour_comparison_week,
        today_visitor_stats=today_visitor_stats,
        visitor_comparison_yesterday=visitor_comparison_yesterday,
        visitor_comparison_week=visitor_comparison_week,
        visitor_hourly_json=visitor_hourly_json,
        compare_visitor_hourly_json=compare_visitor_hourly_json,
        recent_visitor_stats=recent_visitor_stats,
        visitor_window_comparison_yesterday=visitor_window_comparison_yesterday,
        visitor_window_comparison_week=visitor_window_comparison_week,
        next_update=next_update,
        refresh_seconds=refresh_seconds,
        rank_pins_json=pins_as_script_json(get_rank_pins_panel() if period == "today" else None),
        rank_hint_json=pins_as_script_json(get_rank_hint(now) if period == "recent" else None),
    )


@app.route("/")
@login_required
def index():
    return redirect("/today")


@app.route("/sales-stats")
@login_required
def sales_stats_page():
    now = datetime.now(KST)

    start_date_str = request.args.get("start_date") or request.args.get("date")
    end_date_str = request.args.get("end_date") or request.args.get("date")
    try:
        start_date = datetime.strptime(start_date_str, "%Y-%m-%d").date() if start_date_str else now.date()
    except ValueError:
        start_date = now.date()
    try:
        end_date = datetime.strptime(end_date_str, "%Y-%m-%d").date() if end_date_str else start_date
    except ValueError:
        end_date = start_date
    if end_date < start_date:
        start_date, end_date = end_date, start_date  # 거꾸로 선택된 경우 순서만 바로잡음
    range_days = (end_date - start_date).days + 1  # 기간 길이 (1일 조회면 1)

    compare_mode = request.args.get("compare", "auto")
    if compare_mode not in ("auto", "week", "custom"):
        compare_mode = "auto"
    compare_start_str = request.args.get("compare_start")
    compare_end_str = request.args.get("compare_end")

    # "직전 동일기간": 선택한 기간과 정확히 같은 길이만큼, 바로 앞으로 통째로 밀어서 비교.
    # 1일 조회면 자연히 '어제'가 되고, 8일 조회면 '그 앞 8일'이 됨 - 별도 분기 없이 통일된 개념.
    auto_compare_start = start_date - timedelta(days=range_days)
    auto_compare_end = end_date - timedelta(days=range_days)
    # "1주일 전 동일기간": 기간 길이와 무관하게 통째로 정확히 7일 앞으로 밀어서 비교.
    week_compare_start = start_date - timedelta(days=7)
    week_compare_end = end_date - timedelta(days=7)

    if compare_mode == "custom" and compare_start_str and compare_end_str:
        try:
            compare_start_date = datetime.strptime(compare_start_str, "%Y-%m-%d").date()
            compare_end_date = datetime.strptime(compare_end_str, "%Y-%m-%d").date()
            if compare_end_date < compare_start_date:
                compare_start_date, compare_end_date = compare_end_date, compare_start_date
        except ValueError:
            compare_mode = "auto"
            compare_start_date, compare_end_date = auto_compare_start, auto_compare_end
    elif compare_mode == "week":
        compare_start_date, compare_end_date = week_compare_start, week_compare_end
    else:
        compare_mode = "auto"
        compare_start_date, compare_end_date = auto_compare_start, auto_compare_end

    start = datetime.combine(start_date, datetime.min.time()).replace(tzinfo=KST)
    end = datetime.combine(end_date, datetime.min.time()).replace(tzinfo=KST) + timedelta(days=1)
    compare_start = datetime.combine(compare_start_date, datetime.min.time()).replace(tzinfo=KST)
    compare_end = datetime.combine(compare_end_date, datetime.min.time()).replace(tzinfo=KST) + timedelta(days=1)

    stats = get_model_sales_stats(
        start.strftime(FMT), end.strftime(FMT), compare_start.strftime(FMT), compare_end.strftime(FMT)
    )
    categories = category_tab_names()

    def range_label(d1, d2):
        if d1 == d2:
            return f"{d1.month}/{d1.day}"
        return f"{d1.month}/{d1.day}~{d2.month}/{d2.day}"

    # 빠른 날짜지정 버튼: 오늘은 아직 진행 중이라 '전날'/'최근 1주일' 모두 어제까지 기준
    # (요약 페이지의 '최근 7일'과 같은 기준). 비교 방식은 자동/1주일전이면 유지, 직접선택이면
    # 새 기간과 맞지 않으니 초기화(직전 동일기간).
    quick_yesterday = now.date() - timedelta(days=1)
    quick_week_start = quick_yesterday - timedelta(days=6)

    def quick_href(d1, d2):
        params = {"start_date": d1.strftime("%Y-%m-%d"), "end_date": d2.strftime("%Y-%m-%d")}
        if compare_mode in ("auto", "week"):
            params["compare"] = compare_mode
        return "/sales-stats?" + urlencode(params)

    if start_date == quick_yesterday and end_date == quick_yesterday:
        quick_active = "yesterday"
    elif start_date == quick_week_start and end_date == quick_yesterday:
        quick_active = "week"
    else:
        quick_active = ""

    def period_text(d1, d2):
        return f"{d1.strftime('%Y-%m-%d')} ~ {d2.strftime('%Y-%m-%d')}"

    return render_template_string(
        SALES_STATS_TEMPLATE,
        page="sales-stats",
        quick_yesterday_href=quick_href(quick_yesterday, quick_yesterday),
        quick_week_href=quick_href(quick_week_start, quick_yesterday),
        quick_active=quick_active,
        target_period_text=period_text(start_date, end_date),
        compare_period_text=period_text(compare_start_date, compare_end_date),
        stats_json=json.dumps(stats),
        categories_json=json.dumps(categories),
        start_date=start_date.strftime("%Y-%m-%d"),
        end_date=end_date.strftime("%Y-%m-%d"),
        target_label=range_label(start_date, end_date),
        compare_mode=compare_mode,
        compare_start_date=compare_start_date.strftime("%Y-%m-%d"),
        compare_end_date=compare_end_date.strftime("%Y-%m-%d"),
        compare_label=range_label(compare_start_date, compare_end_date),
        auto_label=range_label(auto_compare_start, auto_compare_end),
        week_label=range_label(week_compare_start, week_compare_end),
    )


@app.route("/summary")
@login_required
def summary_page():
    now = datetime.now(KST)
    today_date = now.date()
    # 오늘은 아직 진행 중(데이터가 불완전)이라, 카드/차트 모두 "어제까지"를 기본 구간으로 함
    default_end = today_date - timedelta(days=1)

    days_param = request.args.get("days")
    start_date_str = request.args.get("start_date")
    end_date_str = request.args.get("end_date")

    range_days = None
    if not start_date_str and not end_date_str:
        try:
            range_days = int(days_param) if days_param else 14
        except ValueError:
            range_days = 14
        if range_days not in (7, 14, 30):
            range_days = 14
        end_date = default_end
        start_date = end_date - timedelta(days=range_days - 1)
    else:
        try:
            end_date = datetime.strptime(end_date_str, "%Y-%m-%d").date() if end_date_str else default_end
        except ValueError:
            end_date = default_end
        try:
            start_date = datetime.strptime(start_date_str, "%Y-%m-%d").date() if start_date_str else end_date - timedelta(days=13)
        except ValueError:
            start_date = end_date - timedelta(days=13)
        if end_date < start_date:
            start_date, end_date = end_date, start_date
        range_days = (end_date - start_date).days + 1
        if range_days not in (7, 14, 30):
            range_days = None  # 커스텀 구간(빠른선택 버튼 중 아무것도 활성화 안 됨)

    card_date = end_date
    card_day_date = card_date - timedelta(days=1)
    card_week_date = card_date - timedelta(days=7)

    cards = get_ecommerce_summary_cards(card_date)
    sales_trend = get_sales_performance_trend(start_date, end_date)
    inflow_trend = get_inflow_performance_trend(start_date, end_date)

    WEEKDAY_KO = ["월", "화", "수", "목", "금", "토", "일"]

    def date_label_with_weekday(d):
        return f"{d.month}/{d.day}({WEEKDAY_KO[d.weekday()]})"

    def range_label(d1, d2):
        if d1 == d2:
            return f"{d1.month}/{d1.day}"
        return f"{d1.month}/{d1.day}~{d2.month}/{d2.day}"

    return render_template_string(
        SUMMARY_TEMPLATE,
        page="summary",
        start_date=start_date.strftime("%Y-%m-%d"),
        end_date=end_date.strftime("%Y-%m-%d"),
        today_str=today_date.strftime("%Y-%m-%d"),
        range_days=range_days,
        target_label=range_label(start_date, end_date),
        card_date=card_date.strftime("%Y-%m-%d"),
        card_date_label=date_label_with_weekday(card_date),
        card_day_label=date_label_with_weekday(card_day_date),
        card_week_label=date_label_with_weekday(card_week_date),
        cards=cards,
        sales_trend_json=json.dumps(sales_trend),
        inflow_trend_json=json.dumps(inflow_trend),
    )


@app.route("/today")
@login_required
def today():
    compare_mode = request.args.get("compare", "yesterday")
    if compare_mode not in ("yesterday", "week", "custom"):
        compare_mode = "yesterday"
    compare_date_str = request.args.get("date")
    settle_date_str = request.args.get("settle_date")
    return render_period_page(
        "today", compare_mode=compare_mode, compare_date_str=compare_date_str, settle_date_str=settle_date_str
    )


@app.route("/recent")
@login_required
def recent():
    compare_mode = request.args.get("compare", "yesterday")
    if compare_mode not in ("yesterday", "week", "custom"):
        compare_mode = "yesterday"
    compare_date_str = request.args.get("date")
    return render_period_page("recent", compare_mode=compare_mode, compare_date_str=compare_date_str)


if __name__ == "__main__":
    init_db()  # 서버 시작할 때 한 번만 스키마 확인 (요청마다 반복하지 않음)

    from waitress import serve

    # connection_limit: 기본값(100)이 지금은 부족해서 늘림 - 실시간 폴링(오늘/최근30분
    # 페이지가 각각 2분/30초마다 자동 요청) + 여러 탭/기기 동시 접속이 겹치면 금방
    # 차서 "연결 거부" 경고가 뜸. threads도 동시 처리량에 맞춰 함께 늘림.
    #
    # channel_timeout/cleanup_interval: Waitress 기본값(120초/30초)에서 낮춤.
    # 오늘 페이지 폴링 주기(2분=120초)가 기본 channel_timeout(120초)이랑 정확히
    # 겹쳐서, 유휴로 판단되는 타이밍이 폴링 도착 시점과 애매하게 맞물릴 수 있음.
    # 더 짧게/자주 정리하면, 죽은 연결(좀비 연결)이 방치되지 않고 빨리 회수됨 -
    # 정상적으로 계속 쓰이는 연결에는 영향 없음(정리 대상은 '진짜 유휴'인 것만).
    print("Waitress 운영서버로 실행 중 (포트 3000, 스레드 16개, 연결 상한 300)...")
    if len(EXPORT_TOKEN) >= EXPORT_TOKEN_MIN_LENGTH:
        print("광고 도구용 상품 내보내기(/api/export/ad-products): 켜짐 (토큰 인증)")
    else:
        print("광고 도구용 상품 내보내기(/api/export/ad-products): 꺼짐 (.env에 24자 이상의 EXPORT_TOKEN을 넣으면 켜짐)")
    if UPDATER_ENABLED:
        _supervised = os.environ.get("HOGUDA_SUPERVISED") == "1"
        print("코드 업데이트(/admin/update): 켜짐" + (" (자동 재시작 연결됨)" if _supervised else " (run_dashboard.py로 켜면 자동 재시작)"))
    if AUTO_UPDATE_ENABLED:
        try:
            from auto_update import load_settings as _au_settings
            _au = _au_settings(BASE_DIR)
            start_auto_update_thread(BASE_DIR)
            print("자동 업데이트: " + (f"켜짐 (매일 {_au['hour']:02d}:00)" if _au["enabled"] else "꺼짐 (/admin/update 에서 켤 수 있어요)"))
        except Exception as _e:
            print(f"자동 업데이트 시작 실패: {type(_e).__name__}")
    setup_nonblocking_logging()  # 콘솔이 막혀도(창 클릭/선택 모드 등) 서버가 같이 멈추지 않도록
    serve(
        app,
        host="0.0.0.0",
        port=3000,
        threads=16,
        connection_limit=300,
        channel_timeout=60,
        cleanup_interval=15,
    )
