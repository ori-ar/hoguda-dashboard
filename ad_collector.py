#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
호구다 검색광고 수집기 (읽기 전용)

네이버 검색광고 API에서 노출수·클릭수·광고비와 '구매완료 전환수·전환매출액'을 '읽기만' 해서 자체 데이터베이스(ad_data.db)에 쌓아 둡니다.
대시보드 서버와는 별개의 프로그램(작업 스케줄러가 따로 실행)이며, 대시보드는 쌓인 숫자만 읽습니다.

안전 원칙
  * 읽기(GET) 요청만 보냅니다. 광고를 만들거나 바꾸거나 지우는 요청은 이 파일에 없습니다.
  * API 키(고객 ID·액세스라이선스·비밀키)는 setup 때 화면에서 숨김 입력으로만 받습니다.
    명령줄·환경변수·.env·깃허브·대시보드 폴더에는 두지 않고, 윈도우 자체 암호화(이 컴퓨터에서만 풀림)로
    보호 폴더(C:\\ProgramData\\HogudaAd)에만 저장합니다.
  * 대시보드 프로그램은 이 키를 읽거나 쓰지 않습니다. 쌓인 숫자(ad_data.db)만 읽습니다.
  * '월 검색수'는 검색광고의 키워드도구(조회만 하는 GET)에서 받습니다. 어떤 키워드를 물을지는 순위 수집기가 쌓아 둔
    순위 데이터(rank_data.db)에서 키워드 글자만 읽기 전용으로 가져오며, 순위 수집기의 키 파일은 열지 않습니다.

사용법 (서버 PC, 관리자 권한 명령 프롬프트)
  venv\\Scripts\\python ad_collector.py setup          처음 한 번: 키 입력·저장 + 예약 작업 등록 + 첫 수집
  venv\\Scripts\\python ad_collector.py setup --visible  붙여넣기가 잘 안 될 때: 입력값이 보이는 방식으로 설정
  venv\\Scripts\\python ad_collector.py status         수집 상태와 쌓인 숫자 요약
  venv\\Scripts\\python ad_collector.py history 365    과거 1년치 '일별 합계'만 빠르게 채우기 (선택, 최대 730일, 7~10분)
  venv\\Scripts\\python ad_collector.py backfill 7     최근 7일치 시간대별·광고그룹·소재까지 채우기 (선택, 최대 90일)
  venv\\Scripts\\python ad_collector.py conv-history 90  최근 90일의 '구매완료 전환' 일별 숫자 채우기 (자동 수집이 알아서 채우므로 보통 필요 없음)
  venv\\Scripts\\python ad_collector.py auto           (예약 작업이 매시 45분에 실행) 시간별 수집 + 하루 한 번 보정
  venv\\Scripts\\python ad_collector.py hourly         시간별 수집만 한 번
  venv\\Scripts\\python ad_collector.py daily [일수]    일별 보정(기본 최근 3일) + 광고그룹·소재(상품) 단위 수집
  venv\\Scripts\\python ad_collector.py kw-volume      순위 키워드의 '월 검색수'(모바일·PC)를 지금 한 번 받기 (자동 수집은 하루 한 번 알아서 받음)
  venv\\Scripts\\python ad_collector.py schedule       예약 작업만 다시 등록 (매시 45분)
  venv\\Scripts\\python ad_collector.py unschedule     예약 작업 해제 (키와 데이터는 그대로)
  venv\\Scripts\\python ad_collector.py forget-key     저장된 키 파일 지우기

필요한 것은 파이썬 3.8 이상뿐입니다. (따로 설치할 것 없음)
"""
import base64
import csv
import getpass
import hashlib
import hmac
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from xml.sax.saxutils import escape as xml_escape

VERSION = "1.0"
KST = timezone(timedelta(hours=9))
IS_WINDOWS = os.name == "nt"
TASK_NAME = "HogudaAdCollector"
DEFAULT_BASE = "https://api.searchad.naver.com"
FIELDS = ["impCnt", "clkCnt", "salesAmt"]
CONV_FIELDS = ["purchaseCcnt", "purchaseConvAmt"]   # 구매완료 전환수·전환매출액 (네이버가 2026-03 /stats 에 추가한 필드). 노출·클릭·광고비 호출과 따로 받는다.
CATCHUP_DAYS = 90            # 구매완료 전환 일별 숫자를 채워 두는 최근 일수 (대시보드 '최근 30일' 보기 + 직전 30일 비교에 60일이면 충분)
CATCHUP_PER_RUN = 45         # 한 번 실행에 채우는 최대 일수
CATCHUP_BLOCK_HOURS = 6      # 연달아 못 받으면 이만큼 쉬었다가 다시 시도

IDS_PER_CALL = 10            # /stats 한 번에 묻는 id 개수
API_SPACING = 0.25           # 호출 사이 간격(초) - 과호출 방지
PUBLISH_RETRY_SECS = 180     # 새 기준시각이 아직 안 올라왔을 때 다시 확인하는 간격
PUBLISH_RETRIES = 4          # 최대 재확인 횟수 (매시 45분 시작 → 늦어도 57분 안에 끝)
GIVE_UP_MINUTE = 58          # 이 분 이후에는 더 기다리지 않음
PUBLISH_MINUTE = 42          # 네이버가 끝난 시간을 공개하는 시각(관찰: 매시 41~42분)
DAILY_AFTER_HOUR = 4         # 하루 한 번 보정은 새벽 4시 이후 첫 실행에서
RECONCILE_DAYS = 3           # 보정 때 다시 받는 최근 일수 (무효 클릭 제거 등 늦은 정정 반영)
MAX_BACKFILL_DAYS = 90
MAX_HISTORY_DAYS = 730       # 네이버가 일별 합계를 주는 기간(공식 안내: 2년)
HOURLY_KEEP_DAYS = 7         # 시간대별 숫자는 네이버가 쇼핑검색 캠페인에 최근 7일까지만 제공
HISTORY_GIVE_UP = 6          # 연속으로 이만큼 못 받으면 '더 오래된 날짜는 안 준다'고 보고 멈춤
KW_PER_CALL = 5              # 키워드도구는 한 번에 키워드 5개까지 물을 수 있음
KW_KEEP_DAYS = 800           # 월 검색수 일별 기록을 보관하는 일수
KW_MAX_TRACKED = 1000        # 한 번에 다루는 키워드 수의 안전 상한
KW_MAX_LEN = 60              # 이보다 긴 키워드는 키워드도구에 묻지 않음
KW_SINGLE_MAX = 80           # 묶음에서 빠진 키워드를 하나씩 다시 묻는 최대 횟수
KW_FAIL_STOP = 3             # 묶음 조회가 연달아 이만큼 실패하면 이번 실행에서는 더 묻지 않음
RANK_DB_FILE = "rank_data.db"
LOCK_STALE_SECS = 3 * 3600
LOG_MAX_BYTES = 2_000_000

KEY_FILE = "ad_key.dat"
DB_FILE = "ad_data.db"
LOG_FILE = "collector.log"
STATUS_FILE = "status.json"
LOCK_FILE = "run.lock"
ENTROPY = b"hoguda-ad-collector-v1"

_secrets = []                # 로그·화면에 혹시라도 섞이지 않도록 걸러낼 값들


class CollectError(Exception):
    """수집을 계속할 수 없는 문제 (연결 반복 실패 등)."""


class AuthError(CollectError):
    """키가 거절됨. body 는 서버가 돌려준 응답(키 값은 들어 있지 않음)."""

    def __init__(self, msg, body=None):
        CollectError.__init__(self, msg)
        self.body = body


# ---------------------------------------------------------------- 기본 도구
def now_kst():
    return datetime.now(KST)


def _sleep(sec):
    time.sleep(sec)


def data_dir():
    d = os.environ.get("HOGUDA_AD_DIR")
    if d:
        return d
    if IS_WINDOWS:
        return os.path.join(os.environ.get("ProgramData", r"C:\ProgramData"), "HogudaAd")
    return os.path.join(os.path.expanduser("~"), ".hoguda_ad")


def path_of(name):
    return os.path.join(data_dir(), name)


def ensure_dir():
    os.makedirs(data_dir(), exist_ok=True)


def api_base():
    """시험용 주소는 이 컴퓨터 안(127.0.0.1/localhost)일 때만 허용 → 서명된 요청이 바깥으로 새지 않게."""
    b = os.environ.get("HOGUDA_AD_BASE", "").strip().rstrip("/")
    if b and (b.startswith("http://127.0.0.1") or b.startswith("http://localhost")):
        return b
    return DEFAULT_BASE


def mask_id(cid):
    cid = str(cid)
    return "***" + cid[-3:] if len(cid) > 3 else "***"


def scrub(text):
    for s in _secrets:
        if s and len(s) >= 4:
            text = text.replace(s, "[숨김]")
    return text


def out(msg=""):
    """화면에만 출력 (창 없는 실행에서는 화면이 없으므로 조용히 건너뜀)."""
    stream = sys.stdout
    if stream is None:
        return
    text = scrub(str(msg))
    try:
        print(text, flush=True)
    except (UnicodeEncodeError, OSError, ValueError):
        try:
            print(text.encode("ascii", "replace").decode("ascii"), flush=True)
        except Exception:
            pass


def log(msg):
    """로그 파일에만 기록."""
    line = "[%s] %s\n" % (now_kst().strftime("%Y-%m-%d %H:%M:%S"), scrub(str(msg)))
    try:
        ensure_dir()
        p = path_of(LOG_FILE)
        try:
            if os.path.getsize(p) > LOG_MAX_BYTES:
                os.replace(p, p + ".1")
        except OSError:
            pass
        with open(p, "a", encoding="utf-8") as f:
            f.write(line)
    except OSError:
        pass


def say(msg=""):
    out(msg)
    if str(msg).strip():
        log(msg)


def fmt(n):
    try:
        return "{:,}".format(int(round(float(n))))
    except (TypeError, ValueError):
        return str(n)


def num(x):
    """API 숫자를 정수(딱 떨어지면) 또는 실수로."""
    try:
        f = float(x or 0)
    except (TypeError, ValueError):
        return 0
    return int(f) if f == int(f) else f


def chunks(seq, n):
    seq = list(seq)
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def norm_tm(x):
    """기준시각 값을 'YYYYMMDDHHMM' 12자리 문자열로. 아니면 None."""
    s = str(x or "").strip()
    return s if re.fullmatch(r"\d{12}", s) else None


def tm_to_dt(tm):
    try:
        return datetime.strptime(tm, "%Y%m%d%H%M").replace(tzinfo=KST)
    except (TypeError, ValueError):
        return None


def parse_hour(name):
    """'18시~19시' 같은 이름에서 시작 시각(18)을 뽑는다."""
    m = re.match(r"\D*(\d{1,2})\s*시", str(name or "")) or re.match(r"\D*(\d{1,2})\b", str(name or ""))
    if not m:
        return None
    h = int(m.group(1))
    return h if 0 <= h <= 23 else None


# ---------------------------------------------------------------- 키 보호 저장
def _dpapi(data, protect):
    """윈도우 자체 암호화. 이 컴퓨터에서만 풀 수 있다(컴퓨터 단위)."""
    import ctypes
    from ctypes import wintypes

    class DATA_BLOB(ctypes.Structure):
        _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    try:
        kernel32.LocalFree.argtypes = [ctypes.c_void_p]
        kernel32.LocalFree.restype = ctypes.c_void_p
    except Exception:
        pass

    def make(b):
        buf = ctypes.create_string_buffer(b, len(b))
        return DATA_BLOB(len(b), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char))), buf

    din, keep1 = make(data)
    ent, keep2 = make(ENTROPY)
    dout = DATA_BLOB()
    if protect:
        # 0x1 = 창 띄우지 않음, 0x4 = 컴퓨터 단위(작업 스케줄러가 다른 계정으로 돌아도 풀림)
        ok = crypt32.CryptProtectData(ctypes.byref(din), "hoguda-ad", ctypes.byref(ent), None, None, 0x1 | 0x4, ctypes.byref(dout))
    else:
        ok = crypt32.CryptUnprotectData(ctypes.byref(din), None, ctypes.byref(ent), None, None, 0x1, ctypes.byref(dout))
    if not ok:
        raise CollectError("윈도우 암호화 처리에 실패했습니다. (다른 컴퓨터에서 만든 키 파일이거나 손상됐을 수 있습니다)")
    try:
        return ctypes.string_at(dout.pbData, dout.cbData)
    finally:
        kernel32.LocalFree(dout.pbData)


def protect(data):
    if IS_WINDOWS:
        return "dpapi-machine", _dpapi(data, True)
    if os.environ.get("HOGUDA_AD_ALLOW_PLAIN") == "1":
        return "plain-test", data                      # 시험 전용. 운영에서는 거부됨
    raise CollectError("키 저장은 윈도우 서버에서만 지원합니다. (맥에서는 저장하지 않습니다)")


def unprotect(mode, blob):
    if mode == "dpapi-machine":
        if not IS_WINDOWS:
            raise CollectError("이 키 파일은 윈도우에서만 읽을 수 있습니다.")
        return _dpapi(blob, False)
    if mode == "plain-test" and os.environ.get("HOGUDA_AD_ALLOW_PLAIN") == "1":
        return blob
    raise CollectError("알 수 없는 키 파일 형식입니다. setup 을 다시 실행해 주세요.")


def lock_down(path):
    """키 파일을 관리자·시스템 계정만 접근하게 제한."""
    try:
        if IS_WINDOWS:
            r = subprocess.run(["icacls", path, "/inheritance:r", "/grant:r", "*S-1-5-18:(F)", "*S-1-5-32-544:(F)"],
                               capture_output=True, timeout=30)
            return r.returncode == 0
        os.chmod(path, 0o600)
        return True
    except Exception:
        return False


def atomic_write(path, data):
    tmp = path + ".tmp"
    mode = "wb" if isinstance(data, bytes) else "w"
    kw = {} if isinstance(data, bytes) else {"encoding": "utf-8"}
    with open(tmp, mode, **kw) as f:
        f.write(data)
    for i in range(5):                                      # 윈도우에서는 누군가 읽는 중이면 잠깐 교체가 막힐 수 있음
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if i == 4:
                raise
            _sleep(0.3)


def save_credentials(cid, key, sec):
    ensure_dir()
    payload = json.dumps({"v": 1, "customer_id": cid, "api_key": key, "secret_key": sec,
                          "saved_at": now_kst().isoformat()}).encode("utf-8")
    mode, blob = protect(payload)
    if unprotect(mode, blob) != payload:                # 저장 전에 풀어 보는 시험
        raise CollectError("암호화 시험(저장 후 다시 읽기)에 실패해 저장하지 않았습니다.")
    wrapper = json.dumps({"v": 1, "mode": mode, "blob": base64.b64encode(blob).decode("ascii")})
    p = path_of(KEY_FILE)
    atomic_write(p, wrapper)
    return lock_down(p)


def load_credentials():
    p = path_of(KEY_FILE)
    if not os.path.exists(p):
        raise AuthError("저장된 키가 없습니다. 먼저 setup 을 실행해 주세요.")
    try:
        with open(p, "r", encoding="utf-8") as f:
            w = json.load(f)
        raw = unprotect(w.get("mode"), base64.b64decode(w.get("blob", "")))
        c = json.loads(raw.decode("utf-8"))
        cid, key, sec = str(c["customer_id"]), str(c["api_key"]), str(c["secret_key"])
    except CollectError:
        raise
    except (ValueError, KeyError, TypeError, OSError) as e:
        raise AuthError("키 파일을 읽지 못했습니다(%s). setup 을 다시 실행해 주세요." % type(e).__name__)
    _secrets.extend([key, sec, cid])
    return cid, key, sec


# ---------------------------------------------------------------- 검색광고 API (읽기 전용)
class Api:
    """GET 외의 요청을 보내는 함수는 만들지 않았습니다."""

    def __init__(self, customer_id, api_key, secret_key):
        self.customer_id = str(customer_id)
        self.api_key = api_key
        self.secret_key = secret_key
        self.calls = 0
        self.ids_comma = False       # 여러 id를 쉼표로 묶어야 하는 서버로 확인되면 켜짐
        self.preset_yday = False     # '어제'를 기간 지정으로 못 받으면 프리셋으로
        self.conn_fail = 0
        self.conv_off = False        # 구매완료 전환 필드를 처음부터 거절(400)하면 이번 실행에서는 더 묻지 않음
        self.conv_ok_once = False    # 이번 실행에서 전환 조회가 한 번이라도 성공했는지 (그 뒤의 400은 특정 캠페인 문제로 보고 그 부분만 건너뜀)
        self.conv_hourly_off = False # 시간대별(breakdown) 전환을 처음부터 거절하면 이번 실행에서는 더 묻지 않음
        self.conv_hourly_ok_once = False
        _secrets.extend([api_key, secret_key, str(customer_id)])

    def _once(self, path, params):
        ts = str(int(time.time() * 1000))
        sig = base64.b64encode(hmac.new(self.secret_key.encode("utf-8"),
                                        ("%s.GET.%s" % (ts, path)).encode("utf-8"), hashlib.sha256).digest()).decode("utf-8")
        query = urllib.parse.urlencode(params, doseq=True) if params else ""
        url = api_base() + path + ("?" + query if query else "")
        req = urllib.request.Request(url, method="GET", headers={
            "Content-Type": "application/json; charset=UTF-8",
            "X-Timestamp": ts, "X-API-KEY": self.api_key,
            "X-Customer": self.customer_id, "X-Signature": sig})
        self.calls += 1
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                raw = resp.read().decode("utf-8", "replace")
                status = resp.status
        except urllib.error.HTTPError as e:
            status = e.code
            raw = e.read().decode("utf-8", "replace") if e.fp else ""
        except (urllib.error.URLError, OSError) as e:
            return 0, "연결 실패: %s" % e
        try:
            body = json.loads(raw) if raw else None
        except ValueError:
            body = raw
        return status, body

    def get(self, path, params=None):
        waits = [2, 5, 9]
        for attempt in range(4):
            status, body = self._once(path, params)
            if status == 0:
                self.conn_fail += 1
                if self.conn_fail >= 3:
                    raise CollectError("연결 실패가 반복돼 중단합니다. 인터넷 연결을 확인하세요. (%s)" % body)
                if attempt < 1:
                    _sleep(3)
                    continue
                return status, body
            self.conn_fail = 0
            if status == 429 and attempt < 3:           # 너무 자주 불렀을 때: 쉬었다가 다시
                _sleep(waits[attempt])
                continue
            if status >= 500 and attempt < 1:
                _sleep(3)
                continue
            if status in (401, 403):
                raise AuthError("키가 거절됐습니다(응답 %s). 고객 ID·액세스라이선스·비밀키를 확인하고 setup 을 다시 실행해 주세요. %s"
                                % (status, err_text(body)), body)
            _sleep(API_SPACING)
            return status, body
        return status, body

    def stats(self, ids, params, fields=None):
        p = {"fields": json.dumps(fields or FIELDS)}
        p.update(params)
        ids = list(ids)
        if len(ids) == 1:
            p["id"] = ids[0]
        else:
            p["ids"] = ",".join(ids) if self.ids_comma else ids
        st, body = self.get("/stats", p)
        if st == 400 and len(ids) > 1 and not self.ids_comma:     # 여러 id 표기 방식이 다르면 쉼표 방식으로 한 번 더
            p["ids"] = ",".join(ids)
            st2, body2 = self.get("/stats", p)
            if st2 == 200:
                self.ids_comma = True
                return st2, body2
        return st, body

    def stats_day(self, ids, day, extra=None, fields=None):
        """하루치 조회. day 는 날짜(date). 오늘은 프리셋, 그 밖에는 기간 지정(어제는 거절되면 프리셋)."""
        today = now_kst().date()
        p = {"timeIncrement": "allDays"}
        if day == today:
            p["datePreset"] = "today"
        elif day == today - timedelta(days=1) and self.preset_yday:
            p["datePreset"] = "yesterday"
        else:
            p["timeRange"] = json.dumps({"since": day.isoformat(), "until": day.isoformat()})
        p.update(extra or {})
        st, body = self.stats(ids, p, fields)
        if st == 400 and "timeRange" in p and day == today - timedelta(days=1):
            p.pop("timeRange")
            p["datePreset"] = "yesterday"
            st2, body2 = self.stats(ids, p, fields)
            if st2 == 200:
                self.preset_yday = True
                return st2, body2
        return st, body


def err_text(body):
    if isinstance(body, dict):
        parts = [str(body[k]) for k in ("code", "title", "message", "error") if body.get(k) not in (None, "")]
        if parts:
            return "코드/내용: " + " / ".join(parts)
        return "응답 본문: " + json.dumps(body, ensure_ascii=False)[:300]
    return str(body)[:300]


def parse_stats(body):
    """-> (항목 목록, 집계 기준시각, 시간 주기 기준)"""
    if isinstance(body, dict):
        return body.get("data") or [], norm_tm(body.get("compTm")), norm_tm(body.get("cycleBaseTm"))
    if isinstance(body, list):
        return body, None, None
    return [], None, None


# ---------------------------------------------------------------- 저장소 (SQLite)
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS campaigns (
  campaign_id TEXT PRIMARY KEY, name TEXT, camp_type TEXT, status TEXT, user_lock INTEGER, deleted INTEGER, updated_at TEXT);
CREATE TABLE IF NOT EXISTS adgroups (
  adgroup_id TEXT PRIMARY KEY, campaign_id TEXT, name TEXT, adgroup_type TEXT, status TEXT, user_lock INTEGER, deleted INTEGER, updated_at TEXT);
CREATE TABLE IF NOT EXISTS ads (
  ad_id TEXT PRIMARY KEY, adgroup_id TEXT, campaign_id TEXT, mall_product_id TEXT, product_title TEXT,
  status TEXT, user_lock INTEGER, deleted INTEGER, updated_at TEXT);
CREATE INDEX IF NOT EXISTS ix_ads_group ON ads(adgroup_id);
CREATE INDEX IF NOT EXISTS ix_ads_product ON ads(mall_product_id);
CREATE TABLE IF NOT EXISTS snapshots (
  stat_date TEXT, comp_tm TEXT, cycle_base TEXT, fetched_at TEXT, imp INTEGER, clk INTEGER, cost NUMERIC,
  PRIMARY KEY (stat_date, comp_tm));
CREATE TABLE IF NOT EXISTS snapshot_campaign (
  stat_date TEXT, comp_tm TEXT, campaign_id TEXT, imp INTEGER, clk INTEGER, cost NUMERIC,
  PRIMARY KEY (stat_date, comp_tm, campaign_id));
CREATE TABLE IF NOT EXISTS hourly (
  stat_date TEXT, hour INTEGER, campaign_id TEXT, imp INTEGER, clk INTEGER, cost NUMERIC, comp_tm TEXT,
  PRIMARY KEY (stat_date, hour, campaign_id));
CREATE TABLE IF NOT EXISTS daily_campaign (
  stat_date TEXT, campaign_id TEXT, imp INTEGER, clk INTEGER, cost NUMERIC, fetched_at TEXT,
  PRIMARY KEY (stat_date, campaign_id));
CREATE TABLE IF NOT EXISTS daily_adgroup (
  stat_date TEXT, adgroup_id TEXT, campaign_id TEXT, imp INTEGER, clk INTEGER, cost NUMERIC, fetched_at TEXT,
  PRIMARY KEY (stat_date, adgroup_id));
CREATE TABLE IF NOT EXISTS daily_ad (
  stat_date TEXT, ad_id TEXT, adgroup_id TEXT, campaign_id TEXT, imp INTEGER, clk INTEGER, cost NUMERIC, fetched_at TEXT,
  PRIMARY KEY (stat_date, ad_id));
CREATE INDEX IF NOT EXISTS ix_daily_ad_group ON daily_ad(adgroup_id, stat_date);
CREATE TABLE IF NOT EXISTS runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, started_at TEXT, finished_at TEXT, ok INTEGER, calls INTEGER, note TEXT);
CREATE TABLE IF NOT EXISTS daily_cover (
  stat_date TEXT PRIMARY KEY, fetched_at TEXT);
CREATE TABLE IF NOT EXISTS conv_snapshots (
  stat_date TEXT, comp_tm TEXT, conv_comp_tm TEXT, fetched_at TEXT, conv_cnt NUMERIC, conv_amt NUMERIC,
  PRIMARY KEY (stat_date, comp_tm));
CREATE TABLE IF NOT EXISTS conv_snapshot_campaign (
  stat_date TEXT, comp_tm TEXT, campaign_id TEXT, conv_cnt NUMERIC, conv_amt NUMERIC,
  PRIMARY KEY (stat_date, comp_tm, campaign_id));
CREATE TABLE IF NOT EXISTS conv_hourly (
  stat_date TEXT, hour INTEGER, campaign_id TEXT, conv_cnt NUMERIC, conv_amt NUMERIC, comp_tm TEXT,
  PRIMARY KEY (stat_date, hour, campaign_id));
CREATE TABLE IF NOT EXISTS conv_daily (
  stat_date TEXT, campaign_id TEXT, conv_cnt NUMERIC, conv_amt NUMERIC, fetched_at TEXT,
  PRIMARY KEY (stat_date, campaign_id));
CREATE TABLE IF NOT EXISTS conv_cover (
  stat_date TEXT PRIMARY KEY, fetched_at TEXT);
CREATE TABLE IF NOT EXISTS kw_volume (
  day TEXT, kw TEXT, mobile INTEGER, pc INTEGER, mobile_low INTEGER, pc_low INTEGER, comp TEXT, fetched_at TEXT,
  PRIMARY KEY (day, kw));
CREATE INDEX IF NOT EXISTS ix_kw_volume_kw ON kw_volume(kw, day);
"""


def db_connect():
    ensure_dir()
    db = sqlite3.connect(path_of(DB_FILE), timeout=30)
    db.execute("PRAGMA busy_timeout=30000")
    try:
        db.execute("PRAGMA journal_mode=WAL")           # 대시보드가 읽는 동안에도 쓸 수 있게
    except sqlite3.DatabaseError:
        pass
    db.executescript(SCHEMA)
    db.execute("INSERT OR IGNORE INTO meta (k, v) VALUES ('schema_version', '1')")
    db.commit()
    return db


def meta_get(db, k, default=None):
    r = db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    return r[0] if r else default


def meta_set(db, k, v):
    db.execute("INSERT OR REPLACE INTO meta (k, v) VALUES (?, ?)", (k, str(v)))


def replace_rows(db, table, day, key_col, ok_ids, rows, cols):
    """ok_ids 에 해당하는 그날 행을 지우고 rows 로 바꾼다. (조회에 실패한 id 의 기존 행은 건드리지 않음)"""
    ok_ids = list(ok_ids)
    for part in chunks(ok_ids, 400):
        db.execute("DELETE FROM %s WHERE stat_date=? AND %s IN (%s)" % (table, key_col, ",".join("?" * len(part))), [day] + part)
    if rows:
        db.executemany("INSERT OR REPLACE INTO %s (%s) VALUES (%s)" % (table, ",".join(cols), ",".join("?" * len(cols))), rows)


# ---------------------------------------------------------------- 목록 (캠페인·광고그룹·소재)
def fetch_campaigns(api, db):
    st, body = api.get("/ncc/campaigns")
    if st != 200 or not isinstance(body, list):
        raise CollectError("캠페인 목록을 가져오지 못했습니다. (응답 %s %s)" % (st, err_text(body)))
    ts = now_kst().isoformat(timespec="seconds")
    rows, live = [], []
    for c in body:
        if not isinstance(c, dict) or not c.get("nccCampaignId"):
            continue
        deleted = int(bool(c.get("delFlag")))
        rows.append((c["nccCampaignId"], c.get("name"), c.get("campaignTp"), c.get("status"),
                     int(bool(c.get("userLock"))), deleted, ts))
        if not deleted:
            live.append({"id": c["nccCampaignId"], "name": c.get("name"), "type": c.get("campaignTp")})
    db.executemany("INSERT OR REPLACE INTO campaigns VALUES (?,?,?,?,?,?,?)", rows)
    db.commit()
    return live


def refresh_adgroups(api, db, camps, errors):
    ts = now_kst().isoformat(timespec="seconds")
    for c in camps:
        st, body = api.get("/ncc/adgroups", {"nccCampaignId": c["id"]})
        if st != 200 or not isinstance(body, list):
            errors.append("광고그룹 목록 실패(%s, 응답 %s)" % (c.get("name"), st))
            continue
        rows = [(g["nccAdgroupId"], c["id"], g.get("name"), g.get("adgroupType"), g.get("status"),
                 int(bool(g.get("userLock"))), int(bool(g.get("delFlag"))), ts)
                for g in body if isinstance(g, dict) and g.get("nccAdgroupId")]
        db.executemany("INSERT OR REPLACE INTO adgroups VALUES (?,?,?,?,?,?,?,?)", rows)
    db.commit()


def load_groups(db):
    return [{"id": r[0], "campaign_id": r[1], "name": r[2]} for r in
            db.execute("SELECT adgroup_id, campaign_id, name FROM adgroups WHERE deleted=0")]


def refresh_ads(api, db, shop_groups, errors):
    ts = now_kst().isoformat(timespec="seconds")
    for g in shop_groups:
        st, body = api.get("/ncc/ads", {"nccAdgroupId": g["id"]})
        if st != 200 or not isinstance(body, list):
            errors.append("소재 목록 실패(%s, 응답 %s)" % (g.get("name"), st))
            continue
        rows = []
        for a in body:
            if not isinstance(a, dict) or not a.get("nccAdId"):
                continue
            rd = a.get("referenceData") or {}
            at = a.get("adAttr") or {}
            mp = rd.get("mallProductId") or a.get("referenceKey") or at.get("mallProductId")
            title = rd.get("productTitle") or rd.get("productName")
            rows.append((a["nccAdId"], g["id"], g["campaign_id"], str(mp) if mp else None, title,
                         a.get("status"), int(bool(a.get("userLock"))), int(bool(a.get("delFlag"))), ts))
        db.executemany("INSERT OR REPLACE INTO ads VALUES (?,?,?,?,?,?,?,?,?)", rows)
    db.commit()


def refresh_catalog(api, db, camps, errors):
    refresh_adgroups(api, db, camps, errors)
    shop_ids = {c["id"] for c in camps if c.get("type") == "SHOPPING"}
    refresh_ads(api, db, [g for g in load_groups(db) if g["campaign_id"] in shop_ids], errors)


# ---------------------------------------------------------------- 숫자 조회
def fetch_totals(api, ids, day, errors, label):
    """id 여러 개의 하루 합계. -> ({id: (노출, 클릭, 광고비)}, 조회에 성공한 id 목록, 집계 기준시각, 주기 기준)"""
    res, ok_ids, comp, cyc = {}, [], None, None
    for chunk in chunks(ids, IDS_PER_CALL):
        st, body = api.stats_day(chunk, day)
        if st != 200:
            errors.append("%s 숫자 조회 실패(%s, 응답 %s %s)" % (label, day.isoformat(), st, err_text(body)))
            continue
        items, c, y = parse_stats(body)
        comp, cyc = comp or c, cyc or y
        ok_ids.extend(chunk)
        for it in items:
            if not isinstance(it, dict):
                continue
            iid = it.get("id")
            if iid is None and len(chunk) == 1:
                iid = chunk[0]
            if iid in chunk:
                res[iid] = (num(it.get("impCnt")), num(it.get("clkCnt")), num(it.get("salesAmt")))
    return res, ok_ids, comp, cyc


def fetch_hourly(api, cid, day, errors):
    """캠페인 하나의 하루치 시간대별 숫자. 실패하면 None."""
    st, body = api.stats_day([cid], day, {"breakdown": "hh24"})
    if st != 200:
        errors.append("시간대별 숫자 조회 실패(%s, 응답 %s %s)" % (day.isoformat(), st, err_text(body)))
        return None
    items, comp, cyc = parse_stats(body)
    by_hour, bad, total = {}, 0, None
    for it in items:
        if not isinstance(it, dict) or it.get("id") not in (None, cid):
            continue
        if "impCnt" in it:
            total = (num(it.get("impCnt")), num(it.get("clkCnt")), num(it.get("salesAmt")))
        for b in it.get("breakdowns") or []:
            h = parse_hour(b.get("name")) if isinstance(b, dict) else None
            if h is None:
                bad += 1
                continue
            v = (num(b.get("impCnt")), num(b.get("clkCnt")), num(b.get("salesAmt")))
            o = by_hour.get(h, (0, 0, 0))
            by_hour[h] = (o[0] + v[0], o[1] + v[1], o[2] + v[2])
    rows = [(h,) + v for h, v in sorted(by_hour.items()) if any(v)]
    return {"rows": rows, "total": total, "comp": comp, "cycle": cyc, "bad": bad}


def store_hourly(api, db, day, tot, ok_ids, errors):
    """활동이 있는 캠페인의 시간대별 숫자를 받아 저장. 숫자가 어긋난 캠페인 수를 돌려줌."""
    ds = day.isoformat()
    active = [c for c in ok_ids if any(tot.get(c, (0, 0, 0)))]
    done, rows, mismatch = [c for c in ok_ids if c not in active], [], 0
    for cid in active:
        r = fetch_hourly(api, cid, day, errors)
        if r is None:
            continue
        done.append(cid)
        rows += [(ds, h, cid, imp, clk, cost, r["comp"]) for (h, imp, clk, cost) in r["rows"]]
        s = (sum(x[1] for x in r["rows"]), sum(x[2] for x in r["rows"]), sum(x[3] for x in r["rows"]))
        want = tot.get(cid)
        if r["bad"] or (want and abs(s[0] - want[0]) > 0):
            mismatch += 1
    replace_rows(db, "hourly", ds, "campaign_id", done, rows,
                 ["stat_date", "hour", "campaign_id", "imp", "clk", "cost", "comp_tm"])
    return mismatch


# ---------------------------------------------------------------- 구매완료 전환 (노출·클릭·광고비와 따로, 실패해도 그쪽 수집에는 영향 없음)
def _conv_pair(d):
    return (num(d.get("purchaseCcnt")), num(d.get("purchaseConvAmt")))


def _has_conv_key(d):
    return "purchaseConvAmt" in d or "purchaseCcnt" in d


def fetch_conv_totals(api, ids, day, problems):
    """id 여러 개의 하루 '구매완료' 전환수·전환매출액 (네이버 광고관리 화면의 '구매완료 전환매출액'과 같은 값).
    -> ({id: (건수, 금액)}, 성공 id 목록, 집계 기준시각)
    응답에 전환 필드가 아예 없으면 0으로 채우지 않고 '못 받음'으로 본다. (필드를 모르는 서버 때문에 매출 0원으로 보이는 것을 막으려는 것)"""
    res, ok_ids, comp = {}, [], None
    if api.conv_off:
        return res, ok_ids, comp
    parts, seen_key = [], False
    for chunk in chunks(ids, IDS_PER_CALL):
        st, body = api.stats_day(chunk, day, fields=CONV_FIELDS)
        if st != 200:
            problems.append("구매완료 전환 숫자 조회 실패(%s, 응답 %s %s)" % (day.isoformat(), st, err_text(body)))
            if st == 400 and not api.conv_ok_once:
                api.conv_off = True                         # 처음부터 거절 → 이번 실행에서는 그만 묻는다
                return {}, [], comp
            continue
        api.conv_ok_once = True
        items, c, _y = parse_stats(body)
        comp = comp or c
        part = {}
        for it in items:
            if not isinstance(it, dict):
                continue
            iid = it.get("id")
            if iid is None and len(chunk) == 1:
                iid = chunk[0]
            if iid in chunk:
                seen_key = seen_key or _has_conv_key(it)
                part[iid] = _conv_pair(it)
        parts.append((chunk, part))
    if parts and not seen_key and any(part for _c, part in parts):
        problems.append("응답에 구매완료 전환 필드(purchaseConvAmt)가 없습니다(%s). 네이버가 이 필드를 주지 않는 것으로 보입니다." % day.isoformat())
        return {}, [], comp
    for chunk, part in parts:
        ok_ids.extend(chunk)
        for iid in chunk:
            res[iid] = part.get(iid, (0, 0))
    return res, ok_ids, comp


def fetch_hourly_conv(api, cid, day, problems):
    """캠페인 하나의 하루치 시간대별 구매완료 전환 [(시, 건수, 금액)]. 못 받거나 필드가 없으면 None."""
    if api.conv_off or api.conv_hourly_off:
        return None
    st, body = api.stats_day([cid], day, {"breakdown": "hh24"}, fields=CONV_FIELDS)
    if st != 200:
        problems.append("시간대별 구매완료 전환 조회 실패(%s, 응답 %s %s)" % (day.isoformat(), st, err_text(body)))
        if st == 400 and not api.conv_hourly_ok_once:
            api.conv_hourly_off = True
        return None
    api.conv_hourly_ok_once = True
    items, _comp, _cyc = parse_stats(body)
    by_hour, seen, n_bd = {}, False, 0
    for it in items:
        if not isinstance(it, dict) or it.get("id") not in (None, cid):
            continue
        for b in it.get("breakdowns") or []:
            h = parse_hour(b.get("name")) if isinstance(b, dict) else None
            if h is None:
                continue
            n_bd += 1
            seen = seen or _has_conv_key(b)
            v = _conv_pair(b)
            o = by_hour.get(h, (0, 0))
            by_hour[h] = (o[0] + v[0], o[1] + v[1])
    if n_bd and not seen:
        problems.append("시간대별 응답에 구매완료 전환 필드가 없습니다(%s)." % day.isoformat())
        api.conv_hourly_off = True
        return None
    return [(h,) + v for h, v in sorted(by_hour.items()) if any(v)]


def store_conv_hourly(api, db, day, cres, ok_ids, comp, problems):
    """전환이 있는 캠페인의 시간대별 전환을 받아 저장. 모든 캠페인을 받았으면 True."""
    ds = day.isoformat()
    done, rows = [], []
    for cid in ok_ids:
        if not any(cres.get(cid, (0, 0))):
            done.append(cid)                                 # 전환이 없는 캠페인은 받을 것이 없음(기존 행은 지움)
            continue
        r = fetch_hourly_conv(api, cid, day, problems)
        if r is None:
            continue                                         # 못 받은 캠페인의 기존 행은 건드리지 않음
        done.append(cid)
        rows += [(ds, h, cid, cnt, amt, comp) for (h, cnt, amt) in r]
    replace_rows(db, "conv_hourly", ds, "campaign_id", done, rows,
                 ["stat_date", "hour", "campaign_id", "conv_cnt", "conv_amt", "comp_tm"])
    return len(done) == len(ok_ids)


def store_conv_day(api, db, day, cids, problems, hourly=False):
    """하루치 '구매완료' 전환(캠페인별)을 받아 저장한다. 실패해도 예외를 던지지 않는다. -> 모든 캠페인을 받았으면 True"""
    ds = day.isoformat()
    fetched = now_kst().isoformat(timespec="seconds")
    try:
        cres, cok, ccomp = fetch_conv_totals(api, cids, day, problems)
        if not cok:
            return False
        rows = [(ds, c, cres[c][0], cres[c][1], fetched) for c in cok if any(cres.get(c, (0, 0)))]
        replace_rows(db, "conv_daily", ds, "campaign_id", cok, rows, ["stat_date", "campaign_id", "conv_cnt", "conv_amt", "fetched_at"])
        full = len(cok) == len(cids)
        if full:
            db.execute("INSERT OR REPLACE INTO conv_cover (stat_date, fetched_at) VALUES (?, ?)", (ds, fetched))
        if hourly:
            store_conv_hourly(api, db, day, cres, cok, ccomp, problems)
        return full
    except AuthError:
        raise
    except CollectError as e:
        problems.append(str(e))
        return False


def collect_conv_today(api, db, day, ids, comp_key, now, problems):
    """오늘 누적 + 시간대별 구매완료 전환을 받아 저장. 광고 숫자 수집을 막지 않도록 실패해도 예외를 던지지 않는다. -> 상태(dict)"""
    ds = day.isoformat()
    info = {"ok": False, "amt": None, "cnt": None, "campaigns": 0, "hourly": False, "comp_tm": None}
    try:
        cres, cok, ccomp = fetch_conv_totals(api, ids, day, problems)
        if not cok:
            return info
        if len(cok) != len(ids):                             # 일부 캠페인만 받은 합계는 실제보다 작으므로 저장하지 않음
            problems.append("구매완료 전환을 일부 캠페인만 받아 이번 합계는 저장하지 않았습니다(%d/%d)." % (len(cok), len(ids)))
            return info
        cnt, amt = sum(v[0] for v in cres.values()), sum(v[1] for v in cres.values())
        db.execute("INSERT OR REPLACE INTO conv_snapshots VALUES (?,?,?,?,?,?)",
                   (ds, comp_key, ccomp, now.isoformat(timespec="seconds"), cnt, amt))
        db.execute("DELETE FROM conv_snapshot_campaign WHERE stat_date=? AND comp_tm=?", (ds, comp_key))
        db.executemany("INSERT INTO conv_snapshot_campaign VALUES (?,?,?,?,?)",
                       [(ds, comp_key, c, v[0], v[1]) for c, v in cres.items() if any(v)])
        info.update(ok=True, amt=amt, cnt=cnt, campaigns=sum(1 for v in cres.values() if any(v)), comp_tm=comp_key)
        info["hourly"] = bool(store_conv_hourly(api, db, day, cres, cok, ccomp, problems))
    except AuthError:
        raise
    except CollectError as e:
        problems.append(str(e))
    return info


def conv_catchup(api, db, ctx, camps, limit=CATCHUP_PER_RUN, days=CATCHUP_DAYS, force=False):
    """구매완료 전환 일별 숫자가 아직 없는 지난 날을 최근 것부터 채운다. -> (채운 날, 남은 날)
    어제·그제는 시간대별 전환도 함께 받는다('어제 같은 시각 대비'용). 연달아 못 받으면 잠시 쉰다."""
    if api.conv_off:
        return 0, 0
    now = now_kst()
    block = meta_get(db, "conv_catchup_block")
    if block and not force:
        try:
            if datetime.fromisoformat(block) > now:
                return 0, 0
        except ValueError:
            pass
    today = now.date()
    have = {r[0] for r in db.execute("SELECT stat_date FROM conv_cover")}
    todo = [d for d in (today - timedelta(days=i) for i in range(1, days + 1)) if d.isoformat() not in have]
    left = len(todo)
    cids = [c["id"] for c in camps]
    done = miss = 0
    for day in todo[:limit]:
        if api.conv_off:
            break
        if store_conv_day(api, db, day, cids, ctx["errors"], hourly=(day >= today - timedelta(days=2))):
            done += 1
            left -= 1
            miss = 0
        else:
            miss += 1
            if miss >= 3:
                meta_set(db, "conv_catchup_block", (now + timedelta(hours=CATCHUP_BLOCK_HOURS)).isoformat(timespec="seconds"))
                break
    db.commit()
    return done, left


def sum3(vals):
    a = b = c = 0
    for v in vals:
        a += v[0]
        b += v[1]
        c += v[2]
    return a, b, c


# ---------------------------------------------------------------- 시간별 수집 (오늘 누적 + 시간대별)
def expected_base(now):
    return now.replace(minute=0, second=0, microsecond=0)


def run_hourly(api, db, ctx):
    errors = ctx["errors"]
    calls0 = api.calls
    camps = fetch_campaigns(api, db)
    if not camps:
        raise CollectError("사용 중인 캠페인이 없습니다.")
    ctx["camps"] = camps
    ids = [c["id"] for c in camps]
    waited, attempt = 0, 0
    while True:
        now = now_kst()
        day = now.date()
        tot, ok_ids, comp, cyc = fetch_totals(api, ids, day, errors, "오늘 캠페인")
        if not ok_ids:
            raise CollectError("오늘 캠페인 숫자를 하나도 받지 못했습니다. " + (errors[-1] if errors else ""))
        cyc_dt = tm_to_dt(cyc)
        if cyc_dt is None and tm_to_dt(comp):
            cyc_dt = tm_to_dt(comp).replace(minute=0)
        # 끝난 시간은 매시 41~42분쯤 공개된다. 그 시각이 지났는데 아직 이전 시간 기준이면 잠깐 기다렸다 다시 확인.
        stale = cyc_dt is not None and now.minute >= PUBLISH_MINUTE and cyc_dt < expected_base(now)
        if stale and attempt < PUBLISH_RETRIES and now.minute < GIVE_UP_MINUTE:
            attempt += 1
            waited += PUBLISH_RETRY_SECS
            say("  새 기준시각이 아직 올라오지 않았습니다(%s 기준). %d초 뒤 다시 확인합니다. (%d/%d)"
                % (cyc_dt.strftime("%H:%M"), PUBLISH_RETRY_SECS, attempt, PUBLISH_RETRIES))
            _sleep(PUBLISH_RETRY_SECS)
            continue
        break

    ds = day.isoformat()
    comp_key = comp or now.strftime("%Y%m%d%H%M")
    imp, clk, cost = sum3(tot.values())
    db.execute("INSERT OR REPLACE INTO snapshots VALUES (?,?,?,?,?,?,?)",
               (ds, comp_key, cyc, now.isoformat(timespec="seconds"), imp, clk, cost))
    db.execute("DELETE FROM snapshot_campaign WHERE stat_date=? AND comp_tm=?", (ds, comp_key))
    db.executemany("INSERT INTO snapshot_campaign VALUES (?,?,?,?,?,?)",
                   [(ds, comp_key, cid, v[0], v[1], v[2]) for cid, v in tot.items() if any(v)])
    mismatch = store_hourly(api, db, day, tot, ok_ids, errors)
    conv = collect_conv_today(api, db, day, ids, comp_key, now, errors)
    through = cyc_dt.hour if (cyc_dt and cyc_dt.date() == day) else 0
    meta_set(db, "last_comp_tm", comp_key)
    meta_set(db, "last_hourly_at", now.isoformat(timespec="seconds"))

    # 자정 직후에는 어제의 마지막 시간(23시~24시)이 이제 공개되므로 어제 숫자도 다시 받는다
    if now.hour <= 1:
        reconcile_day(api, db, day - timedelta(days=1), camps, errors, deep=False)

    db.commit()
    comp_dt = tm_to_dt(comp_key)
    ctx["status"]["hourly"] = {
        "at": now.isoformat(timespec="seconds"), "ok": True, "stat_date": ds, "comp_tm": comp_key,
        "comp_label": comp_dt.strftime("%H:%M") if comp_dt else None, "cycle_base": cyc, "through_hour": through,
        "imp": imp, "clk": clk, "cost": cost, "active_campaigns": sum(1 for v in tot.values() if any(v)),
        "calls": api.calls - calls0, "waited_secs": waited, "stale": bool(stale), "mismatch": mismatch,
        "conv": conv, "errors": errors[:5]}
    msg = "시간별 수집 완료: %d시까지 반영(집계 기준 %s) · 노출 %s / 클릭 %s / 광고비 %s원" % (
        through, comp_dt.strftime("%H:%M") if comp_dt else "?", fmt(imp), fmt(clk), fmt(cost))
    if conv["ok"]:
        msg += " · 구매완료 전환매출 %s원(%s건)%s" % (fmt(conv["amt"]), fmt(conv["cnt"]), "" if conv["hourly"] else " [시간대별 전환은 못 받음]")
    else:
        msg += " · 구매완료 전환매출은 이번에 받지 못했습니다(collector.log 참고)"
    if stale:
        msg += "  ※ 새 기준시각이 아직 올라오지 않아 이전 시간 값입니다"
    say(msg)
    return msg


# ---------------------------------------------------------------- 일별 보정 + 광고그룹·소재(상품) 단위
def reconcile_day(api, db, day, camps, errors, deep=True, hourly=True):
    """하루치를 다시 받아 덮어쓴다. 늦게 정정되는 숫자(무효 클릭 제거 등)를 반영하는 장치."""
    ds = day.isoformat()
    fetched = now_kst().isoformat(timespec="seconds")
    rep = {"day": ds, "camp": (0, 0, 0), "fix": None, "groups": 0, "ads": 0, "anomalies": []}
    cids = [c["id"] for c in camps]
    ctype = {c["id"]: c.get("type") for c in camps}
    tot, ok_ids, _comp, _cyc = fetch_totals(api, cids, day, errors, "캠페인")
    old = {r[0]: (r[1], r[2], r[3]) for r in
           db.execute("SELECT campaign_id, imp, clk, cost FROM daily_campaign WHERE stat_date=?", (ds,))}
    rows = [(ds, c, tot[c][0], tot[c][1], tot[c][2], fetched) for c in ok_ids if c in tot and any(tot[c])]
    if old:
        d = [(tot.get(c, (0, 0, 0))[0] - old.get(c, (0, 0, 0))[0], tot.get(c, (0, 0, 0))[1] - old.get(c, (0, 0, 0))[1],
              tot.get(c, (0, 0, 0))[2] - old.get(c, (0, 0, 0))[2]) for c in ok_ids]
        if any(any(x) for x in d):
            rep["fix"] = sum3(d)
    replace_rows(db, "daily_campaign", ds, "campaign_id", ok_ids, rows,
                 ["stat_date", "campaign_id", "imp", "clk", "cost", "fetched_at"])
    rep["camp"] = sum3(tot.get(c, (0, 0, 0)) for c in ok_ids)
    if len(ok_ids) == len(cids):                            # 모든 캠페인을 받은 날은 '받아 둔 날'로 표시(활동이 0인 날도 구분됨)
        db.execute("INSERT OR REPLACE INTO daily_cover (stat_date, fetched_at) VALUES (?, ?)", (ds, fetched))
    if hourly:
        store_hourly(api, db, day, tot, ok_ids, errors)
    store_conv_day(api, db, day, cids, errors, hourly=hourly)       # 구매완료 전환(실패해도 위 광고 숫자에는 영향 없음)

    if deep:
        groups = [g for g in load_groups(db) if g["campaign_id"] in ctype]      # 삭제된 캠페인의 그룹은 제외
        gtot, gok, _c, _y = fetch_totals(api, [g["id"] for g in groups], day, errors, "광고그룹")
        camp_of = {g["id"]: g["campaign_id"] for g in groups}
        grows = [(ds, g, camp_of[g], gtot[g][0], gtot[g][1], gtot[g][2], fetched) for g in gok if g in gtot and any(gtot[g])]
        replace_rows(db, "daily_adgroup", ds, "adgroup_id", gok, grows,
                     ["stat_date", "adgroup_id", "campaign_id", "imp", "clk", "cost", "fetched_at"])
        rep["groups"] = len(grows)
        shop = [g for g in groups if ctype.get(g["campaign_id"]) == "SHOPPING" and g["id"] in set(gok)]
        quiet = [g["id"] for g in shop if not any(gtot.get(g["id"], (0, 0, 0)))]
        if quiet:                                           # 그날 활동이 없어진 그룹의 소재 행 정리
            replace_rows(db, "daily_ad", ds, "adgroup_id", quiet, [], [])
        for g in shop:
            gv = gtot.get(g["id"], (0, 0, 0))
            if not any(gv):
                continue
            aids = [r[0] for r in db.execute("SELECT ad_id FROM ads WHERE adgroup_id=?", (g["id"],))]
            if not aids:
                rep["anomalies"].append("소재 목록 없음: %s" % g.get("name"))
                continue
            atot, aok, _c2, _y2 = fetch_totals(api, aids, day, errors, "소재")
            arows = [(ds, a, g["id"], g["campaign_id"], atot[a][0], atot[a][1], atot[a][2], fetched)
                     for a in aok if a in atot and any(atot[a])]
            replace_rows(db, "daily_ad", ds, "ad_id", aok, arows,
                         ["stat_date", "ad_id", "adgroup_id", "campaign_id", "imp", "clk", "cost", "fetched_at"])
            rep["ads"] += len(arows)
            if len(aok) == len(aids):
                s = sum3(atot.get(a, (0, 0, 0)) for a in aok)
                if s[0] != gv[0] or s[1] != gv[1] or abs(s[2] - gv[2]) > max(3, 0.01 * gv[2]):
                    rep["anomalies"].append("소재 합 불일치: %s (그룹 %s/%s/%s ↔ 소재합 %s/%s/%s)" % (
                        g.get("name"), fmt(gv[0]), fmt(gv[1]), fmt(gv[2]), fmt(s[0]), fmt(s[1]), fmt(s[2])))
    db.commit()
    return rep


def say_day(rep):
    d = rep["day"][5:].replace("-", ".")
    line = "  %s 노출 %s / 클릭 %s / 광고비 %s원" % (d, fmt(rep["camp"][0]), fmt(rep["camp"][1]), fmt(rep["camp"][2]))
    if rep["groups"] or rep["ads"]:
        line += " · 광고그룹 %d · 소재 %d" % (rep["groups"], rep["ads"])
    if rep["fix"]:
        line += " · 보정 노출 %+d / 클릭 %+d / 광고비 %+d원" % tuple(int(round(x)) for x in rep["fix"])
    say(line)
    for a in rep["anomalies"][:3]:
        say("    ※ " + a)


def run_daily(api, db, ctx, days=RECONCILE_DAYS):
    errors = ctx["errors"]
    calls0 = api.calls
    camps = fetch_campaigns(api, db)
    refresh_catalog(api, db, camps, errors)
    today = now_kst().date()
    say("일별 보정: 최근 %d일을 다시 받습니다." % days)
    reps = []
    for i in range(1, days + 1):
        rep = reconcile_day(api, db, today - timedelta(days=i), camps, errors, deep=True)
        reps.append(rep)
        say_day(rep)
    meta_set(db, "daily_done_date", today.isoformat())
    db.commit()
    anomalies = sum(len(r["anomalies"]) for r in reps)
    ctx["status"]["daily"] = {
        "at": now_kst().isoformat(timespec="seconds"), "ok": True, "days": days, "calls": api.calls - calls0,
        "anomalies": anomalies, "errors": errors[:5],
        "latest_day": reps[0]["day"] if reps else None,
        "latest_totals": list(reps[0]["camp"]) if reps else None}
    msg = "일별 보정 완료(최근 %d일, 불일치 %d건)" % (days, anomalies)
    if errors:
        msg += " · 일부 조회 실패 %d건(collector.log 참고)" % len(errors)
    say(msg)
    return msg


def daily_due(db):
    now = now_kst()
    return now.hour >= DAILY_AFTER_HOUR and meta_get(db, "daily_done_date") != now.date().isoformat()


# ---------------------------------------------------------------- 월 검색수 (키워드도구, 조회만)
def kw_norm(s):
    """키워드 비교용 표기: 띄어쓰기를 모두 없애고 소문자로 (키워드도구가 띄어쓰기 없는 표기로 돌려주기 때문)."""
    return re.sub(r"\s+", "", str(s if s is not None else "")).lower()


def rank_dir():
    d = os.environ.get("HOGUDA_RANK_DIR")
    if d:
        return d
    if IS_WINDOWS:
        return os.path.join(os.environ.get("ProgramData", r"C:\ProgramData"), "HogudaRank")
    return os.path.join(os.path.expanduser("~"), ".hoguda_rank")


def kw_tracked():
    """순위 수집기가 쌓아 둔 추적 키워드(켜진 것)의 글자만 읽기 전용으로 가져온다. 없거나 못 읽으면 빈 목록.
    돌려주는 값: ([(비교용 표기, 원문), ...], 너무 길어 건너뛴 개수)"""
    from pathlib import Path
    p = os.path.join(rank_dir(), RANK_DB_FILE)
    if not os.path.exists(p):
        return [], 0
    try:
        conn = sqlite3.connect(Path(p).resolve().as_uri() + "?mode=ro", uri=True, timeout=10)
    except (sqlite3.Error, OSError):
        return [], 0
    try:
        conn.execute("PRAGMA query_only=1")
        rows = conn.execute("SELECT keyword FROM tracked WHERE active = 1 ORDER BY ord, id").fetchall()
    except sqlite3.Error:
        return [], 0
    finally:
        conn.close()
    seen, out, skipped = set(), [], 0
    for (kw,) in rows:
        k = kw_norm(kw)
        if not k or k in seen:
            continue
        seen.add(k)
        if len(k) > KW_MAX_LEN:
            skipped += 1
            continue
        out.append((k, str(kw)))
        if len(out) >= KW_MAX_TRACKED:
            break
    return out, skipped


def kw_count(v):
    """키워드도구의 검색수 -> (숫자 또는 None, '10 미만' 여부). 아주 적으면 숫자 대신 '< 10' 글자로 온다."""
    if isinstance(v, bool) or v is None:
        return None, 0
    if isinstance(v, (int, float)):
        return max(int(v), 0), 0
    t = str(v).strip().replace(",", "")
    if t.isdigit():
        return int(t), 0
    if t.startswith("<"):
        return None, 1
    return None, 0


def kw_parse(body):
    """키워드도구 응답 -> {비교용 표기: {m, ml, p, pl, comp}}. 형식이 다르면 None.
    힌트로 보낸 키워드와 연관 키워드가 함께 오므로 전부 담고, 쓸 때 골라 쓴다."""
    lst = body.get("keywordList") if isinstance(body, dict) else None
    if not isinstance(lst, list):
        return None
    res = {}
    for it in lst:
        if not isinstance(it, dict):
            continue
        k = kw_norm(it.get("relKeyword"))
        if not k or k in res:
            continue
        m, ml = kw_count(it.get("monthlyMobileQcCnt"))
        pc, pl = kw_count(it.get("monthlyPcQcCnt"))
        comp = it.get("compIdx")
        res[k] = {"m": m, "ml": ml, "p": pc, "pl": pl, "comp": (str(comp)[:8] if comp else "")}
    return res


def kw_fetch(api, hints, problems):
    """띄어쓰기 없는 키워드 hints(5개 이하)를 물어 {표기: 값}. 응답이 이상하면 None 과 이유를 problems 에 적는다."""
    st, body = api.get("/keywordstool", {"hintKeywords": ",".join(hints), "showDetail": "1"})
    if st != 200:
        problems.append("키워드도구 조회 실패(응답 %s %s)" % (st, err_text(body)))
        return None
    res = kw_parse(body)
    if res is None:
        problems.append("키워드도구 응답 형식을 읽지 못했습니다")
    return res


def kw_due(db):
    now = now_kst()
    return now.hour >= DAILY_AFTER_HOUR and meta_get(db, "kw_done_date") != now.date().isoformat()


def run_kw_volume(api, db, ctx):
    day = now_kst().date().isoformat()
    calls0 = api.calls
    kws, skipped = kw_tracked()
    st = {"at": now_kst().isoformat(timespec="seconds"), "ok": True, "day": day, "keywords": len(kws), "found": 0, "low": 0,
          "missing": 0, "skipped": skipped, "calls": 0, "errors": []}
    if not kws:
        st["note"] = "순위 키워드가 없어 건너뜀"
        ctx["status"]["kw_volume"] = st
        say("월 검색수: 순위 수집기에 추적 키워드가 없어 건너뜁니다.")
        return "월 검색수 건너뜀(키워드 없음)"
    say("월 검색수: 키워드 %d개를 %d개씩 묶어 조회합니다." % (len(kws), KW_PER_CALL))
    problems, found, ok_calls, fails, singles = [], {}, 0, 0, 0
    order = [k for k, _ in kws]
    for part in chunks(order, KW_PER_CALL):
        if fails >= KW_FAIL_STOP:
            problems.append("조회가 연달아 실패해 나머지는 다음에 다시 시도합니다")
            break
        res = kw_fetch(api, part, problems)
        if res is None:
            fails += 1
            continue
        fails = 0
        ok_calls += 1
        for k in part:
            if k in res:
                found[k] = res[k]
    missing = [k for k in order if k not in found]
    if ok_calls and missing:                                     # 묶음 결과에 빠진 키워드는 하나씩 다시 물어본다
        for k in missing[:KW_SINGLE_MAX]:
            res = kw_fetch(api, [k], problems)
            singles += 1
            if res and k in res:
                found[k] = res[k]
        missing = [k for k in order if k not in found]
    fetched = now_kst().isoformat(timespec="seconds")
    rows = []
    for k in order:
        v = found.get(k)
        if not v or (v["m"] is None and not v["ml"] and v["p"] is None and not v["pl"]):
            continue
        rows.append((day, k, v["m"], v["p"], v["ml"], v["pl"], v["comp"], fetched))
    if rows:
        db.executemany("INSERT OR REPLACE INTO kw_volume (day, kw, mobile, pc, mobile_low, pc_low, comp, fetched_at) VALUES (?,?,?,?,?,?,?,?)", rows)
    cut = (now_kst().date() - timedelta(days=KW_KEEP_DAYS)).isoformat()
    db.execute("DELETE FROM kw_volume WHERE day < ?", (cut,))
    if ok_calls:
        meta_set(db, "kw_done_date", day)
    db.commit()
    st.update(found=len(rows), low=sum(1 for r in rows if r[4]), missing=len(order) - len(rows), calls=api.calls - calls0,
              errors=problems[:5], ok=bool(ok_calls))
    ctx["status"]["kw_volume"] = st
    ctx["errors"].extend(problems[:3])
    msg = "월 검색수 %d개 저장(키워드 %d개 중, 10 미만 %d개, 정보 없음 %d개)" % (len(rows), len(order), st["low"], st["missing"])
    if problems:
        msg += " · 일부 조회 실패 %d건(collector.log 참고)" % len(problems)
    say(msg)
    return msg


def run_history(api, db, ctx, days):
    """과거 일별 합계(캠페인 단위)만 빠르게 채운다. 하루에 호출 2번 안팎이라 1년치도 몇 분이면 끝난다.
    시간대별·광고그룹·소재는 받지 않는다. 이미 받아 둔 날은 건너뛰므로 중간에 멈췄다가 다시 실행해도 이어진다."""
    errors = ctx["errors"]
    calls0 = api.calls
    camps = fetch_campaigns(api, db)
    if not camps:
        raise CollectError("사용 중인 캠페인이 없습니다.")
    cids = [c["id"] for c in camps]
    today = now_kst().date()
    have = {r[0] for r in db.execute("SELECT stat_date FROM daily_cover")}
    todo = [today - timedelta(days=i) for i in range(1, days + 1)]
    todo = [d for d in todo if d.isoformat() not in have]
    say("과거 %d일 중 아직 없는 %d일을 받습니다. (일별 합계만 · 예상 %d분)" % (days, len(todo), max(1, int(len(todo) * 1.3 / 60 + 0.5))))
    if not todo:
        say("받을 날이 없습니다. 이미 모두 채워져 있습니다.")
        return "과거 채우기 완료(새로 받은 날 0일)"
    done = partial = miss_run = 0
    block = []
    oldest_ok = None
    t0 = time.time()
    try:
        for n, day in enumerate(todo, 1):
            ds = day.isoformat()
            tot, ok_ids, _comp, _cyc = fetch_totals(api, cids, day, errors, "캠페인")
            if not ok_ids:                                  # 한 곳도 못 받음
                miss_run += 1
                if miss_run >= HISTORY_GIVE_UP:
                    say("  %s 부근부터 연속 %d일을 받지 못해 여기서 멈춥니다. (네이버가 이보다 오래된 숫자는 주지 않는 것으로 보입니다)"
                        % (ds, miss_run))
                    break
                continue
            miss_run = 0
            rows = [(ds, c, tot[c][0], tot[c][1], tot[c][2], now_kst().isoformat(timespec="seconds"))
                    for c in ok_ids if c in tot and any(tot[c])]
            replace_rows(db, "daily_campaign", ds, "campaign_id", ok_ids, rows,
                         ["stat_date", "campaign_id", "imp", "clk", "cost", "fetched_at"])
            if len(ok_ids) == len(cids):
                db.execute("INSERT OR REPLACE INTO daily_cover (stat_date, fetched_at) VALUES (?, ?)",
                           (ds, now_kst().isoformat(timespec="seconds")))
                done += 1
                oldest_ok = ds if oldest_ok is None or ds < oldest_ok else oldest_ok
            else:
                partial += 1                                # 일부 캠페인만 받은 날: 다음에 다시 시도됨
            db.commit()
            block.append((ds,) + sum3(tot.get(c, (0, 0, 0)) for c in ok_ids))
            if len(block) >= 30 or n == len(todo):
                say("  %s ~ %s (%d일) 노출 %s / 클릭 %s / 광고비 %s원  [%d/%d]" % (
                    block[-1][0][2:].replace("-", "."), block[0][0][2:].replace("-", "."), len(block),
                    fmt(sum(b[1] for b in block)), fmt(sum(b[2] for b in block)), fmt(sum(b[3] for b in block)), n, len(todo)))
                block = []
    except KeyboardInterrupt:
        db.commit()
        say("중간에 멈췄습니다. %d일치까지 저장됐습니다. 같은 명령을 다시 실행하면 이어서 받습니다." % done)
        raise
    if block:
        say("  %s ~ %s (%d일) 노출 %s / 클릭 %s / 광고비 %s원" % (
            block[-1][0][2:].replace("-", "."), block[0][0][2:].replace("-", "."), len(block),
            fmt(sum(b[1] for b in block)), fmt(sum(b[2] for b in block)), fmt(sum(b[3] for b in block))))
    db.commit()
    # 월별 합계: 검색광고 화면의 월별 보고서와 맞춰 보는 용도
    first = db.execute("SELECT MIN(stat_date) FROM daily_cover").fetchone()[0]
    if first:
        say("")
        say("월별 합계 (※ 검색광고 화면의 같은 달 숫자와 비교해 보세요. 디스플레이 광고와 이미 지운 캠페인은 빠져 있습니다)")
        for ym, d_n, a, b, c in db.execute(
                "SELECT substr(stat_date,1,7), COUNT(DISTINCT stat_date), SUM(imp), SUM(clk), SUM(cost) FROM daily_campaign "
                "WHERE stat_date >= ? GROUP BY 1 ORDER BY 1", (first,)):
            say("  %s  노출 %s / 클릭 %s / 광고비 %s원" % (ym, fmt(a), fmt(b), fmt(c)))
    ctx["status"]["history"] = {"at": now_kst().isoformat(timespec="seconds"), "days": done, "partial": partial,
                                "oldest": first, "calls": api.calls - calls0, "secs": int(time.time() - t0),
                                "errors": errors[:5]}
    msg = "과거 채우기 완료(새로 받은 날 %d일, 가장 오래된 날 %s)" % (done, first or "-")
    if partial:
        msg += " · 일부만 받은 날 %d일(다시 실행하면 이어서 받음)" % partial
    if errors:
        msg += " · 일부 조회 실패 %d건(collector.log 참고)" % len(errors)
    say(msg)
    return msg


def run_conv_history(api, db, ctx, days):
    """최근 days일의 '구매완료 전환' 일별 숫자를 채운다. 이미 받아 둔 날은 건너뛴다. (자동 수집이 알아서 채우므로 보통 직접 실행할 필요는 없음)"""
    camps = fetch_campaigns(api, db)
    if not camps:
        raise CollectError("사용 중인 캠페인이 없습니다.")
    say("최근 %d일 중 구매완료 전환 숫자가 없는 날을 받습니다." % days)
    done, left = conv_catchup(api, db, ctx, camps, limit=days, days=days, force=True)
    ctx["status"]["conv_history"] = {"at": now_kst().isoformat(timespec="seconds"), "done": done, "left": left}
    if api.conv_off:
        raise CollectError("네이버가 구매완료 전환 필드(purchaseCcnt·purchaseConvAmt)를 받아 주지 않았습니다. " + (ctx["errors"][-1] if ctx["errors"] else ""))
    msg = "구매완료 전환 일별 숫자 %d일을 채웠습니다.%s" % (done, (" 못 받은 날 %d일(잠시 뒤 다시 실행하면 이어서 받습니다)" % left) if left else "")
    say(msg)
    return msg


def run_backfill(api, db, ctx, days):
    errors = ctx["errors"]
    calls0 = api.calls
    camps = fetch_campaigns(api, db)
    refresh_catalog(api, db, camps, errors)
    today = now_kst().date()
    say("과거 %d일치를 채웁니다. (일 단위 + 시간대별 + 광고그룹·소재, 하루에 1~2분)" % days)
    if days > HOURLY_KEEP_DAYS:
        say("※ 시간대별 숫자는 네이버가 최근 %d일까지만 줍니다. 그보다 오래된 날은 일별·광고그룹·소재 숫자만 받습니다." % HOURLY_KEEP_DAYS)
    done = 0
    try:
        for i in range(1, days + 1):
            rep = reconcile_day(api, db, today - timedelta(days=i), camps, errors, deep=True, hourly=(i <= HOURLY_KEEP_DAYS))
            say_day(rep)
            done += 1
    except KeyboardInterrupt:
        db.commit()
        say("중간에 멈췄습니다. %d일치까지 저장됐습니다." % done)
        raise
    ctx["status"]["backfill"] = {"at": now_kst().isoformat(timespec="seconds"), "days": done, "calls": api.calls - calls0,
                                 "errors": errors[:5]}
    msg = "과거 채우기 완료(%d일)" % done
    if errors:
        msg += " · 일부 조회 실패 %d건(collector.log 참고)" % len(errors)
    say(msg)
    return msg


# ---------------------------------------------------------------- 실행 잠금·상태 파일
def acquire_lock():
    ensure_dir()
    p = path_of(LOCK_FILE)
    for _ in range(2):
        try:
            fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, ("%d %s" % (os.getpid(), now_kst().isoformat())).encode("utf-8"))
            os.close(fd)
            return True
        except FileExistsError:
            try:
                age = time.time() - os.path.getmtime(p)
            except OSError:
                continue
            if age > LOCK_STALE_SECS:                       # 비정상 종료로 남은 오래된 잠금은 이름만 바꿔 치움
                try:
                    os.replace(p, p + ".stale")
                except OSError:
                    return False
                continue
            return False
        except OSError:
            return False
    return False


def release_lock():
    try:
        os.remove(path_of(LOCK_FILE))
    except OSError:
        pass


def read_status():
    try:
        with open(path_of(STATUS_FILE), "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def write_status(update):
    st = read_status()
    st.update(update)
    st["version"] = VERSION
    st["updated_at"] = now_kst().isoformat(timespec="seconds")
    try:
        ensure_dir()
        atomic_write(path_of(STATUS_FILE), json.dumps(st, ensure_ascii=False, indent=1))
    except OSError:
        pass


def run_job(kind, fn):
    """잠금 → 키 읽기 → 저장소 열기 → 작업 → 상태 기록. 종료 코드를 돌려준다."""
    if not acquire_lock():
        say("이미 다른 수집이 실행 중입니다. 이번에는 건너뜁니다.")
        return 0
    started = now_kst()
    ctx = {"errors": [], "status": {}}
    db, api, ok, note, rc = None, None, True, "", 0
    try:
        cid, key, sec = load_credentials()
        api = Api(cid, key, sec)
        db = db_connect()
        note = fn(api, db, ctx) or ""
    except KeyboardInterrupt:
        ok, note, rc = False, "사용자가 중단했습니다.", 130
    except CollectError as e:
        ok, note, rc = False, str(e), 1
        say("[실패] " + note)
    except Exception as e:                                 # 예상 못 한 오류도 기록하고 깔끔히 끝낸다
        import traceback
        ok, note, rc = False, "예상하지 못한 오류: %s: %s" % (type(e).__name__, e), 1
        log(traceback.format_exc())
        say("[실패] " + note)
    finally:
        try:
            if db is not None:
                try:
                    db.commit()
                    db.execute("INSERT INTO runs (kind, started_at, finished_at, ok, calls, note) VALUES (?,?,?,?,?,?)",
                               (kind, started.isoformat(timespec="seconds"), now_kst().isoformat(timespec="seconds"),
                                int(ok), api.calls if api else 0, note[:500]))
                    db.commit()
                except sqlite3.Error:
                    pass
                db.close()
        finally:
            upd = dict(ctx["status"])
            upd["last_error"] = None if ok else {"at": now_kst().isoformat(timespec="seconds"), "kind": kind, "message": note[:500]}
            write_status(upd)
            release_lock()
    if ctx["errors"]:
        log("일부 조회 실패 %d건: %s" % (len(ctx["errors"]), " | ".join(ctx["errors"][:5])))
    return rc


def job_auto(api, db, ctx, force_daily=False):
    note = run_hourly(api, db, ctx)
    db.commit()
    if force_daily or daily_due(db):
        note += " / " + run_daily(api, db, ctx, RECONCILE_DAYS)
    try:                                                   # 지난 날의 구매완료 전환 숫자를 알아서 채움(광고 숫자 수집과 별개)
        done, left = conv_catchup(api, db, ctx, ctx.get("camps") or [])
        if done:
            say("구매완료 전환 일별 숫자 %d일을 채웠습니다.%s" % (done, (" (남은 %d일)" % left) if left else ""))
        ctx["status"].setdefault("hourly", {})["conv_catchup"] = {"done": done, "left": left}
    except AuthError:
        raise
    except CollectError as e:
        ctx["errors"].append(str(e))
    try:                                                   # 순위 키워드의 월 검색수: 하루 한 번(광고 숫자 수집과 별개, 여기서 실패해도 위 결과는 그대로)
        if kw_due(db):
            note += " / " + run_kw_volume(api, db, ctx)
    except AuthError:
        raise
    except Exception as e:
        ctx["errors"].append("월 검색수 수집 중 오류: %s" % type(e).__name__)
        log("월 검색수 수집 오류: %s: %s" % (type(e).__name__, e))
    return note


# ---------------------------------------------------------------- 예약 작업 (윈도우 작업 스케줄러)
def is_admin():
    if not IS_WINDOWS:
        return True
    try:
        import ctypes
        return bool(ctypes.windll.shell32.IsUserAnAdmin())
    except Exception:
        return False


def pick_python():
    exe = sys.executable
    if IS_WINDOWS and exe.lower().endswith("python.exe"):
        w = exe[:-len("python.exe")] + "pythonw.exe"       # 검은 창이 뜨지 않는 실행 파일
        if os.path.exists(w):
            return w
    return exe


def build_task_xml(python_exe, script, workdir, start_local):
    return """<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>호구다 검색광고 수집기(읽기 전용): 매시 45분에 노출·클릭·광고비를 받아 저장</Description>
  </RegistrationInfo>
  <Triggers>
    <CalendarTrigger>
      <Repetition>
        <Interval>PT1H</Interval>
        <Duration>P1D</Duration>
        <StopAtDurationEnd>false</StopAtDurationEnd>
      </Repetition>
      <StartBoundary>{start}</StartBoundary>
      <Enabled>true</Enabled>
      <ScheduleByDay><DaysInterval>1</DaysInterval></ScheduleByDay>
    </CalendarTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>S-1-5-18</UserId>
      <RunLevel>HighestAvailable</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>false</Hidden>
    <ExecutionTimeLimit>PT2H</ExecutionTimeLimit>
    <Priority>7</Priority>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{exe}</Command>
      <Arguments>"{script}" auto</Arguments>
      <WorkingDirectory>{wd}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
""".format(start=xml_escape(start_local), exe=xml_escape(python_exe), script=xml_escape(script), wd=xml_escape(workdir))


def _schtasks(args, timeout=60):
    return subprocess.run(["schtasks"] + args, capture_output=True, text=True, errors="replace", timeout=timeout)


def next_quarter_to(now, minute=45):
    """지금 이후 첫 'HH:45' 시각."""
    t = now.replace(minute=minute, second=0, microsecond=0)
    return t if t > now else t + timedelta(hours=1)


def _ps_quote(s):
    return "'" + str(s).replace("'", "''") + "'"


def build_task_powershell(python_exe, script, workdir, start_local):
    """대시보드 서버 등록에 쓰는 것과 같은 방식(작업 스케줄러 명령)의 등록 스크립트."""
    return "\n".join([
        "$ErrorActionPreference = 'Stop'",
        "$act = New-ScheduledTaskAction -Execute %s -Argument %s -WorkingDirectory %s"
        % (_ps_quote(python_exe), _ps_quote('"%s" auto' % script), _ps_quote(workdir)),
        "$startAt = [datetime]%s" % _ps_quote(start_local),
        "try { $trg = New-ScheduledTaskTrigger -Once -At $startAt -RepetitionInterval (New-TimeSpan -Hours 1) }",
        "catch { $trg = New-ScheduledTaskTrigger -Once -At $startAt -RepetitionInterval (New-TimeSpan -Hours 1) -RepetitionDuration (New-TimeSpan -Days 3650) }",
        "$set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable "
        "-MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Hours 2)",
        "$pri = New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest",
        "[void](Register-ScheduledTask -TaskName %s -Action $act -Trigger $trg -Principal $pri -Settings $set "
        "-Description %s -Force)" % (_ps_quote(TASK_NAME), _ps_quote("호구다 검색광고 수집기(읽기 전용): 매시 45분에 노출·클릭·광고비를 받아 저장")),
    ])


def _powershell(script, timeout=90):
    enc = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
    return subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", enc],
                          capture_output=True, text=True, errors="replace", timeout=timeout)


def register_task():
    """매시 45분 실행으로 등록. 먼저 작업 스케줄러 명령 방식, 안 되면 XML 방식으로 한 번 더."""
    if not IS_WINDOWS:
        raise CollectError("예약 작업 등록은 윈도우에서만 가능합니다.")
    exe, script = pick_python(), os.path.abspath(__file__)
    wd = os.path.dirname(script)
    start = next_quarter_to(now_kst()).strftime("%Y-%m-%dT%H:%M:%S")
    problems = []
    try:
        r = _powershell(build_task_powershell(exe, script, wd, start))
        if r.returncode == 0:
            return exe
        problems.append(((r.stderr or r.stdout) or "").strip()[:200])
    except (OSError, subprocess.SubprocessError) as e:
        problems.append(str(e)[:200])
    xml = build_task_xml(exe, script, wd, start)
    fd, tmp = tempfile.mkstemp(suffix=".xml")
    os.close(fd)
    try:
        with open(tmp, "wb") as f:
            f.write(xml.encode("utf-16"))
        r = _schtasks(["/Create", "/TN", TASK_NAME, "/XML", tmp, "/F"])
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass
    if r.returncode != 0:
        problems.append(((r.stderr or r.stdout) or "").strip()[:200])
        raise CollectError("예약 작업 등록에 실패했습니다: " + " / ".join(p for p in problems if p))
    return exe


def unregister_task():
    r = _schtasks(["/Delete", "/TN", TASK_NAME, "/F"])
    return r.returncode == 0


def task_info():
    """[다음 실행, 상태, 마지막 실행, 마지막 결과] 또는 None. (언어와 상관없이 열 순서로 읽음)"""
    if not IS_WINDOWS:
        return None
    try:
        r = _schtasks(["/Query", "/TN", TASK_NAME, "/FO", "CSV", "/V", "/NH"], timeout=30)
        if r.returncode != 0:
            return None
        row = next(csv.reader(io.StringIO(r.stdout)))
        return [row[2], row[3], row[5], row[6]]
    except Exception:
        return None


# ---------------------------------------------------------------- 명령: setup / status 등
def clean_value(s, digits_only=False):
    """붙여넣을 때 섞이는 보이지 않는 문자(공백·줄바꿈·제어문자·너비 없는 공백 등)를 지운다. -> (정리한 값, 지운 개수)"""
    s = s or ""
    cleaned = re.sub(r"[^0-9]" if digits_only else r"[^\x21-\x7e]", "", s)
    return cleaned, len(s) - len(cleaned)


def shape_of(v):
    kinds = []
    if re.search(r"[0-9]", v):
        kinds.append("숫자")
    if re.search(r"[a-z]", v):
        kinds.append("영문 소문자")
    if re.search(r"[A-Z]", v):
        kinds.append("영문 대문자")
    if re.search(r"[^0-9A-Za-z]", v):
        kinds.append("기호")
    return "·".join(kinds) or "없음"


def prompt_credentials(visible=False):
    """고객 ID·액세스라이선스·비밀키를 입력받아 정리하고, 값 대신 길이·형태만 화면에 보여 준다."""
    out("")
    out("네이버 검색광고 > 도구 > API 사용 관리 에서 확인한 값을 입력합니다.")
    if visible:
        out("※ 보이는 입력 방식입니다. 입력한 값이 화면에 그대로 보입니다. 끝난 뒤 cls 로 화면을 지우고, 이 화면은 채팅에 붙이지 마세요.")
        reader = input
    else:
        out("(액세스라이선스·비밀키는 입력해도 화면에 보이지 않는 것이 정상입니다.")
        out(" 붙여넣기는 창 안에서 마우스 오른쪽 버튼 → 붙여넣기가 가장 확실합니다. 붙여넣은 뒤 Enter)")
        reader = getpass.getpass
    cid, rc = clean_value(input("1) 고객 ID(숫자): "), digits_only=True)
    key, rk = clean_value(reader("2) 액세스라이선스: "))
    sec, rs = clean_value(reader("3) 비밀키: "))
    out("")
    out("입력 확인 (값은 보여 드리지 않고 길이와 형태만 표시합니다)")
    out("  1) 고객 ID        : %d자" % len(cid))
    out("  2) 액세스라이선스 : %d자 (%s)" % (len(key), shape_of(key)))
    out("  3) 비밀키         : %d자 (%s)" % (len(sec), shape_of(sec)))
    if rc or rk or rs:
        out("  ※ 보이지 않는 문자·공백 %d개를 지웠습니다. (붙여넣을 때 섞인 것)" % (rc + rk + rs))
    if key and len(key) < 20:
        out("  ※ 액세스라이선스가 너무 짧습니다. 붙여넣기가 일부만 됐거나 제대로 안 됐을 수 있습니다.")
    if sec and len(sec) < 20:
        out("  ※ 비밀키가 너무 짧습니다. 붙여넣기가 일부만 됐거나 제대로 안 됐을 수 있습니다.")
    if key and re.search(r"[^0-9A-Za-z]", key):
        out("  ※ 액세스라이선스 칸에 기호가 들어 있습니다. 비밀키를 2번 칸에 넣은 것 아닌지 확인해 보세요. (순서가 바뀌었을 수 있음)")
    if key and key == sec:
        out("  ※ 2번과 3번에 같은 값이 들어갔습니다.")
    return cid, key, sec


def explain_auth_failure(body):
    text = json.dumps(body, ensure_ascii=False).upper() if body is not None else ""
    out("")
    if "API-KEY" in text:
        out("서버가 '액세스라이선스' 값을 알아보지 못했습니다. 2번 칸에 들어간 값이 원본과 다른 경우가 가장 흔하고, 고객 ID와 짝이 안 맞아도 같은 응답이 나올 수 있습니다.")
    elif "SIGNATURE" in text:
        out("액세스라이선스는 인식됐지만 서명이 맞지 않습니다. 3번 칸(비밀키)이 원본과 다르거나, 서버 컴퓨터 시계가 몇 분 이상 어긋났을 수 있습니다.")
    out("확인해 볼 것")
    out("  1. 2번(액세스라이선스)과 3번(비밀키)의 순서가 바뀌지 않았는지")
    out("  2. 위 '입력 확인'의 길이가 이상하게 짧거나 1~2자는 아닌지 (붙여넣기가 안 먹은 경우)")
    out("  3. API 사용 관리에서 '재발급'을 한 적이 있다면 이전 값은 더 이상 쓸 수 없습니다")
    out("  4. 고객 ID 가 그 화면에 표시된 번호와 같은지")
    out("  5. 붙여넣기가 의심되면:  venv\\Scripts\\python ad_collector.py setup --visible  (값이 보이는 입력 방식)")


def cmd_setup(no_task=False, visible=False):
    out("=" * 60)
    out("호구다 검색광고 수집기 설정")
    out("=" * 60)
    if IS_WINDOWS and not is_admin():
        out("[중단] 관리자 권한이 필요합니다. 시작 메뉴에서 '명령 프롬프트'를 마우스 오른쪽 → '관리자 권한으로 실행' 한 뒤 다시 실행해 주세요.")
        return 1
    if not sys.stdin or not sys.stdin.isatty():
        out("[중단] 키를 입력할 수 있는 터미널에서 실행해 주세요.")
        return 2
    try:
        ensure_dir()
        db_connect().close()
    except (OSError, sqlite3.Error) as e:
        out("[중단] 데이터 폴더를 만들거나 열지 못했습니다: %s (%s)" % (data_dir(), e))
        return 1
    out("데이터 폴더: " + data_dir())

    reuse = False
    if os.path.exists(path_of(KEY_FILE)):
        ans = input("이미 저장된 키가 있습니다. 새로 입력해서 바꿀까요? (바꾸려면 y 입력, 그냥 Enter 면 기존 키 사용): ").strip().lower()
        reuse = ans not in ("y", "yes")
    try:
        attempts = 0
        while True:
            attempts += 1
            if reuse:
                cid, key, sec = load_credentials()
            else:
                cid, key, sec = prompt_credentials(visible)
                if not (cid and key and sec):
                    out("[중단] 세 값을 모두 입력해야 합니다. (붙여넣기가 안 먹었을 수 있습니다. 'setup --visible' 로 눈으로 보며 입력해 보세요)")
                    return 2
            api = Api(cid, key, sec)
            out("")
            out("연결 시험 중… (고객 ID %s)" % mask_id(cid))
            try:
                st, body = api.get("/ncc/campaigns")
            except AuthError as e:
                out("[실패] " + str(e))
                if reuse:
                    out("저장된 키가 거절됐습니다. setup 을 다시 실행하고 '새로 입력' 에 y 를 입력해 주세요.")
                    return 1
                explain_auth_failure(e.body)
                if attempts >= 3:
                    out("[중단] 세 번 모두 거절됐습니다. 위 확인 항목을 살펴본 뒤 다시 실행해 주세요. (아무것도 저장하지 않았습니다)")
                    return 1
                again = input("다시 입력할까요? (Enter = 다시 입력, n = 중단): ").strip().lower()
                if again in ("n", "no"):
                    out("중단했습니다. 아무것도 저장하지 않았습니다.")
                    return 1
                continue
            break
        if st != 200 or not isinstance(body, list):
            out("[중단] 연결 시험에 실패했습니다. (응답 %s %s)" % (st, err_text(body)))
            return 1
        live = [c for c in body if isinstance(c, dict) and not c.get("delFlag")]
        out("연결 성공. 캠페인 %d개 확인." % len(live))
        if not reuse:
            locked = save_credentials(cid, key, sec)
            out("키를 윈도우 암호화로 저장했습니다. (이 컴퓨터에서만 풀립니다)" + ("" if locked else "  ※ 접근 제한 적용에는 실패했습니다. 관리자 권한을 확인해 주세요."))
    except CollectError as e:
        out("[중단] " + str(e))
        return 1
    except KeyboardInterrupt:
        out("\n중단했습니다. 아무것도 저장하지 않았습니다.")
        return 130

    if not no_task:
        if IS_WINDOWS and "\\users\\" in sys.executable.lower() and "venv" not in sys.executable.lower():
            out("[참고] 개인 폴더(Users) 안의 파이썬으로 실행 중입니다. 예약 작업은 시스템 계정으로 돌아서 이 파이썬을 못 쓸 수 있어요.")
            out("       대시보드와 같은 가상환경(venv\\Scripts\\python)으로 setup 을 실행하는 것을 권장합니다.")
        try:
            exe = register_task()
            out("예약 작업 등록 완료: 매시 45분 실행 (%s, 시스템 계정, 창 없음)" % TASK_NAME)
            log("예약 작업 등록: " + exe)
        except CollectError as e:
            out("[주의] " + str(e))
            out("        키는 저장됐습니다. 관리자 권한 명령 프롬프트에서 'ad_collector.py schedule' 로 다시 등록할 수 있습니다.")
    out("")
    out("첫 수집을 지금 실행합니다. (1~3분)")
    rc = run_job("auto", lambda a, d, c: job_auto(a, d, c, force_daily=True))
    out("")
    cmd_status()
    out("")
    out("다음: 과거 숫자도 채우려면  python ad_collector.py backfill 14")
    return rc


def _ro_connect():
    from pathlib import Path
    return sqlite3.connect(Path(path_of(DB_FILE)).resolve().as_uri() + "?mode=ro", uri=True, timeout=10)


def cmd_status():
    out("=" * 60)
    out("호구다 검색광고 수집기 상태  (%s 현재)" % now_kst().strftime("%Y-%m-%d %H:%M"))
    out("=" * 60)
    out("데이터 폴더: " + data_dir())
    out("키 파일: " + ("있음 (암호화 저장)" if os.path.exists(path_of(KEY_FILE)) else "없음 → setup 을 실행하세요"))
    if IS_WINDOWS:
        ti = task_info()
        if ti:
            out("예약 작업 %s: 상태 %s / 다음 실행 %s / 마지막 실행 %s / 마지막 결과 %s" % (TASK_NAME, ti[1], ti[0], ti[2], ti[3]))
        else:
            out("예약 작업 %s: 등록되어 있지 않습니다 → setup 또는 schedule" % TASK_NAME)
    st = read_status()
    h = st.get("hourly")
    if h:
        out("마지막 시간별 수집: %s · %s시까지 반영(집계 기준 %s) · 노출 %s / 클릭 %s / 광고비 %s원 · 호출 %s회%s" % (
            str(h.get("at", ""))[:16].replace("T", " "), h.get("through_hour"), h.get("comp_label"),
            fmt(h.get("imp")), fmt(h.get("clk")), fmt(h.get("cost")), h.get("calls"),
            " · 새 기준시각 대기(미갱신)" if h.get("stale") else ""))
        try:
            age = (now_kst() - datetime.fromisoformat(h["at"])).total_seconds() / 60
            if age > 150:
                out("  ※ 마지막 수집이 %d분 전입니다. 예약 작업이 도는지 확인해 주세요." % age)
        except (KeyError, ValueError, TypeError):
            pass
    cv = (h or {}).get("conv")
    if h and cv is not None:
        if cv.get("ok"):
            out("구매완료 전환(마지막 수집): 전환매출 %s원 · %s건 · 전환이 있는 캠페인 %s개 · 시간대별 전환 %s" % (
                fmt(cv.get("amt")), fmt(cv.get("cnt")), cv.get("campaigns"), "받음" if cv.get("hourly") else "못 받음(대시보드 그래프는 주문 기준으로 대신 그림)"))
        else:
            out("※ 구매완료 전환(마지막 수집): 받지 못했습니다. 아래 '최근 오류'와 collector.log 를 확인하세요.")
    d = st.get("daily")
    if d:
        out("마지막 일별 보정: %s · 최근 %s일 · 불일치 %s건 · 호출 %s회" % (str(d.get("at", ""))[:16].replace("T", " "), d.get("days"), d.get("anomalies"), d.get("calls")))
    kv = st.get("kw_volume")
    if kv:
        out("마지막 월 검색수 수집: %s · 순위 키워드 %s개 중 %s개 저장(10 미만 %s개, 정보 없음 %s개) · 호출 %s회%s" % (
            str(kv.get("at", ""))[:16].replace("T", " "), kv.get("keywords"), kv.get("found"), kv.get("low"), kv.get("missing"), kv.get("calls"),
            " · " + kv["note"] if kv.get("note") else ""))
    le = st.get("last_error")
    if le:
        out("※ 최근 오류(%s, %s): %s" % (str(le.get("at", ""))[:16].replace("T", " "), le.get("kind"), le.get("message")))
    if not os.path.exists(path_of(DB_FILE)):
        out("아직 수집한 데이터가 없습니다.")
        return 0
    try:
        db = _ro_connect()
    except sqlite3.Error as e:
        out("데이터베이스를 열지 못했습니다: %s" % e)
        return 1
    try:
        n_snap = db.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0]
        n_hday = db.execute("SELECT COUNT(DISTINCT stat_date) FROM hourly").fetchone()[0]
        r = db.execute("SELECT MIN(stat_date), MAX(stat_date), COUNT(DISTINCT stat_date) FROM daily_campaign").fetchone()
        out("쌓인 데이터: 시간별 수집 %d회 · 시간대별 %d일치 · 일별 %s ~ %s (%d일)" % (n_snap, n_hday, r[0] or "-", r[1] or "-", r[2] or 0))
        try:
            r2 = db.execute("SELECT stat_date, comp_tm, conv_cnt, conv_amt FROM conv_snapshots ORDER BY stat_date DESC, comp_tm DESC LIMIT 1").fetchone()
            cov = db.execute("SELECT COUNT(*), MIN(stat_date), MAX(stat_date) FROM conv_cover").fetchone()
            out("구매완료 전환 일별 숫자: %d일 (%s ~ %s)" % (cov[0] or 0, cov[1] or "-", cov[2] or "-"))
            if r2:
                dt2 = tm_to_dt(r2[1])
                out("오늘 구매완료 전환(네이버 집계 %s): %s원 · %s건  ※ 검색광고 화면의 '구매완료 전환매출액'과 비교해 보세요 (전환은 노출·클릭보다 늦게 반영됩니다)" % (
                    dt2.strftime("%H:%M") if dt2 else r2[1], fmt(r2[3]), fmt(r2[2])))
                for nm, a, b in db.execute(
                        "SELECT COALESCE(c.name, s.campaign_id), s.conv_cnt, s.conv_amt FROM conv_snapshot_campaign s "
                        "LEFT JOIN campaigns c ON c.campaign_id=s.campaign_id WHERE s.stat_date=? AND s.comp_tm=? ORDER BY s.conv_amt DESC", (r2[0], r2[1])):
                    out("  - %s: 구매 %s건 / 전환매출 %s원" % (nm, fmt(a), fmt(b)))
        except sqlite3.Error:
            out("구매완료 전환: 아직 받은 데이터가 없습니다 (수집기가 새 버전으로 한 번 돌아야 생깁니다)")
        try:
            kd = db.execute("SELECT MAX(day) FROM kw_volume").fetchone()[0]
            if kd:
                n = db.execute("SELECT COUNT(*) FROM kw_volume WHERE day=?", (kd,)).fetchone()[0]
                ndays = db.execute("SELECT COUNT(DISTINCT day) FROM kw_volume").fetchone()[0]
                out("월 검색수: %s 기준 %d개 (쌓인 날짜 %d일)  ※ 아래 상위 5개를 검색광고 '키워드 도구' 화면과 비교해 보세요" % (kd, n, ndays))
                for kw, m, ml, pc, pl in db.execute("SELECT kw, mobile, mobile_low, pc, pc_low FROM kw_volume WHERE day=? ORDER BY COALESCE(mobile, 0) DESC LIMIT 5", (kd,)):
                    out("  - %s: 모바일 %s / PC %s" % (kw, "10 미만" if ml else ("-" if m is None else fmt(m)), "10 미만" if pl else ("-" if pc is None else fmt(pc))))
        except sqlite3.Error:
            out("월 검색수: 아직 받은 데이터가 없습니다 (수집기가 새 버전으로 한 번 돌아야 생깁니다)")
        na = db.execute("SELECT COUNT(*), SUM(CASE WHEN mall_product_id IS NOT NULL AND mall_product_id!='' THEN 1 ELSE 0 END) FROM ads WHERE deleted=0").fetchone()
        ng = db.execute("SELECT COUNT(*) FROM adgroups WHERE deleted=0").fetchone()[0]
        out("목록: 광고그룹 %d개 · 쇼핑 소재 %d개 (상품번호 연결 %d개)" % (ng, na[0] or 0, na[1] or 0))
        rows = db.execute("SELECT stat_date, SUM(imp), SUM(clk), SUM(cost) FROM daily_campaign GROUP BY stat_date ORDER BY stat_date DESC LIMIT 3").fetchall()
        if rows:
            out("")
            out("최근 일별 합계 (※ 검색광고 화면에서 같은 날짜의 숫자와 비교해 보세요. 디스플레이 광고는 이 숫자에 없습니다)")
            for sd, a, b, c in rows:
                out("  %s  노출 %s / 클릭 %s / 광고비 %s원" % (sd, fmt(a), fmt(b), fmt(c)))
            latest = rows[0][0]
            out("")
            out("%s 캠페인별:" % latest)
            for nm, a, b, c in db.execute(
                    "SELECT COALESCE(c.name, d.campaign_id), d.imp, d.clk, d.cost FROM daily_campaign d "
                    "LEFT JOIN campaigns c ON c.campaign_id=d.campaign_id WHERE d.stat_date=? ORDER BY d.imp DESC", (latest,)):
                out("  - %s: 노출 %s / 클릭 %s / 광고비 %s원" % (nm, fmt(a), fmt(b), fmt(c)))
    finally:
        db.close()
    return 0


def usage():
    out(__doc__)
    return 0


def main(argv):
    cmd = argv[1] if len(argv) > 1 else "help"
    if cmd in ("-h", "--help", "help", "도움말"):
        return usage()
    if cmd == "setup":
        return cmd_setup(no_task="--no-task" in argv, visible="--visible" in argv)
    if cmd == "auto":
        return run_job("auto", lambda a, d, c: job_auto(a, d, c))
    if cmd == "hourly":
        return run_job("hourly", run_hourly)
    if cmd in ("daily", "backfill"):
        default = RECONCILE_DAYS if cmd == "daily" else 14
        try:
            days = int(argv[2]) if len(argv) > 2 else default
        except ValueError:
            days = 0
        limit = 30 if cmd == "daily" else MAX_BACKFILL_DAYS
        if not 1 <= days <= limit:
            out("일수는 1~%d 사이의 숫자로 적어 주세요. 예: python ad_collector.py %s %d" % (limit, cmd, default))
            return 2
        if cmd == "daily":
            return run_job("daily", lambda a, d, c: run_daily(a, d, c, days))
        return run_job("backfill", lambda a, d, c: run_backfill(a, d, c, days))
    if cmd == "kw-volume":
        return run_job("kw-volume", run_kw_volume)
    if cmd == "conv-history":
        try:
            days = int(argv[2]) if len(argv) > 2 else CATCHUP_DAYS
        except ValueError:
            days = 0
        if not 1 <= days <= MAX_HISTORY_DAYS:
            out("일수는 1~%d 사이의 숫자로 적어 주세요. 예: python ad_collector.py conv-history 90" % MAX_HISTORY_DAYS)
            return 2
        return run_job("conv-history", lambda a, d, c: run_conv_history(a, d, c, days))
    if cmd == "history":
        try:
            days = int(argv[2]) if len(argv) > 2 else 365
        except ValueError:
            days = 0
        if not 1 <= days <= MAX_HISTORY_DAYS:
            out("일수는 1~%d 사이의 숫자로 적어 주세요. 예: python ad_collector.py history 365" % MAX_HISTORY_DAYS)
            return 2
        return run_job("history", lambda a, d, c: run_history(a, d, c, days))
    if cmd == "status":
        return cmd_status()
    if cmd == "schedule":
        if IS_WINDOWS and not is_admin():
            out("관리자 권한 명령 프롬프트에서 실행해 주세요.")
            return 1
        try:
            register_task()
            out("예약 작업 등록 완료: 매시 45분 실행")
            return 0
        except CollectError as e:
            out("[실패] " + str(e))
            return 1
    if cmd == "unschedule":
        if IS_WINDOWS and not is_admin():
            out("관리자 권한 명령 프롬프트에서 실행해 주세요.")
            return 1
        out("예약 작업을 해제했습니다. (키와 쌓인 데이터는 그대로입니다)" if unregister_task() else "해제할 예약 작업이 없거나 해제에 실패했습니다.")
        return 0
    if cmd == "forget-key":
        p = path_of(KEY_FILE)
        if not os.path.exists(p):
            out("저장된 키 파일이 없습니다.")
            return 0
        if input("저장된 키 파일을 지울까요? 지우면 수집이 멈춥니다. (지우려면 y 입력): ").strip().lower() not in ("y", "yes"):
            out("그대로 두었습니다.")
            return 0
        os.remove(p)
        out("키 파일을 지웠습니다. 다시 쓰려면 setup 을 실행하세요.")
        return 0
    out("알 수 없는 명령입니다: %s" % cmd)
    return usage() or 2


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv))
    except KeyboardInterrupt:
        out("\n중단했습니다.")
        sys.exit(130)
