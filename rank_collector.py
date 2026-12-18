#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
호구다 순위 수집기 (읽기 전용)

회사에서 쓰는 순위 추적 서비스(스토어인사이트)가 제공하는 '시간별 순위표' 연동 주소에서
키워드별 일반순위(광고 제외)를 받아 자체 데이터베이스(rank_data.db)에 시간별로 쌓아 둡니다.
서비스가 주는 표에는 최근 6~7일치만 들어 있어서, 매시간 받아 두지 않으면 지난 순위는 사라집니다.

안전 원칙
  * 읽기(GET) 요청만 보냅니다. 서비스의 설정을 바꾸는 요청은 이 파일에 없습니다.
  * 연동 주소 자체가 열쇠입니다(주소만 알면 누구나 표를 볼 수 있음). 그래서 setup 때 화면에서 숨김 입력으로만
    받고, 윈도우 자체 암호화(이 컴퓨터에서만 풀림)로 보호 폴더(C:\\ProgramData\\HogudaRank)에만 저장합니다.
    명령줄·환경변수·.env·깃허브·대시보드 폴더·로그·상태 파일에는 주소를 남기지 않습니다.
  * 대시보드 프로그램은 이 주소를 읽거나 쓰지 않습니다. 쌓인 숫자(rank_data.db)만 읽습니다.

사용법 (서버 PC, 관리자 권한 명령 프롬프트)
  venv\\Scripts\\python rank_collector.py setup             처음 한 번: 주소 입력·저장 + 예약 작업 등록 + 첫 수집
  venv\\Scripts\\python rank_collector.py setup --visible   붙여넣기가 잘 안 될 때: 입력값이 보이는 방식으로 설정
  venv\\Scripts\\python rank_collector.py status            수집 상태와 쌓인 숫자 요약
  venv\\Scripts\\python rank_collector.py auto              (예약 작업이 매시 정각에 실행) 한 번 수집. 정각 무렵이면 새 순위가 올라올 때까지 기다림
  venv\\Scripts\\python rank_collector.py collect           지금 한 번만 받기 (기다리지 않음)
  venv\\Scripts\\python rank_collector.py schedule          예약 작업만 다시 등록 (매시 정각)
  venv\\Scripts\\python rank_collector.py unschedule        예약 작업 해제 (주소와 데이터는 그대로)
  venv\\Scripts\\python rank_collector.py forget-link       저장된 주소 파일 지우기

필요한 것은 파이썬 3.8 이상뿐입니다. (따로 설치할 것 없음)
"""
import base64
import csv
import getpass
import io
import json
import math
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from xml.sax.saxutils import escape as xml_escape

VERSION = "1.1"
KST = timezone(timedelta(hours=9))
IS_WINDOWS = os.name == "nt"
TASK_NAME = "HogudaRankCollector"
TASK_DESC = "호구다 순위 수집기(읽기 전용): 매시 정각에 키워드별 일반순위를 받아 저장 (새 순위가 올라올 때까지 최대 20분 다시 확인)"
RUN_MINUTE = 0               # 예약 작업이 도는 분 (정각)
RUN_LABEL = "정각" if RUN_MINUTE == 0 else "%d분" % RUN_MINUTE
PATIENT_UNTIL_MINUTE = 10    # 예약 실행이 이 분 안에 시작됐을 때만 새 순위를 기다림 (PC가 늦게 켜져 뒤늦게 돈 실행은 기다리지 않음)
WAIT_PLAN = (60, 60, 60, 60, 60, 300, 300, 300)   # 새 순위가 안 보일 때 다시 확인하기까지 기다리는 초: 1분 간격 5번(정각+5분까지), 이어서 5분 간격 3번(정각+20분까지)
PATIENT_MAX_SECS = 21 * 60    # 다음 확인까지 기다린 뒤의 총 경과 시간이 이를 넘으면 더 기다리지 않음 (연결이 느려도 예약 작업 제한 30분 안에 끝내려는 것)
FRESH_RATIO = 0.9            # 이번 정시 칸에 값이 있는 키워드가 직전 정시 칸의 이만큼 이상이면 "올라왔다"고 봄
PUBLISH_LOG_MAX = 48         # 새 순위가 정각 몇 분 뒤에 올라왔는지 최근 이만큼의 기록을 상태 파일에 남김
ALLOWED_HOST = "store-insight.com"   # 이 서비스 주소가 아니면 받지 않음 (열쇠가 엉뚱한 곳으로 새지 않게)
FETCH_TIMEOUT = 60
FETCH_TRIES = 3
FETCH_BACKOFF = 15           # 재시도 사이 대기(초): 15, 30
MAX_BYTES = 30 * 1024 * 1024
LOCK_STALE_SECS = 2400        # 예약 작업은 30분을 넘기면 강제 종료되므로, 이보다 오래된 잠금은 비정상 종료로 남은 것
LOG_MAX_BYTES = 2_000_000
FUTURE_TOLERANCE_HOURS = 3   # 표의 '12/18 13시'가 지금보다 이만큼 앞서 보이면 작년 날짜로 판단

LINK_FILE = "rank_link.dat"
DB_FILE = "rank_data.db"
LOG_FILE = "collector.log"
STATUS_FILE = "status.json"
LOCK_FILE = "run.lock"
ENTROPY = b"hoguda-rank-collector-v1"

META_NAMES = {"상품명": "name", "스토어": "store", "그룹": "grp", "키워드": "keyword", "대표": "main", "상품링크": "link"}
HOUR_RE = re.compile(r"^\s*(\d{1,2})\s*/\s*(\d{1,2})\s+(\d{1,2})\s*시\s*$")
PRODUCT_RE = re.compile(r"/products/(\d+)")
URL_RE = re.compile(r"https?://[^\s\"'()<>]+")

_secrets = []                # 로그·화면에 혹시라도 섞이지 않도록 걸러낼 값들


class CollectError(Exception):
    """수집을 계속할 수 없는 문제."""


class LinkError(CollectError):
    """주소가 거절됨(만료·재발급·삭제 등). 다시 setup 이 필요."""


class FormatError(CollectError):
    """받은 내용이 예상한 표 모양이 아님."""


# ---------------------------------------------------------------- 기본 도구
def now_kst():
    return datetime.now(KST)


def _sleep(sec):
    time.sleep(sec)


def data_dir():
    d = os.environ.get("HOGUDA_RANK_DIR")
    if d:
        return d
    if IS_WINDOWS:
        return os.path.join(os.environ.get("ProgramData", r"C:\ProgramData"), "HogudaRank")
    return os.path.join(os.path.expanduser("~"), ".hoguda_rank")


def path_of(name):
    return os.path.join(data_dir(), name)


def ensure_dir():
    os.makedirs(data_dir(), exist_ok=True)


def add_secret(s):
    """주소 전체와 그 안의 긴 조각(열쇠 부분)을 모두 '가릴 값'으로 등록."""
    if not s:
        return
    cands = [s]
    try:
        u = urllib.parse.urlsplit(s)
        cands += [u.path, u.query]
        cands += [p for p in re.split(r"[/?&=]", u.path + "?" + u.query) if len(p) >= 12]
    except ValueError:
        pass
    for c in cands:
        if c and len(c) >= 6 and c not in _secrets:
            _secrets.append(c)


def scrub(text):
    for s in sorted(_secrets, key=len, reverse=True):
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


# ---------------------------------------------------------------- 주소 보호 저장 (윈도우 자체 암호화)
def _dpapi(data, protect_mode):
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
    if protect_mode:
        # 0x1 = 창 띄우지 않음, 0x4 = 컴퓨터 단위(작업 스케줄러가 다른 계정으로 돌아도 풀림)
        ok = crypt32.CryptProtectData(ctypes.byref(din), "hoguda-rank", ctypes.byref(ent), None, None, 0x1 | 0x4, ctypes.byref(dout))
    else:
        ok = crypt32.CryptUnprotectData(ctypes.byref(din), None, ctypes.byref(ent), None, None, 0x1, ctypes.byref(dout))
    if not ok:
        raise CollectError("윈도우 암호화 처리에 실패했습니다. (다른 컴퓨터에서 만든 주소 파일이거나 손상됐을 수 있습니다)")
    try:
        return ctypes.string_at(dout.pbData, dout.cbData)
    finally:
        kernel32.LocalFree(dout.pbData)


def protect(data):
    if IS_WINDOWS:
        return "dpapi-machine", _dpapi(data, True)
    if os.environ.get("HOGUDA_RANK_ALLOW_PLAIN") == "1":
        return "plain-test", data                      # 시험 전용. 운영에서는 거부됨
    raise CollectError("주소 저장은 윈도우 서버에서만 지원합니다. (맥에서는 저장하지 않습니다)")


def unprotect(mode, blob):
    if mode == "dpapi-machine":
        if not IS_WINDOWS:
            raise CollectError("이 주소 파일은 윈도우에서만 읽을 수 있습니다.")
        return _dpapi(blob, False)
    if mode == "plain-test" and os.environ.get("HOGUDA_RANK_ALLOW_PLAIN") == "1":
        return blob
    raise CollectError("알 수 없는 주소 파일 형식입니다. setup 을 다시 실행해 주세요.")


def lock_down(path):
    """주소 파일을 관리자·시스템 계정만 접근하게 제한."""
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


def check_url(url):
    """서비스 주소인지 확인. 열쇠가 담긴 주소이므로 엉뚱한 곳으로는 보내지 않는다."""
    try:
        u = urllib.parse.urlsplit(url)
    except ValueError:
        raise CollectError("주소 모양이 올바르지 않습니다.")
    host = (u.hostname or "").lower()
    if u.scheme == "http" and host in ("127.0.0.1", "localhost"):
        return                                              # 이 컴퓨터 안의 시험용 주소
    if u.scheme != "https":
        raise CollectError("주소가 https 로 시작하지 않습니다. 서비스의 '구글시트·엑셀 연동' 창에서 복사한 주소인지 확인해 주세요.")
    if not (host == ALLOWED_HOST or host.endswith("." + ALLOWED_HOST)):
        raise CollectError("순위 추적 서비스(%s) 주소가 아닙니다. 다른 곳으로는 받지 않습니다." % ALLOWED_HOST)
    if len(u.path.strip("/")) < 8:
        raise CollectError("주소가 너무 짧습니다. 끝까지 복사됐는지 확인해 주세요.")


def extract_url(text):
    """붙여넣은 글에서 주소만 뽑는다. 구글시트용 수식(=IMPORTDATA("주소")) 째로 붙여도 된다."""
    cleaned = "".join(ch for ch in text if unicodedata.category(ch)[0] not in ("C", "Z"))
    m = URL_RE.search(cleaned)
    return m.group(0) if m else ""


def save_link(url):
    ensure_dir()
    payload = json.dumps({"v": 1, "url": url, "saved_at": now_kst().isoformat()}).encode("utf-8")
    mode, blob = protect(payload)
    if unprotect(mode, blob) != payload:                # 저장 전에 풀어 보는 시험
        raise CollectError("암호화 시험(저장 후 다시 읽기)에 실패해 저장하지 않았습니다.")
    wrapper = json.dumps({"v": 1, "mode": mode, "blob": base64.b64encode(blob).decode("ascii")})
    p = path_of(LINK_FILE)
    atomic_write(p, wrapper)
    return lock_down(p)


def load_link():
    p = path_of(LINK_FILE)
    if not os.path.exists(p):
        raise LinkError("저장된 주소가 없습니다. 먼저 setup 을 실행해 주세요.")
    try:
        with open(p, "r", encoding="utf-8") as f:
            w = json.load(f)
        raw = unprotect(w.get("mode"), base64.b64decode(w.get("blob", "")))
        url = str(json.loads(raw.decode("utf-8"))["url"])
    except CollectError:
        raise
    except (ValueError, KeyError, TypeError, OSError) as e:
        raise LinkError("주소 파일을 읽지 못했습니다(%s). setup 을 다시 실행해 주세요." % type(e).__name__)
    add_secret(url)
    check_url(url)
    return url


# ---------------------------------------------------------------- 받기
def fetch_text(url, tries=FETCH_TRIES, timeout=FETCH_TIMEOUT):
    """표를 글자로 받는다(읽기 전용 GET). 오류 문구에는 주소를 넣지 않는다."""
    add_secret(url)
    last = "알 수 없는 오류"
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "HogudaRankCollector/" + VERSION,
                                                       "Accept": "text/csv,text/plain,*/*"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read(MAX_BYTES + 1)
            if len(raw) > MAX_BYTES:
                raise FormatError("받은 내용이 너무 큽니다(%dMB 초과). 표가 아닌 것 같습니다." % (MAX_BYTES // 1048576))
            for enc in ("utf-8-sig", "cp949"):
                try:
                    return raw.decode(enc)
                except UnicodeDecodeError:
                    continue
            raise FormatError("받은 내용의 글자 형식을 알 수 없습니다.")
        except urllib.error.HTTPError as e:
            if e.code in (401, 403, 404, 410):
                raise LinkError("서비스가 주소를 받아 주지 않았습니다(HTTP %d). 주소가 재발급·삭제됐거나 연동이 꺼졌을 수 있습니다. "
                                "서비스의 '구글시트·엑셀 연동' 창에서 새 주소를 복사해 setup 을 다시 실행해 주세요." % e.code)
            last = "서비스 응답 오류(HTTP %d)" % e.code
        except (urllib.error.URLError, OSError, TimeoutError) as e:
            last = "연결 실패(%s)" % type(getattr(e, "reason", e)).__name__
        if i < tries - 1:
            _sleep(FETCH_BACKOFF * (i + 1))
    raise CollectError("표를 받지 못했습니다: %s (%d번 시도)" % (last, tries))


# ---------------------------------------------------------------- 표 해석
def resolve_ts(month, day, hour, now):
    """'12/18 13시' 같은 이름에는 연도가 없으므로 '지금보다 앞서지 않는 가장 가까운 해'를 고른다."""
    if hour > 23:
        return None
    limit = now.replace(tzinfo=None) + timedelta(hours=FUTURE_TOLERANCE_HOURS)
    for y in range(now.year, now.year - 5, -1):
        try:
            dt = datetime(y, month, day, hour)
        except ValueError:
            continue
        if dt <= limit:
            return dt
    return None


def parse_cell(v):
    """칸 하나를 읽는다. -> ('n', 순위) | ('out',) | None(측정 없음) | ('?', 원문)"""
    s = (v or "").strip()
    if s in ("", "-", "–", "—"):
        return None
    if "밖" in s:                                              # '200위 밖'
        return ("out",)
    m = re.match(r"^(\d{1,4})\s*위?$", s)
    if m:
        return ("n", int(m.group(1)))
    return ("?", s[:20])


def parse_table(text, now=None):
    """받은 글을 해석한다. -> dict(rows=[...], hours=[...], bad_rows=n, unknown=[...], repaired=n)
    rows 의 각 항목: keyword, product_no, name, store, grp, main, link, cells{ts: (순위 또는 None, 200위밖 여부)}
    """
    now = now or now_kst()
    reader = csv.reader(io.StringIO(text))
    header, rows_after = None, []
    for i, row in enumerate(reader):
        if header is None:
            cells = [c.strip().lstrip("\ufeff") for c in row]
            if "상품명" in cells and "키워드" in cells:
                header = cells
            elif i >= 10:
                break
            continue
        rows_after.append(row)
    if header is None:
        raise FormatError("순위표의 제목줄(상품명·키워드…)을 찾지 못했습니다. 서비스가 표 모양을 바꿨거나, 표가 아닌 화면이 내려왔을 수 있습니다.")

    while header and header[-1] == "":
        header.pop()
    idx = {}
    for i, name in enumerate(header):
        if name in META_NAMES and META_NAMES[name] not in idx:
            idx[META_NAMES[name]] = i
    if "keyword" not in idx or "link" not in idx:
        raise FormatError("제목줄에 '키워드' 또는 '상품링크' 칸이 없습니다.")
    hour_cols, seen_ts, unreadable = [], set(), 0
    for i, name in enumerate(header):
        m = HOUR_RE.match(name)
        if not m:
            continue
        dt = resolve_ts(int(m.group(1)), int(m.group(2)), int(m.group(3)), now)
        if dt is None:
            unreadable += 1
            continue
        ts = dt.strftime("%Y-%m-%d %H:00")
        if ts in seen_ts:
            continue
        seen_ts.add(ts)
        hour_cols.append((i, ts))
    if not hour_cols:
        raise FormatError("제목줄에서 시각 칸('12/18 13시' 모양)을 하나도 찾지 못했습니다.")

    H = len(header)
    result, bad, unknown, repaired = {}, 0, {}, 0
    order = 0
    for row in rows_after:
        if not any((c or "").strip() for c in row):
            continue
        if len(row) > H:
            # 칸이 남는 줄: (가) 끝에 빈 칸만 더 붙었거나 (나) 상품명 안의 쉼표가 따옴표 없이 와서 칸이 밀린 경우.
            # 첫 칸(상품명)에 k+1개 칸을 다시 합쳐 보며, '상품링크 칸에 상품 주소가 오고 남은 칸은 전부 빈 칸'이 되는 가장 작은 k 를 쓴다.
            fixed = None
            for k in range(0, len(row) - H + 1):
                cand = ([",".join(row[:k + 1])] + list(row[k + 1:])) if k else list(row)
                if PRODUCT_RE.search(cand[idx["link"]] or "") and not any((c or "").strip() for c in cand[H:]):
                    fixed = (cand[:H], k)
                    break
            if fixed is None:
                bad += 1
                continue
            row = fixed[0]
            if fixed[1]:
                repaired += 1
        if len(row) < H:
            row = list(row) + [""] * (H - len(row))
        link = (row[idx["link"]] or "").strip()
        m = PRODUCT_RE.search(link)
        keyword = (row[idx["keyword"]] or "").strip()
        if not m or not keyword:
            bad += 1
            continue
        pno = m.group(1)
        cells = {}
        for ci, ts in hour_cols:
            v = parse_cell(row[ci])
            if v is None:
                continue
            if v[0] == "?":
                unknown[v[1]] = unknown.get(v[1], 0) + 1
                continue
            cells[ts] = (v[1], 0) if v[0] == "n" else (None, 1)
        key = (keyword, pno)
        g = lambda k: (row[idx[k]].strip() if k in idx else "")
        if key in result:                                       # 같은 키워드·상품이 두 줄이면 빈 칸을 서로 채운다
            for ts, val in cells.items():
                result[key]["cells"].setdefault(ts, val)
            result[key]["dups"] += 1
            continue
        order += 1
        result[key] = {"keyword": keyword, "product_no": pno, "name": g("name"), "store": g("store"), "grp": g("grp"),
                       "main": 1 if g("main") else 0, "link": link, "cells": cells, "ord": order, "dups": 0}
    if not result:
        raise FormatError("순위 줄을 하나도 읽지 못했습니다(상품링크에서 상품번호를 찾지 못함 %d줄)." % bad)
    return {"rows": list(result.values()), "hours": sorted(ts for _, ts in hour_cols), "bad_rows": bad,
            "unknown": unknown, "repaired": repaired, "unreadable_cols": unreadable,
            "dups": sum(r["dups"] for r in result.values())}


def gap_hours(hours):
    """받은 시각들 사이에 비어 있는 시각 개수 (서비스가 건너뛴 시간)."""
    if len(hours) < 2:
        return 0
    t0 = datetime.strptime(hours[0], "%Y-%m-%d %H:%M")
    t1 = datetime.strptime(hours[-1], "%Y-%m-%d %H:%M")
    return int((t1 - t0).total_seconds() // 3600) + 1 - len(hours)


# ---------------------------------------------------------------- 저장소
SCHEMA = """
CREATE TABLE IF NOT EXISTS tracked (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    keyword TEXT NOT NULL,
    product_no TEXT NOT NULL,
    product_name TEXT, store TEXT, grp TEXT, is_main INTEGER DEFAULT 0, link TEXT, ord INTEGER,
    first_seen TEXT, last_seen TEXT, active INTEGER DEFAULT 1,
    UNIQUE (keyword, product_no)
);
CREATE TABLE IF NOT EXISTS ranks (
    tid INTEGER NOT NULL,
    ts TEXT NOT NULL,                 -- 측정 시각(한국시간, 'YYYY-MM-DD HH:00')
    rank INTEGER,                     -- 일반순위. 200위 밖이면 비어 있음
    outside INTEGER NOT NULL DEFAULT 0,   -- 1 이면 '200위 밖'
    PRIMARY KEY (tid, ts)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_ranks_ts ON ranks (ts);
CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT, started_at TEXT, finished_at TEXT, ok INTEGER,
    newest_ts TEXT, inserted INTEGER, changed INTEGER, note TEXT
);
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
"""


def db_connect():
    ensure_dir()
    db = sqlite3.connect(path_of(DB_FILE), timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


def meta_set(db, k, v):
    db.execute("INSERT OR REPLACE INTO meta (k, v) VALUES (?, ?)", (k, str(v)))


def store_table(db, parsed, now=None):
    """해석한 표를 저장한다. 같은 (키워드, 상품, 시각)은 덮어쓰기라서 여러 번 받아도 중복되지 않는다.
    빈 칸(측정 없음)은 저장하지 않고, 이미 있던 값을 지우지도 않는다.  -> dict(inserted, changed, unchanged, new_tracked, ...)"""
    now_iso = (now or now_kst()).isoformat(timespec="seconds")
    stats = {"inserted": 0, "changed": 0, "unchanged": 0, "new_tracked": 0}
    lo, hi = parsed["hours"][0], parsed["hours"][-1]
    db.execute("UPDATE tracked SET active = 0")
    for r in parsed["rows"]:
        row = db.execute("SELECT id FROM tracked WHERE keyword = ? AND product_no = ?", (r["keyword"], r["product_no"])).fetchone()
        if row is None:
            cur = db.execute("INSERT INTO tracked (keyword, product_no, product_name, store, grp, is_main, link, ord, first_seen, last_seen, active) "
                             "VALUES (?,?,?,?,?,?,?,?,?,?,1)",
                             (r["keyword"], r["product_no"], r["name"], r["store"], r["grp"], r["main"], r["link"], r["ord"], now_iso, now_iso))
            tid = cur.lastrowid
            stats["new_tracked"] += 1
        else:
            tid = row[0]
            db.execute("UPDATE tracked SET product_name=?, store=?, grp=?, is_main=?, link=?, ord=?, last_seen=?, active=1 WHERE id=?",
                       (r["name"], r["store"], r["grp"], r["main"], r["link"], r["ord"], now_iso, tid))
        have = {}
        for ts, rk, ou in db.execute("SELECT ts, rank, outside FROM ranks WHERE tid = ? AND ts >= ? AND ts <= ?", (tid, lo, hi)):
            have[ts] = (rk, ou)
        todo = []
        for ts, val in r["cells"].items():
            old = have.get(ts)
            if old is None:
                stats["inserted"] += 1
            elif tuple(old) != tuple(val):
                stats["changed"] += 1
            else:
                stats["unchanged"] += 1
                continue
            todo.append((tid, ts, val[0], val[1]))
        if todo:
            db.executemany("INSERT OR REPLACE INTO ranks (tid, ts, rank, outside) VALUES (?,?,?,?)", todo)
    newest = None
    for r in parsed["rows"]:
        for ts in r["cells"]:
            if newest is None or ts > newest:
                newest = ts
    stats["newest_ts"] = newest
    return stats


# ---------------------------------------------------------------- 잠금·상태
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
        atomic_write(path_of(STATUS_FILE), scrub(json.dumps(st, ensure_ascii=False, indent=1)))
    except OSError:
        pass


def summary_note(parsed, st):
    note = "키워드 %d개 · 시각 %d칸(%s ~ %s) · 새로 저장 %s건" % (
        len(parsed["rows"]), len(parsed["hours"]), parsed["hours"][0][5:], parsed["hours"][-1][5:], fmt(st["inserted"]))
    if st["changed"]:
        note += " · 값이 바뀐 것 %s건" % fmt(st["changed"])
    return note


def freshness(parsed, now):
    """표에 '이번 정시' 순위가 충분히 올라왔는지 본다. -> dict(fresh, expected, have, need)
    충분하다 = 이번 정시 칸에 값이 있는 키워드 수가, 직전 정시 칸에 값이 있던 키워드 수의 90% 이상.
    (직전 칸이 표에 없으면 전체 키워드 수 기준. 서비스가 칸만 먼저 만들고 값을 천천히 채우는 경우에 일부만 보고 멈추지 않으려는 것)"""
    t0 = now.replace(minute=0, second=0, microsecond=0, tzinfo=None)
    exp = t0.strftime("%Y-%m-%d %H:00")
    prev = (t0 - timedelta(hours=1)).strftime("%Y-%m-%d %H:00")
    have = sum(1 for r in parsed["rows"] if exp in r["cells"])
    base = sum(1 for r in parsed["rows"] if prev in r["cells"]) if prev in parsed["hours"] else len(parsed["rows"])
    need = max(1, int(math.ceil(base * FRESH_RATIO)))
    return {"fresh": have >= need, "expected": exp, "have": have, "need": need}


def collect_once(url, db, kind="auto", now=None, patient=False):
    """받기 → 해석 → 저장. 실행 기록을 남기고 (note, 해석 결과, 저장 결과)를 돌려준다.
    patient=True(정각 무렵에 시작된 예약 실행)이면 '이번 정시' 순위가 표에 올라올 때까지 WAIT_PLAN 간격으로 다시 확인한다.
    표에는 최근 6~7일치가 통째로 들어 있어서, 기다려도 못 받은 시각은 다음 수집 때 저절로 채워진다. 기다리는 것은 화면에 빨리 보이게 하려는 것이다."""
    started = now_kst()
    hour0 = started.replace(minute=0, second=0, microsecond=0)
    good, attempt = None, 0
    while True:
        err = None
        try:
            text = fetch_text(url)
            parsed = parse_table(text, now)
            good = (parsed, freshness(parsed, now or now_kst()))
        except LinkError:
            raise                                          # 주소가 거절된 것은 기다려도 소용없음
        except CollectError as e:                          # 서비스가 표를 고치는 중이라 잠깐 못 받는 경우도 기다렸다 다시 시도
            err = e
        if not patient:
            if err is not None:
                raise err
            break
        if err is None and good[1]["fresh"]:
            break
        sec = WAIT_PLAN[attempt] if attempt < len(WAIT_PLAN) else None
        if sec is None or (now_kst() - started).total_seconds() + sec > PATIENT_MAX_SECS:
            if good is None:
                raise err
            break
        attempt += 1
        say("  이번 정시(%d시) 순위가 아직 올라오지 않았습니다.%s %d초 뒤 다시 확인합니다. (%d/%d)" % (
            hour0.hour, (" [%s]" % err) if err is not None else "", sec, attempt, len(WAIT_PLAN)))
        _sleep(sec)
    parsed, fr = good
    st = store_table(db, parsed, now)
    st["fresh"], st["attempts"] = fr, attempt + 1
    st["mins"] = round((now_kst() - hour0).total_seconds() / 60.0, 1)       # 정각 몇 분 뒤에 확인했는지
    meta_set(db, "last_ok_at", now_kst().isoformat(timespec="seconds"))
    if st["newest_ts"]:
        meta_set(db, "newest_ts", st["newest_ts"])
    note = summary_note(parsed, st)
    if patient:
        if fr["fresh"]:
            note += " · %d시 순위 확인(%d번째, 정각+%s분)" % (hour0.hour, attempt + 1, ("%g" % st["mins"]))
        else:
            note += " · %d시 순위가 정각+%g분이 지나도 안 올라옴(%d/%d개)" % (hour0.hour, st["mins"], fr["have"], fr["need"])
    db.execute("INSERT INTO runs (kind, started_at, finished_at, ok, newest_ts, inserted, changed, note) VALUES (?,?,?,?,?,?,?,?)",
               (kind, started.isoformat(timespec="seconds"), now_kst().isoformat(timespec="seconds"), 1,
                st["newest_ts"], st["inserted"], st["changed"], note[:500]))
    db.commit()
    return note, parsed, st


def run_job(kind):
    """잠금 → 주소 읽기 → 수집 → 상태 기록. 종료 코드를 돌려준다."""
    if not acquire_lock():
        say("이미 다른 수집이 실행 중입니다. 이번에는 건너뜁니다.")
        return 0
    started = now_kst()
    db, ok, note, rc, upd = None, True, "", 0, {}
    try:
        url = load_link()
        db = db_connect()
        patient = kind == "auto" and now_kst().minute < PATIENT_UNTIL_MINUTE
        note, parsed, st = collect_once(url, db, kind, patient=patient)
        gaps = gap_hours(parsed["hours"])
        extra = []
        if parsed["bad_rows"]:
            extra.append("읽지 못한 줄 %d" % parsed["bad_rows"])
        if parsed["repaired"]:
            extra.append("쉼표로 밀린 줄 보정 %d" % parsed["repaired"])
        if parsed["unknown"]:
            extra.append("알 수 없는 칸 값 %s" % ", ".join("%s×%d" % (k, v) for k, v in list(parsed["unknown"].items())[:3]))
        if extra:
            note += " · " + " · ".join(extra)
        upd["last_success"] = {"at": now_kst().isoformat(timespec="seconds"), "keywords": len(parsed["rows"]),
                               "hours": len(parsed["hours"]), "oldest_ts": parsed["hours"][0], "newest_measured_ts": st["newest_ts"],
                               "inserted": st["inserted"], "changed": st["changed"], "gap_hours": gaps,
                               "bad_rows": parsed["bad_rows"], "unknown_values": len(parsed["unknown"]),
                               "fresh": bool(st["fresh"]["fresh"]), "attempts": st["attempts"]}
        if patient:                                        # 새 순위가 정각 몇 분 뒤에 올라오는지 기록 (나중에 확인 간격을 줄이거나 늘릴 근거)
            fr = st["fresh"]
            entry = {"hour": fr["expected"], "fresh": bool(fr["fresh"]), "tries": st["attempts"], "min": st["mins"],
                     "have": fr["have"], "need": fr["need"]}
            upd["publish_log"] = (read_status().get("publish_log") or [])[-(PUBLISH_LOG_MAX - 1):] + [entry]
        say("[완료] " + note)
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
                if not ok:
                    try:
                        db.execute("INSERT INTO runs (kind, started_at, finished_at, ok, note) VALUES (?,?,?,?,?)",
                                   (kind, started.isoformat(timespec="seconds"), now_kst().isoformat(timespec="seconds"), 0, scrub(note)[:500]))
                        db.commit()
                    except sqlite3.Error:
                        pass
                db.close()
        finally:
            upd["last_error"] = None if ok else {"at": now_kst().isoformat(timespec="seconds"), "kind": kind, "message": scrub(note)[:500]}
            write_status(upd)
            release_lock()
    return rc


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


def next_at(now, minute=RUN_MINUTE):
    """지금 이후 첫 'HH:00'(RUN_MINUTE) 시각."""
    t = now.replace(minute=minute, second=0, microsecond=0)
    return t if t > now else t + timedelta(hours=1)


def build_task_xml(python_exe, script, workdir, start_local):
    return """<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>{desc}</Description>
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
    <ExecutionTimeLimit>PT30M</ExecutionTimeLimit>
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
""".format(desc=xml_escape(TASK_DESC), start=xml_escape(start_local), exe=xml_escape(python_exe),
           script=xml_escape(script), wd=xml_escape(workdir))


def _schtasks(args, timeout=60):
    return subprocess.run(["schtasks"] + args, capture_output=True, text=True, errors="replace", timeout=timeout)


def _ps_quote(s):
    return "'" + str(s).replace("'", "''") + "'"


def build_task_powershell(python_exe, script, workdir, start_local):
    """대시보드 서버·광고 수집기 등록에 쓰는 것과 같은 방식(작업 스케줄러 명령)의 등록 스크립트."""
    return "\n".join([
        "$ErrorActionPreference = 'Stop'",
        "$act = New-ScheduledTaskAction -Execute %s -Argument %s -WorkingDirectory %s"
        % (_ps_quote(python_exe), _ps_quote('"%s" auto' % script), _ps_quote(workdir)),
        "$startAt = [datetime]%s" % _ps_quote(start_local),
        "try { $trg = New-ScheduledTaskTrigger -Once -At $startAt -RepetitionInterval (New-TimeSpan -Hours 1) }",
        "catch { $trg = New-ScheduledTaskTrigger -Once -At $startAt -RepetitionInterval (New-TimeSpan -Hours 1) -RepetitionDuration (New-TimeSpan -Days 3650) }",
        "$set = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable "
        "-MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 30)",
        "$pri = New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest",
        "[void](Register-ScheduledTask -TaskName %s -Action $act -Trigger $trg -Principal $pri -Settings $set "
        "-Description %s -Force)" % (_ps_quote(TASK_NAME), _ps_quote(TASK_DESC)),
    ])


def _powershell(script, timeout=90):
    enc = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
    return subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", enc],
                          capture_output=True, text=True, errors="replace", timeout=timeout)


def register_task():
    """매시 정각 실행으로 등록. 먼저 작업 스케줄러 명령 방식, 안 되면 XML 방식으로 한 번 더."""
    if not IS_WINDOWS:
        raise CollectError("예약 작업 등록은 윈도우에서만 가능합니다.")
    exe, script = pick_python(), os.path.abspath(__file__)
    wd = os.path.dirname(script)
    start = next_at(now_kst()).strftime("%Y-%m-%dT%H:%M:%S")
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
def prompt_link(visible=False):
    say("순위 추적 서비스의 '구글시트·엑셀 연동' 창에서 복사한 주소를 붙여넣고 엔터를 누르세요.")
    say("(구글시트용 =IMPORTDATA(\"…\") 수식 째로 붙여도 됩니다. 이 주소는 열쇠라서 %s." %
        ("입력값이 화면에 보입니다" if visible else "화면에 보이지 않습니다 - 붙여넣어도 아무것도 안 나타나는 게 정상입니다"))
    try:
        raw = input("주소: ") if visible else getpass.getpass("주소: ")
    except (EOFError, KeyboardInterrupt):
        raise CollectError("입력이 취소됐습니다.")
    url = extract_url(raw)
    if not url:
        raise CollectError("붙여넣은 내용에서 https:// 로 시작하는 주소를 찾지 못했습니다. 다시 시도하거나 'setup --visible' 로 실행해 보세요.")
    add_secret(url)
    return url


def show_preview(parsed, st=None):
    groups = {}
    for r in parsed["rows"]:
        groups[r["grp"] or "(그룹 없음)"] = groups.get(r["grp"] or "(그룹 없음)", 0) + 1
    say("  키워드 줄 %d개 (상품 %d개)" % (len(parsed["rows"]), len(set(r["product_no"] for r in parsed["rows"]))))
    say("  시각 칸 %d개: %s ~ %s" % (len(parsed["hours"]), parsed["hours"][0], parsed["hours"][-1]))
    say("  그룹: " + ", ".join("%s %d" % (k, v) for k, v in sorted(groups.items())))
    gaps = gap_hours(parsed["hours"])
    if gaps:
        say("  서비스가 건너뛴 시각: %d칸 (표에 해당 시각 칸이 없음)" % gaps)
    if parsed["bad_rows"]:
        say("  읽지 못한 줄: %d" % parsed["bad_rows"])


def cmd_setup(no_task=False, visible=False):
    if IS_WINDOWS and not is_admin():
        say("[안내] 관리자 권한 명령 프롬프트에서 실행해 주세요. (시작 메뉴에서 '명령 프롬프트'를 우클릭 → 관리자 권한으로 실행)")
        return 2
    say("호구다 순위 수집기 설정을 시작합니다. (읽기 전용: 서비스의 설정은 바꾸지 않습니다)")
    url = prompt_link(visible)
    check_url(url)
    say("주소를 확인했습니다. (길이 %d자, 서비스: %s) 표를 받아 보는 중…" % (len(url), urllib.parse.urlsplit(url).hostname))
    text = fetch_text(url, tries=2)
    parsed = parse_table(text)
    say("[확인] 표를 읽었습니다.")
    show_preview(parsed)
    saved_locked = save_link(url)
    say("[저장] 주소를 이 컴퓨터에서만 풀리는 방식으로 암호화해 저장했습니다. 위치: %s" % data_dir())
    if not saved_locked:
        say("[주의] 주소 파일의 접근 제한 설정은 실패했습니다. 관리자 권한인지 확인해 주세요.")
    db = db_connect()
    try:
        note, parsed2, st = collect_once(url, db, "setup")
    finally:
        db.close()
    write_status({"last_success": {"at": now_kst().isoformat(timespec="seconds"), "keywords": len(parsed2["rows"]),
                                   "hours": len(parsed2["hours"]), "oldest_ts": parsed2["hours"][0],
                                   "newest_measured_ts": st["newest_ts"], "inserted": st["inserted"], "changed": st["changed"],
                                   "gap_hours": gap_hours(parsed2["hours"]), "bad_rows": parsed2["bad_rows"],
                                   "unknown_values": len(parsed2["unknown"])}, "last_error": None})
    say("[첫 수집] " + note)
    if not no_task:
        try:
            register_task()
            ti = task_info()
            say("[예약] 매시 %s에 자동 수집하도록 등록했습니다.%s" % (RUN_LABEL, (" 다음 실행: " + ti[0]) if ti else ""))
        except CollectError as e:
            say("[예약 실패] " + str(e))
            say("  나중에 'schedule' 명령으로 다시 등록할 수 있습니다.")
            return 1
    say("")
    say("끝났습니다. 확인하려면: venv\\Scripts\\python rank_collector.py status")
    return 0


def _ro_connect():
    db = sqlite3.connect("file:%s?mode=ro" % path_of(DB_FILE).replace("\\", "/"), uri=True, timeout=10)
    return db


def cmd_status():
    say("호구다 순위 수집기 %s  (데이터 폴더: %s)" % (VERSION, data_dir()))
    say("주소 파일: " + ("저장됨" if os.path.exists(path_of(LINK_FILE)) else "없음 → setup 필요"))
    ti = task_info()
    if IS_WINDOWS:
        say("예약 작업: " + (("다음 실행 %s / 상태 %s / 마지막 실행 %s / 마지막 결과 %s" % tuple(ti)) if ti else "등록되어 있지 않음"))
    st = read_status()
    ls = st.get("last_success")
    if ls:
        say("마지막 성공: %s · 키워드 %s개 · 시각 %s칸 · 가장 최근 측정 %s" % (
            ls.get("at"), ls.get("keywords"), ls.get("hours"), ls.get("newest_measured_ts")))
        if ls.get("gap_hours"):
            say("  (표에서 비어 있던 시각: %s칸)" % ls.get("gap_hours"))
    plog = [e for e in (st.get("publish_log") or []) if isinstance(e, dict)]
    if plog:
        ok_m = sorted(e["min"] for e in plog if e.get("fresh") and isinstance(e.get("min"), (int, float)))
        miss = sum(1 for e in plog if not e.get("fresh"))
        if ok_m:
            say("새 순위가 올라온 시각(최근 %d번): 정각+%g분(가장 빠름) ~ +%g분(가장 늦음), 가운데 값 +%g분%s" % (
                len(plog), ok_m[0], ok_m[-1], ok_m[len(ok_m) // 2], (" · 20분 안에 못 받은 적 %d번" % miss) if miss else ""))
        else:
            say("새 순위가 올라온 시각(최근 %d번): 모두 정각+20분 안에는 못 받음" % len(plog))
    le = st.get("last_error")
    if le:
        say("마지막 오류: %s [%s] %s" % (le.get("at"), le.get("kind"), le.get("message")))
    if not os.path.exists(path_of(DB_FILE)):
        say("쌓인 데이터: 아직 없음")
        return 0
    try:
        db = _ro_connect()
        try:
            n_t, n_a = db.execute("SELECT COUNT(*), COALESCE(SUM(active),0) FROM tracked").fetchone()
            n_r, lo, hi = db.execute("SELECT COUNT(*), MIN(ts), MAX(ts) FROM ranks").fetchone()
            say("쌓인 데이터: 추적 키워드 %d개(현재 추적 중 %d개) · 순위 기록 %s건 · 기간 %s ~ %s" % (n_t, n_a, fmt(n_r), lo, hi))
            if hi:
                rows = db.execute("SELECT r.rank, r.outside FROM ranks r JOIN tracked t ON t.id = r.tid WHERE r.ts = ? AND t.active = 1", (hi,)).fetchall()
                ranks = [x[0] for x in rows if x[0] is not None]
                say("가장 최근 시각(%s) 분포: 1~3위 %d · 4~10위 %d · 11위 이하 %d · 200위 밖 %d · 측정 없음 %d" % (
                    hi, sum(1 for x in ranks if x <= 3), sum(1 for x in ranks if 4 <= x <= 10),
                    sum(1 for x in ranks if x > 10), sum(1 for x in rows if x[1]), max(0, n_a - len(rows))))
            say("최근 실행:")
            for k, s, ok, newest, ins, note in db.execute("SELECT kind, started_at, ok, newest_ts, inserted, note FROM runs ORDER BY id DESC LIMIT 5"):
                say("  %s %s %s" % (s[5:16].replace("T", " "), "성공" if ok else "실패", (note or "")[:110]))
        finally:
            db.close()
    except sqlite3.Error as e:
        say("데이터베이스를 읽지 못했습니다: %s" % e)
        return 1
    return 0


def cmd_forget_link():
    p = path_of(LINK_FILE)
    if os.path.exists(p):
        os.remove(p)
        say("저장된 주소 파일을 지웠습니다. (쌓인 순위 데이터는 그대로입니다)")
    else:
        say("저장된 주소 파일이 없습니다.")
    return 0


def main(argv):
    args = [a for a in argv[1:] if a]
    if not args or args[0] in ("-h", "--help", "help"):
        out("사용법" + (__doc__ or "").split("사용법", 1)[-1])
        return 0
    cmd, rest = args[0], args[1:]
    known_opts = {"--visible", "--no-task"} if cmd == "setup" else set()
    bad = [a for a in rest if a not in known_opts]
    if bad:
        out("알 수 없는 옵션입니다: %s" % " ".join(bad))
        return 2
    try:
        if cmd == "setup":
            return cmd_setup(no_task="--no-task" in rest, visible="--visible" in rest)
        if cmd == "auto":
            return run_job("auto")
        if cmd == "collect":
            return run_job("manual")
        if cmd == "status":
            return cmd_status()
        if cmd == "schedule":
            register_task()
            ti = task_info()
            say("예약 작업을 등록했습니다.%s" % ((" 다음 실행: " + ti[0]) if ti else ""))
            return 0
        if cmd == "unschedule":
            say("예약 작업을 해제했습니다." if unregister_task() else "해제할 예약 작업이 없거나 실패했습니다.")
            return 0
        if cmd == "forget-link":
            return cmd_forget_link()
    except CollectError as e:
        say("[실패] " + str(e))
        return 1
    out("알 수 없는 명령입니다: %s" % cmd)
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv))
    except KeyboardInterrupt:
        sys.exit(130)
