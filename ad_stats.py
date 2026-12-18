# -*- coding: utf-8 -*-
"""
광고 지표 화면 (상단 메뉴 '광고', 주소 /ads)

보여 주는 것
    - 광고 노출수 / 광고비 소진액 / 광고 ROAS
      · 오늘: 0시부터 '네이버가 공개한 시각'까지, 시간대별 + 어제 같은 시각과 비교
      · 최근 7·14·30일: 일별 + 직전 같은 기간과 비교

매출·ROAS 기준 (구매완료 전환매출 = 네이버 광고관리 화면의 '구매완료 전환매출액')
    구매완료 전환매출 : 네이버 검색광고 API 가 주는 purchaseConvAmt (수집기가 받아 둔 값)
    구매완료 ROAS     : 구매완료 전환매출 ÷ 광고비 × 100  (둘 다 '같은 기준시각'에 네이버가 집계한 값으로만 계산)
    - 네이버는 구매완료 전환을 노출·클릭·광고비보다 2~3시간 늦게 반영합니다. 그래서 하루 중에는 ROAS 가 낮게 보이다가
      시간이 지나며 올라갈 수 있고, 어제·그제 숫자도 조금씩 늘 수 있습니다. (수집기가 최근 3일은 매일 다시 받아 바로잡습니다)
    - 대시보드의 주문(유입경로가 '광고>…'·'네이버플러스스토어검색>광고')으로 센 광고 유입 결제금액은 '주문 기준(참고)'으로
      카드 아래 작은 글씨·표에 함께 보여 줍니다. 네이버 집계와 다를 수 있습니다.
    - 구매완료 전환 숫자를 아직 받지 못한 경우(수집기가 예전 버전이거나 네이버가 거절한 경우)에는 예전처럼 주문 기준으로
      계산해 보여 주고, 화면 위쪽 안내 줄에 이유를 적습니다.
        · 주문 기준 ROAS = 광고 유입 결제금액(0시~지금) ÷ 네이버가 마지막으로 공개한 광고비 (공개 이후 쓴 광고비는 빠져 있어 조금 높게 보일 수 있음)

데이터 출처 (모두 '읽기만' 합니다)
    - 광고 숫자: 수집기(ad_collector.py)가 쌓은 ad_data.db  (C:\\ProgramData\\HogudaAd)
      광고 API 키 파일(ad_key.dat)은 열지 않습니다. 이 프로그램은 광고를 등록·수정하지 못합니다.
    - 주문 숫자: 대시보드의 orders.db

이 파일이 없거나 오류가 나도 대시보드의 다른 화면은 평소처럼 동작합니다 (dashboard.py에서 예외를 삼킵니다).
"""

import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from flask import Response, jsonify, request

KST = timezone(timedelta(hours=9))
AD_DB_FILE = "ad_data.db"
AD_STATUS_FILE = "status.json"

STALE_AFTER_MIN = 150          # 시간별 수집이 이만큼(분) 넘게 성공하지 못하면 '멈춤' 안내
LAG_WARN_HOURS = 3             # 네이버 집계가 현재 시각보다 이만큼(시간) 이상 늦으면 안내
CACHE_TTL_SECONDS = 20
RANGES = ("today", "7", "14", "30")

PLUS_PREFIX = "네이버플러스스토어검색>광고"
NOT_REVENUE_STATUSES = ("CANCELED", "RETURNED", "CANCELED_BY_NOPAYMENT")   # '취소·반품 제외' 계산에서 빼는 상태
WEEKDAYS = "월화수목금토일"


def now_kst():
    return datetime.now(KST)


# ---------------------------------------------------------------- 작은 도구
def _num(x):
    try:
        return int(round(float(x)))
    except (TypeError, ValueError):
        return 0


def fmt_int(n):
    return "{:,}".format(int(n))


def roas_of(rev, cost):
    """ROAS(%) = 결제금액 ÷ 광고비 × 100. 광고비가 0이면 계산할 수 없어 None."""
    if rev is None or not cost or cost <= 0:
        return None
    return round(rev * 100.0 / cost, 1)


def make_delta(cur, prev, kind="pct"):
    """비교 배지. kind='pct' → 증감률(%), 'pp' → 퍼센트포인트 차이. 비교할 수 없으면 None."""
    if cur is None or prev is None:
        return None
    if kind == "pp":
        d = int(round(cur - prev))
        text = "%+d%%p" % d
    else:
        if prev <= 0:
            return None
        d = round((cur - prev) * 100.0 / prev, 1)
        text = "%+.1f%%" % d
    return {"text": text, "dir": "up" if d > 0 else ("down" if d < 0 else "flat")}


def day_start_iso(d):
    return d.strftime("%Y-%m-%dT00:00:00.000+09:00")


def hour_iso(d, h):
    """d 날짜의 h시 정각 (h=24면 다음 날 0시). 주문의 결제일시 문자열과 같은 형식."""
    if h >= 24:
        return day_start_iso(d + timedelta(days=1))
    return "%sT%02d:00:00.000+09:00" % (d.isoformat(), h)


def _parse_tm(tm):
    try:
        return datetime.strptime(str(tm), "%Y%m%d%H%M")
    except (TypeError, ValueError):
        return None


def ad_dir():
    d = os.environ.get("HOGUDA_AD_DIR")
    if d:
        return d
    if os.name == "nt":
        return os.path.join(os.environ.get("ProgramData", r"C:\ProgramData"), "HogudaAd")
    return os.path.join(os.path.expanduser("~"), ".hoguda_ad")


# ---------------------------------------------------------------- 광고 데이터(ad_data.db) 읽기
def open_ad_db():
    """읽기 전용으로 연다. 파일이 없으면 None."""
    path = os.path.join(ad_dir(), AD_DB_FILE)
    if not os.path.exists(path):
        return None
    conn = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA query_only=1")
    return conn


def read_collector_status():
    try:
        with open(os.path.join(ad_dir(), AD_STATUS_FILE), "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def ad_latest_snapshot(ad, day_s):
    r = ad.execute("SELECT comp_tm, cycle_base, fetched_at, imp, clk, cost FROM snapshots "
                   "WHERE stat_date=? ORDER BY comp_tm DESC LIMIT 1", (day_s,)).fetchone()
    if not r:
        return None
    return {"comp_tm": r[0], "cycle_base": r[1], "fetched_at": r[2], "imp": _num(r[3]), "clk": _num(r[4]), "cost": _num(r[5])}


def ad_hourly(ad, day_s):
    """{시: (노출, 클릭, 광고비)}  (활동이 없던 시간은 들어 있지 않음)"""
    out = {}
    for h, imp, clk, cost in ad.execute("SELECT hour, SUM(imp), SUM(clk), SUM(cost) FROM hourly WHERE stat_date=? GROUP BY hour", (day_s,)):
        out[int(h)] = (_num(imp), _num(clk), _num(cost))
    return out


def ad_daily(ad, start_s, end_s):
    """{날짜: (노출, 클릭, 광고비)}. 일별 보정값이 있으면 그것, 없으면 시간대별 합계."""
    out = {}
    for d, imp, clk, cost in ad.execute("SELECT stat_date, SUM(imp), SUM(clk), SUM(cost) FROM daily_campaign "
                                         "WHERE stat_date BETWEEN ? AND ? GROUP BY stat_date", (start_s, end_s)):
        out[d] = (_num(imp), _num(clk), _num(cost))
    for d, imp, clk, cost in ad.execute("SELECT stat_date, SUM(imp), SUM(clk), SUM(cost) FROM hourly "
                                         "WHERE stat_date BETWEEN ? AND ? GROUP BY stat_date", (start_s, end_s)):
        if d not in out:
            out[d] = (_num(imp), _num(clk), _num(cost))
    return out


def ad_first_day(ad):
    """수집된 데이터가 시작되는 날(없으면 None). 이 날 이전은 '데이터 없음', 이후에 행이 없으면 '광고 활동 없음(0)'."""
    best = None
    for table in ("daily_campaign", "hourly", "snapshots", "daily_cover"):
        try:
            r = ad.execute("SELECT MIN(stat_date) FROM %s" % table).fetchone()
        except sqlite3.Error:                               # 예전 수집기가 만든 파일에는 daily_cover 가 아직 없을 수 있음
            continue
        if r and r[0] and (best is None or r[0] < best):
            best = r[0]
    return best


def ad_conv_snapshot(ad, day_s):
    """그날 가장 최근에 받은 '구매완료 전환' 누적과, 같은 기준시각에 네이버가 공개한 노출·클릭·광고비. 없으면 None.
    (전환과 광고비를 같은 기준시각끼리만 짝지어 ROAS 를 계산하기 위함)"""
    try:
        r = ad.execute("SELECT c.comp_tm, s.cycle_base, c.conv_cnt, c.conv_amt, s.imp, s.clk, s.cost "
                       "FROM conv_snapshots c JOIN snapshots s ON s.stat_date=c.stat_date AND s.comp_tm=c.comp_tm "
                       "WHERE c.stat_date=? ORDER BY c.comp_tm DESC LIMIT 1", (day_s,)).fetchone()
    except sqlite3.Error:                                   # 예전 수집기가 만든 파일에는 전환 표가 아직 없음
        return None
    if not r:
        return None
    return {"comp_tm": r[0], "cycle_base": r[1], "cnt": _num(r[2]), "amt": _num(r[3]), "imp": _num(r[4]), "clk": _num(r[5]), "cost": _num(r[6])}


def ad_conv_hourly(ad, day_s):
    """{시: (구매 건수, 전환매출)}  (캠페인 합계. 전환이 없던 시간은 들어 있지 않음)"""
    out = {}
    try:
        for h, c, a in ad.execute("SELECT hour, SUM(conv_cnt), SUM(conv_amt) FROM conv_hourly WHERE stat_date=? GROUP BY hour", (day_s,)):
            out[int(h)] = (_num(c), _num(a))
    except sqlite3.Error:
        return {}
    return out


def ad_conv_daily(ad, start_s, end_s):
    """{날짜: (구매 건수, 전환매출)}. 모든 캠페인을 받아 둔 날(conv_cover)만 들어 있고, 전환이 없던 날은 (0, 0)."""
    try:
        cover = {r[0] for r in ad.execute("SELECT stat_date FROM conv_cover WHERE stat_date BETWEEN ? AND ?", (start_s, end_s))}
        sums = {d: (c, a) for d, c, a in ad.execute("SELECT stat_date, SUM(conv_cnt), SUM(conv_amt) FROM conv_daily "
                                                    "WHERE stat_date BETWEEN ? AND ? GROUP BY stat_date", (start_s, end_s))}
    except sqlite3.Error:
        return {}
    return {d: (_num(sums.get(d, (0, 0))[0]), _num(sums.get(d, (0, 0))[1])) for d in cover}


def conv_through_hour(cs, today):
    """전환 스냅샷이 '몇 시까지' 반영된 것인지(0~23). 오늘 기준시각이 아니면 0."""
    cb = _parse_tm(cs.get("cycle_base")) if cs else None
    return cb.hour if cb is not None and cb.date() == today else 0


def through_hour_of(snap, hourly_today, today):
    """오늘 광고 숫자가 '몇 시까지' 반영됐는지(0~23). 0이면 아직 오늘 숫자가 없음.
    시간 구간 h는 'h시~h+1시'이므로 N시까지 반영 = 0~N-1 구간이 채워진 상태."""
    if snap:
        cb = _parse_tm(snap.get("cycle_base"))
        if cb is not None:
            return cb.hour if cb.date() == today else 0
    if hourly_today:
        return max(hourly_today) + 1
    return 0


# ---------------------------------------------------------------- 주문 데이터(orders.db) 읽기
def ad_predicate(include_plus):
    """'광고 유입' 주문을 고르는 조건. (경로 이름은 네이버가 주문에 적어 주는 유입경로 문자열)"""
    p = "(inflow_path LIKE '광고>%' AND inflow_path NOT LIKE '%(DA)%')"
    if include_plus:
        p = "(" + p + " OR inflow_path LIKE '" + PLUS_PREFIX + "%')"
    return p


def classify_path(path, include_plus):
    """경로 문자열 → ('included' | 'display' | 'excluded', 설명)  (SQL 조건과 같은 규칙)"""
    p = path or ""
    if p.startswith("광고>") and "(DA)" not in p:
        return "included", ""
    if p.startswith(PLUS_PREFIX):
        return ("included", "") if include_plus else ("excluded", "플러스스토어 검색광고 제외 설정")
    if "(DA)" in p:
        return "display", "디스플레이 광고(광고비 미수집)"
    return "excluded", ""


HOUR_EXPR = "CAST(substr(payment_date, 12, 2) AS INTEGER)"
DATE_EXPR = "substr(payment_date, 1, 10)"
ALL_EXPR = "'all'"


def orders_group(orders, start_iso, end_iso, group_expr, include_plus):
    """결제일시 구간의 주문을 group_expr 로 묶어 {키: {store, count, ad, ad_cnt, ad_net}} 를 돌려줌.
    store=전체 결제금액, ad=광고 유입 결제금액, ad_net=그중 취소·반품 제외 금액."""
    if start_iso >= end_iso:
        return {}
    pred = ad_predicate(include_plus)
    bad = ",".join("'%s'" % s for s in NOT_REVENUE_STATUSES)
    sql = (
        "SELECT %(g)s, COUNT(*), COALESCE(SUM(total_payment_amount), 0), "
        "SUM(CASE WHEN %(p)s THEN 1 ELSE 0 END), "
        "COALESCE(SUM(CASE WHEN %(p)s THEN total_payment_amount ELSE 0 END), 0), "
        "COALESCE(SUM(CASE WHEN %(p)s AND COALESCE(product_order_status, '') NOT IN (%(b)s) THEN total_payment_amount ELSE 0 END), 0) "
        "FROM product_orders WHERE payment_date >= ? AND payment_date < ? GROUP BY 1"
    ) % {"g": group_expr, "p": pred, "b": bad}
    out = {}
    for k, cnt, store, ad_cnt, ad, ad_net in orders.execute(sql, (start_iso, end_iso)):
        out[k] = {"store": _num(store), "count": int(cnt or 0), "ad": _num(ad), "ad_cnt": int(ad_cnt or 0), "ad_net": _num(ad_net)}
    return out


def orders_paths(orders, start_iso, end_iso, include_plus):
    """광고와 관련 있어 보이는 유입경로별 결제 건수·금액 (어떤 경로를 ROAS 에 넣었는지 눈으로 확인하는 용도)"""
    if start_iso >= end_iso:
        return []
    rows = orders.execute(
        "SELECT COALESCE(inflow_path, ''), COUNT(*), COALESCE(SUM(total_payment_amount), 0) FROM product_orders "
        "WHERE payment_date >= ? AND payment_date < ? AND (inflow_path LIKE '%광고%' OR inflow_path LIKE '%(SA)%' OR inflow_path LIKE '%(DA)%') "
        "GROUP BY inflow_path ORDER BY 3 DESC LIMIT 30", (start_iso, end_iso)).fetchall()
    out = []
    for path, cnt, amt in rows:
        kind, note = classify_path(path, include_plus)
        out.append({"path": path, "count": int(cnt), "amount": _num(amt), "kind": kind, "note": note})
    return out


def _sum_orders(d, key, hours=None):
    return sum(v[key] for h, v in d.items() if hours is None or h < hours)


ZERO_ORDERS = {"store": 0, "count": 0, "ad": 0, "ad_cnt": 0, "ad_net": 0}


def _iso_until(dt):
    """dt(한국시간)까지의 결제를 고르는 끝 문자열. 결제일시 문자열과 같은 형식이고 그 초의 끝까지 포함."""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.999+09:00")


def today_windows(orders, now, snap, thr, include_plus):
    """오늘 결제를 센다. (네이버 광고 숫자는 늦게 공개되지만 주문은 실시간이기 때문)
      live  : 오늘 0시 ~ 지금.  '광고 유입 결제 매출' 카드와 ROAS 의 결제금액 (둘이 같은 값을 써서 서로 어긋나지 않게)
      y_live: 어제 0시 ~ 어제 같은 시각.  '어제 같은 시각 대비' 비교용
    cost_label: 광고 숫자(광고비 등)를 네이버가 마지막으로 공개한 시각 'HH:MM' (알 수 없으면 None)"""
    today = now.date()
    cost_label = None
    comp_dt = _parse_tm(snap["comp_tm"]) if snap else None
    if comp_dt is not None and comp_dt.date() == today and comp_dt <= now.replace(tzinfo=None):
        cost_label = comp_dt.strftime("%H:%M")
    live = orders_group(orders, hour_iso(today, 0), _iso_until(now), ALL_EXPR, include_plus).get("all") or ZERO_ORDERS
    y_live = orders_group(orders, day_start_iso(today - timedelta(days=1)), _iso_until(now - timedelta(days=1)),
                          ALL_EXPR, include_plus).get("all") or ZERO_ORDERS
    return {"live": live, "y_live": y_live, "cost_label": cost_label, "live_label": now.strftime("%H:%M")}


# ---------------------------------------------------------------- 수집 상태 판단
def collector_info(now, ad, status, error=None):
    """광고 수집이 잘 돌고 있는지 사람이 읽을 문장으로. level: ok / warn / bad"""
    info = {"state": "ok", "level": "ok", "message": "", "last_at": None, "last_error": None}
    if error:
        info.update(state="error", level="bad", message="광고 데이터를 읽지 못했습니다. (%s)" % error)
        return info
    if ad is None:
        info.update(state="missing", level="bad",
                    message="광고 수집 데이터가 아직 없습니다. 서버에서 수집기 설정(setup)을 먼저 끝내 주세요.")
        return info

    last_at = None
    hourly = status.get("hourly") if isinstance(status.get("hourly"), dict) else {}
    try:
        if hourly.get("at"):
            last_at = datetime.fromisoformat(hourly["at"])
    except ValueError:
        last_at = None
    if last_at is None:
        try:
            r = ad.execute("SELECT MAX(fetched_at) FROM snapshots").fetchone()
        except sqlite3.Error:
            r = None
        if r and r[0]:
            try:
                last_at = datetime.fromisoformat(r[0])
            except ValueError:
                last_at = None
    if last_at is not None and last_at.tzinfo is None:
        last_at = last_at.replace(tzinfo=KST)
    if last_at is None:
        info.update(state="empty", level="warn", message="광고 수집은 설정됐지만 아직 숫자가 쌓이지 않았습니다. 다음 정시 45분 수집을 기다려 주세요.")
        return info
    info["last_at"] = last_at.astimezone(KST).strftime("%Y-%m-%d %H:%M")

    err = status.get("last_error") if isinstance(status.get("last_error"), dict) else None
    if err and err.get("message"):
        info["last_error"] = {"at": str(err.get("at") or ""), "message": str(err.get("message"))[:200]}

    age_min = (now - last_at.astimezone(KST)).total_seconds() / 60.0
    if age_min > STALE_AFTER_MIN:
        hrs, mins = int(age_min // 60), int(age_min % 60)
        msg = "광고 수집이 %d시간 %d분째 갱신되지 않았습니다. 아래 숫자는 마지막 수집 때의 값입니다." % (hrs, mins)
        if info["last_error"]:
            msg += " 마지막 오류: " + info["last_error"]["message"]
        info.update(state="stale", level="bad", message=msg)
    elif info["last_error"]:
        try:
            err_dt = datetime.fromisoformat(info["last_error"]["at"])
            if err_dt.tzinfo is None:
                err_dt = err_dt.replace(tzinfo=KST)
        except ValueError:
            err_dt = None
        if err_dt is not None and err_dt >= last_at:
            info.update(state="error", level="warn", message="최근 수집이 실패했습니다: " + info["last_error"]["message"])
    return info


# ---------------------------------------------------------------- 오늘 화면 계산
def _arr(d, idx, n):
    return [d.get(h, (0, 0, 0))[idx] for h in range(n)]


def _cum(vals):
    out, s = [], 0
    for v in vals:
        s += v or 0
        out.append(s)
    return out


def _roas_series(cum_rev, cum_cost):
    return [roas_of(r, c) for r, c in zip(cum_rev, cum_cost)]


def build_today(now, include_plus, ad, orders):
    today = now.date()
    yday = today - timedelta(days=1)
    ts, ys = today.isoformat(), yday.isoformat()

    snap = ad_latest_snapshot(ad, ts)
    h_today = ad_hourly(ad, ts)
    thr = through_hour_of(snap, h_today, today)
    h_y = ad_hourly(ad, ys)
    y_has = bool(h_y)

    o_today = orders_group(orders, hour_iso(today, 0), hour_iso(today, thr), HOUR_EXPR, include_plus)
    o_y = orders_group(orders, day_start_iso(yday), day_start_iso(today), HOUR_EXPR, include_plus)

    def okey(o, key, n):
        return [o.get(h, {}).get(key, 0) for h in range(n)]

    t = {
        "imp": _arr(h_today, 0, thr), "clk": _arr(h_today, 1, thr), "cost": _arr(h_today, 2, thr),
        "ad_rev": okey(o_today, "ad", thr), "ad_net": okey(o_today, "ad_net", thr), "ad_cnt": okey(o_today, "ad_cnt", thr),
        "store_rev": okey(o_today, "store", thr),
    }
    for k in ("imp", "clk", "cost", "ad_rev", "ad_net"):
        t["cum_" + k] = _cum(t[k])
    t["cum_roas"] = _roas_series(t["cum_ad_rev"], t["cum_cost"])

    y = {
        "ad_rev": okey(o_y, "ad", 24), "ad_net": okey(o_y, "ad_net", 24), "store_rev": okey(o_y, "store", 24),
    }
    if y_has:
        y["imp"], y["clk"], y["cost"] = _arr(h_y, 0, 24), _arr(h_y, 1, 24), _arr(h_y, 2, 24)
        for k in ("imp", "clk", "cost"):
            y["cum_" + k] = _cum(y[k])
        y["cum_ad_rev"] = _cum(y["ad_rev"])
        y["cum_roas"] = _roas_series(y["cum_ad_rev"], y["cum_cost"])
    else:
        for k in ("imp", "clk", "cost", "cum_imp", "cum_clk", "cum_cost", "cum_ad_rev", "cum_roas"):
            y[k] = None

    # 카드 숫자: 광고는 네이버가 공개한 누적값(스냅샷)을 그대로, 없으면 시간대별 합계
    if thr > 0:
        imp = snap["imp"] if snap else sum(t["imp"])
        clk = snap["clk"] if snap else sum(t["clk"])
        cost = snap["cost"] if snap else sum(t["cost"])
    else:
        imp = clk = cost = None
    # 결제 매출과 ROAS 의 결제금액은 모두 실시간(0시~지금), 광고비는 네이버가 마지막으로 공개한 값
    W = today_windows(orders, now, snap, thr, include_plus)
    live = W["live"]
    ad_rev, ad_net, ad_cnt, store_rev = live["ad"], live["ad_net"], live["ad_cnt"], live["store"]
    p_rev = W["y_live"]["ad"]

    if y_has and thr > 0:
        p_imp, p_clk, p_cost = sum(y["imp"][:thr]), sum(y["clk"][:thr]), sum(y["cost"][:thr])
        p_roas = roas_of(W["y_live"]["ad"], p_cost)           # 오늘과 같은 방식: 어제 같은 시각까지의 결제 ÷ 어제 같은 시각 무렵까지 공개된 광고비
    else:
        p_imp = p_clk = p_cost = p_roas = None
    roas = roas_of(ad_rev, cost) if thr > 0 else None
    roas_net = roas_of(ad_net, cost) if thr > 0 else None

    cards = _cards(imp, clk, cost, ad_rev, ad_cnt, store_rev, roas, roas_net,
                   p_imp, p_cost, p_rev, p_roas, rev_asof=W["live_label"], cost_asof=W["cost_label"] if thr > 0 else None)
    hourly_sum_gap = None
    if thr > 0 and snap and sum(t["imp"]) != snap["imp"]:
        hourly_sum_gap = snap["imp"] - sum(t["imp"])

    # ---- 구매완료 전환(네이버 집계)이 있으면 매출·ROAS 카드와 3번째 그래프를 그것으로 바꾼다
    conv = None
    cs = ad_conv_snapshot(ad, ts)
    if cs is not None:
        conv = _conv_today(cs, today, ys, ad, y_has, y, t, thr, live)
        cards[2], cards[3] = conv.pop("cards")
        t.update(conv.pop("today_arrays"))
        y["cum_conv_roas"] = conv.pop("y_cum_conv_roas")

    comp_dt = _parse_tm(snap["comp_tm"]) if snap else None
    return {
        "view": "today", "date": ts, "through_hour": thr,
        "basis": "conv" if conv else "orders", "conv": conv,
        "comp_label": comp_dt.strftime("%H:%M") if comp_dt else None,
        "window_label": ("오늘 0~%d시" % thr) if thr > 0 else "오늘",
        "compare_label": ("어제 같은 시각(0~%d시)" % thr) if thr > 0 else "어제",
        "cards": cards, "today": t, "yesterday": y, "yesterday_has_ad": y_has,
        "paths": orders_paths(orders, hour_iso(today, 0), _iso_until(now), include_plus),
        "hourly_sum_gap": hourly_sum_gap,
        "live_label": W["live_label"], "cost_label": W["cost_label"],
    }


def _conv_today(cs, today, ys, ad, y_has, y, t, thr, live):
    """오늘 구매완료 전환 카드 2장(매출·ROAS), 3번째 그래프용 배열, 어제 비교선.
    전환매출과 광고비는 같은 기준시각(cs 안의 값)끼리만 나눈다. 어제 비교는 어제의 시간대별 전환이 있을 때만."""
    comp_dt = _parse_tm(cs["comp_tm"])
    asof = comp_dt.strftime("%H:%M") if comp_dt else None
    cthr = conv_through_hour(cs, today)
    conv_h, conv_h_y = ad_conv_hourly(ad, today.isoformat()), ad_conv_hourly(ad, ys)
    p_conv = sum(a for h, (_c, a) in conv_h_y.items() if h < cthr) if (conv_h_y and cthr > 0) else None
    p_cost = sum(y["cost"][:cthr]) if (y_has and y.get("cost") and cthr > 0) else None
    roas = roas_of(cs["amt"], cs["cost"])
    p_roas = roas_of(p_conv, p_cost) if (p_conv is not None and p_cost) else None
    ord_txt = "주문 기준 %s원(%s건)" % (fmt_int(live["ad"]), fmt_int(live["ad_cnt"]))
    cards = (
        {"key": "rev", "label": "구매완료 전환매출", "value": cs["amt"], "unit": "won",
         "delta": make_delta(cs["amt"], p_conv) if p_conv is not None else None,
         "sub": "구매 %s건 · %s%s · %s" % (fmt_int(cs["cnt"]), asof or "-", " 집계", ord_txt)},
        {"key": "roas", "label": "구매완료 ROAS", "value": roas, "unit": "pct",
         "delta": make_delta(roas, p_roas, "pp") if p_roas is not None else None,
         "sub": "구매완료 전환매출 ÷ 광고비 · %s 집계" % (asof or "-")},
    )
    # 3번째 그래프: 시간대별 전환매출 막대 + 누적 ROAS. 시간대별 합이 오늘 누적과 같을 때만 믿고 그린다(수집이 중간에 끊겼으면 주문 기준으로 대신 그림)
    chart = sum(a for _c, a in conv_h.values()) == cs["amt"]
    arrays, y_line = {}, None
    if chart:
        n = max(thr, (max(conv_h) + 1) if conv_h else 0)
        rev = [conv_h.get(h, (0, 0))[1] for h in range(n)]
        cum = _cum(rev)
        arrays = {"conv_rev": rev, "cum_conv_rev": cum,
                  "cum_conv_roas": [roas_of(cum[h], t["cum_cost"][h]) if h < thr else None for h in range(n)]}
        if conv_h_y and y_has and y.get("cum_cost") is not None:
            ycum = _cum([conv_h_y.get(h, (0, 0))[1] for h in range(24)])
            y_line = _roas_series(ycum, y["cum_cost"])
    return {"comp_label": asof, "through_hour": cthr, "cnt": cs["cnt"], "amt": cs["amt"], "chart": chart,
            "ord_rev": live["ad"], "ord_cnt": live["ad_cnt"],
            "cards": cards, "today_arrays": arrays, "y_cum_conv_roas": y_line}


def _cards(imp, clk, cost, ad_rev, ad_cnt, store_rev, roas, roas_net, p_imp, p_cost, p_rev, p_roas, rev_asof=None, cost_asof=None):
    def pct(a, b):
        return "%.1f%%" % (a * 100.0 / b) if a is not None and b else None

    imp_sub = None
    if imp is not None:
        ctr = pct(clk, imp)
        imp_sub = "클릭 %s회" % fmt_int(clk) + (" · 클릭률 %s" % ctr if ctr else "")
    cost_sub = ("클릭당 %s원" % fmt_int(round(cost / clk))) if cost is not None and clk else None
    rev_sub = None
    if ad_rev is not None:
        share = pct(ad_rev, store_rev)
        rev_sub = "결제 %s건" % fmt_int(ad_cnt or 0) + (" · 전체 매출의 %s" % share if share else "") + (" · %s 현재" % rev_asof if rev_asof else "")
    roas_sub = ("취소·반품 제외 %s%%" % fmt_int(roas_net) + (" · 광고비 %s 집계 기준" % cost_asof if cost_asof else "")) if roas_net is not None else None
    return [
        {"key": "imp", "label": "광고 노출수", "value": imp, "unit": "count", "delta": make_delta(imp, p_imp), "sub": imp_sub},
        {"key": "cost", "label": "광고비 소진액", "value": cost, "unit": "won", "delta": make_delta(cost, p_cost), "sub": cost_sub},
        {"key": "rev", "label": "광고 유입 결제 매출", "value": ad_rev, "unit": "won", "delta": make_delta(ad_rev, p_rev), "sub": rev_sub},
        {"key": "roas", "label": "광고 ROAS (결제완료 기준)", "value": roas, "unit": "pct", "delta": make_delta(roas, p_roas, "pp"), "sub": roas_sub},
    ]


# ---------------------------------------------------------------- 최근 N일 화면 계산
def _blank_row(day_s, partial=False):
    return {"date": day_s, "partial": partial, "imp": None, "clk": None, "cost": None,
            "store_rev": 0, "ad_rev": 0, "ad_cnt": 0, "ad_net": 0, "roas": None, "roas_net": None}


def _fill_row(row, ad_vals, o):
    if ad_vals is not None:
        row["imp"], row["clk"], row["cost"] = ad_vals
    if o:
        row["store_rev"], row["ad_rev"], row["ad_cnt"], row["ad_net"] = o["store"], o["ad"], o["ad_cnt"], o["ad_net"]
    if row["cost"] is not None:
        row["roas"] = roas_of(row["ad_rev"], row["cost"])
        row["roas_net"] = roas_of(row["ad_net"], row["cost"])
    return row


def _apply_conv(row, cv):
    """주문 기준으로 채운 행을 구매완료 전환 기준으로 바꾼다. 주문 기준 값은 ord_* 로 옮겨 두고, 전환을 못 받은 날은 비운다('-')."""
    row["ord_rev"], row["ord_cnt"], row["ord_roas"] = row["ad_rev"], row["ad_cnt"], row["roas"]
    row["roas_net"] = None
    if cv is None:
        row["ad_rev"] = row["ad_cnt"] = row["roas"] = None
        return row
    row["ad_cnt"], row["ad_rev"] = cv
    row["roas"] = roas_of(row["ad_rev"], row["cost"]) if row["cost"] is not None else None
    return row


def totals_of(rows):
    """광고 숫자가 있는 날만 합산. (광고 숫자가 없는 날의 결제금액을 섞으면 ROAS 가 부풀기 때문)
    매출·ROAS 는 '매출까지 있는 날'(rev_days)만 쓴다. 구매완료 전환을 못 받은 날(ad_rev 가 None)은 매출·광고비 모두 뺀다."""
    cov = [r for r in rows if r["imp"] is not None]
    t = {"days": len(cov), "imp": 0, "clk": 0, "cost": 0, "store_rev": 0, "ad_rev": 0, "ad_cnt": 0, "ad_net": 0,
         "rev_days": 0, "rev_cost": 0, "ord_rev": 0}
    for r in cov:
        for k in ("imp", "clk", "cost", "store_rev"):
            t[k] += r[k]
        if r["ad_rev"] is None:
            continue
        t["rev_days"] += 1
        t["rev_cost"] += r["cost"]
        t["ord_rev"] += r.get("ord_rev", r["ad_rev"]) or 0
        for k in ("ad_rev", "ad_cnt", "ad_net"):
            t[k] += r[k]
    t["roas"] = roas_of(t["ad_rev"], t["rev_cost"])
    t["roas_net"] = roas_of(t["ad_net"], t["rev_cost"])
    return t


def build_days(now, n, include_plus, ad, orders):
    today = now.date()
    end = today - timedelta(days=1)                       # 마지막으로 하루가 끝난 날(어제)
    cur_days = [end - timedelta(days=i) for i in range(n - 1, -1, -1)]
    prev_days = [cur_days[0] - timedelta(days=i) for i in range(n, 0, -1)]
    start = prev_days[0]

    first = ad_first_day(ad)
    daily = ad_daily(ad, start.isoformat(), end.isoformat())
    o_days = orders_group(orders, day_start_iso(start), day_start_iso(today), DATE_EXPR, include_plus)
    conv_daily = ad_conv_daily(ad, start.isoformat(), end.isoformat())
    conv_mode = any(d.isoformat() in conv_daily for d in cur_days)    # 구매완료 전환을 받아 둔 날이 하나라도 있으면 그 기준으로

    def row_for(d):
        s = d.isoformat()
        vals = daily.get(s)
        if vals is None and first is not None and s >= first:
            vals = (0, 0, 0)                               # 수집이 시작된 뒤인데 행이 없으면 광고 활동이 없던 날
        row = _fill_row(_blank_row(s), vals, o_days.get(s))
        return _apply_conv(row, conv_daily.get(s)) if conv_mode else row

    cur_rows = [row_for(d) for d in cur_days]
    prev_rows = [row_for(d) for d in prev_days]

    # 오늘(진행 중): 네이버가 공개한 시각까지만
    ts = today.isoformat()
    snap = ad_latest_snapshot(ad, ts)
    thr = through_hour_of(snap, ad_hourly(ad, ts), today)
    today_row = _blank_row(ts, partial=True)
    today_row["through_hour"] = thr
    if thr > 0:
        W = today_windows(orders, now, snap, thr, include_plus)
        vals = (snap["imp"], snap["clk"], snap["cost"]) if snap else None
        _fill_row(today_row, vals, W["live"])                 # 결제 매출·ROAS 모두 '오늘' 화면 카드와 같이: 결제는 지금까지, 광고비는 마지막 공개값
    if conv_mode:
        _apply_conv(today_row, None)
        cs = ad_conv_snapshot(ad, ts)
        if cs is not None:                                     # 오늘 행은 전환과 같은 기준시각의 노출·광고비로 맞춘다
            today_row["imp"], today_row["clk"], today_row["cost"] = cs["imp"], cs["clk"], cs["cost"]
            today_row["ad_cnt"], today_row["ad_rev"] = cs["cnt"], cs["amt"]
            today_row["roas"] = roas_of(cs["amt"], cs["cost"])

    cur, prev = totals_of(cur_rows), totals_of(prev_rows)
    comparable = cur["days"] > 0 and cur["days"] == prev["days"]

    def cmp(key, kind="pct"):
        return make_delta(cur[key], prev[key], kind) if comparable else None

    cards = _cards(cur["imp"] if cur["days"] else None, cur["clk"], cur["cost"] if cur["days"] else None,
                   cur["ad_rev"] if cur["days"] else None, cur["ad_cnt"], cur["store_rev"],
                   cur["roas"], cur["roas_net"], None, None, None, None)
    for c in cards:
        k = {"imp": "imp", "cost": "cost", "rev": "ad_rev", "roas": "roas"}[c["key"]]
        c["delta"] = cmp(k, "pp" if k == "roas" else "pct")
    if cur["days"]:
        cards[0]["sub"] = "일평균 %s · 클릭 %s회" % (fmt_int(round(cur["imp"] / cur["days"])), fmt_int(cur["clk"]))
        cards[1]["sub"] = "일평균 %s원" % fmt_int(round(cur["cost"] / cur["days"]))
    if conv_mode:
        rd = cur["rev_days"]
        same = rd > 0 and rd == prev["rev_days"]                   # 매출은 전환을 받아 둔 날 수가 같을 때만 직전 기간과 비교
        part = (" · %d일 집계" % rd) if rd < n else ""
        cards[2] = {"key": "rev", "label": "구매완료 전환매출", "value": cur["ad_rev"] if rd else None, "unit": "won",
                    "delta": make_delta(cur["ad_rev"], prev["ad_rev"]) if same else None,
                    "sub": ("구매 %s건 · 일평균 %s원" % (fmt_int(cur["ad_cnt"]), fmt_int(round(cur["ad_rev"] / rd))) + part) if rd else None}
        cards[3] = {"key": "roas", "label": "구매완료 ROAS", "value": cur["roas"] if rd else None, "unit": "pct",
                    "delta": make_delta(cur["roas"], prev["roas"], "pp") if same else None,
                    "sub": ("구매완료 전환매출 ÷ 광고비" + part) if rd else None}

    pstart, pend = day_start_iso(cur_days[0]), day_start_iso(today)
    return {
        "view": "days", "days": n, "date": ts, "basis": "conv" if conv_mode else "orders", "rev_days": cur["rev_days"],
        "window_label": "최근 %d일 (%s ~ %s)" % (n, cur_days[0].strftime("%m/%d"), cur_days[-1].strftime("%m/%d")),
        "compare_label": "직전 %d일" % n,
        "covered_days": cur["days"], "compare_days": prev["days"],
        "comparable": comparable,
        "cards": cards, "rows": cur_rows + [today_row], "totals": cur,
        "paths": orders_paths(orders, pstart, pend, include_plus),
    }


# ---------------------------------------------------------------- 묶어서 만들기 + 캐시
_cache = {}
_cache_lock = threading.Lock()


def compute_payload(rng, include_plus, get_connection, now=None):
    now = now or now_kst()
    ad, err = None, None
    try:
        ad = open_ad_db()
    except (sqlite3.Error, OSError) as e:
        err = type(e).__name__
    status = read_collector_status()
    payload = {"ok": True, "range": rng, "plus": bool(include_plus), "now": now.isoformat(timespec="seconds")}
    orders = None
    try:
        payload["collector"] = collector_info(now, ad, status, err)
        if ad is None:
            payload["view"] = "none"
            return payload
        orders = get_connection()
        try:
            if rng == "today":
                payload.update(build_today(now, include_plus, ad, orders))
            else:
                payload.update(build_days(now, int(rng), include_plus, ad, orders))
        except sqlite3.Error as e:
            payload["collector"] = collector_info(now, None, status, "읽는 중 오류 " + type(e).__name__)
            payload["view"] = "none"
            return payload
        payload["conv_note"] = conv_note(status, payload, rng)
        thr = payload.get("through_hour")
        if rng == "today" and payload["collector"]["level"] == "ok":
            if thr == 0 and now.hour >= LAG_WARN_HOURS:
                payload["collector"].update(level="warn", message="오늘 광고 숫자가 아직 올라오지 않았습니다. 네이버 집계가 늦어지고 있을 수 있습니다.")
            elif thr is not None and thr > 0 and now.hour - thr >= LAG_WARN_HOURS:
                payload["collector"].update(level="warn", message="네이버 광고 집계가 평소보다 늦습니다. (%d시까지만 반영됨)" % thr)
        return payload
    finally:
        if ad is not None:
            ad.close()
        if orders is not None:
            orders.close()


def conv_note(status, payload, rng):
    """구매완료 전환매출을 못 쓰고 주문 기준으로 보여 주는 경우, 이유를 사람이 읽을 문장으로. (쓰고 있으면 None)"""
    if payload.get("view") not in ("today", "days") or payload.get("basis") == "conv":
        return None
    hourly = status.get("hourly") if isinstance(status.get("hourly"), dict) else {}
    cv = hourly.get("conv") if isinstance(hourly.get("conv"), dict) else None
    head = "구매완료 전환매출(네이버 집계)을 아직 쓰지 못해 주문 기준으로 보여 드립니다. "
    if cv is None:
        return head + "수집기를 새 버전으로 갱신하면 다음 정시 45분 수집부터 네이버의 구매완료 전환매출을 받아 옵니다."
    if cv.get("ok") is False:
        why = next((str(e) for e in (hourly.get("errors") or []) if str(e).startswith("구매완료") or "전환" in str(e)), "")
        return head + "마지막 수집에서 받지 못했습니다." + ((" (" + why[:120] + ")") if why else "")
    if rng != "today":
        return head + "지난 날짜의 구매완료 전환매출을 수집 중입니다. 수집기가 매시 45분마다 채우며, 채워지는 대로 이 화면이 바뀝니다."
    return head + "오늘 숫자가 아직 저장되지 않았습니다. 다음 수집을 기다려 주세요."


def cached_payload(rng, include_plus, get_connection):
    key = (rng, bool(include_plus))
    now_t = time.time()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now_t - hit[0] < CACHE_TTL_SECONDS:
            return hit[1]
    payload = compute_payload(rng, include_plus, get_connection)
    with _cache_lock:
        _cache[key] = (now_t, payload)
        if len(_cache) > 16:
            _cache.clear()
    return payload


def register_ad_stats(app, login_required, get_connection):
    @app.route("/ads")
    @login_required
    def ads_page():
        return Response(PAGE_HTML, mimetype="text/html", headers={"Cache-Control": "no-store"})

    @app.route("/api/ads")
    @login_required
    def api_ads():
        rng = request.args.get("range", "today")
        if rng not in RANGES:
            rng = "today"
        plus = request.args.get("plus", "1") != "0"
        try:
            payload = cached_payload(rng, plus, get_connection)
        except Exception as e:  # 광고 화면 문제가 대시보드 전체로 번지지 않게
            return jsonify({"ok": False, "error": type(e).__name__}), 500, {"Cache-Control": "no-store"}
        return jsonify(payload), 200, {"Cache-Control": "no-store"}


# ---------------------------------------------------------------- 화면
PAGE_HTML = r"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>광고 지표 - 호구다</title>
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
    --bg-page: #f5f6f8; --text-primary: #222; --text-secondary: #555; --text-muted: #888; --text-faint: #999;
    --bg-card: #ffffff; --card-shadow: 0 1px 3px rgba(0,0,0,0.08); --border-light: #eee; --border-input: #e5e5e5;
    --table-header-bg: #fafafa; --nav-bg: #ffffff; --row-hover: #f5f6fb;
    --c-blue: #3b4ecb; --c-green: #03a24a; --c-orange: #e8780a; --c-gray: #8d93a8;
    --warn-bg: #fff4dd; --warn-text: #8a5a00; --bad-bg: #ffe5e5; --bad-text: #a61b1b;
  }
  [data-theme="dark"] {
    color-scheme: dark;
    --bg-page: #14141f; --text-primary: #e4e4ea; --text-secondary: #b8b8c4; --text-muted: #8a8a98; --text-faint: #8a8a98;
    --bg-card: #1e1e2e; --card-shadow: 0 1px 3px rgba(0,0,0,0.4); --border-light: #2e2e42; --border-input: #3a3a4e;
    --table-header-bg: #24243a; --nav-bg: #1e1e2e; --row-hover: #26263a;
    --c-blue: #7d8cf0; --c-green: #4ade80; --c-orange: #ffa94d; --c-gray: #8a8fa6;
    --warn-bg: #3a3014; --warn-text: #ffd479; --bad-bg: #3d1a1a; --bad-text: #ff9a9a;
  }
  * { box-sizing: border-box; }
  body { font-family: 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif; background: var(--bg-page); margin: 0; padding: 24px; color: var(--text-primary); }
  h1 { font-size: 20px; margin: 0 0 12px; }
  h2 { font-size: 15px; margin: 0 0 10px; }
  .num { font-variant-numeric: tabular-nums; }
  a:focus-visible, button:focus-visible, summary:focus-visible { outline: 2px solid var(--c-blue); outline-offset: 2px; }
  a, button { touch-action: manipulation; }

  .subnav { margin-bottom: 12px; }
  .seg a[aria-current="page"] { background: #3b4ecb; color: #fff; font-weight: 700; }
  .controls { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 10px; }
  .seg { display: inline-flex; gap: 6px; flex-wrap: wrap; }
  .seg a, .opt-toggle {
    font: inherit; text-decoration: none; padding: 7px 14px; border-radius: 8px; font-size: 13px; color: var(--text-secondary);
    background: var(--bg-card); box-shadow: var(--card-shadow); border: 1px solid transparent;
    min-height: 34px; display: inline-flex; align-items: center; justify-content: center; line-height: 1.25;
    transition: background-color 160ms cubic-bezier(0.23, 1, 0.32, 1), color 160ms cubic-bezier(0.23, 1, 0.32, 1), transform 160ms cubic-bezier(0.23, 1, 0.32, 1);
  }
  .seg a.active { background: #3b4ecb; color: #fff; font-weight: 700; }
  .opt-toggle[hidden] { display: none; }
  .opt-toggle { margin-left: auto; font-size: 12px; font-family: inherit; display: inline-flex; align-items: center; gap: 6px; cursor: pointer; }
  .opt-toggle .box { width: 14px; height: 14px; border-radius: 4px; border: 1.5px solid var(--text-faint); display: inline-flex; align-items: center; justify-content: center; font-size: 11px; line-height: 1; color: #fff; }
  .opt-toggle[aria-pressed="true"] .box { background: #3b4ecb; border-color: #3b4ecb; }
  .seg a:active, .opt-toggle:active { transform: scale(0.97); }
  @media (hover: hover) and (pointer: fine) { .seg a:not(.active):hover, .opt-toggle:hover { background: var(--row-hover); } }
  @media (pointer: coarse) { .seg a, .opt-toggle { min-height: 40px; } }

  .status-line { font-size: 12px; color: var(--text-muted); margin-bottom: 14px; display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--text-faint); flex-shrink: 0; }
  .dot.ok { background: #03c75a; } .dot.warn { background: #f5a300; } .dot.bad { background: #e5484d; }
  .banner { border-radius: 10px; padding: 10px 14px; font-size: 13px; line-height: 1.5; margin-bottom: 14px; }
  .banner.warn { background: var(--warn-bg); color: var(--warn-text); }
  .banner.bad { background: var(--bad-bg); color: var(--bad-text); }
  .banner[hidden] { display: none; }

  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 18px; }
  .card { background: var(--bg-card); border-radius: 12px; padding: 14px 16px; box-shadow: var(--card-shadow); min-width: 0; }
  .card-label { font-size: 12px; color: var(--text-muted); margin-bottom: 6px; }
  .card-value { font-size: 24px; font-weight: 700; line-height: 1.2; overflow-wrap: anywhere; }
  .card-value .unit { font-size: 13px; font-weight: 600; margin-left: 2px; color: var(--text-secondary); }
  .card.k-imp .card-value { color: var(--c-blue); }
  .card.k-cost .card-value { color: var(--c-orange); }
  .card.k-rev .card-value, .card.k-roas .card-value { color: var(--c-green); }
  .card-sub { font-size: 11px; color: var(--text-faint); margin-top: 6px; line-height: 1.4; }
  .change-badge { display: inline-block; padding: 2px 8px; border-radius: 6px; font-size: 11px; font-weight: 700; line-height: 1.4; margin-top: 8px; }
  .change-badge .vs { font-weight: 500; opacity: 0.85; margin-right: 4px; }
  .change-badge.up { background: #ffe1e1; color: #d92b2b; }
  .change-badge.down { background: #e1ecff; color: #2b5cd9; }
  .change-badge.flat { background: var(--table-header-bg); color: var(--text-faint); }
  [data-theme="dark"] .change-badge.up { background: rgba(217,43,43,0.18); color: #ff6b6b; }
  [data-theme="dark"] .change-badge.down { background: rgba(43,92,217,0.2); color: #6b9bff; }

  .section { margin-bottom: 18px; }
  .chart-card { background: var(--bg-card); border-radius: 12px; padding: 14px 14px 10px; box-shadow: var(--card-shadow); }
  .chart-wrap { position: relative; height: 270px; }
  .chart-note { font-size: 11px; color: var(--text-faint); margin-top: 6px; }
  .empty { background: var(--bg-card); border-radius: 12px; padding: 28px 18px; text-align: center; color: var(--text-muted); font-size: 14px; box-shadow: var(--card-shadow); margin-bottom: 18px; line-height: 1.6; }

  table { width: 100%; border-collapse: collapse; background: var(--bg-card); border-radius: 12px; overflow: hidden; box-shadow: var(--card-shadow); }
  th, td { padding: 9px 12px; text-align: right; border-bottom: 1px solid var(--border-light); font-size: 13px; white-space: nowrap; }
  th:first-child, td:first-child { text-align: left; white-space: normal; }
  th { background: var(--table-header-bg); color: var(--text-secondary); font-weight: 600; }
  tbody th { background: transparent; font-weight: 400; color: var(--text-primary); }
  td:first-child { color: var(--text-primary); }
  tr.partial th[scope="row"] { color: var(--text-muted); }
  th, td { vertical-align: middle; }
  tr:last-child td { border-bottom: none; }
  tr.partial td { color: var(--text-muted); }
  .table-scroll { overflow-x: auto; -webkit-overflow-scrolling: touch; border-radius: 12px; box-shadow: var(--card-shadow); }
  .table-scroll table { box-shadow: none; border-radius: 0; }
  .tag { display: block; width: fit-content; white-space: nowrap; font-size: 11px; font-weight: 500; padding: 1px 6px; border-radius: 5px; background: var(--table-header-bg); color: var(--text-muted); margin-top: 3px; }

  details.about { background: var(--bg-card); border-radius: 12px; padding: 12px 16px; box-shadow: var(--card-shadow); margin-bottom: 18px; font-size: 13px; line-height: 1.65; color: var(--text-secondary); }
  details.about summary { cursor: pointer; font-weight: 700; color: var(--text-primary); }
  details.about ul { margin: 8px 0 12px; padding-left: 18px; }
  details.about li { margin-bottom: 4px; }

  .top-tab-bar { position: sticky; top: 0; z-index: 950; display: flex; background: var(--nav-bg); border-bottom: 1px solid var(--border-light);
    box-shadow: 0 2px 10px rgba(0,0,0,0.08); padding: calc(6px + env(safe-area-inset-top, 0px)) 4px 6px 4px; margin: -24px -24px 20px -24px; }
  [data-theme="dark"] .top-tab-bar { box-shadow: 0 2px 10px rgba(0,0,0,0.35); }
  .top-tab-bar a { flex: 1; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 2px; padding: 6px 2px; margin: 0 2px;
    border-radius: 10px; text-decoration: none; color: var(--text-muted); font-size: 11px; font-weight: 600; }
  .top-tab-bar a .tab-icon { font-size: 18px; line-height: 1; }
  .top-tab-bar a.active { color: #03c75a; background: rgba(3,199,90,0.1); }
  [data-theme="dark"] .top-tab-bar a.active { color: #4ade80; background: rgba(3,199,90,0.18); }

  .theme-toggle-wrap { position: fixed; left: 16px; bottom: 16px; z-index: 900; }
  .theme-toggle { display: inline-flex; align-items: center; width: 56px; height: 30px; border-radius: 999px; background: var(--bg-card); box-shadow: var(--card-shadow);
    border: 1px solid var(--border-input); cursor: pointer; padding: 3px; }
  .theme-toggle-knob { width: 22px; height: 22px; border-radius: 50%; background: #3b4ecb; display: flex; align-items: center; justify-content: center; color: white; font-size: 12px;
    transition: transform 0.2s ease; transform: translateX(0); }
  [data-theme="dark"] .theme-toggle-knob { transform: translateX(26px); background: #5b6ee8; }

  @media (max-width: 640px) {
    body { padding: 12px; }
    .top-tab-bar { margin: -12px -12px 16px -12px; }
    .cards { gap: 10px; }
    .card { padding: 12px 12px; }
    .card-value { font-size: 20px; }
    .chart-wrap { height: 230px; }
    .seg a, .opt-toggle { padding: 6px 10px; font-size: 12px; }
    th, td { padding: 8px 6px; font-size: 12px; }
    th:not(:first-child), td:not(:first-child) { white-space: nowrap; }
  }
  @media (prefers-reduced-motion: reduce) { .seg a, .opt-toggle, .theme-toggle-knob { transition: none; } .seg a:active, .opt-toggle:active { transform: none; } }
</style>
</head>
<body>
  <div class="top-tab-bar">
    <a href="/today"><span class="tab-icon" aria-hidden="true">🏠</span>오늘 기준</a>
    <a href="/recent"><span class="tab-icon" aria-hidden="true">⏱️</span>최근 30분</a>
    <a href="/summary"><span class="tab-icon" aria-hidden="true">📈</span>요약</a>
    <a href="/sales-stats"><span class="tab-icon" aria-hidden="true">📊</span>판매량 통계</a>
    <a href="/ads" class="active" aria-current="page"><span class="tab-icon" aria-hidden="true">📣</span>광고·순위</a>
  </div>

  <h1>광고 지표</h1>
  <nav class="seg subnav" aria-label="광고와 순위 화면 전환">
    <a href="/ads" aria-current="page">광고 지표</a>
    <a href="/rank">키워드 순위</a>
  </nav>

  <div class="controls">
    <nav class="seg" id="rangeNav" aria-label="기간 선택">
      <a href="?range=today" data-range="today">오늘</a>
      <a href="?range=7" data-range="7">최근 7일</a>
      <a href="?range=14" data-range="14">최근 14일</a>
      <a href="?range=30" data-range="30">최근 30일</a>
    </nav>
    <button type="button" class="opt-toggle" id="plusToggle" aria-pressed="true" title="네이버 플러스스토어 앱 검색결과의 광고 유입 주문을 '주문 기준' 계산에 넣을지 선택 (네이버 구매완료 전환매출에는 영향 없음)">
      <span class="box" aria-hidden="true">✓</span>플러스스토어 검색광고 포함
    </button>
  </div>

  <div class="status-line" id="statusLine" aria-live="polite"><span class="dot"></span><span>불러오는 중…</span></div>
  <div class="banner" id="banner" role="status" hidden></div>
  <div class="banner warn" id="convBanner" role="status" hidden></div>

  <div class="cards" id="cards" aria-label="핵심 숫자"></div>

  <div id="emptyBox" class="empty" hidden></div>

  <div id="chartArea">
    <div class="section"><h2 id="t1"></h2><div class="chart-card"><div class="chart-wrap"><canvas id="c1" role="img" aria-label="노출수 그래프"></canvas></div><div class="chart-note" id="n1"></div></div></div>
    <div class="section"><h2 id="t2"></h2><div class="chart-card"><div class="chart-wrap"><canvas id="c2" role="img" aria-label="광고비 그래프"></canvas></div><div class="chart-note" id="n2"></div></div></div>
    <div class="section"><h2 id="t3"></h2><div class="chart-card"><div class="chart-wrap"><canvas id="c3" role="img" aria-label="ROAS 그래프"></canvas></div><div class="chart-note" id="n3"></div></div></div>
  </div>

  <div class="section" id="tableSection" hidden>
    <h2>일별 숫자</h2>
    <div class="table-scroll"><table id="dayTable"></table></div>
  </div>

  <details class="about" id="about">
    <summary>숫자는 이렇게 계산했습니다</summary>
    <ul>
      <li data-b="conv"><b>구매완료 전환매출</b>: 네이버 검색광고가 집계한 '구매완료 전환매출액'입니다. 네이버 광고관리 화면에 나오는 같은 이름의 숫자이고, 광고를 누른 뒤 구매완료로 이어진 결제금액만 들어갑니다(장바구니 같은 다른 전환은 제외). 플러스스토어 캠페인도 네이버가 집계한 그대로 들어갑니다.</li>
      <li data-b="conv"><b>구매완료 ROAS</b> = 구매완료 전환매출 ÷ 광고비 × 100. 네이버가 같은 시각에 집계한 두 숫자로만 계산하므로 네이버 광고관리 화면과 같은 방식입니다.</li>
      <li data-b="conv"><b>시각 기준</b>: 네이버는 구매완료 전환을 노출·클릭·광고비보다 2~3시간 더 늦게 반영합니다. 그래서 하루 중에는 ROAS가 낮게 보이다가 시간이 지나며 올라갈 수 있고, 어제·그제 숫자도 며칠에 걸쳐 조금씩 늘 수 있습니다(수집기가 최근 3일은 매일 다시 받아 바로잡습니다). 카드 아래 작은 글씨에 집계 시각이 적혀 있습니다.</li>
      <li data-b="conv"><b>주문 기준(참고)</b>: 대시보드 주문에서 유입경로가 광고인 결제금액입니다. 결제일시로 세는 실시간 값이라 네이버 집계와 다를 수 있습니다. 아래 표는 주문 기준 계산에 어떤 경로가 반영됐는지입니다.</li>
      <li data-b="orders"><b>ROAS</b> = 광고 유입 결제금액 ÷ 광고비 × 100. 결제완료 주문(결제일시 기준, 대시보드의 '총매출'과 같은 금액)만 쓰며, 네이버 광고관리 화면의 ROAS(전환매출 기준)와 다를 수 있습니다. 구매완료 전환매출을 받기 시작하면 그 값으로 바뀝니다.</li>
      <li data-b="orders"><b>광고 유입</b>: 주문의 유입경로가 '광고&gt;…'(쇼핑검색광고·검색광고)이거나 '네이버플러스스토어검색&gt;광고'인 주문. 아래 표에서 어떤 경로가 반영됐는지 확인할 수 있습니다. 디스플레이 광고(DA)는 광고비를 모으지 않아 제외했습니다.</li>
      <li data-b="orders"><b>시각 기준</b>: 네이버는 광고 숫자를 1~2시간 늦게 공개하지만 주문은 실시간입니다. 그래서 '오늘'의 광고 유입 결제 매출과 ROAS의 결제금액은 모두 지금까지의 결제이고, 노출수·광고비는 네이버가 마지막으로 공개한 값입니다. 공개 이후에 쓴 광고비는 아직 빠져 있어 ROAS가 실제보다 조금 높게 보일 수 있으며 다음 공개 때 바로잡힙니다. (카드 아래 작은 글씨에 기준 시각이 적혀 있습니다.)</li>
      <li data-b="orders"><b>취소·반품 제외</b> 값은 현재 취소·반품 처리된 주문을 뺀 참고용입니다. 취소는 나중에 생기므로 최근 날짜일수록 시간이 지나며 조금 내려갈 수 있습니다.</li>
      <li>광고 숫자는 광고 수집기가 매시 45분에 모아 둔 값이고, 이 화면은 읽기만 합니다. 광고 등록·수정은 하지 않습니다.</li>
    </ul>
    <div class="table-scroll" id="pathsWrap" hidden><table id="pathTable"></table></div>
    <div class="chart-note" id="gapNote"></div>
  </details>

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
      knob.innerHTML = document.documentElement.getAttribute('data-theme') === 'dark' ? '&#9789;' : '&#9728;';
      btn.addEventListener('click', function () {
        const next = document.documentElement.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
        localStorage.setItem('theme', next);
        document.documentElement.setAttribute('data-theme', next);
        location.reload();   // 차트 색은 만들 때 정해지므로 새 테마로 다시 그림
      });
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
  (function () {
    'use strict';
    var params = new URLSearchParams(location.search);
    var RANGE = ['today', '7', '14', '30'].indexOf(params.get('range')) >= 0 ? params.get('range') : 'today';
    var PLUS = params.get('plus') !== '0';
    var REDUCED = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    var charts = {};
    var lastLoad = 0;
    var firstDraw = true;

    function $(id) { return document.getElementById(id); }
    function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'})[c]; }); }
    function fmtInt(n) { return (n == null) ? '-' : Math.round(n).toLocaleString('ko-KR'); }
    function dash(v, f) { return (v == null) ? '-' : f(v); }
    function colors() {
      var dark = document.documentElement.getAttribute('data-theme') === 'dark';
      var cs = getComputedStyle(document.documentElement);
      function v(n) { return cs.getPropertyValue(n).trim(); }
      return { tick: dark ? '#b8b8c4' : '#666666', grid: dark ? 'rgba(255,255,255,0.1)' : 'rgba(0,0,0,0.08)', legend: dark ? '#e4e4ea' : '#333333',
               blue: v('--c-blue'), green: v('--c-green'), orange: v('--c-orange'), gray: v('--c-gray') };
    }
    function compact(n) {
      var a = Math.abs(n);
      if (a >= 100000000) return (n / 100000000).toFixed(1).replace(/\.0$/, '') + '억';
      if (a >= 10000) return (n / 10000).toFixed(a >= 100000 ? 0 : 1).replace(/\.0$/, '') + '만';
      if (a >= 1000) return (n / 1000).toFixed(1).replace(/\.0$/, '') + '천';
      return String(Math.round(n));
    }
    function withAlpha(hex, a) {
      var m = /^#([0-9a-f]{6})$/i.exec(hex);
      if (!m) return hex;
      var n = parseInt(m[1], 16);
      return 'rgba(' + (n >> 16) + ',' + ((n >> 8) & 255) + ',' + (n & 255) + ',' + a + ')';
    }

    // ---- 주소·옵션
    function hrefFor(range) { var p = new URLSearchParams(); p.set('range', range); if (!PLUS) p.set('plus', '0'); return '?' + p.toString(); }
    function setupControls() {
      Array.prototype.forEach.call(document.querySelectorAll('#rangeNav a'), function (a) {
        var r = a.getAttribute('data-range');
        a.setAttribute('href', hrefFor(r));
        if (r === RANGE) { a.classList.add('active'); a.setAttribute('aria-current', 'page'); }
      });
      var t = $('plusToggle');
      t.setAttribute('aria-pressed', PLUS ? 'true' : 'false');
      t.querySelector('.box').textContent = PLUS ? '✓' : '';
      t.addEventListener('click', function () {
        var p = new URLSearchParams(); p.set('range', RANGE); if (PLUS) p.set('plus', '0');
        location.href = '?' + p.toString();
      });
    }

    // ---- 상태 줄 / 배너
    function renderStatus(d) {
      var c = d.collector || {};
      var level = c.level || 'ok';
      var parts = [];
      if (d.view === 'today' && d.through_hour > 0) parts.push(d.through_hour + '시까지 반영 (네이버 집계 기준' + (d.comp_label ? ' ' + d.comp_label : '') + ')');
      if (d.view === 'today' && d.basis === 'conv' && d.conv && d.conv.comp_label) parts.push('구매완료 전환 ' + d.conv.comp_label + ' 집계');
      else if (d.view === 'today') parts.push('오늘 광고 숫자 대기 중');
      else if (d.view === 'days') parts.push(d.window_label);
      else parts.push('광고 데이터 없음');
      if (c.last_at) parts.push('수집 ' + c.last_at.slice(5));
      $('statusLine').innerHTML = '<span class="dot ' + esc(level) + '" aria-hidden="true"></span><span>' + esc(parts.join(' · ') || '광고 데이터') + '</span>';
      var b = $('banner');
      if (c.message && level !== 'ok') { b.className = 'banner ' + (level === 'bad' ? 'bad' : 'warn'); b.textContent = c.message; b.hidden = false; }
      else { b.hidden = true; b.textContent = ''; }
    }

    // ---- 카드
    function cardValue(c) {
      if (c.value == null) return '-';
      if (c.unit === 'won') return fmtInt(c.value) + '<span class="unit">원</span>';
      if (c.unit === 'pct') return fmtInt(c.value) + '<span class="unit">%</span>';
      return fmtInt(c.value);
    }
    function renderCards(d) {
      var vs = d.compare_label ? d.compare_label.replace(/\(.*\)/, '') : '';
      $('cards').innerHTML = (d.cards || []).map(function (c) {
        var delta = c.delta ? '<div class="change-badge ' + esc(c.delta.dir) + '"><span class="vs">' + esc(vs) + ' 대비</span>' + esc(c.delta.text) + '</div>' : '';
        return '<div class="card k-' + esc(c.key) + '"><div class="card-label">' + esc(c.label) + '</div><div class="card-value num">' + cardValue(c) + '</div>' +
          (c.sub ? '<div class="card-sub num">' + esc(c.sub) + '</div>' : '') + delta + '</div>';
      }).join('');
    }

    // ---- 그래프 공통
    function baseOptions(kind) {
      var col = colors();
      var yfmt = function (v) { return kind.left === 'pct' ? v + '%' : compact(v); };
      var scales = {
        x: { ticks: { color: col.tick, maxRotation: 0, autoSkip: true }, grid: { color: col.grid } },
        y: { beginAtZero: true, position: 'left', ticks: { color: col.tick, callback: yfmt }, grid: { color: col.grid } }
      };
      if (kind.right) {
        scales.y1 = { beginAtZero: true, position: 'right', ticks: { color: col.tick, callback: function (v) { return kind.right === 'pct' ? v + '%' : compact(v); } }, grid: { drawOnChartArea: false } };
      }
      return {
        responsive: true, maintainAspectRatio: false, animation: (REDUCED || !firstDraw) ? false : { duration: 300 },
        interaction: { mode: 'index', intersect: false },
        scales: scales,
        plugins: {
          legend: { position: 'top', labels: { color: col.legend, boxWidth: 14 } },
          tooltip: { filter: function (c) { return c.raw !== null && c.raw !== undefined; },
            callbacks: { label: function (c) {
              var u = c.dataset.unit === 'won' ? '원' : (c.dataset.unit === 'pct' ? '%' : '');
              return c.dataset.label + ': ' + fmtInt(c.parsed.y) + u; } } }
        }
      };
    }
    function drawChart(id, labels, datasets, kind) {
      if (typeof Chart === 'undefined') return false;
      if (charts[id]) { charts[id].destroy(); delete charts[id]; }
      charts[id] = new Chart($(id), { type: 'bar', data: { labels: labels, datasets: datasets }, options: baseOptions(kind) });
      return true;
    }
    function bar(label, data, color, unit, axis) { return { type: 'bar', label: label, data: data, backgroundColor: color, borderRadius: 3, unit: unit, yAxisID: axis || 'y', order: 3 }; }
    function line(label, data, color, unit, axis, dashed) {
      return { type: 'line', label: label, data: data, borderColor: color, backgroundColor: 'transparent', borderWidth: 2, pointRadius: dashed ? 0 : 2,
               tension: 0, spanGaps: false, borderDash: dashed ? [6, 4] : [], unit: unit, yAxisID: axis || 'y', order: dashed ? 2 : 1 };
    }
    function pad(arr, n) { var o = (arr || []).slice(); while (o.length < n) o.push(null); return o; }
    function note(id, t) { $(id).textContent = t || ''; }
    function applyBasis(d) {
      var conv = d.basis === 'conv';
      Array.prototype.forEach.call(document.querySelectorAll('#about li[data-b]'), function (li) { li.hidden = li.getAttribute('data-b') !== (conv ? 'conv' : 'orders'); });
      $('plusToggle').hidden = conv;      // 구매완료 전환매출은 네이버 집계라 플러스스토어 포함 여부와 무관
      var cb = $('convBanner');
      if (d.conv_note) { cb.textContent = d.conv_note; cb.hidden = false; } else { cb.hidden = true; cb.textContent = ''; }
    }
    function label(cid, tid, nid) { $(cid).setAttribute('aria-label', $(tid).textContent + '. ' + $(nid).textContent); }

    // ---- 오늘
    function renderToday(d) {
      var col = colors(), t = d.today, y = d.yesterday, thr = d.through_hour;
      var labels = []; for (var h = 0; h < 24; h++) labels.push(h + '시');
      $('t1').textContent = '시간대별 광고 노출수';
      $('t2').textContent = '시간대별 광고비 소진액';
      var cv = d.basis === 'conv', cvChart = cv && d.conv && d.conv.chart;
      $('t3').textContent = cvChart ? '시간대별 구매완료 전환매출 · 누적 구매완료 ROAS' : (cv ? '시간대별 광고 유입 결제 매출(주문 기준) · 누적 ROAS(주문 기준)' : '시간대별 광고 유입 결제 매출 · 누적 ROAS');
      var yes = d.yesterday_has_ad;
      var ds1 = [bar('시간대별 노출수', pad(t.imp, 24), withAlpha(col.blue, 0.75), 'count'), line('오늘 누적', pad(t.cum_imp, 24), col.blue, 'count', 'y1')];
      var ds2 = [bar('시간대별 광고비', pad(t.cost, 24), withAlpha(col.orange, 0.8), 'won'), line('오늘 누적', pad(t.cum_cost, 24), col.orange, 'won', 'y1')];
      var ds3 = cvChart ? [bar('시간대별 구매완료 전환매출', pad(t.conv_rev, 24), withAlpha(col.green, 0.7), 'won'), line('오늘 누적 구매완료 ROAS', pad(t.cum_conv_roas, 24), col.green, 'pct', 'y1')]
                        : [bar('시간대별 결제 매출', pad(t.ad_rev, 24), withAlpha(col.green, 0.7), 'won'), line('오늘 누적 ROAS', pad(t.cum_roas, 24), col.green, 'pct', 'y1')];
      if (yes) {
        ds1.push(line('어제 누적', y.cum_imp, col.gray, 'count', 'y1', true));
        ds2.push(line('어제 누적', y.cum_cost, col.gray, 'won', 'y1', true));
        var yroas = cvChart ? y.cum_conv_roas : y.cum_roas;
        if (yroas) ds3.push(line('어제 누적 ROAS', yroas, col.gray, 'pct', 'y1', true));
      }
      var ok = drawChart('c1', labels, ds1, { left: 'count', right: 'count' }) &&
               drawChart('c2', labels, ds2, { left: 'won', right: 'won' }) &&
               drawChart('c3', labels, ds3, { left: 'won', right: 'pct' });
      if (!ok) showEmpty('그래프 라이브러리를 불러오지 못했습니다. 인터넷 연결을 확인하고 새로고침해 주세요.');
      var base = '막대 = 그 시간에 쌓인 값, 실선 = 오늘 누적' + (yes ? ', 점선 = 어제 누적' : '');
      note('n1', base + '. 오늘은 ' + thr + '시까지만 표시됩니다.');
      note('n2', base + '. 광고비는 네이버 광고관리의 총비용과 같은 값입니다.');
      if (cvChart) {
        note('n3', '누적 구매완료 ROAS = 0시부터 그 시각까지의 구매완료 전환매출 ÷ 광고비 (네이버 집계). 구매완료 전환은 광고비보다 2~3시간 늦게 반영되므로 최근 시간대 막대는 나중에 올라갈 수 있고, 그래서 누적 ROAS도 시간이 지나며 올라갑니다.' + (yes && y.cum_conv_roas ? '' : ' (어제 시간대별 전환 숫자가 없어 비교선은 생략)'));
      } else if (cv) {
        note('n3', '구매완료 전환의 시간대별 숫자를 아직 받지 못해 이 그래프만 주문 기준(결제일시)으로 그렸습니다. 위쪽 카드는 네이버 구매완료 전환매출입니다.');
      } else {
        note('n3', '누적 ROAS = 0시부터 그 시각까지의 광고 유입 결제 매출 ÷ 광고비. 이른 시간에는 광고비가 적어 크게 흔들릴 수 있습니다. 이 그래프는 광고 숫자가 공개된 ' + thr + '시까지만 그리고, 위쪽 카드의 결제 매출·ROAS는 지금까지의 결제 기준입니다(광고비는 네이버가 마지막으로 공개한 값).' + (yes ? '' : ' (어제 시간대별 광고 숫자가 없어 비교선은 생략)'));
      }
      label('c1', 't1', 'n1'); label('c2', 't2', 'n2'); label('c3', 't3', 'n3');
      $('tableSection').hidden = true;
    }

    // ---- 최근 N일
    function wd(iso) { var p = iso.split('-'); return '일월화수목금토'.charAt(new Date(+p[0], +p[1] - 1, +p[2]).getDay()); }
    function renderDays(d) {
      var col = colors(), rows = d.rows;
      var labels = rows.map(function (r) { return r.date.slice(5).replace('-', '/') + (d.days <= 14 ? '(' + wd(r.date) + ')' : '') + (r.partial ? ' 오늘' : ''); });
      function series(key) { return rows.map(function (r) { return r[key]; }); }
      function shade(base) { return rows.map(function (r) { return r.partial ? withAlpha(base, 0.35) : withAlpha(base, 0.8); }); }
      $('t1').textContent = '일별 광고 노출수';
      var cv = d.basis === 'conv';
      $('t2').textContent = cv ? '일별 광고비 소진액 · 구매완료 전환매출' : '일별 광고비 소진액 · 광고 유입 결제 매출';
      $('t3').textContent = cv ? '일별 구매완료 ROAS' : '일별 ROAS';
      var ok = drawChart('c1', labels, [bar('노출수', series('imp'), shade(col.blue), 'count')], { left: 'count' }) &&
               drawChart('c2', labels, [bar('광고비', series('cost'), shade(col.orange), 'won'), bar(cv ? '구매완료 전환매출' : '광고 유입 결제 매출', rows.map(function (r) { return r.imp == null ? null : r.ad_rev; }), shade(col.green), 'won')], { left: 'won' }) &&
               drawChart('c3', labels, cv ? [line('구매완료 ROAS', series('roas'), col.green, 'pct'), line('주문 기준 ROAS (참고)', series('ord_roas'), col.gray, 'pct', 'y', true)]
                                         : [line('ROAS', series('roas'), col.green, 'pct'), line('ROAS (취소·반품 제외)', series('roas_net'), col.gray, 'pct', 'y', true)], { left: 'pct' });
      if (!ok) showEmpty('그래프 라이브러리를 불러오지 못했습니다. 인터넷 연결을 확인하고 새로고침해 주세요.');
      var cov = d.covered_days < d.days ? ' 광고 숫자가 모인 날(' + d.covered_days + '일)만 합산했습니다.' : '';
      note('n1', '오른쪽 끝 연한 막대는 오늘(' + (rows[rows.length - 1].through_hour || 0) + '시까지)입니다.' + cov);
      if (cv) {
        note('n2', '광고비와 네이버가 집계한 구매완료 전환매출을 나란히 비교합니다.' + (d.rev_days < d.days ? ' 구매완료 전환 숫자를 받아 둔 날(' + d.rev_days + '일)만 막대·합계에 들어갑니다.' : ''));
        note('n3', '구매완료 ROAS = 구매완료 전환매출 ÷ 광고비 × 100. 점선은 주문 기준(참고)입니다. 구매완료 전환은 늦게 반영되므로 오늘·어제 값은 나중에 올라갈 수 있습니다.');
      } else {
        note('n2', '광고비와 광고 유입 결제 매출을 나란히 비교합니다.');
        note('n3', 'ROAS = 광고 유입 결제금액 ÷ 광고비 × 100. 점선은 취소·반품을 뺀 값입니다.');
      }
      // 표
      var head = cv ? '<tr><th scope="col">날짜</th><th scope="col">노출수</th><th scope="col">광고비</th><th scope="col">구매완료 전환매출</th><th scope="col">구매완료 ROAS</th><th scope="col">구매 건수</th><th scope="col">클릭수</th><th scope="col">주문 기준 광고 매출(참고)</th></tr>'
                    : '<tr><th scope="col">날짜</th><th scope="col">노출수</th><th scope="col">광고비</th><th scope="col">광고 유입 결제 매출</th><th scope="col">ROAS</th><th scope="col">클릭수</th><th scope="col">전체 결제 매출</th></tr>';
      var body = rows.slice().reverse().map(function (r) {
        var label = r.date.slice(5).replace('-', '/') + '(' + wd(r.date) + ')' + (r.partial ? '<span class="tag">오늘 ' + (r.through_hour || 0) + '시까지</span>' : '');
        if (cv) {
          return '<tr class="' + (r.partial ? 'partial' : '') + '"><th scope="row">' + label + '</th><td class="num">' + fmtInt(r.imp) + '</td><td class="num">' + dash(r.cost, function (v) { return fmtInt(v) + '원'; }) +
            '</td><td class="num">' + (r.imp == null ? '-' : dash(r.ad_rev, function (v) { return fmtInt(v) + '원'; })) + '</td><td class="num"><b>' + dash(r.roas, function (v) { return fmtInt(v) + '%'; }) + '</b></td><td class="num">' + (r.imp == null ? '-' : fmtInt(r.ad_cnt)) +
            '</td><td class="num">' + fmtInt(r.clk) + '</td><td class="num">' + (r.imp == null ? '-' : fmtInt(r.ord_rev) + '원') + '</td></tr>';
        }
        return '<tr class="' + (r.partial ? 'partial' : '') + '"><th scope="row">' + label + '</th><td class="num">' + fmtInt(r.imp) + '</td><td class="num">' + dash(r.cost, function (v) { return fmtInt(v) + '원'; }) +
          '</td><td class="num">' + (r.imp == null ? '-' : fmtInt(r.ad_rev) + '원') + '</td><td class="num"><b>' + dash(r.roas, function (v) { return fmtInt(v) + '%'; }) + '</b></td><td class="num">' + fmtInt(r.clk) + '</td><td class="num">' + fmtInt(r.store_rev) + '원</td></tr>';
      }).join('');
      label('c1', 't1', 'n1'); label('c2', 't2', 'n2'); label('c3', 't3', 'n3');
      $('dayTable').innerHTML = '<thead>' + head + '</thead><tbody>' + body + '</tbody>';
      $('tableSection').hidden = false;
    }

    function renderPaths(d) {
      var list = d.paths || [];
      var w = $('pathsWrap');
      if (!list.length) { w.hidden = true; $('pathTable').innerHTML = ''; return; }
      var head = '<tr><th scope="col">유입경로 (' + esc(d.window_label || '') + ')</th><th scope="col">결제 건수</th><th scope="col">결제 금액</th><th scope="col">' + (d.basis === 'conv' ? '주문 기준(참고) 반영' : 'ROAS 반영') + '</th></tr>';
      var body = list.map(function (p) {
        var st = p.kind === 'included' ? '반영' : (p.kind === 'display' ? '제외 (디스플레이 광고)' : '제외');
        return '<tr><td>' + esc(p.path || '(알 수 없음)') + '</td><td class="num">' + fmtInt(p.count) + '</td><td class="num">' + fmtInt(p.amount) + '원</td><td>' + esc(st) + '</td></tr>';
      }).join('');
      $('pathTable').innerHTML = '<thead>' + head + '</thead><tbody>' + body + '</tbody>';
      w.hidden = false;
      $('gapNote').textContent = d.hourly_sum_gap ? ('참고: 시간대별 합계가 네이버 누적 노출수보다 ' + fmtInt(Math.abs(d.hourly_sum_gap)) + ' 적습니다. 다음 수집에서 보정됩니다.') : '';
    }

    function showEmpty(msg) {
      var e = $('emptyBox');
      e.textContent = msg;
      e.hidden = false;
      $('chartArea').hidden = true;
      $('tableSection').hidden = true;
    }
    function hideEmpty() { $('emptyBox').hidden = true; $('chartArea').hidden = false; }

    function render(d) {
      if (!d || d.ok === false) {
        $('statusLine').innerHTML = '<span class="dot bad" aria-hidden="true"></span><span>광고 화면을 불러오지 못했습니다. 잠시 뒤 다시 시도합니다…</span>';
        return;
      }
      renderStatus(d);
      applyBasis(d);
      var c = d.collector || {};
      // 수집기 쪽 문제(데이터 없음·읽기 오류·아직 비어 있음)는 안내 상자 하나로만 보여 줌 (배너와 중복 방지)
      if (d.view === 'none' || c.state === 'empty') {
        $('banner').hidden = true;
        $('cards').innerHTML = '';
        showEmpty(c.message || '광고 데이터가 없습니다.');
        return;
      }
      hideEmpty();
      renderCards(d);
      renderPaths(d);
      if (d.view === 'today') {
        if (d.through_hour === 0) { showEmpty('오늘 광고 숫자가 아직 공개되지 않았습니다. 네이버가 1시 이후부터 올려 줍니다. (어제 숫자는 최근 7일 보기에서 볼 수 있습니다)'); return; }
        renderToday(d);
      } else {
        if (!d.covered_days) { showEmpty('선택한 기간에 모인 광고 숫자가 없습니다. 수집이 시작된 날부터 표시됩니다.'); return; }
        renderDays(d);
      }
      firstDraw = false;
    }

    function load() {
      lastLoad = Date.now();
      var url = '/api/ads?range=' + encodeURIComponent(RANGE) + (PLUS ? '' : '&plus=0');
      fetch(url, { credentials: 'same-origin', cache: 'no-store' }).then(function (r) {
        if (r.status === 401 || r.redirected) { location.href = '/login?next=/ads'; return null; }
        return r.json();
      }).then(function (d) { if (d) render(d); }).catch(function () { render(null); });
    }

    setupControls();
    load();
    setInterval(function () { if (document.visibilityState === 'visible') load(); }, 120000);
    document.addEventListener('visibilitychange', function () { if (document.visibilityState === 'visible' && Date.now() - lastLoad > 60000) load(); });
  })();
  </script>
</body>
</html>
"""
