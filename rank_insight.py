# -*- coding: utf-8 -*-
"""
오늘·최근 30분 화면에 순위를 붙이기 위한 연결 모듈 (읽기 전용)

- '매출 큰 상품'을 최근 7일 결제금액(취소·반품 제외) 상위 10개 상품으로 정합니다.
  (오늘 하루만 보면 새벽엔 주문이 적어 순서가 들쭉날쭉해서, 언제 봐도 안정적인 7일 기준을 씁니다.)
- 순위 쪽 상품번호와 주문 쪽 상품번호(product_orders.product_id)가 같아서 그대로 이어 붙입니다.
- 순위 기록(rank_data.db)과 주문 기록(orders.db)은 읽기만 합니다. 아무것도 쓰거나 바꾸지 않습니다.
- 순위 수집 설정이 없거나 읽을 수 없으면 조용히 빠지고, 대시보드의 다른 부분에는 영향을 주지 않습니다.
  (호출하는 쪽에서도 예외를 잡아 None으로 처리합니다.)

돌려주는 값(build_panel):
    show        화면에 보여줄지 (순위 기록이 아직 없으면 False)
    state/level/message  수집 상태 (rank_stats.collector_info 와 같은 뜻)
    as_of_label '12/18 13시' 같은 기준 시각
    alerts_on   False면 경보를 내지 않음(수집이 멈춘 경우 등)
    items       매출 큰 상품 목록 (대표 키워드의 현재 순위와 어제 대비 포함)
    alerts      순위 경보 (10위 안에 있다가 밖으로, 또는 30위 안쪽에서 5계단 이상 하락)
    badges      추적 중인 모든 상품번호 → 대표 키워드 순위 (최근 결제 건 표시용)
"""
import re
import sqlite3
import threading
import time
from datetime import timedelta

import rank_stats

WATCH_DAYS = 7              # 매출 큰 상품을 고르는 기간(일, 오늘 포함)
WATCH_N = 10                # 몇 개 상품을 볼지
TOP_LINE = 10               # '10위 안'의 기준
ALERT_DROP = 5              # 이 계단 이상 떨어지면 경보
ALERT_PREV_MAX = 30         # 어제 이 순위 안쪽이던 키워드만 '하락' 경보 대상 (60위→66위 같은 변화는 매출과 무관)
OUTSIDE = 201               # 200위 밖은 201위로 계산
FRESH_HOURS = 1             # 이 키워드의 최신 측정이 서비스 전체 최신 측정보다 이만큼 넘게 오래됐으면 경보에서 제외
ALERT_SHOW_MAX = 5          # 화면에 바로 보여줄 경보 개수 (나머지는 '외 N건')
WATCH_TTL_SECONDS = 60

_SAFE_SQL_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_watch_cache = {}
_watch_lock = threading.Lock()


def clear_cache():
    with _watch_lock:
        _watch_cache.clear()


def _eff(cell):
    """비교용 순위: 200위 밖은 201, 값 없으면 None"""
    if not cell:
        return None
    if cell.get("o"):
        return OUTSIDE
    r = cell.get("r")
    return r if isinstance(r, int) and r > 0 else None


def _iso_day_start(d):
    return "%sT00:00:00.000+09:00" % d.isoformat()


def _safe_amount_sql(amount_sql):
    return amount_sql if isinstance(amount_sql, str) and _SAFE_SQL_NAME.match(amount_sql) else "total_payment_amount"


# ---------------------------------------------------------------- 매출 큰 상품
def watch_products(get_connection, amount_sql, now):
    """최근 7일 결제금액 상위 상품. [{pid, name, rev7, rev_today, orders7, orders_today}] / 읽을 수 없으면 None"""
    key = now.strftime("%Y-%m-%d %H:%M")
    t = time.monotonic()
    with _watch_lock:
        hit = _watch_cache.get(key)
        if hit and t - hit[0] < WATCH_TTL_SECONDS:
            return hit[1]
    amt = _safe_amount_sql(amount_sql)
    today = now.date()
    start = _iso_day_start(today - timedelta(days=WATCH_DAYS - 1))
    today_start = _iso_day_start(today)
    end = _iso_day_start(today + timedelta(days=1))
    bad = ",".join("'%s'" % s for s in rank_stats.NOT_REVENUE_STATUSES)
    conn = None
    try:
        conn = get_connection()
        rows = conn.execute(
            "SELECT product_id, product_name, MAX(payment_date), "
            "       COALESCE(SUM(%(a)s), 0) AS rev7, "
            "       COALESCE(SUM(CASE WHEN payment_date >= ? THEN %(a)s ELSE 0 END), 0) AS rev_today, "
            "       COUNT(*) AS n7, "
            "       SUM(CASE WHEN payment_date >= ? THEN 1 ELSE 0 END) AS n_today "
            "FROM product_orders "
            "WHERE payment_date >= ? AND payment_date < ? "
            "  AND product_id IS NOT NULL AND product_id <> '' "
            "  AND COALESCE(product_order_status, '') NOT IN (%(b)s) "
            "GROUP BY product_id "
            "ORDER BY rev7 DESC, MAX(payment_date) DESC "
            "LIMIT ?" % {"a": amt, "b": bad},
            (today_start, today_start, start, end, WATCH_N)).fetchall()
    except (sqlite3.Error, OSError):
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    out = []
    for pid, name, _last, rev7, rev_today, n7, n_today in rows:
        out.append({"pid": str(pid), "name": name or "", "rev7": rank_stats._num(rev7), "rev_today": rank_stats._num(rev_today),
                    "orders7": int(n7 or 0), "orders_today": int(n_today or 0)})
    with _watch_lock:
        _watch_cache[key] = (t, out)
        if len(_watch_cache) > 16:
            _watch_cache.clear()
    return out


# ---------------------------------------------------------------- 순위 쪽 정리
def _group_by_product(rank_payload):
    by = {}
    for r in rank_payload.get("rows") or []:
        by.setdefault(str(r.get("product_no")), []).append(r)
    return by


def _pick_display(kws):
    """상품의 대표로 보여줄 키워드: '대표'로 표시된 것 먼저, 그 안에서 현재 순위가 좋은 것, 그다음 서비스 순서"""
    def key(r):
        e = _eff(r.get("cur"))
        return (0 if r.get("main") else 1, e if e is not None else 9999, r.get("ord") or 0)
    return sorted(kws, key=key)[0]


def _moved(kw):
    """어제 같은 시각보다 좋아진 계단 수(+좋아짐, -나빠짐). 비교할 값이 없으면 None"""
    c, p = _eff(kw.get("cur")), _eff(kw.get("d24"))
    if c is None or p is None:
        return None
    return p - c


def _kw_brief(kw):
    cur, prev = kw.get("cur") or {}, kw.get("d24") or {}
    return {"id": kw["id"], "keyword": kw["keyword"], "main": 1 if kw.get("main") else 0,
            "r": cur.get("r") if cur and not cur.get("o") else None, "o": 1 if cur.get("o") else 0, "has": 1 if cur else 0,
            "pr": prev.get("r") if prev and not prev.get("o") else None, "po": 1 if prev.get("o") else 0, "phas": 1 if prev else 0,
            "m": _moved(kw)}


def _fresh(kw, newest_dt):
    cur = kw.get("cur")
    if not cur or not cur.get("ts"):
        return False
    try:
        return rank_stats._dt(cur["ts"]) >= newest_dt - timedelta(hours=FRESH_HOURS)
    except (TypeError, ValueError):
        return False


def _flag(kw, newest_dt):
    """키워드 하나의 경보 판정. (종류, 떨어진 계단) 또는 None"""
    if not _fresh(kw, newest_dt):
        return None
    c, p = _eff(kw.get("cur")), _eff(kw.get("d24"))
    if c is None or p is None:
        return None
    if p <= TOP_LINE and c > TOP_LINE:
        return ("out10", c - p)
    if p <= ALERT_PREV_MAX and c - p >= ALERT_DROP:
        return ("drop", c - p)
    return None


def _worst_flag(kws, newest_dt):
    best = None
    for kw in kws:
        f = _flag(kw, newest_dt)
        if not f:
            continue
        rank_key = (0 if f[0] == "out10" else 1, -f[1], 0 if kw.get("main") else 1, kw.get("ord") or 0)
        if best is None or rank_key < best[0]:
            best = (rank_key, kw, f)
    return best


# ---------------------------------------------------------------- 패널 만들기
def build_panel(get_connection, amount_sql, now=None, rank_payload=None):
    now = now or rank_stats.now_kst()
    rp = rank_payload if rank_payload is not None else rank_stats.cached_list(1)
    ci = rp.get("collector") or {}
    panel = {"ok": True, "show": False, "state": ci.get("state", "missing"), "level": ci.get("level", "bad"),
             "message": ci.get("message", ""), "last_at": ci.get("last_at"), "as_of": rp.get("newest"), "as_of_label": "",
             "alerts_on": False, "watch_days": WATCH_DAYS, "items": [], "alerts": [], "alerts_more": 0, "badges": {}, "orders_ok": True}
    if rp.get("view") != "list" or not rp.get("rows"):
        return panel
    newest = rp.get("newest")
    panel["show"] = True
    panel["as_of_label"] = rank_stats._short(newest) if newest else ""
    # 수집이 멈췄거나 읽지 못한 때는 오래된 값으로 경보를 내지 않음
    panel["alerts_on"] = panel["state"] not in ("stale", "missing", "empty") and not (panel["state"] == "error" and panel["level"] == "bad")
    try:
        newest_dt = rank_stats._dt(newest)
    except (TypeError, ValueError):
        newest_dt = None
    by = _group_by_product(rp)

    # 추적 중인 모든 상품의 배지(최근 결제 건 표시용)
    for pno, kws in by.items():
        d = _pick_display(kws)
        b = _kw_brief(d)
        b["n"] = len(kws)
        panel["badges"][pno] = b

    watch = watch_products(get_connection, amount_sql, now)
    if watch is None:
        panel["orders_ok"] = False
        return panel
    alerts = []
    for idx, w in enumerate(watch):
        kws = by.get(w["pid"])
        item = {"pid": w["pid"], "name": w["name"], "rev7": w["rev7"], "rev_today": w["rev_today"], "orders_today": w["orders_today"],
                "rank_no": idx + 1, "tracked": bool(kws), "kw": None, "more": 0, "flag": None}
        if kws:
            d = _pick_display(kws)
            item["kw"] = _kw_brief(d)
            item["more"] = len(kws) - 1
            if panel["alerts_on"] and newest_dt is not None:
                wf = _worst_flag(kws, newest_dt)
                if wf:
                    _k, kw, (kind, size) = wf
                    item["flag"] = kind
                    a = _kw_brief(kw)
                    a.update(pid=w["pid"], name=w["name"], kind=kind, size=size, rank_no=idx + 1, rev7=w["rev7"])
                    alerts.append(a)
        panel["items"].append(item)
    alerts.sort(key=lambda a: (a["rank_no"], 0 if a["kind"] == "out10" else 1))
    panel["alerts_more"] = max(0, len(alerts) - ALERT_SHOW_MAX)
    panel["alerts"] = alerts[:ALERT_SHOW_MAX]
    panel["alerts_total"] = len(alerts)
    return panel
