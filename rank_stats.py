# -*- coding: utf-8 -*-
"""
키워드 순위 화면 (메뉴 '광고·순위' 안의 '키워드 순위', 주소 /rank)

순위 수집기(rank_collector.py)가 매시간 쌓아 둔 rank_data.db 를 '읽기만' 해서 보여줍니다.
  - 키워드(+상품) 단위 현재 순위, 어제 같은 시각 대비, 최근 추이, 하락 주의 목록
  - 행을 펼치면 시간별 순위 그래프와, 그 상품의 일별 결제·광고 숫자를 날짜별로 겹쳐서 표시
    (결제 숫자: 대시보드의 orders.db, 광고 숫자: 광고 수집기의 ad_data.db — 둘 다 읽기 전용)

안전 원칙
  * 순위 서비스의 연동 주소(열쇠)는 이 파일이 읽지도 쓰지도 않습니다. 쌓인 숫자(rank_data.db)만 읽습니다.
  * 순위 데이터가 없거나 오류가 나도 대시보드의 다른 화면은 평소처럼 동작합니다 (dashboard.py 에서 예외를 삼킵니다).
  * 이 화면이 쓰는 것은 '오늘 화면에 보여 줄 키워드 지정 목록'(dashboard_pins.json, rank_pins.py) 하나뿐입니다.
"""

import hmac
import json
import os
import secrets
import sqlite3
import threading
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path

from flask import Response, jsonify, request, session

KST = timezone(timedelta(hours=9))
RANK_DB_FILE = "rank_data.db"
RANK_STATUS_FILE = "status.json"
AD_DB_FILE = "ad_data.db"

STALE_AFTER_MIN = 150          # 수집기가 이만큼(분) 넘게 성공하지 못하면 '멈춤' 안내 (매시 정각 수집)
LAG_WARN_HOURS = 3             # 서비스 표의 가장 최근 측정이 현재보다 이만큼(시간) 이상 늦으면 안내
CUR_MAX_AGE_HOURS = 6          # 키워드의 '현재 순위'로 인정하는 최대 오래됨(가장 최근 측정 시각 기준)
CACHE_TTL_SECONDS = 20
RANGE_DAYS = (1, 3, 7, 30)
SPARK_MAX_POINTS = 48
NOT_REVENUE_STATUSES = ("CANCELED", "RETURNED", "CANCELED_BY_NOPAYMENT")

_cache = {}
_cache_lock = threading.Lock()


def now_kst():
    return datetime.now(KST)


def _ts(dt):
    return dt.strftime("%Y-%m-%d %H:00")


def _dt(ts):
    return datetime.strptime(ts, "%Y-%m-%d %H:%M")


def _num(x):
    try:
        return int(round(float(x)))
    except (TypeError, ValueError):
        return 0


def rank_dir():
    d = os.environ.get("HOGUDA_RANK_DIR")
    if d:
        return d
    if os.name == "nt":
        return os.path.join(os.environ.get("ProgramData", r"C:\ProgramData"), "HogudaRank")
    return os.path.join(os.path.expanduser("~"), ".hoguda_rank")


def ad_dir():
    d = os.environ.get("HOGUDA_AD_DIR")
    if d:
        return d
    if os.name == "nt":
        return os.path.join(os.environ.get("ProgramData", r"C:\ProgramData"), "HogudaAd")
    return os.path.join(os.path.expanduser("~"), ".hoguda_ad")


def _open_ro(path):
    """읽기 전용으로 연다. 파일이 없으면 None."""
    if not os.path.exists(path):
        return None
    conn = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA query_only=1")
    return conn


def open_rank_db():
    return _open_ro(os.path.join(rank_dir(), RANK_DB_FILE))


def read_status():
    try:
        with open(os.path.join(rank_dir(), RANK_STATUS_FILE), "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


# ---------------------------------------------------------------- 수집 상태 판단
def collector_info(now, db, status, newest_ts, error=None):
    """순위 수집이 잘 돌고 있는지 사람이 읽을 문장으로. level: ok / warn / bad"""
    info = {"state": "ok", "level": "ok", "message": "", "last_at": None}
    if error:
        info.update(state="error", level="bad", message="순위 데이터를 읽지 못했습니다. (%s)" % error)
        return info
    if db is None:
        info.update(state="missing", level="bad",
                    message="순위 수집 데이터가 아직 없습니다. 서버에서 순위 수집기 설정(rank_collector.py setup)을 먼저 끝내 주세요.")
        return info
    ls = status.get("last_success") if isinstance(status.get("last_success"), dict) else {}
    last_at = None
    try:
        if ls.get("at"):
            last_at = datetime.fromisoformat(ls["at"])
    except ValueError:
        last_at = None
    if last_at is not None and last_at.tzinfo is None:
        last_at = last_at.replace(tzinfo=KST)
    if last_at is not None:
        info["last_at"] = last_at.astimezone(KST).strftime("%Y-%m-%d %H:%M")
    err = status.get("last_error") if isinstance(status.get("last_error"), dict) else None
    err_msg = str(err.get("message"))[:200] if err and err.get("message") else ""
    if newest_ts is None:
        info.update(state="empty", level="warn", message="순위 수집은 설정됐지만 아직 순위가 쌓이지 않았습니다. 다음 정각 수집을 기다려 주세요.")
        return info
    if last_at is not None:
        age_min = (now - last_at.astimezone(KST)).total_seconds() / 60.0
        if age_min > STALE_AFTER_MIN:
            msg = "순위 수집이 %d시간 %d분째 성공하지 못했습니다. 아래 순위는 마지막 수집 때의 값입니다." % (int(age_min // 60), int(age_min % 60))
            if err_msg:
                msg += " 마지막 오류: " + err_msg
            info.update(state="stale", level="bad", message=msg)
            return info
    lag_h = (now.replace(tzinfo=None) - _dt(newest_ts)).total_seconds() / 3600.0
    if lag_h >= LAG_WARN_HOURS:
        info.update(state="lag", level="warn",
                    message="순위 서비스의 가장 최근 측정이 %d시간 전(%s)입니다. 서비스 쪽 갱신이 늦어지고 있을 수 있습니다." % (int(lag_h), _short(newest_ts)))
        return info
    if err_msg and last_at is not None:
        try:
            err_at = datetime.fromisoformat(str(err.get("at")))
            if err_at.tzinfo is None:
                err_at = err_at.replace(tzinfo=KST)
        except (ValueError, TypeError):
            err_at = None
        if err_at is not None and err_at >= last_at:
            info.update(state="error", level="warn", message="최근 수집이 실패했습니다: " + err_msg)
    return info


def _short(ts):
    """'2026-12-18 13:00' -> '12/18 13시'"""
    try:
        d = _dt(ts)
        return "%d/%d %d시" % (d.month, d.day, d.hour)
    except (TypeError, ValueError):
        return str(ts)


# ---------------------------------------------------------------- 목록 만들기
def _load_series(db, start_ts):
    """tid -> [(ts, rank, outside), ...] (시각 순)"""
    out = {}
    for tid, ts, rk, ou in db.execute("SELECT tid, ts, rank, outside FROM ranks WHERE ts >= ? ORDER BY tid, ts", (start_ts,)):
        out.setdefault(tid, []).append((ts, rk, ou))
    return out


def _cell(rk, ou):
    return {"r": rk, "o": 1 if ou else 0}


def _pick_d24(series_map, newest_dt):
    """어제 같은 시각의 값. 그 시각이 비었으면 앞뒤 1시간 안에서 가장 가까운 값."""
    for off in (0, -1, 1):
        t = _ts(newest_dt - timedelta(hours=24) + timedelta(hours=off))
        if t in series_map:
            rk, ou = series_map[t]
            return _cell(rk, ou)
    return None


def build_list(db, days, now):
    newest = db.execute("SELECT MAX(ts) FROM ranks").fetchone()[0]
    first = db.execute("SELECT MIN(ts) FROM ranks").fetchone()[0]
    payload = {"view": "empty", "days": days, "newest": newest, "first": first}
    inactive = db.execute("SELECT COUNT(*) FROM tracked WHERE active = 0").fetchone()[0]
    tracked = db.execute("SELECT id, keyword, product_no, product_name, grp, is_main, ord FROM tracked WHERE active = 1 ORDER BY ord, id").fetchall()
    payload["meta"] = {"tracked": len(tracked), "inactive": inactive}
    if not newest or not tracked:
        return payload
    newest_dt = _dt(newest)
    win_start = newest_dt - timedelta(hours=max(days * 24, 25))
    range_start = newest_dt - timedelta(hours=days * 24)
    series = _load_series(db, _ts(win_start))
    step = max(1, -(-(days * 24 + 1) // SPARK_MAX_POINTS))      # 올림 나눗셈: 점 하나가 나타내는 시간(점은 최대 48개)
    n_buckets = -(-(days * 24 + 1) // step)
    cur_floor = _ts(newest_dt - timedelta(hours=CUR_MAX_AGE_HOURS))
    rows, groups = [], {}
    for tid, kw, pno, pname, grp, main, order in tracked:
        s = series.get(tid, [])
        smap = {ts: (rk, ou) for ts, rk, ou in s}
        cur = None
        for ts, rk, ou in reversed(s):
            if ts >= cur_floor:
                cur = _cell(rk, ou)
                cur["ts"] = ts
            break
        in_range = [x for x in s if x[0] >= _ts(range_start)]
        nums = [x[1] for x in in_range if not x[2] and x[1] is not None]
        spark = [0] * n_buckets
        for ts, rk, ou in in_range:
            idx = int((_dt(ts) - range_start).total_seconds() // 3600) // step
            if 0 <= idx < n_buckets:
                spark[idx] = -1 if ou else (rk if rk else 0)
        g = grp or "(그룹 없음)"
        groups[g] = groups.get(g, 0) + 1
        rows.append({
            "id": tid, "keyword": kw, "product_no": pno, "name": pname or "", "grp": g, "main": 1 if main else 0, "ord": order,
            "cur": cur, "d24": _pick_d24(smap, newest_dt),
            "best": min(nums) if nums else None, "worst": max(nums) if nums else None,
            "avg": round(sum(nums) / len(nums), 1) if nums else None,
            "out_n": sum(1 for x in in_range if x[2]), "n": len(in_range), "spark": spark,
        })
    payload.update(view="list", rows=rows, groups=[{"name": k, "count": v} for k, v in sorted(groups.items(), key=lambda kv: min(r["ord"] or 0 for r in rows if r["grp"] == kv[0]))])
    hours_have = int((newest_dt - _dt(first)).total_seconds() // 3600) + 1
    payload["meta"].update(hours_have=hours_have, spark_step=step)
    return payload


# ---------------------------------------------------------------- 월 검색수 (검색광고 키워드도구, 수집기가 하루 한 번 받아 둔 값)
VOL_STALE_DAYS = 4             # 가장 최근 수집이 이보다 오래됐으면 화면에 '오래됨' 안내


def norm_kw(s):
    """수집기(ad_collector.kw_norm)와 같은 규칙: 모든 공백을 없애고 소문자로. 둘이 어긋나면 검색수가 붙지 않으므로 시험으로 같음을 확인한다."""
    return "".join(str(s or "").split()).lower()


def _vol_cell(m, p, ml, pl, comp, day):
    return {"m": m, "p": p, "ml": 1 if ml else 0, "pl": 1 if pl else 0, "c": comp or "", "d": day}


def load_volumes(now):
    """{정리한 키워드: {m, p, ml, pl, c, d}} 와 {as_of, age_days}. 읽을 수 없으면 ({}, None). 광고 데이터는 읽기만 한다."""
    path = os.path.join(ad_dir(), AD_DB_FILE)
    try:
        conn = _open_ro(path)
    except (sqlite3.Error, OSError):
        return {}, None
    if conn is None:
        return {}, None
    try:
        rows = conn.execute(
            "SELECT v.kw, v.day, v.mobile, v.pc, v.mobile_low, v.pc_low, v.comp FROM kw_volume v "
            "JOIN (SELECT kw, MAX(day) d FROM kw_volume GROUP BY kw) m ON m.kw = v.kw AND m.d = v.day").fetchall()
    except (sqlite3.Error, OSError):
        return {}, None                         # 표가 아직 없거나(수집기가 옛 버전) 읽을 수 없음 -> 조용히 없는 것으로
    finally:
        conn.close()
    out, newest = {}, ""
    for kw, day, m, p, ml, pl, comp in rows:
        out[kw] = _vol_cell(_num(m) if m is not None else None, _num(p) if p is not None else None, ml, pl, comp, day)
        if day and day > newest:
            newest = day
    if not out:
        return {}, None
    age = None
    try:
        age = max((now.date() - datetime.strptime(newest, "%Y-%m-%d").date()).days, 0)
    except ValueError:
        pass
    return out, {"as_of": newest, "age_days": age}


def attach_volume(payload, now):
    """목록 payload의 각 행에 'vol'(없으면 None)을 붙이고, 데이터가 있으면 payload['vol_meta']를 둔다."""
    rows = payload.get("rows")
    if not rows:
        return
    vols, meta = load_volumes(now)
    if not vols:
        for r in rows:
            r["vol"] = None
        return
    hit = 0
    for r in rows:
        v = vols.get(norm_kw(r.get("keyword")))
        r["vol"] = v
        if v:
            hit += 1
    payload["vol_meta"] = {"as_of": meta["as_of"], "age_days": meta["age_days"], "n": hit, "total": len(rows)}


def compute_list(days, now=None):
    now = now or now_kst()
    db, err = None, None
    try:
        db = open_rank_db()
    except (sqlite3.Error, OSError) as e:
        err = type(e).__name__
    status = read_status()
    payload = {"ok": True, "now": now.isoformat(timespec="seconds")}
    try:
        newest = None
        if db is not None:
            try:
                payload.update(build_list(db, days, now))
                newest = payload.get("newest")
                try:
                    attach_volume(payload, now)
                except Exception:                 # 월 검색수는 덤이므로 어떤 문제가 있어도 순위 화면은 그대로
                    for r in payload.get("rows") or []:
                        r["vol"] = None
                    payload.pop("vol_meta", None)
            except sqlite3.Error as e:
                err = "읽는 중 오류 " + type(e).__name__
                payload["view"] = "none"
        else:
            payload["view"] = "none"
        payload["collector"] = collector_info(now, db, status, newest, err)
        return payload
    finally:
        if db is not None:
            db.close()


def cached_list(days):
    now_t = time.time()
    with _cache_lock:
        hit = _cache.get(days)
        if hit and now_t - hit[0] < CACHE_TTL_SECONDS:
            return hit[1]
    payload = compute_list(days)
    with _cache_lock:
        _cache[days] = (now_t, payload)
        if len(_cache) > 8:
            _cache.clear()
    return payload


# ---------------------------------------------------------------- 상세 (펼친 행)
def _orders_by_day(get_connection, product_no, d0, d1):
    """상품의 일별 결제 건수·금액(취소·반품 제외). 주문 데이터가 없거나 읽을 수 없으면 None."""
    conn = None
    try:
        conn = get_connection()
        bad = ",".join("'%s'" % s for s in NOT_REVENUE_STATUSES)
        start = "%sT00:00:00.000+09:00" % d0.isoformat()
        end = "%sT00:00:00.000+09:00" % (d1 + timedelta(days=1)).isoformat()
        rows = conn.execute(
            "SELECT substr(payment_date, 1, 10), COUNT(*), COALESCE(SUM(total_payment_amount), 0) FROM product_orders "
            "WHERE product_id = ? AND payment_date >= ? AND payment_date < ? AND COALESCE(product_order_status, '') NOT IN (%s) GROUP BY 1" % bad,
            (str(product_no), start, end)).fetchall()
        return {r[0]: {"orders": int(r[1] or 0), "revenue": _num(r[2])} for r in rows}
    except (sqlite3.Error, OSError):
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _ads_by_day(product_no, d0, d1):
    """상품에 연결된 쇼핑검색광고 소재의 일별 노출·클릭·광고비. 연결된 소재가 없으면 None."""
    ad = None
    try:
        ad = _open_ro(os.path.join(ad_dir(), AD_DB_FILE))
        if ad is None:
            return None
        n = ad.execute("SELECT COUNT(*) FROM ads WHERE mall_product_id = ?", (str(product_no),)).fetchone()[0]
        if not n:
            return None
        rows = ad.execute(
            "SELECT d.stat_date, COALESCE(SUM(d.imp), 0), COALESCE(SUM(d.clk), 0), COALESCE(SUM(d.cost), 0) FROM daily_ad d "
            "JOIN ads a ON a.ad_id = d.ad_id WHERE a.mall_product_id = ? AND d.stat_date >= ? AND d.stat_date <= ? GROUP BY d.stat_date",
            (str(product_no), d0.isoformat(), d1.isoformat())).fetchall()
        return {"ads": int(n), "days": {r[0]: {"imp": _num(r[1]), "clk": _num(r[2]), "cost": _num(r[3])} for r in rows}}
    except (sqlite3.Error, OSError):
        return None
    finally:
        if ad is not None:
            ad.close()


def build_detail(db, tid, days, get_connection, now=None):
    t = db.execute("SELECT id, keyword, product_no, product_name, grp, is_main FROM tracked WHERE id = ?", (tid,)).fetchone()
    if t is None:
        return None
    newest = db.execute("SELECT MAX(ts) FROM ranks").fetchone()[0]
    out = {"ok": True, "id": t[0], "keyword": t[1], "product_no": t[2], "name": t[3] or "", "grp": t[4] or "", "main": 1 if t[5] else 0,
           "days": days, "newest": newest, "series": [], "daily": [], "others": [], "orders_ok": False, "ad": None}
    if not newest:
        return out
    newest_dt = _dt(newest)
    start_dt = newest_dt - timedelta(hours=days * 24)
    out["start"] = _ts(start_dt)
    series = db.execute("SELECT ts, rank, outside FROM ranks WHERE tid = ? AND ts >= ? ORDER BY ts", (tid, _ts(start_dt))).fetchall()
    out["series"] = [[ts, rk, 1 if ou else 0] for ts, rk, ou in series]

    by_day = {}
    for ts, rk, ou in series:
        d = by_day.setdefault(ts[:10], {"nums": [], "out": 0, "n": 0})
        d["n"] += 1
        if ou:
            d["out"] += 1
        elif rk is not None:
            d["nums"].append(rk)
    first = db.execute("SELECT MIN(ts) FROM ranks").fetchone()[0]
    d0, d1 = max(start_dt, _dt(first)).date(), newest_dt.date()          # 순위 기록이 시작된 날부터 보여 줌
    orders = _orders_by_day(get_connection, t[2], d0, d1) if get_connection else None
    ads = _ads_by_day(t[2], d0, d1)
    out["orders_ok"] = orders is not None
    out["ad"] = {"ads": ads["ads"]} if ads else None
    day = d0
    while day <= d1:
        k = day.isoformat()
        r = by_day.get(k, {"nums": [], "out": 0, "n": 0})
        row = {"date": k, "n": r["n"], "out_n": r["out"],
               "avg": round(sum(r["nums"]) / len(r["nums"]), 1) if r["nums"] else None,
               "best": min(r["nums"]) if r["nums"] else None, "worst": max(r["nums"]) if r["nums"] else None,
               "orders": (orders or {}).get(k, {}).get("orders", 0) if orders is not None else None,
               "revenue": (orders or {}).get(k, {}).get("revenue", 0) if orders is not None else None}
        if ads:
            a = ads["days"].get(k)
            row.update(imp=a["imp"] if a else None, clk=a["clk"] if a else None, cost=a["cost"] if a else None)
        out["daily"].append(row)
        day += timedelta(days=1)

    cur_floor = _ts(newest_dt - timedelta(hours=CUR_MAX_AGE_HOURS))
    for oid, kw in db.execute("SELECT id, keyword FROM tracked WHERE active = 1 AND product_no = ? AND id != ? ORDER BY ord, id", (t[2], tid)).fetchall():
        last = db.execute("SELECT ts, rank, outside FROM ranks WHERE tid = ? ORDER BY ts DESC LIMIT 1", (oid,)).fetchone()
        cur = _cell(last[1], last[2]) if last and last[0] >= cur_floor else None
        out["others"].append({"id": oid, "keyword": kw, "cur": cur})
    return out


def register_rank_stats(app, login_required, get_connection):
    try:
        import rank_pins            # 오늘 화면에 보여 줄 키워드 지정 (없으면 지정 기능만 빠지고 화면은 그대로)
    except ImportError:
        rank_pins = None

    def _csrf_token():
        try:
            tok = session.get("rank_csrf")
            if not tok:
                tok = secrets.token_hex(16)
                session["rank_csrf"] = tok
            return tok
        except RuntimeError:      # 세션을 쓸 수 없는 환경이어도 순위 화면은 열리게 함 (이 경우 지정 저장만 안 됨)
            return ""

    def _json(body, status=200):
        return jsonify(body), status, {"Cache-Control": "no-store"}

    @app.route("/rank")
    @login_required
    def rank_page():
        html = PAGE_HTML.replace("__RANK_CSRF__", _csrf_token() if rank_pins is not None else "")
        return Response(html, mimetype="text/html", headers={"Cache-Control": "no-store"})

    @app.route("/api/rank")
    @login_required
    def api_rank():
        try:
            days = int(request.args.get("range", "7"))
        except ValueError:
            days = 7
        if days not in RANGE_DAYS:
            days = 7
        try:
            payload = cached_list(days)
        except Exception as e:  # 순위 화면 문제가 대시보드 전체로 번지지 않게
            return jsonify({"ok": False, "error": type(e).__name__}), 500, {"Cache-Control": "no-store"}
        out = payload
        if rank_pins is not None and payload.get("view") == "list":
            # 지정 목록은 바로바로 바뀌므로 20초 저장본에 넣지 않고 요청마다 붙임 (추적이 끝난 키워드는 뺌)
            try:
                active = {r["id"] for r in (payload.get("rows") or [])}
                ids = [i for i in rank_pins.load(rank_dir()) if i in active]
                out = dict(payload)
                out["pins"] = {"ids": ids, "max": rank_pins.MAX_PINS}
            except Exception:
                out = payload
        return jsonify(out), 200, {"Cache-Control": "no-store"}

    @app.route("/api/rank/detail")
    @login_required
    def api_rank_detail():
        try:
            tid = int(request.args.get("id", "0"))
            days = int(request.args.get("range", "7"))
        except ValueError:
            return jsonify({"ok": False, "error": "bad-request"}), 400, {"Cache-Control": "no-store"}
        if days not in RANGE_DAYS:
            days = 7
        db = None
        try:
            db = open_rank_db()
            if db is None:
                return jsonify({"ok": False, "error": "no-data"}), 404, {"Cache-Control": "no-store"}
            res = build_detail(db, tid, days, get_connection)
        except Exception as e:
            return jsonify({"ok": False, "error": type(e).__name__}), 500, {"Cache-Control": "no-store"}
        finally:
            if db is not None:
                db.close()
        if res is None:
            return jsonify({"ok": False, "error": "not-found"}), 404, {"Cache-Control": "no-store"}
        return jsonify(res), 200, {"Cache-Control": "no-store"}

    @app.route("/api/rank/pins", methods=["POST"])
    @login_required
    def api_rank_pins():
        """오늘 화면에 보여 줄 키워드 하나를 지정/해제. 본문: {"id": 키워드번호, "pinned": true|false}"""
        if rank_pins is None:
            return _json({"ok": False, "error": "disabled"}, 404)
        sent = request.headers.get("X-CSRF-Token", "")
        expected = session.get("rank_csrf", "")
        if not expected or not hmac.compare_digest(sent.encode("utf-8"), expected.encode("utf-8")):
            return _json({"ok": False, "error": "csrf"}, 403)
        origin = request.headers.get("Origin")
        if origin and urllib.parse.urlparse(origin).netloc != request.host:
            return _json({"ok": False, "error": "origin"}, 403)
        body = request.get_json(silent=True) if request.is_json else None
        if not isinstance(body, dict):
            return _json({"ok": False, "error": "bad-request"}, 400)
        tid, pinned = body.get("id"), body.get("pinned")
        if isinstance(tid, bool) or not isinstance(tid, int) or tid <= 0 or not isinstance(pinned, bool):
            return _json({"ok": False, "error": "bad-request"}, 400)
        base = rank_dir()
        if not os.path.isdir(base):
            return _json({"ok": False, "error": "no-data"}, 503)
        active, db = None, None
        try:
            db = open_rank_db()
            if db is not None:
                active = {r[0] for r in db.execute("SELECT id FROM tracked WHERE active = 1")}
        except (sqlite3.Error, OSError):
            active = None
        finally:
            if db is not None:
                db.close()
        if pinned:
            if active is None:
                return _json({"ok": False, "error": "no-data"}, 503)
            if tid not in active:
                return _json({"ok": False, "error": "not-found"}, 404)
        status, ids = rank_pins.update(base, tid, pinned, active)
        if active is not None:
            ids = [i for i in ids if i in active]
        if status == "limit":
            return _json({"ok": False, "error": "limit", "ids": ids, "max": rank_pins.MAX_PINS}, 409)
        if status != "ok":
            return _json({"ok": False, "error": "write-failed"}, 500)
        return _json({"ok": True, "ids": ids, "max": rank_pins.MAX_PINS})


# ---------------------------------------------------------------- 화면
PAGE_HTML = r"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>키워드 순위 - 호구다</title>
<meta name="rank-csrf" content="__RANK_CSRF__">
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
    --bg-page: #f5f6f8; --text-primary: #222; --text-secondary: #555; --text-muted: #6f7482; --text-faint: #80848f;
    --bg-card: #ffffff; --card-shadow: 0 1px 3px rgba(0,0,0,0.08); --border-light: #eee; --border-input: #d9dbe2;
    --table-header-bg: #fafafa; --nav-bg: #ffffff; --row-hover: #f5f6fb;
    --c-blue: #3b4ecb; --c-green: #03a24a; --c-green-text: #027a37; --c-orange: #e8780a; --c-red: #d92b2b; --c-gray: #8d93a8;
    --warn-bg: #fff4dd; --warn-text: #8a5a00; --bad-bg: #ffe5e5; --bad-text: #a61b1b;
    --good-bg: rgba(3,162,74,0.12); --good-bg-soft: rgba(3,162,74,0.07);
    --up-bg: #ffe1e1; --up-text: #c42020; --down-bg: #e1ecff; --down-text: #2450c4;
    /* 순위 구간 5단계: 1~3 순조로움 / 4~12 작은 경고 / 13~20 중간 경고 / 21~40 위험 / 41~ 심각 */
    --tier1-bg: rgba(3,162,74,0.14); --tier1-fg: #026b30;
    --tier2-bg: #fff3c4; --tier2-fg: #7a5800;
    --tier3-bg: #ffddb8; --tier3-fg: #8f3f00;
    --tier4-bg: #ffc9c4; --tier4-fg: #a3180f;
    --tier5-bg: #b3261e; --tier5-fg: #ffffff;
  }
  [data-theme="dark"] {
    color-scheme: dark;
    --bg-page: #14141f; --text-primary: #e4e4ea; --text-secondary: #b8b8c4; --text-muted: #9a9aa8; --text-faint: #8a8a98;
    --bg-card: #1e1e2e; --card-shadow: 0 1px 3px rgba(0,0,0,0.4); --border-light: #2e2e42; --border-input: #3a3a4e;
    --table-header-bg: #24243a; --nav-bg: #1e1e2e; --row-hover: #26263a;
    --c-blue: #7d8cf0; --c-green: #4ade80; --c-green-text: #4ade80; --c-orange: #ffa94d; --c-red: #ff6b6b; --c-gray: #8a8fa6;
    --warn-bg: #3a3014; --warn-text: #ffd479; --bad-bg: #3d1a1a; --bad-text: #ff9a9a;
    --good-bg: rgba(74,222,128,0.16); --good-bg-soft: rgba(74,222,128,0.08);
    --up-bg: rgba(217,43,43,0.2); --up-text: #ff8a8a; --down-bg: rgba(43,92,217,0.24); --down-text: #8fb0ff;
    --tier1-bg: rgba(74,222,128,0.16); --tier1-fg: #4ade80;
    --tier2-bg: rgba(250,204,21,0.16); --tier2-fg: #fde047;
    --tier3-bg: rgba(251,146,60,0.2); --tier3-fg: #fdba74;
    --tier4-bg: rgba(248,113,113,0.22); --tier4-fg: #fca5a5;
    --tier5-bg: #d93a3a; --tier5-fg: #ffffff;
  }
  * { box-sizing: border-box; }
  html, body { overflow-x: clip; }
  body { font-family: 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif; background: var(--bg-page); margin: 0; padding: 24px; color: var(--text-primary); }
  h1 { font-size: 20px; margin: 0 0 12px; text-wrap: balance; }
  h2 { font-size: 15px; margin: 0 0 10px; text-wrap: balance; }
  .num { font-variant-numeric: tabular-nums; }
  .sr { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0 0 0 0); white-space: nowrap; }
  a:focus-visible, button:focus-visible, summary:focus-visible, select:focus-visible, input:focus-visible { outline: 2px solid var(--c-blue); outline-offset: 2px; }
  a, button { touch-action: manipulation; }

  .seg { display: inline-flex; gap: 6px; flex-wrap: wrap; }
  .seg a, .seg button, .opt-toggle {
    font: inherit; text-decoration: none; padding: 7px 14px; border-radius: 8px; font-size: 13px; color: var(--text-secondary); cursor: pointer;
    background: var(--bg-card); box-shadow: var(--card-shadow); border: 1px solid transparent; min-height: 34px;
    display: inline-flex; align-items: center; justify-content: center; line-height: 1.25;
    transition: background-color 160ms cubic-bezier(0.23, 1, 0.32, 1), color 160ms cubic-bezier(0.23, 1, 0.32, 1), transform 160ms cubic-bezier(0.23, 1, 0.32, 1);
  }
  .seg a.active, .seg button[aria-pressed="true"], .seg a[aria-current="page"] { background: #3b4ecb; color: #fff; font-weight: 700; }
  .seg a:active, .seg button:active, .opt-toggle:active { transform: scale(0.97); }
  @media (hover: hover) and (pointer: fine) { .seg a:not(.active):not([aria-current]):hover, .seg button[aria-pressed="false"]:hover, .opt-toggle:hover { background: var(--row-hover); } }
  .subnav { margin-bottom: 12px; }
  .controls { display: flex; flex-wrap: wrap; gap: 8px 10px; align-items: center; margin-bottom: 10px; }
  .controls .grow { flex: 1 1 160px; min-width: 0; }
  .controls.row-find { flex-wrap: nowrap; }
  .field { display: inline-flex; align-items: center; gap: 6px; font-size: 12px; color: var(--text-secondary); }
  .field select, .field input { font: inherit; font-size: 13px; color: var(--text-primary); background: var(--bg-card); border: 1px solid var(--border-input); border-radius: 8px; padding: 6px 10px; min-height: 34px; }
  .field input { width: 100%; min-width: 0; }
  .opt-toggle { display: inline-flex; align-items: center; gap: 6px; font-size: 12px; }
  .opt-toggle .box { width: 14px; height: 14px; border-radius: 4px; border: 1.5px solid var(--text-faint); display: inline-flex; align-items: center; justify-content: center; font-size: 11px; line-height: 1; color: #fff; }
  .opt-toggle[aria-pressed="true"] .box { background: #3b4ecb; border-color: #3b4ecb; }
  .chips { margin-bottom: 12px; flex-wrap: nowrap; overflow-x: auto; -webkit-overflow-scrolling: touch; scrollbar-width: none; padding-bottom: 2px; display: flex; max-width: 100%; }
  .chips::-webkit-scrollbar { display: none; }
  .chips button { flex: 0 0 auto; white-space: nowrap; }

  .tier-chips, .vol-chips { display: flex; flex-wrap: nowrap; overflow-x: auto; -webkit-overflow-scrolling: touch; scrollbar-width: none; max-width: 100%; margin-bottom: 10px; padding-bottom: 2px; }
  .tier-chips::-webkit-scrollbar, .vol-chips::-webkit-scrollbar { display: none; }
  .tier-chips button, .vol-chips button { flex: 0 0 auto; white-space: nowrap; gap: 7px; padding: 6px 12px; }
  .vol-chips .vl { flex: 0 0 auto; align-self: center; font-size: 12px; color: var(--text-secondary); padding: 0 8px 0 4px; white-space: nowrap; }
  .vol-chips .cnt { font-weight: 800; font-variant-numeric: tabular-nums; }
  .vol-note { font-size: 12px; line-height: 1.5; color: var(--text-secondary); margin: -2px 0 12px; overflow-wrap: anywhere; }
  .vol-note.warn { background: var(--warn-bg); color: var(--warn-text); padding: 6px 10px; border-radius: 8px; }
  .tier-chips .sw { width: 12px; height: 12px; border-radius: 4px; flex-shrink: 0; }
  .tier-chips .sw.t1 { background: var(--tier1-fg); } .tier-chips .sw.t2 { background: var(--tier2-bg); box-shadow: inset 0 0 0 1.5px var(--tier2-fg); }
  .tier-chips .sw.t3 { background: var(--tier3-bg); box-shadow: inset 0 0 0 1.5px var(--tier3-fg); } .tier-chips .sw.t4 { background: var(--tier4-bg); box-shadow: inset 0 0 0 1.5px var(--tier4-fg); }
  .tier-chips .sw.t5 { background: var(--tier5-bg); }
  .tier-chips .cnt { font-weight: 800; font-variant-numeric: tabular-nums; }
  .tier-chips button[aria-pressed="true"] .cnt, .vol-chips button[aria-pressed="true"] .cnt { color: inherit; }
  .status-line { font-size: 12px; color: var(--text-muted); margin-bottom: 12px; display: flex; align-items: flex-start; gap: 6px; line-height: 1.5; }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--text-faint); flex-shrink: 0; margin-top: 6px; }
  .dot.ok { background: #03c75a; } .dot.warn { background: #f5a300; } .dot.bad { background: #e5484d; }
  .banner { border-radius: 10px; padding: 10px 14px; font-size: 13px; line-height: 1.5; margin-bottom: 14px; }
  .banner.warn { background: var(--warn-bg); color: var(--warn-text); }
  .banner.bad { background: var(--bad-bg); color: var(--bad-text); }
  [hidden] { display: none !important; }

  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 18px; }
  .card { background: var(--bg-card); border-radius: 12px; padding: 14px 16px; box-shadow: var(--card-shadow); min-width: 0; }
  .card-label { font-size: 12px; color: var(--text-muted); margin-bottom: 6px; }
  .card-value { font-size: 24px; font-weight: 700; line-height: 1.2; overflow-wrap: anywhere; font-variant-numeric: tabular-nums; }
  .card-value .unit { font-size: 13px; font-weight: 600; margin-left: 2px; color: var(--text-secondary); }
  .card.good .card-value { color: var(--c-green-text); }
  .card.drop .card-value { color: var(--c-orange); }
  .card-sub { font-size: 11px; color: var(--text-muted); margin-top: 6px; line-height: 1.45; }
  .change-badge { display: inline-block; padding: 2px 8px; border-radius: 6px; font-size: 11px; font-weight: 700; line-height: 1.4; margin-top: 8px; }
  .change-badge .vs { font-weight: 500; opacity: 0.85; margin-right: 4px; }
  .change-badge.up { background: var(--up-bg); color: var(--up-text); }
  .change-badge.down { background: var(--down-bg); color: var(--down-text); }
  .change-badge.flat { background: var(--table-header-bg); color: var(--text-muted); }

  .section { margin-bottom: 18px; }
  .attn { background: var(--bg-card); border-radius: 12px; padding: 12px 14px; box-shadow: var(--card-shadow); margin-bottom: 18px; }
  .attn h2 { margin-bottom: 6px; }
  .attn p { margin: 0; font-size: 13px; color: var(--text-secondary); line-height: 1.5; }
  .attn ul { list-style: none; margin: 0; padding: 0; }
  .attn li + li { border-top: 1px solid var(--border-light); }
  .attn button { display: flex; align-items: center; gap: 10px; width: 100%; min-height: 44px; padding: 6px 2px; background: none; border: 0; font: inherit; font-size: 13px; color: inherit; text-align: left; cursor: pointer; border-radius: 8px; }
  .attn .a-kw { flex: 1 1 auto; min-width: 0; overflow-wrap: anywhere; font-weight: 600; }
  .attn .a-mv { flex: 0 0 auto; color: var(--text-secondary); font-variant-numeric: tabular-nums; }
  @media (hover: hover) and (pointer: fine) { .attn button:hover { background: var(--row-hover); } }

  .empty { background: var(--bg-card); border-radius: 12px; padding: 28px 18px; text-align: center; color: var(--text-muted); font-size: 14px; box-shadow: var(--card-shadow); margin-bottom: 18px; line-height: 1.6; }

  .table-wrap { background: var(--bg-card); border-radius: 12px; box-shadow: var(--card-shadow); overflow: hidden; }
  table.rk-table { width: 100%; border-collapse: collapse; table-layout: fixed; }
  .rk-table col.c-kw { width: 320px; } .rk-table col.c-rk { width: 100px; } .rk-table col.c-dl { width: 66px; } .rk-table col.c-vol { width: 92px; }
  .rk-table.has-vol col.c-kw { width: 290px; }   /* 추이 칸(c-sp)은 폭을 안 줘서 남는 폭을 모두 가짐 */
  .rk-table th, .rk-table td { padding: 6px 8px; border-bottom: 1px solid var(--border-light); font-size: 13px; vertical-align: middle; }
  .rk-table thead th { background: var(--table-header-bg); color: var(--text-secondary); font-weight: 600; text-align: right; font-size: 12px; padding: 8px; }
  .rk-table thead th:first-child { text-align: left; }
  .rk-table td { text-align: right; }
  .rk-table tbody th[scope="row"] { text-align: left; font-weight: 400; padding: 0 6px 0 10px; }
  .rk-table tr.gh th { text-align: left; background: var(--table-header-bg); color: var(--text-secondary); font-size: 12px; font-weight: 700; padding: 7px 10px; }
  .rk-table tr.row { cursor: pointer; }
  @media (hover: hover) and (pointer: fine) { .rk-table tr.row:hover { background: var(--row-hover); } }
  .rk-table tr.row.open { background: var(--row-hover); }
  .rk-table tr.row.open th[scope="row"], tr.detail:not([hidden]) > td { box-shadow: inset 3px 0 0 var(--c-blue); }
  .rk-table tr.row.flash { animation: flash 1.2s ease-out; }
  @keyframes flash { from { background: var(--warn-bg); } to { background: transparent; } }
  .row-btn { display: flex; flex-direction: column; align-items: flex-start; justify-content: center; gap: 1px; width: 100%; min-height: 52px; padding: 6px 0; background: none; border: 0; font: inherit; color: inherit; text-align: left; cursor: pointer; min-width: 0; }
  .kw { font-weight: 700; font-size: 13.5px; overflow-wrap: anywhere; line-height: 1.35; }
  .badge-main { display: inline-block; font-size: 10.5px; font-weight: 700; padding: 0 5px; border-radius: 4px; background: var(--good-bg-soft); color: var(--c-green-text); margin-left: 5px; vertical-align: 1px; }
  .vol-cell { font-weight: 700; font-variant-numeric: tabular-nums; white-space: nowrap; }
  .vol-cell.lo { font-weight: 500; color: var(--text-secondary); }
  .rk-table thead th.th-vol { white-space: nowrap; }
  .subl { display: flex; align-items: center; gap: 6px; max-width: 100%; min-width: 0; }
  .subl .pn { flex: 1 1 auto; min-width: 0; }
  .vt { flex: 0 0 auto; font-size: 11px; font-weight: 700; font-variant-numeric: tabular-nums; padding: 0 5px; border-radius: 4px; background: var(--table-header-bg); color: var(--text-secondary); white-space: nowrap; line-height: 1.5; }
  .pn { display: block; max-width: 100%; font-size: 11px; color: var(--text-muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .gtag { display: inline-block; font-size: 10.5px; padding: 0 5px; border-radius: 4px; background: var(--table-header-bg); color: var(--text-muted); width: fit-content; }
  .rk { display: inline-flex; align-items: baseline; justify-content: center; gap: 2px; min-width: 64px; padding: 4px 11px; border-radius: 10px; font-weight: 800; font-size: 20px; line-height: 1.2; font-variant-numeric: tabular-nums; white-space: nowrap; }
  .rk small { font-size: 12.5px; font-weight: 700; }
  .rk.t1 { background: var(--tier1-bg); color: var(--tier1-fg); }
  .rk.t2 { background: var(--tier2-bg); color: var(--tier2-fg); }
  .rk.t3 { background: var(--tier3-bg); color: var(--tier3-fg); }
  .rk.t4 { background: var(--tier4-bg); color: var(--tier4-fg); }
  .rk.t5 { background: var(--tier5-bg); color: var(--tier5-fg); }
  .rk.out { font-size: 14px; min-width: 0; }
  .rk.t0 { color: var(--text-faint); font-weight: 500; font-size: 13px; min-width: 0; padding-left: 0; padding-right: 0; }
  .dl { font-size: 12px; font-weight: 700; font-variant-numeric: tabular-nums; line-height: 1.3; }
  .dl.up { color: var(--up-text); } .dl.down { color: var(--down-text); } .dl.flat { color: var(--text-faint); font-weight: 500; }
  svg.sp { display: block; width: 100%; max-width: 720px; height: 28px; overflow: visible; }
  .rk-table td.sp-cell { text-align: left; padding-left: 10px; padding-right: 6px; }
  .sp-btn { display: flex; align-items: center; gap: 4px; width: 100%; min-height: 44px; padding: 4px 6px 4px 8px; background: none; border: 0; border-radius: 10px; font: inherit; color: inherit; cursor: pointer; touch-action: manipulation; transition: background-color 120ms ease; }
  .sp-btn svg.sp { flex: 1 1 auto; min-width: 0; }
  .sp-go { flex: 0 0 auto; font-size: 20px; line-height: 1; color: var(--text-faint); transition: transform 160ms cubic-bezier(0.23, 1, 0.32, 1), color 120ms ease; }
  .sp-btn:active { background: var(--row-hover); }
  @media (hover: hover) and (pointer: fine) { .sp-btn:hover { background: var(--row-hover); } .sp-btn:hover .sp-go { color: var(--c-blue); transform: translateX(2px); } }
  tr.row.open .sp-go { transform: rotate(90deg); color: var(--c-blue); }
  .rk-table thead th.th-sp { text-align: left; padding-left: 18px; }
  .sp path { fill: none; stroke: var(--c-blue); stroke-width: 1.5; stroke-linejoin: round; stroke-linecap: round; vector-effect: non-scaling-stroke; }
  .sp .sp-last { stroke: var(--c-blue); stroke-width: 5px; }      /* 점: 길이 0에 가까운 선 + 둥근 끝 → 그림이 가로로 늘어나도 동그란 점 */
  .sp .sp-out { stroke: var(--c-red); stroke-width: 3.6px; }
  .muted { color: var(--text-faint); }

  /* 오늘 화면에 보여 줄 키워드 지정 (★ 켜짐 / ☆ 꺼짐: 색만으로 구분하지 않고 모양도 다름) */
  .rk-table col.c-pin { width: 52px; }
  .rk-table thead th.th-pin { text-align: center; }
  .rk-table td.pin-cell { text-align: center; padding: 0; }
  .pin-btn { font: inherit; font-size: 20px; line-height: 1; width: 44px; height: 44px; display: inline-flex; align-items: center; justify-content: center; background: none; border: 0; border-radius: 10px; color: var(--text-faint); cursor: pointer;
    transition: background-color 160ms cubic-bezier(0.23, 1, 0.32, 1), color 160ms cubic-bezier(0.23, 1, 0.32, 1), transform 160ms cubic-bezier(0.23, 1, 0.32, 1); }
  .pin-btn[aria-pressed="true"] { color: var(--c-orange); }
  .pin-btn:active { transform: scale(0.92); }
  .pin-btn[aria-busy="true"] { opacity: 0.5; cursor: progress; }
  @media (hover: hover) and (pointer: fine) { .pin-btn:hover { background: var(--row-hover); color: var(--c-orange); } }
  .pin-note { font-size: 12px; line-height: 1.5; padding: 8px 12px; border-radius: 8px; margin: -2px 0 12px; background: var(--table-header-bg); color: var(--text-secondary); }
  .pin-note.warn { background: var(--warn-bg); color: var(--warn-text); }

  tr.detail > td { padding: 12px 12px 14px; text-align: left; background: var(--bg-card); }
  .d-wrap { animation: fade-in 180ms cubic-bezier(0.23, 1, 0.32, 1); }
  @keyframes fade-in { from { opacity: 0; transform: translateY(4px); } to { opacity: 1; transform: none; } }
  .d-head { font-size: 12px; color: var(--text-secondary); line-height: 1.5; margin-bottom: 8px; overflow-wrap: anywhere; }
  .d-head b { color: var(--text-primary); }
  .chart-wrap { position: relative; height: 230px; }
  .d-note { font-size: 11px; color: var(--text-muted); margin-top: 8px; line-height: 1.5; }
  .others { display: flex; flex-wrap: wrap; gap: 6px; margin: 10px 0 2px; }
  .others button { font: inherit; font-size: 12px; min-height: 36px; padding: 4px 12px; border-radius: 999px; border: 1px solid var(--border-input); background: var(--bg-card); color: var(--text-secondary); cursor: pointer; }
  .others button b { margin-left: 4px; color: var(--text-primary); }
  .d-h3 { font-size: 13px; margin: 14px 0 6px; }
  .table-scroll { overflow-x: auto; -webkit-overflow-scrolling: touch; border: 1px solid var(--border-light); border-radius: 10px; }
  table.day-table { width: 100%; border-collapse: collapse; }
  .day-table th, .day-table td { padding: 7px 10px; font-size: 12px; text-align: right; white-space: nowrap; border-bottom: 1px solid var(--border-light); font-variant-numeric: tabular-nums; }
  .day-table th:first-child, .day-table td:first-child { text-align: left; }
  .day-table thead th { background: var(--table-header-bg); color: var(--text-secondary); font-weight: 600; }
  .day-table tbody th { font-weight: 400; }
  .day-table tr:last-child th, .day-table tr:last-child td { border-bottom: 0; }

  details.about { background: var(--bg-card); border-radius: 12px; padding: 12px 16px; box-shadow: var(--card-shadow); margin-bottom: 18px; font-size: 13px; line-height: 1.65; color: var(--text-secondary); }
  details.about summary { cursor: pointer; font-weight: 700; color: var(--text-primary); }
  details.about ul { margin: 8px 0 4px; padding-left: 18px; }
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

  @media (pointer: coarse) { .seg a, .seg button, .opt-toggle, .field select, .field input { min-height: 40px; } }
  @media (max-width: 640px) {
    body { padding: 12px; }
    .top-tab-bar { margin: -12px -12px 16px -12px; }
    .cards { gap: 10px; }
    .card { padding: 12px 12px; }
    .card-value { font-size: 20px; }
    .chart-wrap { height: 210px; }
    .seg a, .seg button, .opt-toggle { padding: 6px 10px; font-size: 12px; }
    .rk-table th, .rk-table td { padding: 6px 4px; }
    .rk-table tbody th[scope="row"] { padding-left: 8px; }
    .rk-table thead th { padding: 8px 2px; white-space: nowrap; }
    .rk { min-width: 52px; padding: 3px 5px; font-size: 18px; }
    .rk small { font-size: 11.5px; }
    .rk.out { font-size: 12px; padding: 3px 4px; }
    .rk-table col.c-kw { width: auto; } .rk-table col.c-rk { width: 66px; } .rk-table col.c-dl { width: 54px; } .rk-table col.c-sp { width: 62px; } .rk-table col.c-pin { width: 40px; }
    .rk-table td.sp-cell { padding-left: 2px; padding-right: 2px; }
    .rk-table thead th.th-sp { padding-left: 6px; }
    .sp-btn { padding: 4px 2px 4px 4px; gap: 2px; }
    .sp-go { display: none; }
    .kw { font-size: 13px; }
    .dl { font-size: 11.5px; }
    svg.sp { width: 100%; height: 22px; }
    .controls .grow { flex-basis: 100%; }
  }
  @media (prefers-reduced-motion: reduce) {
    .sp-btn, .sp-go { transition: none; }
    .seg a, .seg button, .opt-toggle, .theme-toggle-knob, .pin-btn { transition: none; }
    .seg a:active, .seg button:active, .opt-toggle:active, .pin-btn:active { transform: none; }
    .d-wrap, .rk-table tr.row.flash { animation: none; }
  }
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

  <h1>키워드 순위</h1>
  <nav class="seg subnav" aria-label="광고와 순위 화면 전환">
    <a href="/ads">광고 지표</a>
    <a href="/rank" aria-current="page">키워드 순위</a>
  </nav>

  <div class="controls">
    <div class="seg" id="rangeSeg" role="group" aria-label="그래프 기간">
      <button type="button" data-range="1" aria-pressed="false">하루</button>
      <button type="button" data-range="3" aria-pressed="false">3일</button>
      <button type="button" data-range="7" aria-pressed="false">7일</button>
      <button type="button" data-range="30" aria-pressed="false">30일</button>
    </div>
    <button type="button" class="opt-toggle" id="mainToggle" aria-pressed="false" title="서비스에서 '대표'로 표시한 키워드만 보기">
      <span class="box" aria-hidden="true"></span>대표 키워드만
    </button>
    <button type="button" class="opt-toggle" id="pinToggle" aria-pressed="false" title="오늘 화면에 보여 주도록 지정한 키워드만 보기" hidden>
      <span class="box" aria-hidden="true"></span><span id="pinToggleText">오늘 화면 표시만 (0/10)</span>
    </button>
  </div>
  <div class="controls row-find">
    <label class="field grow"><span class="sr">키워드 검색</span><input type="search" id="q" name="q" autocomplete="off" spellcheck="false" placeholder="예: 폴드8…"></label>
    <label class="field"><span class="sr">정렬</span>
      <select id="sort" name="sort" aria-label="정렬">
        <option value="default">서비스 순서</option>
        <option value="rank">순위 높은 순</option>
        <option value="worst">순위 낮은 순</option>
        <option value="drop">어제보다 많이 떨어진 순</option>
        <option value="rise">어제보다 많이 오른 순</option>
        <option value="vol" id="sortVol" hidden disabled>월 검색수 많은 순</option>
      </select>
    </label>
  </div>
  <div class="seg tier-chips" id="tierChips" role="group" aria-label="순위 구간으로 거르기" hidden></div>
  <div class="seg vol-chips" id="volChips" role="group" aria-label="월 검색수 구간으로 거르기" hidden></div>
  <div class="seg chips" id="chips" role="group" aria-label="상품 그룹"></div>
  <div class="pin-note" id="pinNote" role="status" aria-live="polite" hidden></div>
  <div class="vol-note" id="volNote" hidden></div>

  <div class="status-line" id="statusLine" aria-live="polite"><span class="dot"></span><span>불러오는 중…</span></div>
  <div class="banner" id="banner" role="status" hidden></div>

  <div class="cards" id="cards" aria-label="핵심 숫자" hidden></div>
  <div class="attn" id="attn" hidden></div>
  <div id="emptyBox" class="empty" hidden></div>

  <div class="section" id="listSection" hidden>
    <h2 id="listTitle">키워드별 순위</h2>
    <div class="table-wrap">
      <table class="rk-table" id="rkTable">
        <colgroup><col class="c-kw"><col class="c-vol" id="colVol" hidden><col class="c-rk"><col class="c-dl"><col class="c-sp"><col class="c-pin" id="colPin" hidden></colgroup>
        <thead><tr><th scope="col">키워드</th><th scope="col" class="th-vol" id="thVol" title="네이버 전체 검색 기준, 최근 한 달 모바일 검색수 (검색광고 키워드 도구)" hidden>월 검색수</th><th scope="col">현재</th><th scope="col">어제 대비</th><th scope="col" class="th-sp">추이</th><th scope="col" class="th-pin" id="thPin" title="오늘 화면에 보여 줄 키워드 지정" hidden>표시</th></tr></thead>
        <tbody id="rkBody"></tbody>
      </table>
    </div>
  </div>

  <details class="about" id="about">
    <summary>숫자는 이렇게 만들었습니다</summary>
    <ul>
      <li><b>순위</b>는 순위 추적 서비스가 매시간 재는 <b>일반순위(광고 제외)</b>입니다. 같은 상품이 여러 키워드로 추적되면 키워드마다 따로 보여 줍니다.</li>
      <li><b>순위 색상</b>은 5단계입니다. 1~3위 초록(순조로움), 4~12위 노랑(작은 경고), 13~20위 주황(중간 경고), 21~40위 연한 빨강(위험), 41위부터와 200위 밖은 진한 빨강(심각)입니다. 표 위의 구간 단추를 누르면 그 구간의 키워드만 모아 볼 수 있습니다.</li>
      <li><b>200위 밖</b>은 200위 안에서 찾지 못했다는 뜻이고, <b>측정 없음</b>은 그 시각에 서비스가 값을 주지 않았다는 뜻입니다(0위나 권외와 다릅니다).</li>
      <li><b>어제 대비</b>는 가장 최근 측정 시각과 24시간 전 같은 시각을 비교합니다. 순위 숫자가 작아지면 상승(▲), 커지면 하락(▼)입니다. 그 시각이 비어 있으면 앞뒤 1시간 안의 값을 씁니다.</li>
      <li><b>주의 키워드</b>는 어제 같은 시각보다 5계단 이상 떨어졌거나, 10위 안에 있다가 밖으로 나간 키워드입니다.</li>
      <li>순위 서비스는 표에 최근 6~7일치만 담아 줍니다. 그래서 수집기가 매시 정각에 받아 쌓아 두며(새 순위가 안 올라왔으면 1분 간격으로 5번, 이어서 5분 간격으로 20분까지 다시 확인), 기록은 수집을 시작한 때부터 이어집니다.</li>
      <li>펼친 행의 <b>주문·결제금액</b>은 대시보드 주문 데이터(취소·반품 제외), <b>광고 노출·클릭·광고비</b>는 이 상품에 연결된 쇼핑검색광고 소재의 일별 합계입니다. 둘 다 키워드가 아니라 <b>상품 전체</b>의 숫자라서 같은 상품의 다른 키워드 효과가 섞여 있고, 순위와 겹쳐 보는 참고용입니다.</li>
      <li><b>월 검색수</b>는 네이버 검색광고의 키워드 도구가 알려 주는 <b>최근 한 달 모바일 검색수</b>입니다. 우리 상품이 아니라 <b>네이버 전체에서 그 키워드가 검색된 횟수</b>이고, 수집기가 하루에 한 번 받아 둡니다. 아주 적은 키워드는 정확한 숫자 대신 ‘10 미만’으로 옵니다. 키워드의 띄어쓰기·대소문자는 무시하고 맞춰 보며, 찾지 못한 키워드는 ‘-’로 둡니다. 마우스를 올리면 PC 검색수와 경쟁도도 보입니다.</li>
      <li>이 화면은 순위 서비스나 광고 설정을 바꾸지 않습니다. 표의 <b>★/☆</b>는 <b>오늘 화면에 보여 줄 키워드</b>(최대 10개)를 고르는 단추이고, 이 목록만 대시보드 서버에 저장합니다. 오늘 화면에는 고른 키워드의 현재 순위·어제 대비·최근 24시간 그래프만 나옵니다.</li>
    </ul>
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
    var DAYS = ['1', '3', '7', '30'];
    var SORTS = ['default', 'rank', 'worst', 'drop', 'rise', 'vol'];
    var VOLS = ['high', 'mid', 'low', 'none'];
    var params = new URLSearchParams(location.search);
    var state = {
      days: DAYS.indexOf(params.get('range')) >= 0 ? params.get('range') : '7',
      group: params.get('group') || '',
      main: params.get('main') === '1',
      sort: SORTS.indexOf(params.get('sort')) >= 0 ? params.get('sort') : 'default',
      q: params.get('q') || '',
      pinned: params.get('pins') === '1',
      tier: ['1', '2', '3', '4', '5'].indexOf(params.get('tier')) >= 0 ? parseInt(params.get('tier'), 10) : 0,
      vol: VOLS.indexOf(params.get('vol')) >= 0 ? params.get('vol') : '',
      open: parseInt(params.get('open'), 10) || 0
    };
    var REDUCED = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    var DATA = null, chart = null, loadedAt = 0, detailSeq = 0;
    var PINS = null, pinSet = {}, pinBusy = false, pinNoteTimer = null;      // 오늘 화면에 보여 줄 키워드 지정 (PINS가 null이면 이 기능 없음)
    var CSRF = (document.querySelector('meta[name="rank-csrf"]') || {}).content || '';

    function $(id) { return document.getElementById(id); }
    function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'})[c]; }); }
    function fmtInt(n) { return (n == null) ? '-' : Math.round(n).toLocaleString('ko-KR'); }
    function won(n) { return (n == null) ? '-' : Math.round(n).toLocaleString('ko-KR') + '원'; }
    function colors() {
      var dark = document.documentElement.getAttribute('data-theme') === 'dark';
      var cs = getComputedStyle(document.documentElement);
      function v(n) { return cs.getPropertyValue(n).trim(); }
      return { tick: dark ? '#b8b8c4' : '#666666', grid: dark ? 'rgba(255,255,255,0.1)' : 'rgba(0,0,0,0.08)', blue: v('--c-blue'), red: v('--c-red'), card: v('--bg-card') };
    }
    function shortTs(ts) {   // '2026-12-18 13:00' -> '12/18 13시'
      var m = /^\d{4}-(\d{2})-(\d{2}) (\d{2}):/.exec(ts || '');
      return m ? (parseInt(m[1], 10) + '/' + parseInt(m[2], 10) + ' ' + parseInt(m[3], 10) + '시') : '-';
    }
    function shortDate(d) { var m = /^\d{4}-(\d{2})-(\d{2})$/.exec(d || ''); return m ? (parseInt(m[1], 10) + '/' + parseInt(m[2], 10)) : d; }

    // ---- 주소에 상태 기록 (새로고침·공유해도 같은 화면)
    function syncUrl() {
      var p = new URLSearchParams();
      if (state.days !== '7') p.set('range', state.days);
      if (state.group) p.set('group', state.group);
      if (state.main) p.set('main', '1');
      if (state.sort !== 'default') p.set('sort', state.sort);
      if (state.q) p.set('q', state.q);
      if (state.pinned) p.set('pins', '1');
      if (state.tier) p.set('tier', String(state.tier));
      if (state.vol) p.set('vol', state.vol);
      if (state.open) p.set('open', String(state.open));
      var qs = p.toString();
      try { history.replaceState(null, '', location.pathname + (qs ? '?' + qs : '')); } catch (e) {}
    }

    // ---- 순위 값 다루기
    function eff(c) { return c == null ? null : (c.o ? 201 : c.r); }          // 권외는 201위로 취급해 비교
    function moved(row) {                                                       // 양수 = 어제보다 좋아짐
      var c = eff(row.cur), p = eff(row.d24);
      return (c == null || p == null) ? null : p - c;
    }
    // 순위 구간 5단계 (이름·범위는 화면 설명·구간 단추·마우스 올렸을 때 글자에 같이 쓰임)
    var TIERS = [
      { n: 1, name: '순조로움', range: '1~3위' },
      { n: 2, name: '작은 경고', range: '4~12위' },
      { n: 3, name: '중간 경고', range: '13~20위' },
      { n: 4, name: '위험', range: '21~40위' },
      { n: 5, name: '심각', range: '41위부터·200위 밖' }
    ];
    function tierNum(c) {                                                       // 측정 없음은 null, 200위 밖은 5(심각)
      if (c == null) return null;
      if (c.o) return 5;
      if (c.r <= 3) return 1;
      if (c.r <= 12) return 2;
      if (c.r <= 20) return 3;
      if (c.r <= 40) return 4;
      return 5;
    }
    function tier(c) { var n = tierNum(c); return n == null ? 't0' : 't' + n; }
    function rankPill(c) {
      if (c == null) return '<span class="rk t0">측정 없음</span>';
      var n = tierNum(c), t = TIERS[n - 1], tip = t.name + ' (' + t.range + ')';
      if (c.o) return '<span class="rk t5 out" title="' + esc(tip) + '">200위 밖</span>';
      return '<span class="rk t' + n + '" title="' + esc(tip) + '">' + c.r + '<small>위</small></span>';
    }
    function deltaInfo(row) {
      var c = row.cur, p = row.d24;
      if (!c || !p) return { t: '-', cls: 'flat', label: '비교할 어제 값 없음' };
      if (c.o && p.o) return { t: '권외 유지', cls: 'flat', label: '200위 밖 유지' };
      if (!c.o && p.o) return { t: '▲ 권외탈출', cls: 'up', label: '200위 밖에서 ' + c.r + '위로 상승' };
      if (c.o && !p.o) return { t: '▼ 권외', cls: 'down', label: p.r + '위에서 200위 밖으로 하락' };
      var d = p.r - c.r;
      if (d > 0) return { t: '▲ ' + d, cls: 'up', label: d + '계단 상승' };
      if (d < 0) return { t: '▼ ' + (-d), cls: 'down', label: (-d) + '계단 하락' };
      return { t: '유지', cls: 'flat', label: '어제와 같은 순위' };
    }

    // ---- 작은 추이 그래프 (표 안)
    function spark(row) {
      var s = row.spark || [], n = s.length, W = 240, H = 28, padX = 3, padY = 4, i, v;
      var nums = s.filter(function (x) { return x > 0; });
      var outs = s.some(function (x) { return x < 0; });
      if (!nums.length && !outs) return '<span class="muted">-</span>';
      var lo = nums.length ? Math.min.apply(null, nums) : 1, hi = nums.length ? Math.max.apply(null, nums) : 1;
      var span = Math.max(hi - lo, 4), off = (span - (hi - lo)) / 2;      // 최소 4계단 폭으로 그려서, 1위↔2위 같은 작은 변동이 크게 보이지 않게 하고 가운데에 놓음
      function X(k) { return n > 1 ? padX + k * (W - 2 * padX) / (n - 1) : W / 2; }
      function Y(val) { return padY + (val - lo + off) / span * (H - 2 * padY); }
      var path = '', pen = false, circles = '', lastI = -1;
      for (i = 0; i < n; i++) {
        v = s[i];
        if (v > 0) { path += (pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(v).toFixed(1); pen = true; lastI = i; }
        else { pen = false; if (v < 0) circles += '<path class="sp-out" d="M' + X(i).toFixed(1) + ' ' + (H - padY) + 'l0.01 0"/>'; }
      }
      var lastDot = lastI >= 0 ? '<path class="sp-last" d="M' + X(lastI).toFixed(1) + ' ' + Y(s[lastI]).toFixed(1) + 'l0.01 0"/>' : '';
      var label = '기간 내 ' + (row.best != null ? ('최고 ' + row.best + '위, 최저 ' + row.worst + '위') : '순위 없음') + (row.out_n ? ', 200위 밖 ' + row.out_n + '시간' : '');
      return '<svg class="sp" viewBox="0 0 ' + W + ' ' + H + '" preserveAspectRatio="none" role="img" aria-label="' + esc(label) + '"><path d="' + path + '"/>' + circles + lastDot + '</svg>';
    }

    // ---- 월 검색수 (검색광고 키워드 도구 값. 없으면 화면에서 조용히 빠짐)
    var SMALL = window.matchMedia ? window.matchMedia('(max-width: 899px)') : { matches: true };
    var VOL_STALE_DAYS = 4;
    function hasVol() { return !!(DATA && DATA.vol_meta); }
    function volCol() { return hasVol() && !SMALL.matches; }            // 넓은 화면에서만 별도 열, 좁으면 키워드 칸 안의 작은 표시
    function volMobile(r) { var v = r.vol; return v && v.m != null ? v.m : null; }
    function volBucket(r) {                                              // high 1만 이상 / mid 1천~1만 / low 1천 미만('10 미만' 포함) / none 정보 없음
      var v = r.vol; if (!v) return 'none';
      if (v.m == null) return v.ml ? 'low' : 'none';
      return v.m >= 10000 ? 'high' : (v.m >= 1000 ? 'mid' : 'low');
    }
    function volFilter() { return hasVol() ? state.vol : ''; }
    function sortKey() { return (state.sort === 'vol' && !hasVol()) ? 'default' : state.sort; }
    function volFull(v) {
      if (!v) return '-';
      if (v.m != null) return fmtInt(v.m);
      return v.ml ? '10 미만' : '-';
    }
    function volShort(v) {                                               // 작은 화면용: 1만 이상은 '1.2만'
      if (!v) return '';
      if (v.m != null) {
        if (v.m >= 10000) { var t = Math.floor(v.m / 1000), f = t % 10; return Math.floor(t / 10) + (f ? '.' + f : '') + '만'; }
        return fmtInt(v.m);
      }
      return v.ml ? '10 미만' : '';
    }
    function volTip(v) {
      if (!v) return '월 검색수를 찾지 못했습니다';
      var parts = ['모바일 ' + (v.m != null ? fmtInt(v.m) : (v.ml ? '10 미만' : '정보 없음')), 'PC ' + (v.p != null ? fmtInt(v.p) : (v.pl ? '10 미만' : '정보 없음'))];
      if (v.c) parts.push('경쟁도 ' + v.c);
      return parts.join(', ') + (v.d ? ' (' + shortDate(v.d) + ' 기준)' : '');
    }
    function ncols() { return 4 + (PINS ? 1 : 0) + (volCol() ? 1 : 0); }

    // ---- 목록 걸러내기·정렬
    function filteredRows(skipTier, skipVol) {
      var q = state.q.trim().toLowerCase();
      var rows = (DATA.rows || []).filter(function (r) {
        if (state.group && r.grp !== state.group) return false;
        if (state.main && !r.main) return false;
        if (state.pinned && PINS && !pinSet[r.id]) return false;
        if (q && (r.keyword + ' ' + r.name).toLowerCase().indexOf(q) < 0) return false;
        if (skipTier !== true && state.tier && tierNum(r.cur) !== state.tier) return false;
        if (skipVol !== true && volFilter() && volBucket(r) !== volFilter()) return false;
        return true;
      });
      var by = sortKey();
      if (by === 'default') return rows;
      var key = function (r) { var e = eff(r.cur); return e == null ? 9999 : e; };
      var keyDesc = function (r) { var e = eff(r.cur); return e == null ? -1 : e; };
      rows = rows.slice();
      rows.sort(function (a, b) {
        if (by === 'vol') {                                                                                 // 검색수 많은 순, 값이 없는 키워드는 맨 아래, 같으면 순위 높은 순
          var va = volMobile(a), vb = volMobile(b), ka = va != null ? va : (a.vol && a.vol.ml ? 0 : -1), kb = vb != null ? vb : (b.vol && b.vol.ml ? 0 : -1);
          return (kb - ka) || (key(a) - key(b)) || a.ord - b.ord;
        }
        if (by === 'rank') return key(a) - key(b) || a.ord - b.ord;
        if (by === 'worst') return keyDesc(b) - keyDesc(a) || a.ord - b.ord;
        var da = moved(a), db = moved(b);
        if (by === 'drop') return (da == null ? 9999 : da) - (db == null ? 9999 : db) || a.ord - b.ord;   // 가장 음수(많이 떨어짐)가 위
        return (db == null ? -9999 : db) - (da == null ? -9999 : da) || a.ord - b.ord;                    // 가장 양수(많이 오름)가 위
      });
      return rows;
    }

    // ---- 상단 상태·배너
    function renderStatus() {
      var col = DATA.collector || {}, meta = DATA.meta || {};
      var txt;
      if (DATA.newest) {
        txt = '가장 최근 측정 ' + shortTs(DATA.newest) + '. 추적 키워드 ' + meta.tracked + '개. 기록은 ' + shortTs(DATA.first) + '부터 ' + fmtSpan(meta.hours_have) + ' 쌓였습니다.';
      } else {
        txt = '아직 쌓인 순위가 없습니다.';
      }
      $('statusLine').innerHTML = '<span class="dot ' + esc(col.level || '') + '"></span><span>' + esc(txt) + '</span>';
      var b = $('banner');
      if (col.message) { b.className = 'banner ' + (col.level === 'bad' ? 'bad' : 'warn'); b.textContent = col.message; b.hidden = false; }
      else { b.hidden = true; }
    }
    function fmtSpan(h) {
      if (!h) return '';
      var d = Math.floor(h / 24), r = h % 24;
      return d ? (d + '일 ' + r + '시간') : (r + '시간');
    }

    // ---- 핵심 숫자 4장 (현재 걸러진 키워드 기준)
    function badge(cur, prev, unit) {
      var d = cur - prev, cls = d > 0 ? 'up' : (d < 0 ? 'down' : 'flat');
      var txt = d === 0 ? '변동 없음' : ((d > 0 ? '+' : '') + d + unit);
      return '<span class="change-badge ' + cls + '"><span class="vs">어제 같은 시각</span>' + txt + '</span>';
    }
    function renderCards(rows) {
      var total = rows.length;
      function cnt(sel, field) { return rows.filter(function (r) { var c = r[field]; return c && !c.o && c.r != null && sel(c.r); }).length; }
      var t3 = cnt(function (x) { return x <= 3; }, 'cur'), t3p = cnt(function (x) { return x <= 3; }, 'd24');
      var t10 = cnt(function (x) { return x <= 10; }, 'cur'), t10p = cnt(function (x) { return x <= 10; }, 'd24');
      var withPrev = rows.filter(function (r) { return r.d24; }).length;
      var down = 0, up = 0, same = 0, big = 0, outN = 0, noneN = 0;
      rows.forEach(function (r) {
        var m = moved(r);
        if (m != null) { if (m < 0) { down++; if (m <= -5) big++; } else if (m > 0) up++; else same++; }
        if (r.cur == null) noneN++; else if (r.cur.o) outN++;
      });
      var html = '';
      html += '<div class="card good"><div class="card-label">3위 안</div><div class="card-value">' + t3 + '<span class="unit">/ ' + total + '개</span></div>' + (withPrev ? badge(t3, t3p, '개') : '') + '</div>';
      html += '<div class="card good"><div class="card-label">10위 안</div><div class="card-value">' + t10 + '<span class="unit">/ ' + total + '개</span></div>' + (withPrev ? badge(t10, t10p, '개') : '') + '</div>';
      html += '<div class="card drop"><div class="card-label">어제보다 떨어진 키워드</div><div class="card-value">' + down + '<span class="unit">개</span></div><div class="card-sub">5계단 이상 ' + big + '개. 오른 키워드 ' + up + '개, 그대로 ' + same + '개</div></div>';
      html += '<div class="card"><div class="card-label">200위 밖·측정 없음</div><div class="card-value">' + (outN + noneN) + '<span class="unit">개</span></div><div class="card-sub">200위 밖 ' + outN + '개, 측정 없음 ' + noneN + '개</div></div>';
      var el = $('cards'); el.innerHTML = html; el.hidden = !total;
    }

    // ---- 주의 키워드
    function renderAttention(rows) {
      var flagged = rows.map(function (r) {
        var m = moved(r), c = eff(r.cur), p = eff(r.d24);
        var out10 = (p != null && p <= 10 && c != null && c > 10);
        return { r: r, m: m, flag: m != null && (m <= -5 || out10) };
      }).filter(function (x) { return x.flag; }).sort(function (a, b) { return a.m - b.m; });
      var el = $('attn');
      if (!rows.length) { el.hidden = true; return; }
      var h = '<h2>주의가 필요한 키워드</h2>';
      if (!flagged.length) {
        h += '<p>어제 같은 시각보다 5계단 이상 떨어졌거나 10위 밖으로 나간 키워드는 없습니다.</p>';
      } else {
        h += '<ul>';
        flagged.slice(0, 6).forEach(function (x) {
          var r = x.r, d = deltaInfo(r);
          var from = r.d24.o ? '200위 밖' : r.d24.r + '위', to = r.cur.o ? '200위 밖' : r.cur.r + '위';
          h += '<li><button type="button" data-open="' + r.id + '"><span class="a-kw">' + esc(r.keyword) + '</span><span class="a-mv">' + esc(from) + ' → ' + esc(to) + '</span>'
             + '<span class="dl ' + d.cls + '" aria-label="' + esc(d.label) + '">' + esc(d.t) + '</span></button></li>';
        });
        h += '</ul>';
        if (flagged.length > 6) h += '<p class="d-note">그 밖에 ' + (flagged.length - 6) + '개 키워드가 더 있습니다. 정렬을 \'어제보다 많이 떨어진 순\'으로 바꿔 보세요.</p>';
      }
      el.innerHTML = h; el.hidden = false;
    }

    // ---- 순위 구간 단추 (색 안내 + 누르면 그 구간만 보기)
    function renderTierChips() {
      var el = $('tierChips'); if (!el || !DATA) return;
      var rows = filteredRows(true), cnt = [0, 0, 0, 0, 0, 0];
      rows.forEach(function (r) { var n = tierNum(r.cur); if (n) cnt[n]++; });
      var h = '';
      TIERS.forEach(function (t) {
        h += '<button type="button" data-tier="' + t.n + '" aria-pressed="' + (state.tier === t.n ? 'true' : 'false') + '" title="' + esc(t.name + ' (' + t.range + ')') + '">'
          + '<span class="sw t' + t.n + '" aria-hidden="true"></span>' + esc(t.range) + ' ' + esc(t.name) + ' <span class="cnt">' + cnt[t.n] + '</span></button>';
      });
      el.innerHTML = h; el.hidden = !(DATA.rows || []).length;
    }

    // ---- 월 검색수 구간 단추 + 안내 줄 (데이터가 없으면 둘 다 숨김)
    var VOL_LABELS = { high: '1만 이상', mid: '1천~1만', low: '1천 미만', none: '정보 없음' };
    function renderVolControls() {
      var chips = $('volChips'), note = $('volNote'), sv = $('sortVol');
      var on = hasVol();
      sv.hidden = !on; sv.disabled = !on;
      $('sort').value = sortKey();                                        // 주소의 정렬이 월 검색수인데 데이터가 아직 없었거나 없어졌으면 기본으로 보이게
      $('thVol').hidden = !volCol(); $('colVol').hidden = !volCol();
      $('rkTable').classList.toggle('has-vol', volCol());
      if (!on) { chips.hidden = true; note.hidden = true; return; }
      var rows = filteredRows(false, true), cnt = { high: 0, mid: 0, low: 0, none: 0 };
      rows.forEach(function (r) { cnt[volBucket(r)]++; });
      var h = '<span class="vl">월 검색수</span>';
      VOLS.forEach(function (k) {
        h += '<button type="button" data-vol="' + k + '" aria-pressed="' + (state.vol === k ? 'true' : 'false') + '">' + esc(VOL_LABELS[k]) + ' <span class="cnt">' + cnt[k] + '</span></button>';
      });
      chips.innerHTML = h; chips.hidden = !(DATA.rows || []).length;
      var m = DATA.vol_meta, miss = m.total - m.n, stale = m.age_days != null && m.age_days >= VOL_STALE_DAYS;
      var t = '월 검색수는 ' + shortDate(m.as_of) + ' 기준 모바일 검색수입니다(네이버 전체 검색, 검색광고 키워드 도구).';
      if (miss > 0) t += ' 찾지 못한 키워드 ' + miss + '개는 ‘-’로 표시합니다.';
      if (stale) t += ' 최근 수집이 ' + m.age_days + '일 전입니다. 서버의 수집기를 확인해 주세요.';
      note.textContent = t; note.className = 'vol-note' + (stale ? ' warn' : ''); note.hidden = false;
    }

    // ---- 그룹 칩
    function renderChips() {
      var groups = DATA.groups || [], total = (DATA.rows || []).length;
      var h = '<button type="button" data-group="" aria-pressed="' + (state.group === '' ? 'true' : 'false') + '">전체 ' + total + '</button>';
      groups.forEach(function (g) {
        h += '<button type="button" data-group="' + esc(g.name) + '" aria-pressed="' + (state.group === g.name ? 'true' : 'false') + '">' + esc(g.name) + ' ' + g.count + '</button>';
      });
      var el = $('chips'); el.innerHTML = h; el.hidden = groups.length < 2;
    }

    // ---- 오늘 화면에 보여 줄 키워드 지정
    function setPins(p) {
      PINS = (p && p.ids) ? { ids: p.ids.slice(), max: p.max || 10 } : null;
      pinSet = {};
      if (PINS) PINS.ids.forEach(function (i) { pinSet[i] = true; });
    }
    function pinBtn(r) {
      var on = !!pinSet[r.id];
      return '<button type="button" class="pin-btn" data-pin="' + r.id + '" aria-pressed="' + (on ? 'true' : 'false') + '" aria-label="' + esc(r.keyword) + ' 오늘 화면에 표시" title="' + (on ? '오늘 화면에 표시 중 (누르면 해제)' : '오늘 화면에 표시') + '">' + (on ? '★' : '☆') + '</button>';
    }
    function refreshPinButtons() {
      Array.prototype.forEach.call(document.querySelectorAll('button[data-pin]'), function (b) {
        var on = !!pinSet[parseInt(b.getAttribute('data-pin'), 10)];
        b.setAttribute('aria-pressed', on ? 'true' : 'false'); b.textContent = on ? '★' : '☆';
        b.title = on ? '오늘 화면에 표시 중 (누르면 해제)' : '오늘 화면에 표시';
      });
    }
    function renderPinControls() {
      var t = $('pinToggle'); if (!t) return;
      t.hidden = !PINS; $('thPin').hidden = !PINS; $('colPin').hidden = !PINS;
      if (!PINS) return;
      t.setAttribute('aria-pressed', state.pinned ? 'true' : 'false'); t.querySelector('.box').textContent = state.pinned ? '✓' : '';
      $('pinToggleText').textContent = '오늘 화면 표시만 (' + PINS.ids.length + '/' + PINS.max + ')';
    }
    function pinNote(msg, warn) {
      var el = $('pinNote'); clearTimeout(pinNoteTimer);
      if (!msg) { el.hidden = true; return; }
      el.textContent = msg; el.className = 'pin-note' + (warn ? ' warn' : ''); el.hidden = false;
      pinNoteTimer = setTimeout(function () { el.hidden = true; }, 9000);
    }
    function togglePin(id, btn) {
      if (!PINS || pinBusy) return;
      var want = !pinSet[id], row = (DATA.rows || []).filter(function (x) { return x.id === id; })[0];
      pinBusy = true; if (btn) btn.setAttribute('aria-busy', 'true');
      function done() { pinBusy = false; if (btn) btn.removeAttribute('aria-busy'); }
      fetch('/api/rank/pins', {
        method: 'POST', credentials: 'same-origin', cache: 'no-store',
        headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': CSRF },
        body: JSON.stringify({ id: id, pinned: want })
      }).then(function (r) {
        return r.json().then(function (j) { return { s: r.status, j: j || {} }; }, function () { return { s: r.status, j: {} }; });
      }).then(function (res) {
        done();
        var j = res.j, n;
        if (res.s === 200 && j.ok) {
          setPins({ ids: j.ids, max: j.max }); n = PINS.ids.length;
          pinNote(want ? '‘' + (row ? row.keyword : '') + '’를 오늘 화면에 표시합니다. (' + n + '/' + PINS.max + ')' : '오늘 화면 표시를 해제했습니다. (' + n + '/' + PINS.max + ')', false);
        } else if (res.s === 409) {
          setPins({ ids: j.ids || PINS.ids, max: j.max || PINS.max });
          pinNote('오늘 화면에는 최대 ' + PINS.max + '개까지 표시할 수 있습니다. 다른 키워드의 ★를 먼저 해제해 주세요.', true);
        } else if (res.s === 404) {
          pinNote('이 키워드는 더 이상 추적되지 않습니다. 목록을 새로 불러옵니다.', true); load(false);
        } else if (res.s === 403) {
          pinNote('화면이 오래되어 저장하지 못했습니다. 새로고침한 뒤 다시 눌러 주세요.', true);
        } else {
          pinNote('저장하지 못했습니다. 잠시 뒤 다시 눌러 주세요.', true);
        }
        refreshPinButtons(); renderPinControls();
      }, function () {
        done(); pinNote('저장하지 못했습니다. 연결을 확인하고 다시 눌러 주세요.', true);
      });
    }

    // ---- 표
    function rowHtml(r, flat) {
      var d = deltaInfo(r), isOpen = state.open === r.id;
      var h = '<tr class="row' + (isOpen ? ' open' : '') + '" data-id="' + r.id + '">'
        + '<th scope="row"><button type="button" class="row-btn" aria-expanded="' + isOpen + '" aria-controls="d' + r.id + '">'
        + '<span class="kw">' + esc(r.keyword) + (r.main ? '<span class="badge-main">대표</span>' : '') + '</span>'
        + (flat ? '<span class="gtag">' + esc(r.grp) + '</span>' : '')
        + ((hasVol() && !volCol() && r.vol && volShort(r.vol)) ? '<span class="subl"><span class="vt" title="' + esc(volTip(r.vol)) + '">월 ' + esc(volShort(r.vol)) + '</span><span class="pn" title="' + esc(r.name) + '">' + esc(r.name) + '</span></span>'
            : '<span class="pn" title="' + esc(r.name) + '">' + esc(r.name) + '</span>')
        + '</button></th>'
        + (volCol() ? '<td class="vol-cell' + ((!r.vol || (r.vol.m == null)) ? ' lo' : '') + '" title="' + esc(volTip(r.vol)) + '">' + esc(volFull(r.vol)) + '</td>' : '')
        + '<td>' + rankPill(r.cur) + '</td>'
        + '<td class="dl ' + d.cls + '" aria-label="' + esc(d.label) + '">' + esc(d.t) + '</td>'
        + '<td class="sp-cell">' + '<button type="button" class="sp-btn" data-spark="' + r.id + '" aria-expanded="' + isOpen + '" aria-controls="d' + r.id + '" aria-label="' + esc(r.keyword) + ' 세부 보기" title="눌러서 세부 보기 (시간별 그래프·날짜별 표)">' + spark(r) + '<span class="sp-go" aria-hidden="true">›</span></button></td>' + (PINS ? '<td class="pin-cell">' + pinBtn(r) + '</td>' : '') + '</tr>';
      h += '<tr class="detail" id="d' + r.id + '"' + (isOpen ? '' : ' hidden') + '><td colspan="' + ncols() + '"><div class="d-body" data-for="' + r.id + '"></div></td></tr>';
      return h;
    }
    function renderTable() {
      var rows = filteredRows(), body = $('rkBody'), h = '', flat = sortKey() !== 'default';
      renderVolControls();
      if (!rows.length) {
        body.innerHTML = '';
        var eb = $('emptyBox'); eb.textContent = (state.pinned && PINS && !PINS.ids.length) ? '아직 오늘 화면에 보여 주도록 지정한 키워드가 없습니다. ‘오늘 화면 표시만’을 끄고 표의 ☆를 눌러 지정해 보세요.' : '조건에 맞는 키워드가 없습니다. 그룹·검색어·‘대표 키워드만’·‘오늘 화면 표시만’·구간 단추 설정을 확인해 주세요.'; eb.hidden = false;
        $('listSection').hidden = true;
        renderCards([]); renderAttention([]); renderTierChips();
        return;
      }
      $('emptyBox').hidden = true; $('listSection').hidden = false;
      if (flat) {
        rows.forEach(function (r) { h += rowHtml(r, true); });
      } else {
        var last = null;
        rows.forEach(function (r) {
          if (r.grp !== last) { last = r.grp; var c = rows.filter(function (x) { return x.grp === r.grp; }).length; h += '<tr class="gh"><th colspan="' + ncols() + '" scope="rowgroup">' + esc(r.grp) + ' (' + c + ')</th></tr>'; }
          h += rowHtml(r, false);
        });
      }
      body.innerHTML = h;
      $('listTitle').textContent = '키워드별 순위 (' + rows.length + '개)';
      renderCards(rows); renderAttention(rows); renderTierChips();
      if (state.open && !rows.some(function (r) { return r.id === state.open; })) { state.open = 0; syncUrl(); }
      else if (state.open) { loadDetail(state.open); }
    }

    // ---- 펼친 행: 시간별 그래프 + 일별 숫자
    function destroyChart() { if (chart) { try { chart.destroy(); } catch (e) {} chart = null; } }
    function toggleRow(id, forceOpen) {
      var wasOpen = state.open === id;
      if (wasOpen && !forceOpen) { closeRow(); return; }
      closeRow(true);
      state.open = id; syncUrl();
      var tr = document.querySelector('tr.row[data-id="' + id + '"]');
      if (!tr) return;
      tr.classList.add('open');
      tr.querySelector('.row-btn').setAttribute('aria-expanded', 'true');
      var sb = tr.querySelector('.sp-btn'); if (sb) sb.setAttribute('aria-expanded', 'true');
      var d = $('d' + id); if (d) d.hidden = false;
      loadDetail(id);
    }
    function closeRow(keepState) {
      destroyChart();
      Array.prototype.forEach.call(document.querySelectorAll('tr.row.open'), function (tr) {
        tr.classList.remove('open'); tr.querySelector('.row-btn').setAttribute('aria-expanded', 'false');
        var sb = tr.querySelector('.sp-btn'); if (sb) sb.setAttribute('aria-expanded', 'false');
      });
      Array.prototype.forEach.call(document.querySelectorAll('tr.detail'), function (tr) { tr.hidden = true; var b = tr.querySelector('.d-body'); if (b) b.innerHTML = ''; });
      if (!keepState) { state.open = 0; syncUrl(); }
    }
    function loadDetail(id) {
      var box = document.querySelector('.d-body[data-for="' + id + '"]');
      if (!box) return;
      var seq = ++detailSeq;
      box.innerHTML = '<p class="d-note" role="status">불러오는 중…</p>';
      fetch('/api/rank/detail?id=' + id + '&range=' + state.days, { credentials: 'same-origin', cache: 'no-store' })
        .then(function (r) { if (!r.ok) throw new Error('http ' + r.status); return r.json(); })
        .then(function (d) { if (seq !== detailSeq || state.open !== id) return; renderDetail(box, d); })
        .catch(function () { if (seq !== detailSeq) return; box.innerHTML = '<p class="d-note" role="alert">상세 숫자를 불러오지 못했습니다. 잠시 뒤 다시 눌러 주세요.</p>'; });
    }
    function plainRank(c) { return c == null ? '측정 없음' : (c.o ? '200위 밖' : c.r + '위'); }
    function renderDetail(box, d) {
      var h = '<div class="d-wrap">';
      h += '<div class="d-head"><b>' + esc(d.keyword) + '</b>, 상품번호 ' + esc(d.product_no) + '<br>' + esc(d.name) + '</div>';
      h += '<div class="chart-wrap"><canvas id="rkChart" role="img" aria-label="' + esc(d.keyword) + ' 시간별 순위 그래프"></canvas></div>';
      h += '<div class="d-note" id="rkChartNote"></div>';
      if (d.others && d.others.length) {
        h += '<div class="d-h3">같은 상품의 다른 키워드</div><div class="others">';
        d.others.forEach(function (o) { h += '<button type="button" data-open="' + o.id + '">' + esc(o.keyword) + '<b>' + esc(plainRank(o.cur)) + '</b></button>'; });
        h += '</div>';
      }
      h += '<div class="d-h3">날짜별 순위와 이 상품의 결제·광고</div>' + dayTable(d);
      h += '<div class="d-note">결제·광고 숫자는 키워드가 아니라 이 상품 전체의 값입니다(같은 상품의 다른 키워드 포함). 주문과 결제금액은 취소·반품을 뺀 값입니다.'
        + (d.ad ? ' 광고 숫자는 날짜가 끝난 뒤 새벽에 채워지므로 오늘 칸은 비어 있을 수 있습니다.' : (d.orders_ok ? ' 이 상품에 연결된 쇼핑검색광고 소재는 찾지 못해 광고 숫자는 표시하지 않았습니다.' : '')) + '</div>';
      h += '</div>';
      box.innerHTML = h;
      drawChart(d);
      if (box.scrollIntoView) { try { box.scrollIntoView({ block: 'nearest', behavior: REDUCED ? 'auto' : 'smooth' }); } catch (e) {} }
    }
    function dayTable(d) {
      var hasAd = !!d.ad, hasOrd = d.orders_ok;
      var h = '<div class="table-scroll"><table class="day-table"><thead><tr><th scope="col">날짜</th><th scope="col">평균 순위</th><th scope="col">최고~최저</th>';
      if (hasOrd) h += '<th scope="col">주문</th><th scope="col">결제금액</th>';
      if (hasAd) h += '<th scope="col">광고 노출</th><th scope="col">광고 클릭</th><th scope="col">광고비</th>';
      h += '</tr></thead><tbody>';
      d.daily.slice().reverse().forEach(function (x) {
        var avg = x.avg != null ? x.avg.toFixed(1) + '위' : (x.out_n ? '200위 밖' : '-');
        var rng = x.best != null ? (x.best === x.worst ? x.best + '위' : x.best + '~' + x.worst + '위') : '-';
        if (x.out_n && x.best != null) rng += ' (밖 ' + x.out_n + '시간)';
        h += '<tr><th scope="row">' + shortDate(x.date) + '</th><td>' + avg + '</td><td>' + rng + '</td>';
        if (hasOrd) h += '<td>' + fmtInt(x.orders) + '건</td><td>' + won(x.revenue) + '</td>';
        if (hasAd) h += '<td>' + fmtInt(x.imp) + '</td><td>' + fmtInt(x.clk) + '</td><td>' + won(x.cost) + '</td>';
        h += '</tr>';
      });
      return h + '</tbody></table></div>';
    }
    function niceStep(span, maxTicks) {
      var steps = [1, 2, 5, 10, 20, 25, 50, 100];
      for (var i = 0; i < steps.length; i++) if (span / steps[i] <= maxTicks) return steps[i];
      return 100;
    }
    function drawChart(d) {
      var note = $('rkChartNote'), canvas = $('rkChart');
      if (typeof Chart === 'undefined') { if (note) note.textContent = '그래프 도구를 불러오지 못했습니다. 아래 날짜별 표는 그대로 볼 수 있습니다.'; return; }
      if (!d.start || !d.newest) { if (note) note.textContent = '표시할 순위 기록이 없습니다.'; return; }
      // 시간 축을 한 시간 간격으로 채우고, 값이 없는 시각은 비워 둔다(선이 끊김)
      var labels = [], vals = [], outs = [], map = {}, i, t0 = new Date(d.start.replace(' ', 'T') + ':00'), t1 = new Date(d.newest.replace(' ', 'T') + ':00');
      d.series.forEach(function (s) { map[s[0]] = s; });
      var nums = d.series.filter(function (s) { return !s[2] && s[1] != null; }).map(function (s) { return s[1]; });
      var hasOut = d.series.some(function (s) { return s[2]; });
      var best = nums.length ? Math.min.apply(null, nums) : 1, worst = nums.length ? Math.max.apply(null, nums) : 1;
      var pad = Math.max(0.5, (worst - best) * 0.1);
      var outY = hasOut ? worst + Math.max(3, Math.round((worst - best) * 0.4)) : null;
      var yMin = Math.max(0.5, best - pad), yMax = (outY != null ? outY : worst) + pad;
      for (var t = new Date(t0.getTime()); t <= t1; t = new Date(t.getTime() + 3600000)) {
        var key = t.getFullYear() + '-' + ('0' + (t.getMonth() + 1)).slice(-2) + '-' + ('0' + t.getDate()).slice(-2) + ' ' + ('0' + t.getHours()).slice(-2) + ':00';
        var s = map[key];
        labels.push((t.getMonth() + 1) + '/' + t.getDate() + ' ' + t.getHours() + '시');
        if (!s) { vals.push(null); outs.push(false); }
        else if (s[2]) { vals.push(outY); outs.push(true); }
        else { vals.push(s[1]); outs.push(false); }
      }
      if (!nums.length && !hasOut) { if (note) note.textContent = '이 기간에는 측정된 순위가 없습니다.'; return; }
      var c = colors();
      destroyChart();
      var small = vals.length <= 48;
      chart = new Chart(canvas.getContext('2d'), {
        type: 'line',
        data: { labels: labels, datasets: [{ label: '순위', data: vals, borderColor: c.blue, backgroundColor: c.blue, borderWidth: 2, tension: 0, spanGaps: 3,
          pointRadius: function (ctx) { return outs[ctx.dataIndex] ? 4 : (small ? 2 : 0); }, pointHoverRadius: 5,
          pointStyle: function (ctx) { return outs[ctx.dataIndex] ? 'triangle' : 'circle'; },
          pointBackgroundColor: function (ctx) { return outs[ctx.dataIndex] ? c.red : c.blue; },
          pointBorderColor: function (ctx) { return outs[ctx.dataIndex] ? c.red : c.blue; } }] },
        options: {
          responsive: true, maintainAspectRatio: false, animation: REDUCED ? false : { duration: 200 },
          interaction: { mode: 'index', intersect: false },
          scales: {
            y: { reverse: true, min: yMin, max: yMax, grid: { color: c.grid }, ticks: { color: c.tick, precision: 0,
                callback: function (v) { return (outY != null && Math.abs(v - outY) < 0.01) ? '200위 밖' : v + '위'; } },
              afterBuildTicks: function (scale) {
                var lo = Math.max(1, best), hi = Math.max(worst, lo), step = niceStep(Math.max(1, hi - lo), 5);
                var ticks = [lo], v = Math.ceil((lo + 1) / step) * step;
                for (; v <= hi; v += step) ticks.push(v);
                var last = ticks[ticks.length - 1];
                if (hi > last && hi - last >= step / 2) ticks.push(hi);
                if (outY != null) ticks.push(outY);
                var seen = {};
                scale.ticks = ticks.filter(function (x) { if (seen[x]) return false; seen[x] = 1; return true; }).map(function (x) { return { value: x }; });
              } },
            x: { grid: { display: false }, ticks: { color: c.tick, maxRotation: 0, autoSkip: true, maxTicksLimit: 7 } }
          },
          plugins: { legend: { display: false },
            tooltip: { callbacks: { title: function (items) { return items.length ? items[0].label : ''; },
              label: function (ctx) { return ctx.raw == null ? '측정 없음' : (outs[ctx.dataIndex] ? '200위 밖' : ctx.raw + '위'); } } } }
        }
      });
      if (note) note.textContent = '위쪽일수록 높은 순위입니다. 끊긴 부분은 그 시간에 측정값이 없었다는 뜻이고, 빨간 삼각형은 200위 밖입니다.';
    }

    // ---- 불러오기
    function render() {
      renderStatus(); renderChips(); renderPinControls();
      var view = DATA.view;
      if (view !== 'list') {
        $('cards').hidden = true; $('attn').hidden = true; $('listSection').hidden = true;
        var eb = $('emptyBox');
        eb.textContent = (DATA.collector && DATA.collector.state === 'missing') ? '순위 수집기를 설정하면 이 화면에 키워드별 순위가 나타납니다.' : '쌓인 순위가 아직 없습니다.';
        eb.hidden = false;
        return;
      }
      destroyChart();
      renderTable();
    }
    function load(initial) {
      var qs = '/api/rank?range=' + state.days;
      return fetch(qs, { credentials: 'same-origin', cache: 'no-store' })
        .then(function (r) { if (!r.ok) throw new Error('http ' + r.status); return r.json(); })
        .then(function (d) {
          DATA = d; loadedAt = Date.now(); setPins(d.pins);
          if (state.group && (DATA.groups || []).length && !DATA.groups.some(function (g) { return g.name === state.group; })) { state.group = ''; syncUrl(); }   // 없어진 그룹이 주소에 남아 있으면 전체로
          render();
          if (initial && state.open) { var tr = document.querySelector('tr.row[data-id="' + state.open + '"]'); if (tr && tr.scrollIntoView) tr.scrollIntoView({ block: 'center' }); }
        })
        .catch(function () {
          if (DATA) return;
          $('statusLine').innerHTML = '<span class="dot bad"></span><span>순위를 불러오지 못했습니다. 잠시 뒤 새로고침해 주세요.</span>';
        });
    }

    // ---- 조작
    function syncControls() {
      Array.prototype.forEach.call(document.querySelectorAll('#rangeSeg button'), function (b) { b.setAttribute('aria-pressed', b.getAttribute('data-range') === state.days ? 'true' : 'false'); });
      var m = $('mainToggle'); m.setAttribute('aria-pressed', state.main ? 'true' : 'false'); m.querySelector('.box').textContent = state.main ? '✓' : '';
      $('sort').value = sortKey(); $('q').value = state.q;
      renderPinControls();
    }
    function openFromOutside(id) {
      var r = (DATA.rows || []).filter(function (x) { return x.id === id; })[0];
      if (!r) return;
      // 걸러진 목록에 없으면 조건을 풀어서 보여 준다
      if ((state.group && r.grp !== state.group) || (state.main && !r.main) || state.q || (state.tier && tierNum(r.cur) !== state.tier) || (volFilter() && volBucket(r) !== volFilter())) { state.group = ''; state.main = false; state.q = ''; state.tier = 0; state.vol = ''; syncControls(); renderChips(); }
      state.open = 0; renderTable();
      toggleRow(id, true);
      var tr = document.querySelector('tr.row[data-id="' + id + '"]');
      if (tr) { tr.scrollIntoView({ block: 'center', behavior: REDUCED ? 'auto' : 'smooth' }); tr.classList.add('flash'); }
    }
    function bind() {
      $('rangeSeg').addEventListener('click', function (e) {
        var b = e.target.closest('button[data-range]'); if (!b) return;
        state.days = b.getAttribute('data-range'); syncControls(); syncUrl(); load(false);
      });
      $('mainToggle').addEventListener('click', function () { state.main = !state.main; syncControls(); syncUrl(); renderTable(); });
      $('pinToggle').addEventListener('click', function () { state.pinned = !state.pinned; syncControls(); syncUrl(); renderTable(); });
      $('sort').addEventListener('change', function () { state.sort = this.value; syncUrl(); renderTable(); });
      var qt = null;
      $('q').addEventListener('input', function () { var v = this.value; clearTimeout(qt); qt = setTimeout(function () { state.q = v; syncUrl(); renderTable(); }, 120); });
      $('tierChips').addEventListener('click', function (e) {
        var b = e.target.closest('button[data-tier]'); if (!b) return;
        var n = parseInt(b.getAttribute('data-tier'), 10);
        state.tier = state.tier === n ? 0 : n; syncUrl(); renderTable();
      });
      $('volChips').addEventListener('click', function (e) {
        var b = e.target.closest('button[data-vol]'); if (!b) return;
        var k = b.getAttribute('data-vol');
        state.vol = state.vol === k ? '' : k; syncUrl(); renderTable();
      });
      if (SMALL.addEventListener) SMALL.addEventListener('change', function () { if (DATA && DATA.view === 'list') renderTable(); });
      else if (SMALL.addListener) SMALL.addListener(function () { if (DATA && DATA.view === 'list') renderTable(); });
      $('chips').addEventListener('click', function (e) {
        var b = e.target.closest('button[data-group]'); if (!b) return;
        state.group = b.getAttribute('data-group'); syncUrl(); renderChips(); renderTable();
      });
      $('rkBody').addEventListener('click', function (e) {
        var pb = e.target.closest('button[data-pin]');
        if (pb) { togglePin(parseInt(pb.getAttribute('data-pin'), 10), pb); return; }
        var other = e.target.closest('button[data-open]');
        if (other) { openFromOutside(parseInt(other.getAttribute('data-open'), 10)); return; }
        if (e.target.closest('.d-body')) return;
        var tr = e.target.closest('tr.row'); if (!tr) return;
        toggleRow(parseInt(tr.getAttribute('data-id'), 10), false);
      });
      $('attn').addEventListener('click', function (e) { var b = e.target.closest('button[data-open]'); if (b) openFromOutside(parseInt(b.getAttribute('data-open'), 10)); });
      document.addEventListener('visibilitychange', function () { if (!document.hidden && Date.now() - loadedAt > 600000) load(false); });
      setInterval(function () { if (!document.hidden && Date.now() - loadedAt > 600000) load(false); }, 60000);
    }

    syncControls(); bind(); load(true);
  })();
  </script>
</body>
</html>
"""
