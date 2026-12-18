# -*- coding: utf-8 -*-
"""
대시보드 오늘 화면에 표시할 키워드 순위 '지정 목록' (rank_pins.py)

- 광고·순위 > 키워드 순위 화면에서 지정한 키워드(최대 20개)를 저장하고, 오늘 화면용 표시 정보를 만들어 줍니다.
- 지정 목록은 순위 데이터 폴더 안의 작은 파일(dashboard_pins.json)에만 저장합니다.
  순위 수집기가 쌓는 rank_data.db 는 이 모듈이 절대 쓰지 않습니다(읽기는 호출하는 쪽에서 합니다).
- 서버 한 프로세스 안의 여러 스레드가 동시에 읽고 쓰므로 잠금으로 묶고, 저장은 임시 파일에 쓴 뒤 바꿔치기합니다.
- 20개 제한도 여기서 막습니다(화면에서 막는 것만으로는 폰과 PC가 동시에 누를 때 21개가 될 수 있습니다).
- 순위 서비스 접속 주소·열쇠는 다루지 않습니다.
"""
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone

MAX_PINS = 20
PINS_FILE = "dashboard_pins.json"
KST = timezone(timedelta(hours=9))

_lock = threading.Lock()


def _path(base_dir):
    return os.path.join(base_dir, PINS_FILE)


def _clean(raw):
    """파일에서 읽은 값을 '양의 정수, 중복 없음, 최대 20개'로 정리 (망가진 값은 버림)"""
    out, seen = [], set()
    if not isinstance(raw, list):
        return out
    for x in raw:
        if isinstance(x, bool) or not isinstance(x, int):
            continue
        if x <= 0 or x in seen:
            continue
        seen.add(x)
        out.append(x)
        if len(out) >= MAX_PINS:
            break
    return out


def _read(base_dir):
    try:
        with open(_path(base_dir), "r", encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, ValueError):
        return []
    return _clean(d.get("ids") if isinstance(d, dict) else None)


def load(base_dir):
    """지정한 키워드 번호 목록(지정한 순서). 파일이 없거나 망가졌으면 빈 목록."""
    with _lock:
        return _read(base_dir)


def _write(base_dir, ids):
    path = _path(base_dir)
    tmp = path + ".tmp"
    body = json.dumps(
        {"v": 1, "ids": ids, "updated": datetime.now(KST).isoformat(timespec="seconds")},
        ensure_ascii=False,
    )
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
    last = None
    for _ in range(5):          # 윈도우에서 다른 프로그램이 잠깐 파일을 잡고 있어도 몇 번 다시 시도
        try:
            os.replace(tmp, path)
            return
        except OSError as e:
            last = e
            time.sleep(0.05)
    raise last


def update(base_dir, tid, pinned, active_ids=None):
    """키워드 하나를 지정(pinned=True)하거나 해제(False).
    active_ids: 지금 추적 중인 키워드 번호 집합. 주면 추적이 끝난 지정은 이번 저장에서 함께 정리합니다
    (비어 있거나 None이면 정리하지 않습니다).
    -> (상태, 목록). 상태: 'ok' | 'limit'(이미 20개) | 'error'(저장 실패)"""
    with _lock:
        raw = _read(base_dir)
        cur = [i for i in raw if (not active_ids or i in active_ids)]
        if pinned:
            if tid not in cur:
                if len(cur) >= MAX_PINS:
                    return "limit", cur
                cur.append(tid)
        else:
            cur = [i for i in cur if i != tid]
        if cur != raw:
            try:
                _write(base_dir, cur)
            except OSError:
                return "error", raw
        return "ok", cur


def build_panel(ids, payload, label_fn=None, group_fn=None, last_group="기타"):
    """오늘 화면에 실을 정보. ids: 지정 목록, payload: 순위 목록(하루 범위)의 계산 결과.
    group_fn(상품명) -> 묶음 이름 을 주면 키워드를 상품 묶음별로 나눕니다(통계의 카테고리 규칙을 넘겨 받음):
    묶음 순서는 순위 시트의 줄 순서(그 묶음의 키워드가 시트에서 가장 먼저 나오는 자리)대로, last_group 은 항상 맨 아래,
    묶음 안은 아래의 검색수 순서를 그대로 유지합니다.
    지정이 하나도 없으면 None(구역을 아예 숨김)."""
    if not ids:
        return None
    label = label_fn or str
    col = (payload or {}).get("collector") or {}
    panel = {
        "show": True, "max": MAX_PINS,
        "level": col.get("level") or "", "message": col.get("message") or "",
        "as_of": None, "as_of_label": "", "items": [], "missing": 0,
    }
    if not payload or payload.get("view") != "list":
        return panel                      # 순위 기록이 아직 없거나 읽지 못함: 안내 문구만 나감
    newest = payload.get("newest")
    panel["as_of"] = newest
    panel["as_of_label"] = label(newest) if newest else ""
    rows = {r["id"]: r for r in (payload.get("rows") or [])}
    for tid in ids:
        r = rows.get(tid)
        if r is None:                     # 추적이 끝났거나 서비스에서 빠진 키워드
            panel["missing"] += 1
            continue
        cur = r.get("cur")
        vol = r.get("vol")                # 월 검색수(순위 모듈이 붙여 준 값, 없으면 None)
        panel["items"].append({
            "id": tid,
            "keyword": r.get("keyword") or "",
            "name": r.get("name") or "",
            "ord": r.get("ord"),              # 순위 시트에서의 줄 순서(묶음 순서를 정하는 데 씀)
            "main": 1 if r.get("main") else 0,
            "cur": ({"r": cur.get("r"), "o": cur.get("o")} if cur else None),
            "cur_label": (label(cur["ts"]) if cur and cur.get("ts") and cur.get("ts") != newest else ""),
            "d24": r.get("d24"),
            "spark": r.get("spark") or [],
            "best": r.get("best"), "worst": r.get("worst"),
            "out_n": r.get("out_n") or 0, "n": r.get("n") or 0,
            "vol": ({"m": vol.get("m"), "ml": 1 if vol.get("ml") else 0} if isinstance(vol, dict) else None),
        })
    # 월 검색수가 하나라도 있으면 검색수 많은 키워드가 위로(값이 없는 키워드는 맨 아래, 같으면 순위 높은 순, 그래도 같으면 지정한 순서).
    # 검색수 자료가 전혀 없으면 예전처럼 지정한 순서 그대로.
    panel["by_vol"] = 1 if any(vol_key(it["vol"]) >= 0 for it in panel["items"]) else 0
    if panel["by_vol"]:
        panel["items"].sort(key=lambda it: (-vol_key(it["vol"]), _rank_key(it.get("cur"))))
    if group_fn is not None:
        _group_items(panel, group_fn, last_group)
    return panel


def _ord_key(o):
    return o if isinstance(o, (int, float)) and not isinstance(o, bool) else 10 ** 9


def _group_items(panel, group_fn, last_group):
    """항목마다 'grp'(묶음 이름)를 붙이고, 묶음 순서대로 늘어놓음(묶음 안 순서는 그대로 = 안정 정렬).
    묶음을 못 구한 항목(함수 오류·빈 값)은 last_group 으로 모음."""
    items = panel["items"]
    for it in items:
        try:
            g = group_fn(it.get("name") or "")
        except Exception:
            g = None
        g = str(g).strip() if g else ""
        it["grp"] = g or last_group
    first = {}
    for it in items:
        first[it["grp"]] = min(first.get(it["grp"], 10 ** 9), _ord_key(it.get("ord")))
    names = sorted(first, key=lambda g: (g == last_group, first[g], g))
    idx = {g: i for i, g in enumerate(names)}
    items.sort(key=lambda it: idx[it["grp"]])
    panel["groups"] = [{"name": g, "n": sum(1 for it in items if it["grp"] == g)} for g in names]


def vol_key(v):
    """월 검색수 정렬용 값: 숫자는 그대로, '10 미만'은 0, 값이 없으면 -1"""
    if not isinstance(v, dict):
        return -1
    m = v.get("m")
    if isinstance(m, (int, float)) and not isinstance(m, bool):
        return m
    return 0 if v.get("ml") else -1


def _rank_key(cur):
    """같은 검색수끼리는 순위 높은 순: 200위 밖은 201, 측정 없음은 맨 뒤"""
    if not cur:
        return 9999
    if cur.get("o"):
        return 201
    r = cur.get("r")
    return r if isinstance(r, (int, float)) else 9999


# ---------------------------------------------------------------- 30분 화면: 방문자 변화 원인 힌트
# 30분 방문자가 어제 같은 시간보다 크게 늘거나 줄었을 때만, 지정한 관심 키워드의 최근 순위 변화를 한 줄로 알려 줍니다.
# 평소(변화가 작을 때)에는 아무것도 내지 않아서 화면이 복잡해지지 않습니다. 순위 데이터는 읽기만 합니다.
HINT_MIN_BASE = 30          # 어제 같은 시간 방문자가 이보다 적으면 비율이 흔들려서 판단하지 않음
HINT_PCT = 20.0             # 어제 같은 시간 대비 이 % 이상 늘거나 줄었을 때만 힌트를 냄
HINT_LOOKBACK = 3           # 지금 순위를 직전 몇 시간의 순위와 비교하는지
HINT_MAX_AGE_HOURS = 3.0    # 순위 기록이 이보다 오래됐으면 힌트를 내지 않음(낡은 값으로 원인을 말하면 오해를 부름)
HINT_MIN_MOVE = 2           # 이 순위 이상 움직였거나 색 단계(순조로움~심각)가 바뀐 것만 '변했다'고 봄
HINT_MAX_SHOWN = 3          # 화면에 이름까지 보여 주는 키워드 수(나머지는 '외 N개')
OUT_RANK = 201              # 200위 밖은 201위로 보고 비교


def rank_tier(v):
    """순위 -> 색 단계 1~5 (순위 화면·오늘 화면과 같은 규칙: 3·12·20·40위 경계, 200위 밖은 5단계)"""
    if v <= 3:
        return 1
    if v <= 12:
        return 2
    if v <= 20:
        return 3
    if v <= 40:
        return 4
    return 5


def _spark_val(x):
    """순위 그래프 값 -> 순위 숫자(200위 밖은 201, 측정 없음은 None)"""
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return None
    if x > 0:
        return int(x)
    if x < 0:
        return OUT_RANK
    return None


def _cell(v):
    return {"r": None, "o": 1} if v >= OUT_RANK else {"r": v, "o": 0}


def _naive(dt):
    return dt.replace(tzinfo=None) if getattr(dt, "tzinfo", None) else dt


def _pct_text(p):
    return "%.1f%%" % abs(p)


def hint_trigger(comp):
    """방문자 변화가 힌트를 낼 만큼 큰지만 먼저 판단(순위 데이터를 읽기 전에 거르는 용도).
    큰 변화면 (방향, 증감률%, 어제 같은 시간 방문자, 증감 인원), 아니면 None."""
    if not comp or not isinstance(comp, dict):
        return None
    base, pct, diff = comp.get("base"), comp.get("pct"), comp.get("diff")
    if any(isinstance(x, bool) or not isinstance(x, (int, float)) for x in (base, pct, diff)):
        return None
    if base < HINT_MIN_BASE:
        return None
    pct = round(float(pct), 1)
    if abs(pct) < HINT_PCT:
        return None
    return ("down" if pct < 0 else "up"), pct, base, diff


def build_hint(panel, comp, comp_week, now):
    """panel: build_panel 결과(지정 키워드의 순위), comp: 어제 같은 시간 대비 30분 방문자 비교(base·diff·pct·pct_str),
    comp_week: 1주일 전 비교(없어도 됨), now: 지금 시각.
    힌트를 낼 상황이 아니면 None. 낼 때는 화면에 그대로 그릴 수 있는 값을 돌려줍니다."""
    if not panel or not panel.get("items"):
        return None
    trig = hint_trigger(comp)
    if trig is None:
        return None
    direction, pct, base, diff = trig

    as_of = panel.get("as_of")
    try:
        asof_dt = datetime.fromisoformat(str(as_of))
        age_h = (_naive(now) - _naive(asof_dt)).total_seconds() / 3600.0
    except (TypeError, ValueError):
        return None
    if age_h > HINT_MAX_AGE_HOURS:
        return None

    measured, moved = 0, []
    items = panel["items"]
    for it in items:
        sp = it.get("spark") or []
        if len(sp) < 2:
            continue
        cur_v = _spark_val(sp[-1])
        if cur_v is None:                                   # 이번 정각 측정이 없는 키워드는 판단에서 뺌
            continue
        prev = [v for v in (_spark_val(x) for x in sp[-1 - HINT_LOOKBACK:-1]) if v is not None]
        if not prev:
            continue
        measured += 1
        if direction == "down":
            ref = min(prev)                                  # 직전 몇 시간 중 가장 좋았던 순위
            gap = cur_v - ref
            hit = gap >= HINT_MIN_MOVE or rank_tier(cur_v) > rank_tier(ref)
        else:
            ref = max(prev)                                  # 직전 몇 시간 중 가장 나빴던 순위
            gap = ref - cur_v
            hit = gap >= HINT_MIN_MOVE or rank_tier(cur_v) < rank_tier(ref)
        if hit and gap > 0:
            moved.append({"id": it.get("id"), "keyword": it.get("keyword") or "", "a": _cell(ref), "b": _cell(cur_v), "gap": gap})
    if measured == 0:
        return None
    moved.sort(key=lambda m: (-m["gap"], m["keyword"]))

    cur_count = int(base + diff)
    word = "적어요" if direction == "down" else "많아요"
    headline = "30분 방문자 %s명, 어제 같은 시간(%s명)보다 %s %s" % (format(cur_count, ","), format(int(base), ","), _pct_text(pct), word)
    week_text = ""
    if isinstance(comp_week, dict) and comp_week.get("pct_str") and comp_week.get("pct_str") != "비교 불가":
        week_text = "1주일 전 같은 시간 대비 %s" % comp_week["pct_str"]
    n = len(moved)
    if direction == "down":
        level = "alert" if n else "notice"
        badge = "순위 하락" if n else "순위는 그대로"
        verdict = ("관심 키워드 %d개의 순위가 최근 %d시간 안에 떨어졌어요." % (n, HINT_LOOKBACK)) if n else \
                  "관심 키워드 순위는 떨어지지 않았어요. 순위 말고 다른 원인(광고, 이벤트, 외부 유입 등)을 살펴보세요."
        basis = "직전 %d시간 중 가장 좋았던 순위와 비교" % HINT_LOOKBACK
    else:
        level = "ok" if n else "quiet"
        badge = "순위 상승" if n else "순위는 그대로"
        verdict = ("관심 키워드 %d개의 순위가 최근 %d시간 안에 올랐어요." % (n, HINT_LOOKBACK)) if n else \
                  "관심 키워드 순위는 변하지 않았어요. 광고나 이벤트, 외부 유입 영향일 수 있어요."
        basis = "직전 %d시간 중 가장 나빴던 순위와 비교" % HINT_LOOKBACK
    return {
        "show": True, "dir": direction, "level": level, "badge": badge,
        "headline": headline, "week_text": week_text, "verdict": verdict, "basis": basis,
        "as_of_label": panel.get("as_of_label") or "",
        "items": [{k: m[k] for k in ("id", "keyword", "a", "b")} for m in moved[:HINT_MAX_SHOWN]],
        "more": max(0, n - HINT_MAX_SHOWN), "moved_n": n, "measured": measured, "total": len(items),
    }
