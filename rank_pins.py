# -*- coding: utf-8 -*-
"""
대시보드 오늘 화면에 표시할 키워드 순위 '지정 목록' (rank_pins.py)

- 광고·순위 > 키워드 순위 화면에서 지정한 키워드(최대 10개)를 저장하고, 오늘 화면용 표시 정보를 만들어 줍니다.
- 지정 목록은 순위 데이터 폴더 안의 작은 파일(dashboard_pins.json)에만 저장합니다.
  순위 수집기가 쌓는 rank_data.db 는 이 모듈이 절대 쓰지 않습니다(읽기는 호출하는 쪽에서 합니다).
- 서버 한 프로세스 안의 여러 스레드가 동시에 읽고 쓰므로 잠금으로 묶고, 저장은 임시 파일에 쓴 뒤 바꿔치기합니다.
- 10개 제한도 여기서 막습니다(화면에서 막는 것만으로는 폰과 PC가 동시에 누를 때 11개가 될 수 있습니다).
- 순위 서비스 접속 주소·열쇠는 다루지 않습니다.
"""
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone

MAX_PINS = 10
PINS_FILE = "dashboard_pins.json"
KST = timezone(timedelta(hours=9))

_lock = threading.Lock()


def _path(base_dir):
    return os.path.join(base_dir, PINS_FILE)


def _clean(raw):
    """파일에서 읽은 값을 '양의 정수, 중복 없음, 최대 10개'로 정리 (망가진 값은 버림)"""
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
    -> (상태, 목록). 상태: 'ok' | 'limit'(이미 10개) | 'error'(저장 실패)"""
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


def build_panel(ids, payload, label_fn=None):
    """오늘 화면에 실을 정보. ids: 지정 목록, payload: 순위 목록(하루 범위)의 계산 결과.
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
        panel["items"].append({
            "id": tid,
            "keyword": r.get("keyword") or "",
            "name": r.get("name") or "",
            "main": 1 if r.get("main") else 0,
            "cur": ({"r": cur.get("r"), "o": cur.get("o")} if cur else None),
            "cur_label": (label(cur["ts"]) if cur and cur.get("ts") and cur.get("ts") != newest else ""),
            "d24": r.get("d24"),
            "spark": r.get("spark") or [],
            "best": r.get("best"), "worst": r.get("worst"),
            "out_n": r.get("out_n") or 0, "n": r.get("n") or 0,
        })
    return panel
