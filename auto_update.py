"""
자동 업데이트 (호구다 실시간 매출 대시보드용)

역할
    매일 정해진 시각(기본 새벽 3시)에, 깃허브 최신 코드를 자동으로 적용합니다.
    '최신 버전으로 업데이트' 버튼은 그대로 쓸 수 있고, 이 기능은 같은 업데이트 장치(updater.py)를 그대로 불러다 씁니다.
    (그래서 문법 검사·실행 테스트·백업·'켜지지 않으면 자동 되돌리기' 안전장치가 똑같이 적용됩니다.)

동작
    - 이 서버가 run_dashboard.py(감독 실행기) 아래에서 돌고 있을 때만 자동 적용합니다. (재시작을 맡길 곳이 있어야 하므로)
    - 설정한 시각부터 90분 안에 하루 한 번만 실행합니다. 그 시각에 서버가 꺼져 있었어도, 90분 안에 켜지면 이어서 합니다.
    - 깃허브에 연결이 안 되면 10분 뒤에 다시 시도합니다 (90분 범위 안에서).
    - 새 버전이 이미 한 번 실패했으면 같은 버전은 다시 시도하지 않습니다 (새로 올라오면 다시 시도).
    - 바뀐 파일이 있으면 서버가 5~10초 다시 시작되고, 바뀐 파일이 없으면 아무 일도 없습니다.
    - 최상위 *.py와 static/ 파일만 대상입니다. .bat, run_dashboard.py, updater.py, .env, DB 등은 건드리지 않습니다.

설정 (화면: /admin/update 의 '자동 업데이트' 카드. 파일: auto_update.json)
    {"enabled": true, "hour": 3}
    기록 파일: auto_update_state.json (마지막 실행 결과·예약 상태)
"""

import hmac
import json
import os
import threading
import time
import urllib.parse
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
SETTINGS_FILE = "auto_update.json"
STATE_FILE = "auto_update_state.json"
DEFAULT_SETTINGS = {"enabled": True, "hour": 3}
WINDOW_MINUTES = 90          # 설정 시각부터 이 시간 안에서만 실행 (서버가 늦게 켜져도 따라잡기)
RETRY_MINUTES = 10           # 깃허브 연결 실패 시 재시도 간격
BUSY_RETRY_MINUTES = 5       # 다른 업데이트가 진행 중일 때 재시도 간격
TICK_SECONDS = 20
START_DELAY_SECONDS = 20     # 서버가 켜진 직후에는 잠시 기다렸다가 시작

_state_lock = threading.Lock()


# ---------------------------------------------------------------------------
# 시간 / 파일
# ---------------------------------------------------------------------------
def _now():
    return datetime.now(KST)


def _read_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else default
    except (OSError, ValueError):
        return default


def _write_json_atomic(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def load_settings(base_dir):
    raw = _read_json(os.path.join(base_dir, SETTINGS_FILE), {})
    enabled = raw.get("enabled", DEFAULT_SETTINGS["enabled"])
    hour = raw.get("hour", DEFAULT_SETTINGS["hour"])
    if not isinstance(enabled, bool):
        enabled = DEFAULT_SETTINGS["enabled"]
    if isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 23:
        hour = DEFAULT_SETTINGS["hour"]
    return {"enabled": enabled, "hour": hour}


def save_settings(base_dir, enabled=None, hour=None):
    cur = load_settings(base_dir)
    if enabled is not None:
        cur["enabled"] = bool(enabled)
    if hour is not None:
        cur["hour"] = int(hour)
    _write_json_atomic(os.path.join(base_dir, SETTINGS_FILE), cur)
    return cur


def load_state(base_dir):
    return _read_json(os.path.join(base_dir, STATE_FILE), {})


def _save_state(base_dir, state):
    with _state_lock:
        _write_json_atomic(os.path.join(base_dir, STATE_FILE), state)


def _record(base_dir, state, kind, text, sha="", ok=True, done_today=None, retry_in_minutes=None, now=None):
    """마지막 결과를 기록. done_today=날짜 문자열이면 오늘은 끝, retry_in_minutes면 그 뒤에 다시 시도."""
    now = now or _now()
    state["last"] = {"at": now.isoformat(timespec="seconds"), "kind": kind, "ok": bool(ok), "text": text, "sha": sha}
    if done_today:
        state["done_date"] = done_today
        state.pop("next_try_at", None)
    if retry_in_minutes:
        state["next_try_at"] = (now + timedelta(minutes=retry_in_minutes)).timestamp()
    _save_state(base_dir, state)


def _log(U, base_dir, ok, detail):
    try:
        U._log(base_dir, "자동 업데이트", ok, detail[:200])
    except Exception:
        pass


# ---------------------------------------------------------------------------
# 한 번 실행 / 시각 확인
# ---------------------------------------------------------------------------
def _run_once(base_dir, now):
    """오늘 실행할 차례일 때 호출. 결과를 기록하고 짧은 상태 문자열을 돌려줌 (시험용)."""
    import updater as U

    today = now.strftime("%Y-%m-%d")
    state = load_state(base_dir)

    if os.environ.get(U.SUPERVISED_ENV) != "1":
        _record(base_dir, state, "skipped", "자동 재시작이 연결되어 있지 않아 건너뛰었습니다 (run_dashboard.py로 켜야 자동 적용됩니다).",
                ok=False, done_today=today, now=now)
        _log(U, base_dir, False, "감독 실행기 없이 실행 중이라 건너뜀")
        return "skipped-unsupervised"

    cfg = U._config()
    if not cfg["ok"]:
        _record(base_dir, state, "skipped", "깃허브 설정(.env)이 없어 건너뛰었습니다.", ok=False, done_today=today, now=now)
        _log(U, base_dir, False, "깃허브 설정 없음")
        return "skipped-config"

    try:
        latest = U.fetch_latest(cfg)
    except U.UpdateError as e:
        _record(base_dir, state, "retry", f"깃허브에 연결하지 못했습니다. {RETRY_MINUTES}분 뒤 다시 시도합니다. ({str(e)[:120]})",
                ok=False, retry_in_minutes=RETRY_MINUTES, now=now)
        _log(U, base_dir, False, "깃허브 연결 실패 - 재시도 예정")
        return "retry-network"
    sha = latest["sha"]

    cur = U.read_state(base_dir) or {}
    if cur.get("sha") == sha:
        _record(base_dir, state, "uptodate", "이미 최신 버전이라 할 일이 없었습니다.", sha=sha[:7], done_today=today, now=now)
        _log(U, base_dir, True, f"이미 최신 sha={sha[:7]}")
        return "uptodate"

    rolled = _read_json(os.path.join(base_dir, U.LAST_ERROR_FILE), {})   # 감독 실행기가 '켜지지 않아 되돌린' 버전 기록
    if state.get("failed_sha") == sha or (rolled.get("sha") and rolled.get("sha") == sha):
        _record(base_dir, state, "skipped", "이 버전은 이전 자동 업데이트에서 실패해 다시 시도하지 않았습니다. 새 버전이 올라오면 다시 시도합니다.",
                sha=sha[:7], ok=False, done_today=today, now=now)
        _log(U, base_dir, False, f"이전에 실패한 버전이라 건너뜀 sha={sha[:7]}")
        return "skipped-failed-before"

    if not U._apply_lock.acquire(blocking=False):
        _record(base_dir, state, "retry", f"다른 업데이트가 진행 중이라 {BUSY_RETRY_MINUTES}분 뒤 다시 시도합니다.", sha=sha[:7],
                ok=False, retry_in_minutes=BUSY_RETRY_MINUTES, now=now)
        return "retry-busy"
    try:
        try:
            result = U.apply_update(base_dir)
        except U.UpdateError as e:
            state["failed_sha"] = sha
            _record(base_dir, state, "failed", f"업데이트가 중단되어 현재 버전을 그대로 유지합니다: {str(e)[:160]}",
                    sha=sha[:7], ok=False, done_today=today, now=now)
            _log(U, base_dir, False, f"{str(e)[:150]}")
            return "failed"
        except Exception as e:  # 예상 못 한 오류도 서버는 그대로
            state["failed_sha"] = sha
            _record(base_dir, state, "failed", f"예상하지 못한 오류로 중단되었습니다 ({type(e).__name__}). update_log.txt를 확인하세요.",
                    sha=sha[:7], ok=False, done_today=today, now=now)
            _log(U, base_dir, False, type(e).__name__)
            return "failed"

        try:  # 화면 캐시 갱신
            U._remote_cache.update(at=0.0, value=None)
            U._version_cache["at"] = 0.0
        except Exception:
            pass
        files = result.get("files", [])
        state.pop("failed_sha", None)
        if result.get("restart"):
            text = f"새 버전 {result.get('sha', '-')} 적용 완료 (파일 {len(files)}개). 서버를 다시 시작했습니다."
        elif result.get("changed"):
            text = f"새 버전 {result.get('sha', '-')} 적용 완료 (파일 {len(files)}개, 재시작 없이 반영)."
        else:
            text = f"새 버전 {result.get('sha', '-')} 확인 - 서버에 반영할 변경 파일은 없었습니다."
        _record(base_dir, state, "applied", text, sha=str(result.get("sha", ""))[:7], done_today=today, now=now)
        _log(U, base_dir, True, f"sha={result.get('sha', '-')} files={len(files)} restart={bool(result.get('restart'))}")
        if result.get("restart"):
            U.schedule_restart()
        return "applied-restart" if result.get("restart") else "applied"
    finally:
        U._apply_lock.release()


def tick(base_dir, now=None):
    """주기적으로 호출. 실행할 때가 아니면 아무것도 안 하고 이유를 돌려줌."""
    now = now or _now()
    st = load_settings(base_dir)
    if not st["enabled"]:
        return "off"
    start = now.replace(hour=st["hour"], minute=0, second=0, microsecond=0)
    if now < start:
        return "wait"
    if now >= start + timedelta(minutes=WINDOW_MINUTES):
        return "late"
    state = load_state(base_dir)
    if state.get("done_date") == now.strftime("%Y-%m-%d"):
        return "done"
    if float(state.get("next_try_at", 0) or 0) > now.timestamp():
        return "backoff"
    return _run_once(base_dir, now)


def next_run_text(base_dir, now=None):
    now = now or _now()
    st = load_settings(base_dir)
    if not st["enabled"]:
        return ""
    state = load_state(base_dir)
    start = now.replace(hour=st["hour"], minute=0, second=0, microsecond=0)
    done_today = state.get("done_date") == now.strftime("%Y-%m-%d")
    if done_today or now >= start + timedelta(minutes=WINDOW_MINUTES):
        start = start + timedelta(days=1)
    return start.strftime("%Y-%m-%d %H:%M")


def _loop(base_dir):
    time.sleep(START_DELAY_SECONDS)
    while True:
        try:
            tick(base_dir)
        except Exception as e:  # 이 기능의 문제가 대시보드에 영향을 주지 않게
            try:
                import updater as U
                _log(U, base_dir, False, f"자동 업데이트 점검 오류 {type(e).__name__}")
            except Exception:
                pass
        time.sleep(TICK_SECONDS)


def start_auto_update_thread(base_dir):
    t = threading.Thread(target=_loop, args=(base_dir,), name="auto-update", daemon=True)
    t.start()
    return t


# ---------------------------------------------------------------------------
# 화면 / API  (/admin/update 페이지에 '자동 업데이트' 카드를 끼워 넣음)
# ---------------------------------------------------------------------------
_MARKER = '<section class="card" aria-labelledby="h-bk">'

_PANEL = r"""<style>
  #auto-update-panel .au-controls { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 20px; margin-top: 12px; }
  #auto-update-panel .au-check { display: inline-flex; align-items: center; gap: 10px; min-height: 44px; margin: 0; font-size: 15px;
         color: var(--text-primary); cursor: pointer; touch-action: manipulation; }
  #auto-update-panel .au-check input { width: 20px; height: 20px; margin: 0; accent-color: var(--accent); }
  #auto-update-panel .au-hour { display: inline-flex; align-items: center; gap: 10px; margin: 0; }
  #auto-update-panel select { min-height: 44px; padding: 8px 12px; font: inherit; font-size: 16px; color: var(--text-primary);
         background-color: var(--field-bg); border: 1px solid var(--border); border-radius: 8px; font-variant-numeric: tabular-nums; }
  #auto-update-panel #au-msg { margin-top: 8px; font-size: 14px; min-height: 20px; }
  #auto-update-panel #au-msg.ok { color: var(--ok); } #auto-update-panel #au-msg.bad { color: var(--bad); }
  #auto-update-panel .au-last-bad { color: var(--bad); } #auto-update-panel .au-last-ok { color: var(--ok); }
</style>
<section class="card" id="auto-update-panel" aria-labelledby="h-auto">
  <h2 id="h-auto">자동 업데이트</h2>
  <div class="row"><span class="k">상태</span><span class="v" id="au-chip">확인 중…</span></div>
  <div class="row"><span class="k">다음 실행</span><span class="v" id="au-next">-</span></div>
  <div class="row"><span class="k">마지막 결과</span><span class="v" id="au-last">-</span></div>
  <div class="au-controls">
    <label class="au-check"><input type="checkbox" id="au-enabled" name="au-enabled"> 매일 자동으로 최신 버전 적용</label>
    <label class="au-hour" for="au-hour">실행 시각
      <select id="au-hour" name="au-hour" autocomplete="off">%OPTIONS%</select>
    </label>
  </div>
  <div id="au-msg" role="status" aria-live="polite"></div>
  <p class="muted">정해 둔 시각에 깃허브 최신 버전이 있으면 알아서 적용합니다. 바뀐 파일이 있으면 서버가 5~10초 다시 시작되고, 새 버전이 켜지지 못하면 자동으로 이전 버전으로 되돌립니다. 서버를 껐다 켜도 설정은 유지됩니다. .bat·감독 실행기(run_dashboard.py) 같은 보호 파일은 자동으로 바뀌지 않습니다.</p>
</section>
<script>
(function () {
  var CSRF = %CSRF%;
  var $ = function (id) { return document.getElementById(id); };
  function fmt(iso) {
    if (!iso) return '-';
    var d = new Date(iso); if (isNaN(d)) return iso;
    return new Intl.DateTimeFormat('ko-KR', { dateStyle: 'medium', timeStyle: 'short', timeZone: 'Asia/Seoul' }).format(d);
  }
  function setMsg(t, k) { var m = $('au-msg'); m.textContent = t || ''; m.className = k || ''; }
  function render(s) {
    $('au-enabled').checked = !!s.enabled;
    $('au-hour').value = String(s.hour);
    $('au-chip').innerHTML = s.enabled ? '<span class="chip ok">켜짐</span>' : '<span class="chip warn">꺼짐</span>';
    if (s.enabled && !s.supervised) $('au-chip').innerHTML += ' <span class="chip warn">자동 재시작 연결 안 됨</span>';
    $('au-next').textContent = s.enabled && s.next_run ? s.next_run : '-';
    var l = s.last, el = $('au-last');
    if (l) {
      el.textContent = fmt(l.at) + ' · ' + l.text;
      el.className = 'v ' + (l.ok ? 'au-last-ok' : 'au-last-bad');
    } else { el.textContent = '아직 실행 기록이 없습니다.'; el.className = 'v'; }
  }
  function call(method, body) {
    var opt = { method: method, cache: 'no-store', headers: { 'X-CSRF-Token': CSRF } };
    if (body) { opt.headers['Content-Type'] = 'application/json'; opt.body = JSON.stringify(body); }
    return fetch('/api/admin/auto-update', opt).then(function (r) {
      return r.json().catch(function () { return {}; }).then(function (j) { j._status = r.status; return j; });
    });
  }
  function save() {
    setMsg('저장하는 중…', '');
    call('POST', { enabled: $('au-enabled').checked, hour: parseInt($('au-hour').value, 10) }).then(function (r) {
      if (r._status === 200 && r.ok) { render(r); setMsg('저장했어요.', 'ok'); }
      else { setMsg(r.error || '저장하지 못했습니다.', 'bad'); load(); }
    }).catch(function () { setMsg('서버에 연결하지 못했습니다.', 'bad'); });
  }
  function load() {
    call('GET').then(function (r) { if (r._status === 200) render(r); else setMsg(r.error || '상태를 불러오지 못했습니다.', 'bad'); })
      .catch(function () { setMsg('서버에 연결하지 못했습니다.', 'bad'); });
  }
  $('au-enabled').addEventListener('change', save);
  $('au-hour').addEventListener('change', save);
  load();
})();
</script>
"""


def _panel_html(csrf):
    options = "".join(f'<option value="{h}">{h:02d}:00</option>' for h in range(24))
    return _PANEL.replace("%OPTIONS%", options).replace("%CSRF%", json.dumps(csrf))


def register_auto_update(app, base_dir, login_required):
    from flask import jsonify, request, session

    base_dir = os.path.abspath(base_dir)

    def _status():
        import updater as U
        st = load_settings(base_dir)
        state = load_state(base_dir)
        last = state.get("last")
        rolled = _read_json(os.path.join(base_dir, U.LAST_ERROR_FILE), {})
        if last and last.get("kind") == "applied" and rolled.get("sha") and str(rolled["sha"])[:7] == last.get("sha"):
            last = dict(last, ok=False, text=f"새 버전 {last.get('sha')}이 켜지지 못해 자동으로 이전 버전으로 되돌렸습니다. 저장소 코드를 확인해 주세요.")
        return {"ok": True, "enabled": st["enabled"], "hour": st["hour"],
                "supervised": os.environ.get(U.SUPERVISED_ENV) == "1",
                "next_run": next_run_text(base_dir), "last": last}

    def _json(obj, status=200):
        resp = jsonify(obj)
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["X-Content-Type-Options"] = "nosniff"
        return resp, status

    @app.route("/api/admin/auto-update", methods=["GET", "POST"])
    @login_required
    def _auto_update_api():
        if request.method == "GET":
            return _json(_status())
        sent = request.headers.get("X-CSRF-Token", "")
        expected = session.get("upd_csrf", "")
        if not expected or not hmac.compare_digest(sent.encode(), expected.encode()):
            return _json({"ok": False, "error": "요청이 올바르지 않습니다. 페이지를 새로고침한 뒤 다시 시도하세요."}, 403)
        origin = request.headers.get("Origin")
        if origin and urllib.parse.urlparse(origin).netloc != request.host:
            return _json({"ok": False, "error": "다른 사이트에서 온 요청은 허용되지 않습니다."}, 403)
        body = request.get_json(silent=True) if request.is_json else None
        if not isinstance(body, dict):
            return _json({"ok": False, "error": "요청 형식이 올바르지 않습니다."}, 400)
        enabled = body.get("enabled")
        hour = body.get("hour")
        if enabled is not None and not isinstance(enabled, bool):
            return _json({"ok": False, "error": "켜짐/꺼짐 값이 올바르지 않습니다."}, 400)
        if hour is not None and (isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 23):
            return _json({"ok": False, "error": "실행 시각은 0~23시 사이여야 합니다."}, 400)
        try:
            save_settings(base_dir, enabled=enabled, hour=hour)
        except OSError:
            return _json({"ok": False, "error": "설정을 저장하지 못했습니다. 폴더 쓰기 권한을 확인하세요."}, 500)
        try:
            import updater as U
            U._log(base_dir, "자동업데이트설정", True, f"enabled={enabled} hour={hour}")
        except Exception:
            pass
        return _json(_status())

    @app.after_request
    def _inject_panel(resp):
        try:
            if request.path != "/admin/update" or resp.status_code != 200 or resp.mimetype != "text/html":
                return resp
            csrf = session.get("upd_csrf")
            if not csrf:
                return resp
            html = resp.get_data(as_text=True)
            if "auto-update-panel" in html or _MARKER not in html:
                return resp
            resp.set_data(html.replace(_MARKER, _panel_html(csrf) + "\n  " + _MARKER, 1))
        except Exception:
            pass  # 카드가 안 붙어도 업데이트 화면은 그대로 동작
        return resp
