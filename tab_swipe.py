"""모바일에서 좌우로 밀어서 상단 메뉴(오늘 기준 / 최근 30분 / 요약 / 판매량 통계)를 이동하는 기능.

- 페이지마다 따로 고치지 않고, 상단 탭 바(.top-tab-bar)가 있는 HTML 응답에만 작은 CSS·스크립트를 끼워 넣습니다.
- 터치 화면에서만 동작합니다 (PC 마우스는 영향 없음). 탭 바를 눌러 이동하는 방식은 그대로입니다.
- 이 파일이 없거나 오류가 나도 대시보드는 평소처럼 동작합니다 (dashboard.py에서 예외를 삼킵니다).

동작 규칙(오작동 방지):
  * 가로로 충분히 움직이고(세로의 1.7배 이상) 일정 거리(64px) 또는 빠르게 휙 밀었을 때만 이동
  * 화면 양쪽 가장자리 24px에서 시작한 밀기는 무시 (아이폰 '뒤로 가기' 제스처와 겹침)
  * 차트·입력칸·선택칸·모달(고정 창) 위에서 시작한 밀기는 무시
  * 표처럼 옆으로 스크롤되는 영역 위에서는 그 영역이 끝까지 간 상태에서 같은 방향으로 밀 때만 메뉴 이동
  * 두 손가락(확대)·확대 상태·움직임 줄이기 설정에서는 애니메이션 없이 동작/무시
"""

MARK = "data-tab-swipe"

HEAD_SNIPPET = """<style data-tab-swipe>
@keyframes tabswipe-in-r { from { opacity: 0; transform: translate3d(32px, 0, 0); } to { opacity: 1; transform: none; } }
@keyframes tabswipe-in-l { from { opacity: 0; transform: translate3d(-32px, 0, 0); } to { opacity: 1; transform: none; } }
html.tabswipe-in-r body > :not(.top-tab-bar):not(script):not(style):not(link):not(.theme-toggle-wrap):not(.modal-overlay):not(.order-toasts) { animation: tabswipe-in-r 220ms cubic-bezier(0.23, 1, 0.32, 1); }
html.tabswipe-in-l body > :not(.top-tab-bar):not(script):not(style):not(link):not(.theme-toggle-wrap):not(.modal-overlay):not(.order-toasts) { animation: tabswipe-in-l 220ms cubic-bezier(0.23, 1, 0.32, 1); }
@media (prefers-reduced-motion: reduce) { html.tabswipe-in-r body > *, html.tabswipe-in-l body > * { animation: none !important; } }
</style>
<script data-tab-swipe>
(function () {
  try {
    var raw = sessionStorage.getItem('tabswipe');
    if (!raw) return;
    sessionStorage.removeItem('tabswipe');
    var o = JSON.parse(raw);
    if (o && (o.d === 'l' || o.d === 'r') && Date.now() - o.t < 5000) {
      document.documentElement.classList.add('tabswipe-in-' + o.d);
    }
  } catch (e) {}
})();
</script>
"""

BODY_SNIPPET = """<script data-tab-swipe>
(function () {
  'use strict';
  var bar = document.querySelector('.top-tab-bar');
  if (!bar) return;
  var tabs = Array.prototype.slice.call(bar.querySelectorAll('a[href]'));
  var cur = -1, i;
  for (i = 0; i < tabs.length; i++) { if (tabs[i].classList.contains('active')) cur = i; }
  if (cur < 0 || tabs.length < 2) return;
  var touchScreen = ('ontouchstart' in window) || (window.matchMedia && window.matchMedia('(pointer: coarse)').matches);
  if (!touchScreen) return;

  var EDGE = 24;          // 화면 양쪽 가장자리(px): 여기서 시작한 밀기는 무시
  var LOCK = 10;          // 이 정도 움직이면 가로/세로를 판단
  var RATIO = 1.7;        // 가로 이동이 세로 이동의 이 배수 이상이어야 가로 밀기로 인정
  var DIST = 64;          // 이 거리(px) 이상 밀면 이동
  var FLICK_V = 0.5;      // 또는 이 속도(px/ms) 이상으로 휙 밀고, 최소 거리를 넘으면 이동
  var FLICK_MIN = 28;
  var FOLLOW = 0.4;       // 손가락을 따라 움직이는 정도 (이동 가능한 방향)
  var RUBBER = 0.15;      // 더 갈 메뉴가 없는 방향
  var MAXPULL = 56;       // 따라 움직이는 최대 거리(px)
  var reduceQuery = window.matchMedia ? window.matchMedia('(prefers-reduced-motion: reduce)') : null;
  var st = null, busy = false;

  // 들어오는 애니메이션 표시는 한 번만 쓰고 지움
  setTimeout(function () {
    document.documentElement.classList.remove('tabswipe-in-r');
    document.documentElement.classList.remove('tabswipe-in-l');
  }, 600);

  function reduced() { return !!(reduceQuery && reduceQuery.matches); }

  function movable() {
    return Array.prototype.filter.call(document.body.children, function (el) {
      var t = el.tagName;
      if (el === bar || t === 'SCRIPT' || t === 'STYLE' || t === 'LINK' || t === 'NOSCRIPT') return false;
      var pos = window.getComputedStyle(el).position;
      return pos !== 'fixed' && pos !== 'sticky';
    });
  }

  // 시작점이 밀기에서 제외해야 할 곳인지 (차트·입력칸·모달 등)
  function blocked(el) {
    for (var n = el; n && n.nodeType === 1 && n !== document.documentElement; n = n.parentElement) {
      var tag = n.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || tag === 'CANVAS' || tag === 'VIDEO' || tag === 'IFRAME') return true;
      if (n.isContentEditable) return true;
      if (n.hasAttribute && n.hasAttribute('data-no-swipe')) return true;
      if (n === bar) return true;
      if (window.getComputedStyle(n).position === 'fixed') return true;
    }
    return false;
  }

  // 시작점에서 가장 가까운 '옆으로 스크롤되는' 부모 (표, 칩 줄 등)
  function hScroller(el) {
    for (var n = el; n && n.nodeType === 1 && n !== document.body && n !== document.documentElement; n = n.parentElement) {
      var cs = window.getComputedStyle(n);
      if ((cs.overflowX === 'auto' || cs.overflowX === 'scroll') && n.scrollWidth > n.clientWidth + 1) return n;
    }
    return null;
  }

  function setPull(s) {
    if (reduced() || !s.els) return;
    var dir = s.dx < 0 ? 1 : -1;
    var has = !!tabs[cur + dir];
    var move = Math.max(-MAXPULL, Math.min(MAXPULL, s.dx * (has ? FOLLOW : RUBBER)));
    var prog = Math.min(1, Math.abs(s.dx) / (DIST * 1.6));
    for (var k = 0; k < s.els.length; k++) {
      var el = s.els[k];
      el.style.transition = 'none';
      el.style.transform = 'translate3d(' + move + 'px,0,0)';
      el.style.opacity = has ? String(1 - 0.35 * prog) : '';
    }
  }

  function clearStyles(els) {
    if (!els) return;
    for (var k = 0; k < els.length; k++) {
      els[k].style.transition = '';
      els[k].style.transform = '';
      els[k].style.opacity = '';
    }
  }

  function restore(s) {
    if (!s || !s.els) return;
    var els = s.els;
    if (reduced()) { clearStyles(els); return; }
    for (var k = 0; k < els.length; k++) {
      els[k].style.transition = 'transform 180ms cubic-bezier(0.23,1,0.32,1), opacity 180ms ease-out';
      els[k].style.transform = '';
      els[k].style.opacity = '';
    }
    setTimeout(function () { for (var j = 0; j < els.length; j++) els[j].style.transition = ''; }, 240);
  }

  function commit(s, dir, href) {
    busy = true;
    try { sessionStorage.setItem('tabswipe', JSON.stringify({ d: dir > 0 ? 'r' : 'l', t: Date.now() })); } catch (e) {}
    if (reduced()) { window.location.href = href; return; }
    var w = Math.min(window.innerWidth * 0.3, 120) * (dir > 0 ? -1 : 1);
    for (var k = 0; k < s.els.length; k++) {
      s.els[k].style.transition = 'transform 140ms cubic-bezier(0.23,1,0.32,1), opacity 140ms ease-out';
      s.els[k].style.transform = 'translate3d(' + w + 'px,0,0)';
      s.els[k].style.opacity = '0';
    }
    setTimeout(function () { window.location.href = href; }, 120);
    // 이동이 안 되는 경우(네트워크 끊김 등)를 대비해 원래대로 되돌림
    setTimeout(function () { busy = false; clearStyles(s.els); }, 3000);
  }

  document.addEventListener('touchstart', function (e) {
    st = null;
    if (busy || e.touches.length !== 1) return;
    if (window.visualViewport && window.visualViewport.scale > 1.02) return;
    var t = e.touches[0];
    if (t.clientX < EDGE || t.clientX > window.innerWidth - EDGE) return;
    if (blocked(e.target)) return;
    var sc = hScroller(e.target);
    st = { x: t.clientX, y: t.clientY, mode: '', sc: sc, scl: sc ? sc.scrollLeft : 0,
           px: window.pageXOffset, dx: 0, dy: 0, els: null, hist: [{ x: t.clientX, t: e.timeStamp }] };
  }, { passive: true });

  document.addEventListener('touchmove', function (e) {
    if (!st || st.mode === 'x') return;
    if (e.touches.length !== 1) { restore(st); st.mode = 'x'; return; }
    var t = e.touches[0];
    st.dx = t.clientX - st.x;
    st.dy = t.clientY - st.y;
    st.hist.push({ x: t.clientX, t: e.timeStamp });
    while (st.hist.length > 2 && e.timeStamp - st.hist[0].t > 120) st.hist.shift();
    if (!st.mode) {
      var ax = Math.abs(st.dx), ay = Math.abs(st.dy);
      if (ax < LOCK && ay < LOCK) return;
      if (ax < ay * RATIO) { st.mode = 'x'; return; }          // 세로 스크롤
      if (window.pageXOffset !== st.px) { st.mode = 'x'; return; }   // 페이지 자체가 옆으로 움직임
      if (st.sc) {                                              // 표 같은 가로 스크롤 영역: 끝까지 간 상태에서만
        var max = st.sc.scrollWidth - st.sc.clientWidth;
        if (st.sc.scrollLeft !== st.scl) { st.mode = 'x'; return; }
        if ((st.dx > 0 && st.scl > 1) || (st.dx < 0 && st.scl < max - 1)) { st.mode = 'x'; return; }
      }
      st.mode = 'h';
      st.els = movable();
    }
    setPull(st);
  }, { passive: true });

  function finish(e, cancelled) {
    var s = st;
    st = null;
    if (!s || s.mode !== 'h') return;
    var dir = s.dx < 0 ? 1 : -1;
    var target = tabs[cur + dir];
    var h = s.hist, v = 0;
    if (h.length >= 2 && h[h.length - 1].t - h[0].t >= 16) v = Math.abs(h[h.length - 1].x - h[0].x) / (h[h.length - 1].t - h[0].t);
    var ax = Math.abs(s.dx);
    var ok = !cancelled && target && ax > Math.abs(s.dy) * 1.2 && (ax >= DIST || (ax >= FLICK_MIN && v >= FLICK_V));
    if (ok) commit(s, dir, target.href); else restore(s);
  }
  document.addEventListener('touchend', function (e) { finish(e, false); }, { passive: true });
  document.addEventListener('touchcancel', function (e) { finish(e, true); }, { passive: true });

  // 뒤로 가기로 돌아왔을 때(캐시된 화면) 밀려 있던 상태를 되돌림
  window.addEventListener('pageshow', function (e) {
    if (e.persisted) { busy = false; st = null; clearStyles(movable()); }
  });
})();
</script>
"""


def inject(html: str) -> str:
    """탭 바가 있는 HTML에 스와이프 CSS/스크립트를 끼워 넣습니다. 조건이 안 맞으면 원문 그대로 돌려줍니다."""
    if 'class="top-tab-bar"' not in html or MARK in html:
        return html
    if "</head>" not in html:
        return html
    idx = html.rfind("</body>")
    if idx < 0:
        return html
    html = html.replace("</head>", HEAD_SNIPPET + "</head>", 1)
    idx = html.rfind("</body>")
    return html[:idx] + BODY_SNIPPET + html[idx:]


def register_tab_swipe(app):
    @app.after_request
    def _tab_swipe_inject(resp):
        try:
            if (resp.status_code != 200 or resp.mimetype != "text/html" or resp.direct_passthrough
                    or resp.headers.get("Content-Encoding")):
                return resp
            html = resp.get_data(as_text=True)
            new_html = inject(html)
            if new_html is not html and new_html != html:
                resp.set_data(new_html)
        except Exception:
            pass
        return resp
