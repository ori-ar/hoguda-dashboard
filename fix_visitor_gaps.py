"""
방문자 기록 공백 보정 도구

방문자 수집이 끊겼던 구간의 30분 칸을 채운다.
  - 끊긴 동안의 '총 인원'은 정확한 값이다. 네이버가 주는 누적 전체 방문자(total_visit)의 앞뒤 차이로 구한다.
  - 자정 기준 인원도 정확하다. 누적 전체 - 오늘 방문자 = 그날 0시의 누적 전체이므로, 하루 합계가 그대로 복원된다.
  - 추정하는 것은 그 인원이 어느 칸에 왔는지(배분)뿐이다. 최근 정상일들의 같은 시각 비율을 평균해서 나눈다.

채운 기록의 시각은 visitor_snapshots_estimated 표에 따로 적어 두므로 실제 수집 기록과 구분되고, 언제든 되돌릴 수 있다.
실제로 수집된 기록은 고치거나 지우지 않는다.

사용법 (프로젝트 폴더에서)
  python fix_visitor_gaps.py            미리보기 (아무것도 바꾸지 않음)
  python fix_visitor_gaps.py --apply    적용
  python fix_visitor_gaps.py --undo     이 도구가 채운 기록을 모두 되돌림
  --days N                              최근 며칠을 살펴볼지 (기본 7)
"""

import argparse
import sqlite3
import statistics
import sys
from datetime import datetime, timedelta
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent / "orders.db"
FMT = "%Y-%m-%dT%H:%M:%S"
STEP = timedelta(minutes=30)
SLOT_TOLERANCE_SEC = 300      # 정각·30분에서 이만큼까지 벗어난 기록은 그 칸의 기록으로 봄
REF_DAYS = 14                 # 배분 비율을 구할 때 참고할 최근 날 수
MIN_REF_DAYS = 3              # 참고할 정상일이 이보다 적으면 보정하지 않음


def parse(text):
    try:
        return datetime.strptime(text, FMT)
    except (TypeError, ValueError):
        return None


def midnight(dt):
    return dt.replace(hour=0, minute=0, second=0, microsecond=0)


def nearest_slot(dt):
    sec = (dt - midnight(dt)).total_seconds()
    return midnight(dt) + STEP * round(sec / STEP.total_seconds())


def has_ledger(conn):
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='visitor_snapshots_estimated'").fetchone() is not None


class History:
    """실제 수집 기록(칸별 누적 전체)과 날짜별 0시 누적 전체."""

    def __init__(self, conn, since):
        self.estimated = {r[0] for r in conn.execute("SELECT checked_at FROM visitor_snapshots_estimated")} if has_ledger(conn) else set()
        self.slots, self.off_grid = {}, []
        best, bases = {}, {}
        rows = conn.execute(
            "SELECT checked_at, today_visit, total_visit FROM visitor_snapshots WHERE checked_at >= ? ORDER BY checked_at",
            (since.strftime(FMT),)).fetchall()
        for text, today, total in rows:
            dt = parse(text)
            if dt is None or total is None or text in self.estimated:
                continue
            slot = nearest_slot(dt)
            gap = abs((dt - slot).total_seconds())
            if gap <= SLOT_TOLERANCE_SEC:
                if slot not in best or gap < best[slot]:
                    best[slot], self.slots[slot] = gap, total
            else:
                self.off_grid.append((dt, total))
            if today is not None and dt - midnight(dt) >= timedelta(minutes=20):   # 0시 직후 기록은 전날 값일 수 있어 뺌
                bases.setdefault(midnight(dt), []).append(total - today)
        self.bases = {day: int(statistics.median(v)) for day, v in bases.items()}

    def at(self, dt, as_base):
        """dt의 누적 전체. as_base면 '그날 0시'의 정확한 값."""
        return self.bases.get(dt) if as_base else self.slots.get(dt)


def find_gaps(hist, since):
    keys = sorted(hist.slots)
    return [(a, b) for a, b in zip(keys, keys[1:]) if b - a > STEP and b >= since]


def shares(hist, start, end, inside):
    """최근 정상일들에서 start→end 사이 inside 칸들까지 온 인원의 비율 평균. start/end = (시각, 0시 기준값인지).
    돌려주는 값: ({칸: 비율}, 참고한 날 수)"""
    samples = []
    for back in range(1, REF_DAYS + 1):
        shift = timedelta(days=back)
        t0, t1 = hist.at(start[0] - shift, start[1]), hist.at(end[0] - shift, end[1])
        mid = [hist.slots.get(s - shift) for s in inside]
        if t0 is None or t1 is None or t1 <= t0 or any(m is None for m in mid):
            continue
        samples.append([min(max((m - t0) / (t1 - t0), 0.0), 1.0) for m in mid])
    if len(samples) < MIN_REF_DAYS:
        return None, len(samples)
    return {s: sum(x[i] for x in samples) / len(samples) for i, s in enumerate(inside)}, len(samples)


def fill_gap(hist, a, b):
    """한 구간을 채울 기록 [(칸, 오늘 방문자, 누적 전체)] 과 설명용 구간 합계. 보정할 수 없으면 이유(문자열)를 돌려줌."""
    knots = [(a, False)]
    day = midnight(a) + timedelta(days=1)
    while day <= b:
        if day != b:
            if day not in hist.bases:
                return f"{day:%m/%d} 0시 기준값을 구할 수 없음(그날 기록이 없음)"
            knots.append((day, True))
        day += timedelta(days=1)
    knots.append((b, False))

    values, parts, used = {}, [], []
    for start, end in zip(knots, knots[1:]):
        t0, t1 = hist.at(*start), hist.at(*end)
        if t1 < t0:
            return "누적 방문자가 줄어든 구간이라 계산할 수 없음"
        parts.append((start[0], end[0], end[1], t1 - t0))
        inside, s = [], start[0] + STEP
        while s < end[0] or (s == end[0] and end[1]):        # 0시 칸의 기록은 자정 직전까지의 값이므로 앞 구간에 넣음
            inside.append(s)
            s += STEP
        if not inside:
            continue
        ratio, n = shares(hist, start, end, inside)
        if ratio is None:
            return f"참고할 정상일이 부족함({n}일)"
        used.append(n)
        for s in inside:
            values[s] = t0 + int(round(ratio[s] * (t1 - t0)))

    # 구간 안에 손으로 수집한 실제 기록이 있으면 그 값과 어긋나지 않게 맞춤
    for dt, total in hist.off_grid:
        if a < dt < b:
            for s in values:
                values[s] = min(values[s], total) if s < dt else max(values[s], total)

    rows, prev = [], hist.slots[a]
    for s in sorted(values):
        prev = max(prev, values[s])
        base = hist.bases.get(midnight(s))
        if base is None or prev < base:                      # 0시 칸이 아직 전날 값인 경우
            base = hist.bases.get(midnight(s) - timedelta(days=1), prev)
        rows.append((s, prev - base, prev))
    return rows, parts, min(used) if used else 0


def daily_totals(conn, days, extra=()):
    """대시보드와 같은 방식(그날 마지막 기록의 누적 전체 - 전날 마지막 기록)으로 계산한 하루 방문자."""
    last = {}
    rows = conn.execute("SELECT checked_at, total_visit FROM visitor_snapshots WHERE checked_at >= ?",
                        ((min(days) - timedelta(days=1)).strftime(FMT),)).fetchall()
    for text, total in sorted(list(rows) + [(s.strftime(FMT), t) for s, _, t in extra]):
        last[text[:10]] = total or 0
    out = {}
    for d in days:
        k, p = d.strftime("%Y-%m-%d"), (d - timedelta(days=1)).strftime("%Y-%m-%d")
        out[d] = last[k] - last[p] if k in last and p in last else None
    return out


def undo(conn):
    if not has_ledger(conn):
        print("되돌릴 보정 기록이 없습니다.")
        return 0
    with conn:
        n = conn.execute("DELETE FROM visitor_snapshots WHERE checked_at IN (SELECT checked_at FROM visitor_snapshots_estimated)").rowcount
        conn.execute("DELETE FROM visitor_snapshots_estimated")
    print(f"보정했던 기록 {n}개를 되돌렸습니다. 실제 수집 기록은 그대로입니다.")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description="방문자 기록 공백 보정")
    ap.add_argument("--apply", action="store_true", help="실제로 적용")
    ap.add_argument("--undo", action="store_true", help="이 도구가 채운 기록을 되돌림")
    ap.add_argument("--days", type=int, default=7, help="최근 며칠을 살펴볼지")
    args = ap.parse_args(argv)
    if not DB_PATH.exists():
        print(f"{DB_PATH.name} 파일이 없습니다. 프로젝트 폴더에서 실행해 주세요.")
        return 1

    conn = sqlite3.connect(str(DB_PATH), timeout=30)
    try:
        if args.undo:
            return undo(conn)
        newest = parse((conn.execute("SELECT MAX(checked_at) FROM visitor_snapshots").fetchone() or [None])[0])
        if newest is None:
            print("방문자 기록이 없습니다.")
            return 1
        since = midnight(newest) - timedelta(days=max(args.days, 1) - 1)
        hist = History(conn, since - timedelta(days=REF_DAYS + 2))
        filled = {parse(t) for t in hist.estimated}

        new_rows, skipped = [], 0
        for a, b in find_gaps(hist, since):
            result = fill_gap(hist, a, b)
            title = f"{a:%m/%d %H:%M} ~ {b:%m/%d %H:%M}"
            if isinstance(result, str):
                print(f"■ {title}: 보정하지 못함 - {result}")
                skipped += 1
                continue
            rows, parts, n = result
            rows = [r for r in rows if r[0] not in filled]
            if not rows:
                print(f"■ {title}: 이미 보정되어 있음")
                continue
            print(f"■ 끊긴 구간 {title} → {len(rows)}칸 채움 (최근 정상일 {n}일의 같은 시각 비율로 배분)")
            for p0, p1, is_mid, total in parts:
                p1_text = "자정" if is_mid else f"{p1:%H:%M}"
                p0_text = "자정" if p0 == midnight(p0) and p0 != a else f"{p0:%H:%M}"
                print(f"    {p0:%m/%d} {p0_text} → {p1_text}: {total:,}명 (정확한 값)")
            prev = hist.slots[a]
            for s, today, total in rows:
                print(f"      {s:%m/%d %H:%M}  +{total - prev:>4,}명   그날 누적 {today:>6,}명")
                prev = total
            new_rows += rows

        if not new_rows:
            print("새로 채울 칸이 없습니다.")
            return 1 if skipped else 0

        first, last = midnight(new_rows[0][0]), midnight(new_rows[-1][0])
        days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
        before, after = daily_totals(conn, days), daily_totals(conn, days, new_rows)
        print("■ 하루 방문자 합계 (대시보드 계산 방식)")
        for d in days:
            show = lambda v: "없음" if v is None else f"{v:,}명"
            print(f"    {d:%m/%d}: {show(before[d])} → {show(after[d])}" + ("  (진행 중)" if d == midnight(newest) else ""))

        if not args.apply:
            print("\n미리보기입니다. 아직 아무것도 바꾸지 않았습니다. 적용하려면 뒤에 --apply 를 붙여 실행하세요.")
            return 0

        stamp = datetime.now().strftime(FMT)
        with conn:
            conn.execute("CREATE TABLE IF NOT EXISTS visitor_snapshots_estimated (checked_at TEXT PRIMARY KEY, created_at TEXT)")
            added = 0
            for s, today, total in new_rows:
                text = s.strftime(FMT)
                if conn.execute("INSERT OR IGNORE INTO visitor_snapshots (checked_at, today_visit, total_visit) VALUES (?, ?, ?)",
                                (text, today, total)).rowcount == 1:
                    conn.execute("INSERT OR REPLACE INTO visitor_snapshots_estimated (checked_at, created_at) VALUES (?, ?)", (text, stamp))
                    added += 1
        print(f"\n적용했습니다. {added}칸을 채웠습니다. 되돌리려면 --undo 를 붙여 실행하세요.")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
