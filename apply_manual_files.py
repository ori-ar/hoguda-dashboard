#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
업데이트 버튼이 자동으로 바꾸지 않는 파일을 깃허브에서 받아 반영하는 도우미

업데이트 버튼은 안전을 위해 아래 파일은 바꾸지 않고 화면에 '직접 반영 필요'라고만 알려 줍니다.
  updater.py (업데이트 장치 자신), run_dashboard.py (감독 실행기), db_setup.py (DB 구조)
이 도우미가 그 파일들만 깃허브(.env 의 GITHUB_REPO·GITHUB_TOKEN 사용)에서 받아 교체합니다.

사용법 (서버 PC, 프로젝트 폴더에서)
  venv\\Scripts\\python apply_manual_files.py          달라진 파일을 백업한 뒤 교체
  venv\\Scripts\\python apply_manual_files.py --check  무엇이 달라졌는지만 보여 줌 (아무것도 바꾸지 않음)

안전 장치
  * 위 3개 파일만 다룹니다. 다른 파일·데이터·.env 는 건드리지 않습니다.
  * 받은 파일의 문법을 먼저 검사하고, 하나라도 문제가 있으면 아무것도 바꾸지 않습니다.
  * 바꾸기 전 원래 파일을 manual_backups\\날짜-시각 폴더에 복사해 둡니다.
  * 교체 후에는 서버를 다시 켜야 반영됩니다. (restart_dashboard.bat)
"""
import ast
import datetime
import io
import os
import shutil
import sys
import zipfile

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TARGETS = ("updater.py", "run_dashboard.py", "db_setup.py")
BACKUP_DIR = "manual_backups"


def say(msg=""):
    print(msg)


def load_env():
    try:
        from dotenv import load_dotenv
        load_dotenv(os.path.join(BASE_DIR, ".env"))
    except ImportError:
        pass


def fetch_remote(updater):
    """깃허브 최신 버전에서 대상 파일 내용을 받아 {이름: bytes} 로 돌려준다."""
    cfg = updater._config()
    if not cfg["ok"]:
        raise updater.UpdateError(" ".join(cfg["problems"]))
    latest = updater.fetch_latest(cfg)
    zf = zipfile.ZipFile(io.BytesIO(updater.download_zip(cfg, latest["sha"])))
    found = {}
    for info in zf.infolist():
        parts = info.filename.split("/")[1:]            # 맨 앞 '계정-저장소-해시' 폴더 제거
        if len(parts) == 1 and parts[0] in TARGETS and not info.is_dir():
            found[parts[0]] = zf.read(info)
    return latest, found


def read_local(name):
    try:
        with open(os.path.join(BASE_DIR, name), "rb") as f:
            return f.read()
    except FileNotFoundError:
        return None


def main(argv, updater=None):
    check_only = "--check" in argv[1:]
    unknown = [a for a in argv[1:] if a not in ("--check",)]
    if unknown:
        say("알 수 없는 옵션: %s  (쓸 수 있는 옵션: --check)" % " ".join(unknown))
        return 2
    load_env()
    if updater is None:
        sys.path.insert(0, BASE_DIR)
        import updater as updater_module
        updater = updater_module
    try:
        latest, remote = fetch_remote(updater)
    except updater.UpdateError as e:
        say("[실패] %s" % e)
        return 1
    say("깃허브 최신 버전: %s  %s" % (latest["sha"][:7], latest.get("message", "")))

    diffs = []
    for name in TARGETS:
        new = remote.get(name)
        if new is None:
            say("  %-16s 저장소에 없음 → 건너뜀" % name)
            continue
        old = read_local(name)
        if old == new:
            say("  %-16s 같음" % name)
        else:
            say("  %-16s %s" % (name, "새로 추가" if old is None else "달라짐"))
            diffs.append((name, old, new))
    if not diffs:
        say("바꿀 파일이 없습니다.")
        return 0

    for name, _old, new in diffs:                       # 하나라도 문법 오류면 아무것도 바꾸지 않음
        try:
            ast.parse(new.decode("utf-8"), filename=name)
        except (SyntaxError, UnicodeDecodeError, ValueError) as e:
            say("[중단] %s: 받은 파일에 문제가 있어 아무것도 바꾸지 않았습니다. (%s)" % (name, type(e).__name__))
            return 1
    if check_only:
        say("확인만 했습니다. 실제로 바꾸려면 --check 없이 다시 실행하세요.")
        return 0

    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    backup = os.path.join(BASE_DIR, BACKUP_DIR, stamp)
    for name, old, new in diffs:
        if old is not None:
            os.makedirs(backup, exist_ok=True)
            shutil.copy2(os.path.join(BASE_DIR, name), os.path.join(backup, name))
        tmp = os.path.join(BASE_DIR, name + ".new")
        with open(tmp, "wb") as f:
            f.write(new)
        os.replace(tmp, os.path.join(BASE_DIR, name))
        say("  %s 교체 완료" % name)
    if os.path.isdir(backup):
        say("원래 파일은 %s 에 보관했습니다." % os.path.relpath(backup, BASE_DIR))
    say("")
    say("서버를 다시 켜면 반영됩니다. (restart_dashboard.bat 실행)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
