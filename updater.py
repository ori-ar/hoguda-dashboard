"""
깃허브 기반 코드 업데이트 모듈 (호구다 실시간 매출 대시보드용)

역할
    화면(/admin/update)의 '업데이트' 버튼을 누르면
      1) 깃허브 비공개 저장소의 최신 코드를 받아서
      2) 문법 검사 + 실행 테스트를 통과한 경우에만
      3) 바뀌는 파일을 백업한 뒤 교체하고
      4) 서버를 자동으로 다시 켭니다.
    문제가 생기면 '되돌리기' 버튼으로 직전 상태로 복구할 수 있고,
    업데이트 직후 서버가 켜지지 못하면 run_dashboard.py(감독 실행기)가 자동으로 되돌립니다.

안전 원칙
    - 코드 파일만 대상입니다: 최상위 *.py 와 static/ 안의 이미지·CSS·JS.
      .env, *.db, 토큰 캐시, 로그 등 데이터/비밀 파일은 절대 건드리지 않습니다.
    - 아래 PROTECTED_FILES(이 파일 자체, 감독 실행기, DB 구조 파일)와 *.bat, requirements.txt 는
      자동 교체하지 않고 '직접 반영 필요'로만 알려줍니다.
    - 저장소에서 삭제된 파일을 서버에서 지우지 않습니다 (추가/교체만).
    - 이 파일(updater.py)은 업데이트 버튼의 대상이 아닙니다 (업데이트 장치가 스스로 망가지지 않게).

필요 설정(.env):
    GITHUB_REPO=계정이름/저장소이름
    GITHUB_TOKEN=읽기 전용 토큰 (Fine-grained, 해당 저장소 1개, Contents: Read-only)
    GITHUB_BRANCH=main   (생략하면 main)
"""

import ast
import hmac
import io
import json
import os
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone

from flask import jsonify, render_template_string, request, session

KST = timezone(timedelta(hours=9))

RESTART_EXIT_CODE = 75          # 감독 실행기(run_dashboard.py)가 '정상 재시작 요청'으로 해석하는 종료 코드
SUPERVISED_ENV = "HOGUDA_SUPERVISED"

STATE_FILE = "deploy_state.json"          # 지금 설치된 버전 기록
PENDING_FILE = "update_pending.json"      # 방금 업데이트함 - 감독 실행기가 켜짐을 확인하면 지움
LAST_ERROR_FILE = "update_last_error.json"  # 감독 실행기가 자동 되돌린 경우의 기록
BACKUP_DIR = "update_backups"
LOG_FILE = "update_log.txt"
KEEP_BACKUPS = 10

# 자동 교체에서 제외 (직접 반영해야 하는 파일들)
PROTECTED_FILES = {"updater.py", "run_dashboard.py", "db_setup.py"}
MANUAL_NOTICE_NAMES = {"requirements.txt"}          # 달라지면 알려주기만 함 (패키지 설치는 직접)
MANUAL_NOTICE_SUFFIXES = (".bat",)                  # 시작 파일 등: 달라지면 알려주기만 함

PY_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*\.py$")
STATIC_PART_RE = re.compile(r"^[\w.\-]+$", re.UNICODE)
STATIC_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".ico", ".svg", ".webp", ".css", ".js", ".woff", ".woff2", ".txt"}

MAX_ZIP_BYTES = 15 * 1024 * 1024
MAX_FILE_BYTES = 8 * 1024 * 1024
MAX_TOTAL_BYTES = 60 * 1024 * 1024
MAX_ENTRIES = 3000
HTTP_TIMEOUT = 25
SMOKE_TIMEOUT = 45

REPO_RE = re.compile(r"^[A-Za-z0-9_.\-]+/[A-Za-z0-9_.\-]+$")
BRANCH_RE = re.compile(r"^[A-Za-z0-9_./\-]+$")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")

_apply_lock = threading.Lock()
_remote_cache = {"at": 0.0, "value": None}
_fail_times = []                 # 비밀번호 확인 실패 시각들 (무차별 대입 방지)
_fail_lock = threading.Lock()
_version_cache = {"at": 0.0, "value": ""}


class UpdateError(Exception):
    """사용자에게 그대로 보여줘도 안전한(비밀 없는) 한국어 오류 메시지."""


# ---------------------------------------------------------------------------
# 설정 / 깃허브 통신
# ---------------------------------------------------------------------------
def _config():
    repo = os.getenv("GITHUB_REPO", "").strip()
    token = os.getenv("GITHUB_TOKEN", "").strip()
    branch = (os.getenv("GITHUB_BRANCH", "main") or "main").strip()
    problems = []
    if not repo:
        problems.append(".env에 GITHUB_REPO(예: 계정이름/저장소이름)가 없습니다.")
    elif not REPO_RE.match(repo):
        problems.append("GITHUB_REPO 형식이 올바르지 않습니다. '계정이름/저장소이름' 형태여야 합니다.")
    if not token:
        problems.append(".env에 GITHUB_TOKEN이 없습니다.")
    if not BRANCH_RE.match(branch) or ".." in branch:
        problems.append("GITHUB_BRANCH 값이 올바르지 않습니다.")
    return {"repo": repo, "token": token, "branch": branch, "problems": problems, "ok": not problems}


class _SafeRedirect(urllib.request.HTTPRedirectHandler):
    """깃허브 코드 다운로드는 codeload 주소로 넘어감 - 다른 호스트로는 인증 헤더를 보내지 않고,
    깃허브 계열이 아닌 주소로 넘어가면 거부."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        parsed = urllib.parse.urlparse(newurl)
        host = (parsed.hostname or "").lower()
        if parsed.scheme != "https" or not (host.endswith(".github.com") or host == "github.com"
                                           or host.endswith(".githubusercontent.com")):
            raise urllib.error.URLError("허용되지 않은 이동 주소")
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None and host != (urllib.parse.urlparse(req.full_url).hostname or "").lower():
            for store in (new.headers, new.unredirected_hdrs):
                for key in [k for k in store if k.lower() == "authorization"]:
                    store.pop(key, None)
        return new


def _http_get(url, token, accept, max_bytes):
    req = urllib.request.Request(url, headers={
        "Authorization": f"Bearer {token}",
        "Accept": accept,
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "hoguda-dashboard-updater",
    })
    opener = urllib.request.build_opener(_SafeRedirect())
    try:
        with opener.open(req, timeout=HTTP_TIMEOUT) as resp:
            chunks, total = [], 0
            while True:
                chunk = resp.read(64 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise UpdateError("받은 파일이 너무 큽니다. 저장소에 불필요한 큰 파일이 있는지 확인하세요.")
                chunks.append(chunk)
            return b"".join(chunks)
    except urllib.error.HTTPError as e:
        if e.code == 401:
            raise UpdateError("깃허브 토큰이 올바르지 않거나 만료됐습니다. 새 토큰을 발급해 .env의 GITHUB_TOKEN을 바꿔주세요.")
        if e.code == 403:
            raise UpdateError("깃허브가 요청을 거절했습니다 (토큰 권한 부족 또는 요청 한도 초과). 잠시 후 다시 시도하거나 토큰 권한을 확인하세요.")
        if e.code == 404:
            raise UpdateError("저장소나 브랜치를 찾을 수 없습니다. GITHUB_REPO/GITHUB_BRANCH 이름과, 토큰에 이 저장소 권한이 있는지 확인하세요.")
        raise UpdateError(f"깃허브 응답 오류 (HTTP {e.code}).")
    except urllib.error.URLError:
        raise UpdateError("깃허브에 연결할 수 없습니다. 서버의 인터넷 연결이나 방화벽을 확인하세요.")
    except (TimeoutError, OSError):
        raise UpdateError("깃허브 응답이 너무 늦습니다. 잠시 후 다시 시도하세요.")


def fetch_latest(cfg):
    raw = _http_get(
        f"https://api.github.com/repos/{cfg['repo']}/commits/{urllib.parse.quote(cfg['branch'], safe='/')}",
        cfg["token"], "application/vnd.github+json", 2 * 1024 * 1024)
    try:
        data = json.loads(raw.decode("utf-8"))
        sha = str(data["sha"]).lower()
        commit = data.get("commit") or {}
        message = str(commit.get("message", "")).strip().splitlines()[0][:200] if commit.get("message") else ""
        date = str((commit.get("committer") or {}).get("date", ""))[:25]
    except (ValueError, KeyError, TypeError, IndexError):
        raise UpdateError("깃허브 응답을 해석하지 못했습니다.")
    if not SHA_RE.match(sha):
        raise UpdateError("깃허브 응답의 버전 값이 올바르지 않습니다.")
    return {"sha": sha, "message": message, "date": date}


def download_zip(cfg, sha):
    return _http_get(f"https://api.github.com/repos/{cfg['repo']}/zipball/{sha}",
                     cfg["token"], "application/vnd.github+json", MAX_ZIP_BYTES)


# ---------------------------------------------------------------------------
# 압축 풀기(화이트리스트) / 검사
# ---------------------------------------------------------------------------
def _is_symlink(info):
    return stat.S_ISLNK((info.external_attr >> 16) & 0xFFFF)


def extract_candidates(zip_bytes, base_dir):
    """저장소 압축에서 '업데이트 대상 코드 파일'만 골라 반환.
    returns (changed: {상대경로: bytes}, unchanged_count, manual: [안내문], total_candidates)"""
    try:
        zf = zipfile.ZipFile(io.BytesIO(zip_bytes))
    except zipfile.BadZipFile:
        raise UpdateError("받은 파일이 올바른 압축 파일이 아닙니다.")
    infos = zf.infolist()
    if len(infos) > MAX_ENTRIES:
        raise UpdateError("저장소 파일 수가 너무 많습니다. 저장소에 불필요한 파일이 올라가 있는지 확인하세요.")

    # 1) 모든 항목의 경로 안전성을 먼저 확인 (하나라도 위험하면 전체 거부)
    for info in infos:
        name = info.filename
        if name.startswith("/") or "\\" in name or re.match(r"^[A-Za-z]:", name):
            raise UpdateError("저장소 압축에 위험한 경로가 있어 업데이트를 중단했습니다.")
        if any(p == ".." for p in name.split("/")):
            raise UpdateError("저장소 압축에 위험한 경로가 있어 업데이트를 중단했습니다.")

    changed, unchanged, manual = {}, 0, []
    total_size = 0
    for info in infos:
        if info.is_dir():
            continue
        parts = info.filename.split("/")[1:]       # 맨 앞 '계정-저장소-해시' 폴더 제거
        if not parts or any(p in ("", ".") for p in parts):
            continue
        rel = "/".join(parts)
        top = parts[0]

        is_py = len(parts) == 1 and PY_NAME_RE.match(top) and top not in PROTECTED_FILES
        is_static = (parts[0] == "static" and len(parts) >= 2
                     and all(STATIC_PART_RE.match(p) for p in parts)
                     and os.path.splitext(parts[-1])[1].lower() in STATIC_EXTS)
        is_manual = len(parts) == 1 and (top in PROTECTED_FILES or top in MANUAL_NOTICE_NAMES
                                         or top.lower().endswith(MANUAL_NOTICE_SUFFIXES))
        if not (is_py or is_static or is_manual):
            continue
        if _is_symlink(info):
            raise UpdateError(f"{rel}: 바로가기(심볼릭 링크)는 허용되지 않습니다.")
        if info.file_size > MAX_FILE_BYTES:
            raise UpdateError(f"{rel}: 파일이 너무 큽니다.")
        total_size += info.file_size
        if total_size > MAX_TOTAL_BYTES:
            raise UpdateError("압축을 풀면 용량이 너무 큽니다.")
        data = zf.read(info)
        local = os.path.join(base_dir, *parts)

        if is_manual:
            try:
                with open(local, "rb") as f:
                    same = f.read() == data
            except FileNotFoundError:
                same = False
            if not same:
                why = "시작 파일/감독 실행기/DB 구조 파일은 안전을 위해 직접 반영해야 합니다" if top not in MANUAL_NOTICE_NAMES \
                    else "패키지 목록이 바뀌었습니다. 서버에서 pip install -r requirements.txt 를 직접 실행하세요"
                manual.append(f"{rel}: {why}")
            continue

        try:
            with open(local, "rb") as f:
                same = f.read() == data
        except FileNotFoundError:
            same = False
        if same:
            unchanged += 1
        else:
            changed[rel] = data

    # 저장소 최상위에 dashboard.py가 없으면(엉뚱한 저장소) 거부
    if not any(i.filename.split("/", 1)[-1] == "dashboard.py" for i in infos):
        raise UpdateError("저장소 최상위에 dashboard.py가 없습니다. 저장소 주소가 맞는지 확인하세요.")
    return changed, unchanged, manual


def _local_candidates(base_dir):
    try:
        return [n for n in os.listdir(base_dir) if PY_NAME_RE.match(n)]
    except OSError:
        return []


def verify_changes(changed, base_dir):
    """1) 바뀌는 .py 파일 문법 검사  2) 임시 폴더에서 실제로 import 해보는 실행 테스트."""
    py_changed = {rel: data for rel, data in changed.items() if rel.endswith(".py") and "/" not in rel}
    for rel, data in py_changed.items():
        try:
            ast.parse(data.decode("utf-8"), filename=rel)
        except UnicodeDecodeError:
            raise UpdateError(f"{rel}: 파일 인코딩이 UTF-8이 아닙니다.")
        except SyntaxError as e:
            raise UpdateError(f"{rel}: {e.lineno}번째 줄에 문법 오류가 있어 업데이트를 중단했습니다.")
    if not py_changed:
        return

    staging = tempfile.mkdtemp(prefix="hoguda_smoke_")
    try:
        for name in _local_candidates(base_dir):
            shutil.copy2(os.path.join(base_dir, name), os.path.join(staging, name))
        for rel, data in py_changed.items():
            with open(os.path.join(staging, rel), "wb") as f:
                f.write(data)
        if not os.path.exists(os.path.join(staging, "dashboard.py")):
            raise UpdateError("dashboard.py가 없어 실행 테스트를 할 수 없습니다.")
        env = dict(os.environ)
        env["HOGUDA_SMOKETEST"] = "1"
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        env.pop(SUPERVISED_ENV, None)
        try:
            proc = subprocess.run(
                [sys.executable, "-c", "import dashboard"],
                cwd=staging, env=env, capture_output=True, timeout=SMOKE_TIMEOUT)
        except subprocess.TimeoutExpired:
            raise UpdateError("실행 테스트가 시간 안에 끝나지 않아 업데이트를 중단했습니다.")
        if proc.returncode != 0:
            tail = (proc.stderr or proc.stdout or b"").decode("utf-8", "replace").strip().splitlines()[-4:]
            raise UpdateError("새 코드를 불러오는 실행 테스트에 실패해 업데이트를 중단했습니다: " + " / ".join(t.strip() for t in tail)[:400])
    finally:
        shutil.rmtree(staging, ignore_errors=True)


# ---------------------------------------------------------------------------
# 백업 / 복구 (감독 실행기도 이 함수들을 씀)
# ---------------------------------------------------------------------------
def _now_kst():
    return datetime.now(KST)


def _safe_target(base_dir, rel):
    """상대경로를 base_dir 안의 실제 경로로 바꿈 (밖으로 나가면 거부)."""
    if not rel or rel.startswith("/") or "\\" in rel or any(p in ("", ".", "..") for p in rel.split("/")):
        raise UpdateError("안전하지 않은 경로입니다.")
    target = os.path.abspath(os.path.join(base_dir, *rel.split("/")))
    if os.path.commonpath([os.path.abspath(base_dir), target]) != os.path.abspath(base_dir):
        raise UpdateError("안전하지 않은 경로입니다.")
    return target


def _read_json(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def _write_json_atomic(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def _atomic_write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".upd-tmp"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def read_state(base_dir):
    return _read_json(os.path.join(base_dir, STATE_FILE), None)


def make_backup(base_dir, rels, to_sha=None, note=""):
    """rels에 해당하는 파일의 현재 상태를 백업. 없던 파일은 '새로 생김'으로 기록(되돌릴 때 삭제)."""
    stamp = _now_kst().strftime("%Y%m%d-%H%M%S")
    cur = read_state(base_dir) or {}
    path = os.path.join(base_dir, BACKUP_DIR, f"{stamp}_{(cur.get('sha') or 'unknown')[:7]}")
    n = 1
    while os.path.exists(path):
        n += 1
        path = os.path.join(base_dir, BACKUP_DIR, f"{stamp}-{n}_{(cur.get('sha') or 'unknown')[:7]}")
    files_dir = os.path.join(path, "files")
    os.makedirs(files_dir)
    replaced, created = [], []
    for rel in sorted(rels):
        src = _safe_target(base_dir, rel)
        if os.path.isfile(src):
            dst = os.path.join(files_dir, *rel.split("/"))
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copy2(src, dst)
            replaced.append(rel)
        else:
            created.append(rel)
    _write_json_atomic(os.path.join(path, "manifest.json"), {
        "created_at": _now_kst().isoformat(timespec="seconds"),
        "from_state": read_state(base_dir),
        "to_sha": to_sha,
        "replaced": replaced,
        "created": created,
        "note": note,
    })
    _prune_backups(base_dir)
    return path


def _prune_backups(base_dir):
    root = os.path.join(base_dir, BACKUP_DIR)
    try:
        names = sorted(n for n in os.listdir(root) if os.path.isdir(os.path.join(root, n)))
    except OSError:
        return
    for name in names[:-KEEP_BACKUPS]:
        shutil.rmtree(os.path.join(root, name), ignore_errors=True)


def list_backups(base_dir):
    """최신순 백업 목록."""
    root = os.path.join(base_dir, BACKUP_DIR)
    out = []
    try:
        names = sorted((n for n in os.listdir(root) if os.path.isdir(os.path.join(root, n))), reverse=True)
    except OSError:
        return out
    for name in names:
        m = _read_json(os.path.join(root, name, "manifest.json"))
        if not m:
            continue
        out.append({"name": name, "path": os.path.join(root, name), "created_at": m.get("created_at", ""),
                    "from_sha": ((m.get("from_state") or {}).get("sha") or "")[:7],
                    "count": len(m.get("replaced", [])) + len(m.get("created", [])), "note": m.get("note", "")})
    return out


def restore_backup_dir(base_dir, backup_path):
    """백업 폴더의 내용으로 파일을 되돌림. (감독 실행기에서도 호출)"""
    m = _read_json(os.path.join(backup_path, "manifest.json"))
    if not m:
        raise UpdateError("백업 정보를 읽을 수 없습니다.")
    # 먼저 모든 경로를 검증하고 내용을 읽어 둔 뒤에 쓰기 시작 (중간에 실패해서 반쯤만 복구되는 일 방지)
    plan = []
    for rel in m.get("replaced", []):
        target = _safe_target(base_dir, rel)
        with open(os.path.join(backup_path, "files", *rel.split("/")), "rb") as f:
            plan.append((target, f.read()))
    removals = [_safe_target(base_dir, rel) for rel in m.get("created", [])]
    for target, data in plan:
        _atomic_write(target, data)
    for target in removals:
        if os.path.isfile(target):
            os.remove(target)
    state_path = os.path.join(base_dir, STATE_FILE)
    prev = m.get("from_state")
    if prev:
        _write_json_atomic(state_path, prev)
    elif os.path.exists(state_path):
        os.remove(state_path)
    return m


def _log(base_dir, action, ok, detail=""):
    try:
        ip = request.remote_addr if request else "-"
    except RuntimeError:
        ip = "-"
    line = f"{_now_kst().strftime('%Y-%m-%d %H:%M:%S')} {action} {'성공' if ok else '실패'} ip={ip} {detail}".strip()
    try:
        with open(os.path.join(base_dir, LOG_FILE), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


# ---------------------------------------------------------------------------
# 업데이트 / 되돌리기 실행
# ---------------------------------------------------------------------------
def apply_update(base_dir):
    cfg = _config()
    if not cfg["ok"]:
        raise UpdateError(" ".join(cfg["problems"]))
    steps = []
    latest = fetch_latest(cfg)
    steps.append(f"최신 버전 확인: {latest['sha'][:7]}")
    cur = read_state(base_dir) or {}
    data = download_zip(cfg, latest["sha"])
    steps.append("코드 내려받기 완료")
    changed, unchanged, manual = extract_candidates(data, base_dir)
    steps.append(f"변경된 파일 {len(changed)}개 (그대로인 파일 {unchanged}개)")
    verify_changes(changed, base_dir)
    steps.append("문법 검사·실행 테스트 통과")

    new_state = {"sha": latest["sha"], "message": latest["message"], "commit_date": latest["date"],
                 "deployed_at": _now_kst().isoformat(timespec="seconds"), "files": sorted(changed),
                 "manual": manual}
    if not changed:
        _write_json_atomic(os.path.join(base_dir, STATE_FILE), new_state)
        steps.append("바뀐 파일이 없어 재시작 없이 버전 기록만 갱신")
        return {"changed": 0, "steps": steps, "manual": manual, "restart": False, "sha": latest["sha"][:7]}

    backup = make_backup(base_dir, changed.keys(), to_sha=latest["sha"])
    steps.append("바뀔 파일 백업 완료")
    try:
        for rel, content in changed.items():
            _atomic_write(_safe_target(base_dir, rel), content)
        _write_json_atomic(os.path.join(base_dir, STATE_FILE), new_state)
    except Exception:
        try:
            restore_backup_dir(base_dir, backup)
        except Exception:
            pass
        raise UpdateError("파일 교체 중 오류가 나서 이전 상태로 복구했습니다. (파일이 다른 프로그램에서 열려 있지 않은지 확인하세요)")
    steps.append("파일 교체 완료")
    if os.path.exists(os.path.join(base_dir, LAST_ERROR_FILE)):
        os.remove(os.path.join(base_dir, LAST_ERROR_FILE))
    needs_restart = any(rel.endswith(".py") for rel in changed)
    if needs_restart:
        _write_json_atomic(os.path.join(base_dir, PENDING_FILE), {
            "backup": backup, "sha": latest["sha"], "started_at": time.time()})
    else:
        steps.append("이미지·스타일 파일만 바뀌어 재시작 없이 바로 적용됩니다")
    return {"changed": len(changed), "steps": steps, "manual": manual, "restart": needs_restart,
            "sha": latest["sha"][:7], "files": sorted(changed)}


def rollback_last(base_dir):
    backups = list_backups(base_dir)
    if not backups:
        raise UpdateError("되돌릴 백업이 없습니다.")
    target = backups[0]
    m = _read_json(os.path.join(target["path"], "manifest.json"))
    rels = list(m.get("replaced", [])) + list(m.get("created", []))
    keep = make_backup(base_dir, rels, note="되돌리기 직전 상태")
    steps = ["현재 상태 백업 완료 (되돌리기를 다시 누르면 방금 상태로 돌아옵니다)"]
    try:
        restore_backup_dir(base_dir, target["path"])
    except Exception:
        try:
            restore_backup_dir(base_dir, keep)
        except Exception:
            pass
        raise UpdateError("되돌리는 중 오류가 나서 원래 상태로 복구했습니다.")
    steps.append(f"{target['created_at'][:16].replace('T', ' ')} 업데이트 이전 상태로 복구 완료")
    pend = os.path.join(base_dir, PENDING_FILE)
    if os.path.exists(pend):
        os.remove(pend)
    return {"steps": steps, "restart": True, "files": rels}


def schedule_restart():
    """감독 실행기 아래에서 돌고 있을 때만 자동 재시작. 아니면 'manual' (직접 재시작 필요)."""
    if os.environ.get(SUPERVISED_ENV) != "1":
        return "manual"
    t = threading.Timer(1.5, lambda: os._exit(RESTART_EXIT_CODE))
    t.daemon = True
    t.start()
    return "auto"


# ---------------------------------------------------------------------------
# 화면 / 라우트
# ---------------------------------------------------------------------------
PAGE_TEMPLATE = r"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>업데이트 - 호구다 매출 현황</title>
<link rel="icon" type="image/png" href="/static/favicon-v2.png">
<script>
  (function () {
    var saved = null;
    try { saved = localStorage.getItem('theme'); } catch (e) {}
    var theme = (saved === 'light' || saved === 'dark') ? saved
      : (window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
    document.documentElement.setAttribute('data-theme', theme);
  })();
</script>
<style>
  :root, [data-theme="light"] {
    color-scheme: light;
    --bg-page: #f5f6f8; --bg-card: #ffffff; --text-primary: #222; --text-secondary: #555; --text-muted: #777;
    --border: #e5e5e5; --card-shadow: 0 1px 3px rgba(0,0,0,0.08);
    --accent: #3b4ecb; --accent-text: #ffffff; --ok: #0f7b3f; --ok-bg: rgba(15,123,63,0.1);
    --warn: #9a5b00; --warn-bg: rgba(214,126,44,0.14); --bad: #c0283c; --bad-bg: rgba(224,71,90,0.12);
    --field-bg: #ffffff;
  }
  [data-theme="dark"] {
    color-scheme: dark;
    --bg-page: #14141f; --bg-card: #1e1e2e; --text-primary: #e4e4ea; --text-secondary: #b8b8c4; --text-muted: #9a9aa8;
    --border: #3a3a4e; --card-shadow: 0 1px 3px rgba(0,0,0,0.4);
    --accent: #7c8cf5; --accent-text: #11111b; --ok: #4ade80; --ok-bg: rgba(74,222,128,0.14);
    --warn: #f0b361; --warn-bg: rgba(240,179,97,0.14); --bad: #ff7a8a; --bad-bg: rgba(255,122,138,0.14);
    --field-bg: #14141f;
  }
  * { box-sizing: border-box; }
  html { -webkit-text-size-adjust: 100%; }
  body { font-family: 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif; background: var(--bg-page); color: var(--text-primary);
         margin: 0; padding: 24px 16px 48px; -webkit-tap-highlight-color: transparent; }
  .wrap { max-width: 720px; margin: 0 auto; }
  .back { display: inline-flex; align-items: center; min-height: 44px; color: var(--text-secondary); text-decoration: none; font-size: 14px; }
  h1 { font-size: 22px; margin: 4px 0 4px; text-wrap: balance; }
  .sub { color: var(--text-muted); font-size: 13px; margin: 0 0 20px; line-height: 1.5; }
  .card { background: var(--bg-card); border-radius: 12px; padding: 18px 20px; box-shadow: var(--card-shadow); margin-bottom: 14px; }
  .card h2 { font-size: 14px; margin: 0 0 10px; color: var(--text-secondary); font-weight: 700; }
  .row { display: flex; justify-content: space-between; gap: 12px; padding: 7px 0; font-size: 14px; border-top: 1px solid var(--border); }
  .row:first-of-type { border-top: 0; }
  .row .k { color: var(--text-muted); flex: none; }
  .row .v { text-align: right; min-width: 0; overflow-wrap: anywhere; font-variant-numeric: tabular-nums; }
  code { font-family: Consolas, 'SF Mono', monospace; font-size: 13px; }
  .chip { display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 12px; font-weight: 700; }
  .chip.ok { color: var(--ok); background: var(--ok-bg); }
  .chip.new { color: var(--accent); background: color-mix(in srgb, var(--accent) 14%, transparent); }
  .chip.warn { color: var(--warn); background: var(--warn-bg); }
  .notice { border-radius: 10px; padding: 10px 12px; font-size: 13px; line-height: 1.55; margin-bottom: 10px; }
  .notice.warn { color: var(--warn); background: var(--warn-bg); }
  .notice.bad { color: var(--bad); background: var(--bad-bg); }
  .notice ul { margin: 6px 0 0; padding-left: 18px; }
  label { display: block; font-size: 13px; color: var(--text-secondary); margin-bottom: 6px; }
  input[type=password] { width: 100%; min-height: 44px; padding: 10px 12px; font-size: 16px; color: var(--text-primary);
         background: var(--field-bg); border: 1px solid var(--border); border-radius: 8px; }
  .actions { display: flex; gap: 10px; flex-wrap: wrap; margin-top: 12px; }
  button { font: inherit; font-size: 15px; font-weight: 700; min-height: 44px; padding: 0 18px; border-radius: 8px; border: 1px solid transparent;
           cursor: pointer; touch-action: manipulation;
           transition: transform 160ms cubic-bezier(0.23, 1, 0.32, 1), background-color 160ms ease, opacity 160ms ease; }
  button:active:not(:disabled) { transform: scale(0.97); }
  button.primary { background: var(--accent); color: var(--accent-text); }
  button.ghost { background: transparent; color: var(--text-secondary); border-color: var(--border); }
  button:disabled { opacity: 0.45; cursor: not-allowed; }
  @media (hover: hover) and (pointer: fine) {
    button.primary:hover:not(:disabled) { background: color-mix(in srgb, var(--accent) 88%, #000); }
    button.ghost:hover:not(:disabled) { background: color-mix(in srgb, var(--text-primary) 7%, transparent); }
  }
  :focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  #log { font-size: 13px; line-height: 1.7; color: var(--text-secondary); margin: 0; padding-left: 18px; }
  #msg { margin-top: 12px; font-size: 14px; min-height: 20px; }
  #msg.ok { color: var(--ok); } #msg.bad { color: var(--bad); }
  .backups { list-style: none; margin: 0; padding: 0; font-size: 13px; color: var(--text-secondary); }
  .backups li { padding: 6px 0; border-top: 1px solid var(--border); display: flex; justify-content: space-between; gap: 12px; }
  .backups li:first-child { border-top: 0; }
  .muted { color: var(--text-muted); font-size: 12px; line-height: 1.5; margin-top: 8px; }
  @media (prefers-reduced-motion: reduce) { button { transition: none; } button:active:not(:disabled) { transform: none; } }
</style>
</head>
<body>
<div class="wrap">
  <a class="back" href="/today">← 대시보드로 돌아가기</a>
  <h1>코드 업데이트</h1>
  <p class="sub">깃허브 저장소 <code translate="no">{{ repo or '(설정 안 됨)' }}</code> · 브랜치 <code translate="no">{{ branch }}</code>. 코드 파일만 바뀌고 주문 데이터·설정(.env)은 그대로입니다.</p>

  <div id="notices" aria-live="polite"></div>

  <section class="card" aria-labelledby="h-cur">
    <h2 id="h-cur">지금 설치된 버전</h2>
    <div class="row"><span class="k">버전</span><span class="v" id="cur-sha">확인 중…</span></div>
    <div class="row"><span class="k">변경 내용</span><span class="v" id="cur-msg">-</span></div>
    <div class="row"><span class="k">적용 시각</span><span class="v" id="cur-at">-</span></div>
  </section>

  <section class="card" aria-labelledby="h-new">
    <h2 id="h-new">깃허브 최신 버전</h2>
    <div class="row"><span class="k">상태</span><span class="v" id="new-chip">확인 중…</span></div>
    <div class="row"><span class="k">버전</span><span class="v" id="new-sha">-</span></div>
    <div class="row"><span class="k">변경 내용</span><span class="v" id="new-msg">-</span></div>
    <div class="row"><span class="k">올린 시각</span><span class="v" id="new-at">-</span></div>
    <div class="actions"><button type="button" class="ghost" id="btn-refresh">다시 확인</button></div>
  </section>

  <section class="card" aria-labelledby="h-act">
    <h2 id="h-act">업데이트 실행</h2>
    <label for="pw">대시보드 비밀번호를 한 번 더 입력하세요</label>
    <input type="password" id="pw" name="password" autocomplete="current-password" placeholder="비밀번호…">
    <div class="actions">
      <button type="button" class="primary" id="btn-apply" disabled>최신 버전으로 업데이트</button>
      <button type="button" class="ghost" id="btn-rollback" disabled>직전 상태로 되돌리기</button>
    </div>
    <div id="msg" role="status" aria-live="polite"></div>
    <ol id="log" hidden></ol>
    <p class="muted">업데이트하면 대시보드가 5~10초 동안 다시 시작됩니다 (주문 수집은 영향 없음). 문제가 생기면 되돌리기로 복구하거나, 업데이트 직후 서버가 켜지지 않으면 자동으로 이전 버전으로 돌아갑니다.</p>
  </section>

  <section class="card" aria-labelledby="h-bk">
    <h2 id="h-bk">되돌리기용 백업</h2>
    <ul class="backups" id="backups"><li>확인 중…</li></ul>
  </section>
</div>

<script>
(function () {
  var CSRF = {{ csrf|tojson }};
  var $ = function (id) { return document.getElementById(id); };
  var state = { canApply: false, canRollback: false, busy: false };

  function esc(s) { var d = document.createElement('div'); d.textContent = s == null ? '' : String(s); return d.innerHTML; }
  function fmtTime(iso) {
    if (!iso) return '-';
    var d = new Date(iso);
    if (isNaN(d)) return esc(iso);
    return new Intl.DateTimeFormat('ko-KR', { dateStyle: 'medium', timeStyle: 'short', timeZone: 'Asia/Seoul' }).format(d);
  }
  function setMsg(text, kind) { var m = $('msg'); m.textContent = text || ''; m.className = kind || ''; }
  function syncButtons() {
    $('btn-apply').disabled = state.busy || !state.canApply;
    $('btn-rollback').disabled = state.busy || !state.canRollback;
    $('btn-refresh').disabled = state.busy;
  }

  function render(s) {
    var n = [];
    if (!s.configured) n.push('<div class="notice bad"><strong>깃허브 설정이 필요합니다.</strong><ul>' + s.problems.map(function (p) { return '<li>' + esc(p) + '</li>'; }).join('') + '</ul></div>');
    if (!s.supervised) n.push('<div class="notice warn"><strong>자동 재시작이 꺼져 있습니다.</strong> 서버를 <code>python dashboard.py</code>로 직접 켠 상태입니다. 업데이트 후 서버를 직접 껐다 켜야 반영됩니다. (<code>run_dashboard.py</code>로 켜면 자동 재시작됩니다)</div>');
    if (s.last_error) n.push('<div class="notice bad"><strong>직전 업데이트가 자동으로 취소됐습니다.</strong> 새 버전이 켜지지 않아 ' + esc(fmtTime(s.last_error.at)) + '에 이전 버전으로 되돌렸습니다. 저장소 코드를 확인한 뒤 다시 시도하세요.</div>');
    if (s.remote_error) n.push('<div class="notice bad">' + esc(s.remote_error) + '</div>');
    if (s.manual && s.manual.length) n.push('<div class="notice warn"><strong>직접 반영이 필요한 파일</strong><ul>' + s.manual.map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('') + '</ul></div>');
    $('notices').innerHTML = n.join('');

    var cur = s.current;
    $('cur-sha').innerHTML = cur ? '<code translate="no">' + esc(cur.sha.slice(0, 7)) + '</code>' : '기록 없음 (처음 연결)';
    $('cur-msg').textContent = cur ? (cur.message || '-') : '-';
    $('cur-at').textContent = cur ? fmtTime(cur.deployed_at) : '-';

    var r = s.latest;
    if (r) {
      $('new-sha').innerHTML = '<code translate="no">' + esc(r.sha.slice(0, 7)) + '</code>';
      $('new-msg').textContent = r.message || '-';
      $('new-at').textContent = fmtTime(r.date);
      if (s.up_to_date) $('new-chip').innerHTML = '<span class="chip ok">최신 버전입니다</span>';
      else $('new-chip').innerHTML = '<span class="chip new">새 버전이 있습니다</span>';
    } else {
      $('new-chip').innerHTML = '<span class="chip warn">확인하지 못했습니다</span>';
      $('new-sha').textContent = $('new-msg').textContent = $('new-at').textContent = '-';
    }
    var b = s.backups || [];
    $('backups').innerHTML = b.length ? b.map(function (x, i) {
      return '<li><span>' + esc(fmtTime(x.created_at)) + (x.from_sha ? ' · 이전 버전 <code translate="no">' + esc(x.from_sha) + '</code>' : '') +
             (i === 0 ? ' <span class="chip new">되돌리기 대상</span>' : '') + (x.note ? ' · ' + esc(x.note) : '') + '</span><span>' + x.count + '개 파일</span></li>';
    }).join('') : '<li>아직 백업이 없습니다.</li>';
    state.canApply = !!(s.configured && r && !s.up_to_date);
    state.canRollback = b.length > 0;
    syncButtons();
  }

  function api(method, url, body) {
    var opt = { method: method, cache: 'no-store', headers: { 'X-CSRF-Token': CSRF } };
    if (body) { opt.headers['Content-Type'] = 'application/json'; opt.body = JSON.stringify(body); }
    return fetch(url, opt).then(function (res) {
      return res.json().catch(function () { return {}; }).then(function (j) { j._status = res.status; return j; });
    });
  }

  function load(force) {
    $('new-chip').textContent = '확인 중…';
    return api('GET', '/api/admin/update/status' + (force ? '?refresh=1' : '')).then(function (s) {
      if (s._status === 200) render(s); else setMsg(s.error || '상태를 불러오지 못했습니다.', 'bad');
    }).catch(function () { setMsg('서버에 연결하지 못했습니다.', 'bad'); });
  }

  function waitForServer() {
    setMsg('서버를 다시 켜는 중… 잠시만 기다려 주세요.', '');
    var tries = 0, wasDown = false;
    (function poll() {
      tries++;
      fetch('/login', { cache: 'no-store' }).then(function (res) {
        if (res.ok && wasDown) { setMsg('다시 켜졌습니다. 화면을 새로 불러옵니다…', 'ok'); setTimeout(function () { location.reload(); }, 600); }
        else if (res.ok && tries > 12) { location.reload(); }
        else setTimeout(poll, 1200);
      }).catch(function () { wasDown = true; setTimeout(poll, 1200); });
      if (tries > 80) setMsg('서버가 늦게 켜지고 있습니다. 잠시 후 이 페이지를 새로고침해 보세요.', 'bad');
    })();
  }

  function run(path, okText) {
    var pw = $('pw').value;
    if (!pw) { setMsg('비밀번호를 입력해 주세요.', 'bad'); $('pw').focus(); return; }
    state.busy = true; syncButtons(); setMsg('진행 중…', ''); $('log').hidden = true;
    api('POST', path, { password: pw }).then(function (r) {
      $('pw').value = '';
      if (r._status === 200 && r.ok) {
        var log = $('log'); log.innerHTML = (r.steps || []).map(function (t) { return '<li>' + esc(t) + '</li>'; }).join(''); log.hidden = !(r.steps || []).length;
        if (r.manual && r.manual.length) {
          $('notices').innerHTML += '<div class="notice warn"><strong>직접 반영이 필요한 파일</strong><ul>' + r.manual.map(function (m) { return '<li>' + esc(m) + '</li>'; }).join('') + '</ul></div>';
        }
        if (r.restart === 'auto') { setMsg(okText, 'ok'); waitForServer(); }
        else if (r.restart === 'manual') { setMsg('파일 교체 완료. 자동 재시작이 꺼져 있으니 서버를 직접 껐다 켜 주세요.', 'ok'); state.busy = false; load(true); }
        else { setMsg(r.message || '완료했습니다.', 'ok'); state.busy = false; load(true); }
      } else {
        setMsg(r.error || '실패했습니다.', 'bad'); state.busy = false; syncButtons();
      }
    }).catch(function () {
      // 재시작이 걸려 연결이 끊긴 경우일 수 있음
      setMsg('연결이 끊겼습니다. 서버가 다시 켜지는 중일 수 있어 확인합니다…', ''); waitForServer();
    });
  }

  $('btn-refresh').addEventListener('click', function () { load(true); });
  $('btn-apply').addEventListener('click', function () { run('/api/admin/update/apply', '업데이트 완료. 서버를 다시 켜는 중입니다.'); });
  $('btn-rollback').addEventListener('click', function () {
    if (window.confirm('직전 상태로 되돌릴까요? 서버가 잠시 다시 시작됩니다.')) run('/api/admin/update/rollback', '되돌렸습니다. 서버를 다시 켜는 중입니다.');
  });
  $('pw').addEventListener('keydown', function (e) { if (e.key === 'Enter' && !$('btn-apply').disabled) $('btn-apply').click(); });
  load(false);
})();
</script>
</body>
</html>
"""


def register_updater(app, base_dir, login_required, password_ok):
    """대시보드 앱에 업데이트 화면/API를 붙임.
    login_required: 대시보드의 로그인 확인 데코레이터, password_ok(str)->bool: 비밀번호 재확인 함수."""

    base_dir = os.path.abspath(base_dir)

    @app.context_processor
    def _inject_version():
        now = time.monotonic()
        if now - _version_cache["at"] > 10:
            st = read_state(base_dir) or {}
            _version_cache.update(at=now, value=(st.get("sha") or "")[:7])
        return {"app_version": _version_cache["value"]}

    def _no_store(resp):
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["X-Content-Type-Options"] = "nosniff"
        return resp

    def _csrf_token():
        tok = session.get("upd_csrf")
        if not tok:
            tok = secrets.token_hex(16)
            session["upd_csrf"] = tok
        return tok

    def _json_error(message, status):
        return _no_store(jsonify({"ok": False, "error": message})), status

    def _check_post():
        """로그인 + CSRF + 같은 사이트 요청 + 비밀번호 재확인. 실패하면 (응답) 반환, 통과하면 None."""
        sent = request.headers.get("X-CSRF-Token", "")
        expected = session.get("upd_csrf", "")
        if not expected or not hmac.compare_digest(sent.encode(), expected.encode()):
            return _json_error("요청이 올바르지 않습니다. 페이지를 새로고침한 뒤 다시 시도하세요.", 403)
        origin = request.headers.get("Origin")
        if origin and urllib.parse.urlparse(origin).netloc != request.host:
            return _json_error("다른 사이트에서 온 요청은 허용되지 않습니다.", 403)
        if not request.is_json:
            return _json_error("요청 형식이 올바르지 않습니다.", 400)
        now = time.time()
        with _fail_lock:
            _fail_times[:] = [t for t in _fail_times if now - t < 600]
            if len(_fail_times) >= 5:
                return _json_error("비밀번호를 여러 번 틀렸습니다. 10분 뒤에 다시 시도하세요.", 429)
        pw = (request.get_json(silent=True) or {}).get("password", "")
        if not isinstance(pw, str) or not password_ok(pw):
            with _fail_lock:
                _fail_times.append(now)
            _log(base_dir, "비밀번호확인", False)
            return _json_error("비밀번호가 올바르지 않습니다.", 403)
        return None

    @app.route("/admin/update")
    @login_required
    def admin_update_page():
        cfg = _config()
        html = render_template_string(PAGE_TEMPLATE, csrf=_csrf_token(), repo=cfg["repo"], branch=cfg["branch"])
        return _no_store(app.response_class(html))

    @app.route("/api/admin/update/status")
    @login_required
    def admin_update_status():
        cfg = _config()
        cur = read_state(base_dir)
        out = {"configured": cfg["ok"], "problems": cfg["problems"], "current": cur,
               "supervised": os.environ.get(SUPERVISED_ENV) == "1", "latest": None, "up_to_date": False,
               "remote_error": None, "manual": list((cur or {}).get("manual", [])), "backups": list_backups(base_dir),
               "last_error": _read_json(os.path.join(base_dir, LAST_ERROR_FILE))}
        for b in out["backups"]:
            b.pop("path", None)
        if cfg["ok"]:
            now = time.monotonic()
            force = request.args.get("refresh") == "1"
            if force or _remote_cache["value"] is None or now - _remote_cache["at"] > 20:
                try:
                    latest = fetch_latest(cfg)
                    _remote_cache.update(at=now, value=latest)
                except UpdateError as e:
                    _remote_cache.update(at=0.0, value=None)
                    out["remote_error"] = str(e)
            latest = _remote_cache["value"]
            if latest:
                out["latest"] = latest
                out["up_to_date"] = bool(cur and cur.get("sha") == latest["sha"])
        return _no_store(jsonify(out))

    def _run_guarded(action, fn):
        if not _apply_lock.acquire(blocking=False):
            return _json_error("다른 업데이트가 진행 중입니다. 잠시 후 다시 시도하세요.", 409)
        try:
            try:
                result = fn(base_dir)
            except UpdateError as e:
                _log(base_dir, action, False, str(e)[:200])
                return _json_error(str(e), 400)
            except Exception as e:  # 예상 못 한 오류도 비밀 없이 안내
                _log(base_dir, action, False, f"{type(e).__name__}")
                return _json_error("예상하지 못한 오류가 났습니다. update_log.txt를 확인하세요.", 500)
            restart = "none"
            if result.get("restart"):
                restart = schedule_restart()
            _remote_cache.update(at=0.0, value=None)
            _version_cache["at"] = 0.0
            _log(base_dir, action, True, f"sha={result.get('sha', '-')} files={len(result.get('files', []))} restart={restart}")
            result.update(ok=True, restart=restart)
            return _no_store(jsonify(result))
        finally:
            _apply_lock.release()

    @app.route("/api/admin/update/apply", methods=["POST"])
    @login_required
    def admin_update_apply():
        denied = _check_post()
        if denied:
            return denied
        return _run_guarded("업데이트", apply_update)

    @app.route("/api/admin/update/rollback", methods=["POST"])
    @login_required
    def admin_update_rollback():
        denied = _check_post()
        if denied:
            return denied
        return _run_guarded("되돌리기", rollback_last)
