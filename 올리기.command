#!/bin/bash
# 호구다 대시보드 올리기 - 이 파일을 더블클릭하면 변경된 코드를 깃허브에 올립니다.
# (올린 뒤에는 PC 서버 대시보드 하단 '업데이트' 화면에서 [최신 버전으로 업데이트]만 누르면 됩니다)
cd "$(dirname "$0")" || exit 1

pause_and_exit() { echo; read -n 1 -s -r -p "아무 키나 누르면 이 창이 닫힙니다..."; echo; exit "${1:-0}"; }

echo "=== 호구다 대시보드 올리기 ==="
echo

if ! git rev-parse --git-dir >/dev/null 2>&1; then
  echo "이 폴더는 깃 저장소가 아닙니다. 중단합니다."; pause_and_exit 1
fi

# 1) 코드 문법 확인 - 깨진 코드를 올리지 않도록 (python3가 있을 때만)
if command -v python3 >/dev/null 2>&1; then
  for f in dashboard.py updater.py run_dashboard.py; do
    if [ -f "$f" ] && ! python3 -c "import ast,sys; ast.parse(open(sys.argv[1], encoding='utf-8').read())" "$f" 2>/tmp/hoguda_syntax_err; then
      echo "[중단] $f 에 문법 오류가 있어 올리지 않았습니다:"; cat /tmp/hoguda_syntax_err; pause_and_exit 1
    fi
  done
fi

# 2) 변경 파일 모으기
git add -A

# 3) 올리면 안 되는 파일(비밀번호·DB·로그인 정보 등)이 섞였으면 중단
BAD=$(git -c core.quotepath=false diff --cached --name-only | grep -E '(^|/)(\.env|session_config\.json|\.token_cache\.json)$|\.(db|db-wal|db-shm|sqlite|pem|key)$|work-profile/|_삭제대기/|(^|/)venv/|(^|/)backups/')
if [ -n "$BAD" ]; then
  echo "[중단] 올리면 안 되는 파일이 포함되어 있어 취소했습니다:"; echo "$BAD"
  git reset -q; pause_and_exit 1
fi

# 4) 올릴 내용이 있는지 (새 변경이 없어도, 이전에 올리다 실패한 커밋이 남아 있으면 그것을 올림)
if git diff --cached --quiet; then
  AHEAD=$(git rev-list --count '@{u}..HEAD' 2>/dev/null || echo 0)
  if [ "$AHEAD" -gt 0 ] 2>/dev/null; then
    echo "이전에 올리지 못한 커밋 ${AHEAD}개를 올립니다..."
    if git push -q -u origin HEAD; then echo "올리기 완료! ($(git rev-parse --short HEAD))"; pause_and_exit 0; fi
    echo "[실패] 올리는 중 문제가 생겼습니다. 위 메시지를 그대로 알려 주세요."; pause_and_exit 1
  fi
  echo "올릴 변경사항이 없습니다. (이미 최신 상태)"; pause_and_exit 0
fi

echo "[이번에 올리는 파일]"
git -c core.quotepath=false diff --cached --name-status
echo

FILES=$(git -c core.quotepath=false diff --cached --name-only | head -3 | tr '\n' ' ')
MORE=$(git -c core.quotepath=false diff --cached --name-only | wc -l | tr -d ' ')
MSG="업데이트 $(date '+%Y-%m-%d %H:%M') - ${FILES}(총 ${MORE}개)"

if git commit -q -m "$MSG" && git push -q -u origin HEAD; then
  echo
  echo "올리기 완료! ($(git rev-parse --short HEAD))"
  echo "→ 이제 PC 서버 대시보드 하단 '업데이트' 화면에서 [최신 버전으로 업데이트]를 눌러 주세요."
  pause_and_exit 0
else
  echo
  echo "[실패] 올리는 중 문제가 생겼습니다. 위 메시지를 그대로 알려 주세요."
  pause_and_exit 1
fi
