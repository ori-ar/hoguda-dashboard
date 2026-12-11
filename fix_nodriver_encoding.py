"""
nodriver 패키지 자체의 인코딩 버그를 패치하는 1회성 스크립트.

원인: nodriver의 cdp/network.py 등 일부 파일이 PyPI에 UTF-8이 아닌
인코딩(cp1252)으로 잘못 저장된 채 배포됨 - 상위 프로젝트의 알려진 버그.
증상: import nodriver 시 "SyntaxError: Non-UTF-8 code starting with
'\\xb1' ..." 에러가 남.

사용법:
  python fix_nodriver_encoding.py

이후 competitor_visit_tracker.py를 다시 실행하면 됨.
nodriver를 재설치/업그레이드하면 다시 깨질 수 있으니, 그럴 때 다시 실행할 것.
"""

import importlib.util
from pathlib import Path

spec = importlib.util.find_spec("nodriver")
if spec is None or not spec.submodule_search_locations:
    raise SystemExit("nodriver 패키지를 찾을 수 없습니다. 먼저 'pip install nodriver'를 해주세요.")

pkg_dir = Path(list(spec.submodule_search_locations)[0])
fixed = []

for py_file in pkg_dir.rglob("*.py"):
    raw = py_file.read_bytes()
    try:
        raw.decode("utf-8")
        continue  # 이미 정상 UTF-8
    except UnicodeDecodeError:
        pass

    # UTF-8이 아니면 cp1252(윈도우 서유럽어)로 재해석 후 UTF-8로 다시 저장
    try:
        text = raw.decode("cp1252")
    except UnicodeDecodeError:
        print(f"cp1252로도 해석 안 됨, 건너뜀: {py_file}")
        continue

    py_file.write_text(text, encoding="utf-8")
    fixed.append(str(py_file))

if fixed:
    print(f"총 {len(fixed)}개 파일 패치 완료:")
    for f in fixed:
        print(" -", f)
else:
    print("깨진 파일을 찾지 못했습니다. (이미 정상이거나 다른 원인일 수 있음)")
