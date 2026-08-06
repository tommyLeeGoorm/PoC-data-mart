#!/usr/bin/env bash
# 커밋 직전 시크릿 패턴 검문소 (스펙 5-4).
# 스테이징된 파일에서 아래 패턴이 하나라도 발견되면 non-zero 로 종료해 커밋을 막는다.
#   - hooks.slack.com 웹훅       : Slack 웹훅 URL (URL 자체가 자격증명)
#   - mongodb+srv://<실제값>      : Mongo 접속 문자열 (플레이스홀더 <..> 는 통과)
#   - PRIVATE KEY 블록            : TLS/SSH 개인키
set -euo pipefail

# git diff --cached 는 경로를 저장소 루트 기준으로 반환한다.
# 어디서 실행하든 경로가 맞도록 루트로 이동한다 (안 그러면 [ -f "$f" ] 가 전부 실패해
# 검사가 조용히 스킵되는 "거짓 보안" 버그가 생긴다).
cd "$(git rev-parse --show-toplevel)"

PATTERNS='hooks\.slack\.com/services/|mongodb\+srv://[^<]|-----BEGIN [A-Z ]*PRIVATE KEY-----'

files=$(git diff --cached --name-only --diff-filter=ACM || true)
hit=0
for f in $files; do
  [ -f "$f" ] || continue
  # 안내판/문서는 검사에서 제외 (.example, .md)
  case "$f" in
    *.example | *.md) continue ;;
  esac
  if grep -nEI "$PATTERNS" "$f"; then
    echo "⚠️  시크릿 패턴 발견: $f" >&2
    hit=1
  fi
done

if [ "$hit" -eq 0 ]; then
  echo "✓ 시크릿 없음"
else
  echo "커밋을 중단합니다. 위 파일에서 시크릿을 제거하세요." >&2
  exit 1
fi
