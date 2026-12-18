#!/bin/sh
set -eu

# Fail before a commit/push if ignored runtime credentials or obvious private
# key material are staged/tracked. This is intentionally conservative.
tracked="$(git ls-files)"
sensitive=""
while IFS= read -r path; do
  case "$path" in
    .env|.env.*)
      case "$path" in
        .env.example|.env.*.example) ;;
        *) sensitive="$sensitive\n$path" ;;
      esac
      ;;
    .secrets/*|logs/*|*.pem|*.key|*.sqlite|*.sqlite3|*.db|*.dump|*token*.json)
      sensitive="$sensitive\n$path"
      ;;
  esac
done <<EOF
$tracked
EOF
if [ -n "$sensitive" ]; then
  echo "민감/런타임 파일이 Git 추적 대상입니다:" >&2
  printf '%b\n' "$sensitive" >&2
  exit 1
fi

if git diff --cached --binary | grep -Eiq '(BEGIN (RSA|OPENSSH|EC) PRIVATE KEY|ghp_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,}|xox[baprs]-[0-9A-Za-z-]{20,})'; then
  echo "staged diff에서 비밀정보 패턴이 감지되었습니다." >&2
  exit 1
fi

echo "repository safety check: OK"
