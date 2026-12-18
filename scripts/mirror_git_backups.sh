#!/bin/zsh
set -eu

ROOT="/Users/idaeu/Documents/자동매매API"
LOG="$ROOT/logs/git-mirror.log"
LOCK="$ROOT/.git-mirror.lock"
NAS_KEY="$HOME/.ssh/id_ed25519_lidy_nas_deploy"

mkdir -p "$ROOT/logs"
if ! mkdir "$LOCK" 2>/dev/null; then
  exit 0
fi
trap 'rmdir "$LOCK" 2>/dev/null || true' EXIT

log() {
  print -r -- "[$(date '+%Y-%m-%dT%H:%M:%S%z')] $*" >>"$LOG"
}

cd "$ROOT"
if [[ -n "$(git status --porcelain)" ]]; then
  log "skip: working tree is not clean"
  exit 0
fi

scripts/check_repo_safety.sh >>"$LOG" 2>&1
GIT_TERMINAL_PROMPT=0 git push origin main --tags >>"$LOG" 2>&1
GIT_SSH_COMMAND="ssh -i $NAS_KEY -o BatchMode=yes -o IdentitiesOnly=yes" \
  git push nas main --tags >>"$LOG" 2>&1
log "ok: origin and nas are synchronized"
