#!/bin/bash
# Protect the Obsidian vault (OneDrive ETRM/bess-platform/knowledge) from silent overwrites.
#   vault_guard.sh watchdog   relaunch OneDrive if it has quit (local edits only reach the cloud while it
#                             runs; otherwise a Hermes cloud write wins and syncs back over them)
#   vault_guard.sh snapshot   hard-linked rsync snapshot to ~/vault-snapshots/<YYYYmmdd-HHMM>/;
#                             keeps the newest 48 + one per day for 30 days; flags files that shrank or vanished
# Restore a file: diff/copy from ~/vault-snapshots/<stamp>/<path>.
set -uo pipefail
VAULT="${VAULT_DIR:-$HOME/Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform/knowledge}"
SNAP="${VAULT_SNAP_DIR:-$HOME/vault-snapshots}"
PY="${VAULT_PY:-$HOME/.venvs/bess-platform/bin/python}"
LOG="$SNAP/guard.log"
mkdir -p "$SNAP"
log() { echo "$(date '+%F %T') $*" >>"$LOG"; }
notify() { osascript -e "display notification \"$1\" with title \"Vault guard\"" >/dev/null 2>&1 || true; }

watchdog() {
  pgrep -x OneDrive >/dev/null && return 0
  log "OneDrive not running - relaunching"
  open -a OneDrive && notify "OneDrive had quit - relaunched (vault edits sync again)"
}

snapshot() {
  if ! pgrep -x OneDrive >/dev/null; then log "snapshot skipped: OneDrive not running"; return 0; fi
  local free_kb; free_kb=$(df -k "$HOME" | awk 'NR==2{print $4}')
  if [ "$free_kb" -lt 1048576 ]; then log "snapshot skipped: <1 GB free"; notify "Vault snapshot skipped: disk almost full"; return 0; fi
  local stamp prev new
  stamp=$(date +%Y%m%d-%H%M)
  prev=$(ls -1d "$SNAP"/20* 2>/dev/null | tail -1)
  new="$SNAP/$stamp"
  [ -e "$new" ] && return 0
  # launchd's bash may not read ~/Library/CloudStorage (macOS privacy); the venv python can -> local mirror
  if ! "$PY" -I "$(dirname "$0")/vault_mirror.py" "$VAULT" "$SNAP/.mirror" 2>>"$LOG"; then
    log "mirror failed"; return 1
  fi
  # hard-link unchanged files to the mirror (safe: vault_mirror.py replaces changed files with new inodes)
  if ! rsync -a --link-dest="$SNAP/.mirror" "$SNAP/.mirror/" "$new.partial/" 2>>"$LOG"; then
    log "rsync failed"; rm -rf "$new.partial"; return 1
  fi
  mv "$new.partial" "$new"
  [ -n "$prev" ] && check "$prev" "$new"
  prune
}

# Files that lost >30% of their size (and >2 KB) or disappeared since the previous snapshot.
check() {
  local old="$1" new="$2" hits=0 f o n
  while IFS= read -r -d '' f; do
    o=$(stat -f %z "$old/$f")
    if [ ! -e "$new/$f" ]; then
      log "VANISHED $f (was $o B; previous copy $old/$f)"; hits=$((hits + 1)); continue
    fi
    n=$(stat -f %z "$new/$f")
    if [ "$o" -gt 2048 ] && [ $((n * 10)) -lt $((o * 7)) ]; then
      log "SHRANK $f $o -> $n B (previous copy $old/$f)"; hits=$((hits + 1))
    fi
  done < <(cd "$old" && find . -type f -name '*.md' -print0)
  [ "$hits" -gt 0 ] && notify "$hits vault file(s) shrank or vanished - see ~/vault-snapshots/guard.log"
}

# Keep the newest 48 snapshots, plus the first snapshot of each day for 30 days.
prune() {
  local cutoff d day seen=""
  cutoff=$(date -v-30d +%Y%m%d)
  local all; all=$(ls -1d "$SNAP"/20[0-9][0-9][0-9][0-9][0-9][0-9]-[0-9][0-9][0-9][0-9] 2>/dev/null)
  local total; total=$(echo "$all" | grep -c . || true)
  local i=0
  for d in $all; do
    i=$((i + 1))
    [ $((total - i)) -lt 48 ] && break          # newest 48 are always kept
    day=$(basename "$d" | cut -c1-8)
    if [ "$day" -ge "$cutoff" ] && ! echo "$seen" | grep -q "$day"; then
      seen="$seen $day"; continue               # first snapshot of a day within 30 days
    fi
    rm -rf "$d"
  done
}

case "${1:-}" in
  watchdog) watchdog ;;
  snapshot) snapshot ;;
  *) echo "usage: $0 watchdog|snapshot"; exit 2 ;;
esac
