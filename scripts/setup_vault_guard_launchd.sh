#!/bin/bash
# One-time: register the vault guard LaunchAgents.
#   ai.pjh-etrm.onedrive-watchdog  every 5 min: relaunch OneDrive if it has quit
#   ai.pjh-etrm.vault-snapshot     hourly: hard-linked snapshot of the vault to ~/vault-snapshots/
#   bash scripts/setup_vault_guard_launchd.sh          register
#   bash scripts/setup_vault_guard_launchd.sh remove   unregister
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
DOMAIN="gui/$(id -u)"
mkdir -p "$HOME/vault-snapshots"

reg() {  # label, subcommand, interval seconds
  local label="$1" plist="$HOME/Library/LaunchAgents/$1.plist"
  launchctl print "$DOMAIN/$label" >/dev/null 2>&1 && launchctl bootout "$DOMAIN/$label"
  if [ "${MODE:-}" = "remove" ]; then rm -f "$plist"; echo "Removed $label"; return; fi
  cat >"$plist" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$label</string>
  <key>ProgramArguments</key><array><string>/bin/bash</string><string>$REPO/scripts/vault_guard.sh</string><string>$2</string></array>
  <key>StartInterval</key><integer>$3</integer>
  <key>RunAtLoad</key><true/>
  <key>EnvironmentVariables</key><dict><key>PATH</key><string>/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string><key>HOME</key><string>$HOME</string></dict>
  <key>StandardOutPath</key><string>$HOME/vault-snapshots/launchd.log</string>
  <key>StandardErrorPath</key><string>$HOME/vault-snapshots/launchd.log</string>
</dict></plist>
PL
  launchctl bootstrap "$DOMAIN" "$plist"
  echo "Registered $label (every $3 s)"
}
MODE="${1:-}"
reg ai.pjh-etrm.onedrive-watchdog watchdog 300
reg ai.pjh-etrm.vault-snapshot snapshot 3600
