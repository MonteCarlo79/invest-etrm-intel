#!/bin/bash
# One-time: register the Feishu -> KB re-syncs as macOS LaunchAgents.
#   ai.pjh-etrm.feishu-weekly  Sunday 01:30       --mode full  (includes the 4-5 h 官方-各省披露文件 listing)
#   ai.pjh-etrm.feishu-daily   Mon-Sat 01:30      --mode daily (every folder except 官方)
# If the Mac is asleep a job runs at next wake. caffeinate keeps the Mac awake for the listing.
# Needs ~/feishu-ingest (config.json + state.json from login.py / login_tenant.py).
#   bash services/feishu_ingest/setup_weekly_launchd.sh          register both
#   bash services/feishu_ingest/setup_weekly_launchd.sh remove   unregister both
set -euo pipefail
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
DOMAIN="gui/$(id -u)"
PY="${BESS_VENV:-$HOME/.venvs/bess-platform}/bin/python"

# install LABEL MODE WEEKDAYS(space-separated)
install() {
  local LABEL="$1" MODE="$2" DAYS="$3"
  local LOG="$HOME/feishu-ingest/logs/${LABEL##*.}_launchd.log"
  local PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
  launchctl print "$DOMAIN/$LABEL" >/dev/null 2>&1 && launchctl bootout "$DOMAIN/$LABEL"
  if [ "${REMOVE:-0}" = 1 ]; then rm -f "$PLIST"; echo "Removed $LABEL"; return; fi
  local SCHED="" d
  for d in $DAYS; do
    SCHED="$SCHED
    <dict><key>Weekday</key><integer>$d</integer><key>Hour</key><integer>1</integer><key>Minute</key><integer>30</integer></dict>"
  done
  cat >"$PLIST" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key><array>
    <string>/usr/bin/caffeinate</string><string>-i</string>
    <string>$PY</string><string>$REPO/services/feishu_ingest/weekly_sync.py</string>
    <string>--mode</string><string>$MODE</string>
  </array>
  <key>WorkingDirectory</key><string>$REPO</string>
  <key>StartCalendarInterval</key><array>$SCHED
  </array>
  <key>EnvironmentVariables</key><dict>
    <key>PATH</key><string>$(dirname "$(command -v aws)"):/usr/local/bin:/usr/bin:/bin</string>
    <key>HOME</key><string>$HOME</string>
  </dict>
  <key>StandardOutPath</key><string>$LOG</string>
  <key>StandardErrorPath</key><string>$LOG</string>
</dict></plist>
PL
  launchctl bootstrap "$DOMAIN" "$PLIST"
  echo "Registered $LABEL (--mode $MODE, weekdays: $DAYS). Log: $HOME/feishu-ingest/logs/weekly_sync.log"
}

[ "${1:-}" = "remove" ] && REMOVE=1
install ai.pjh-etrm.feishu-weekly full "0"
install ai.pjh-etrm.feishu-daily daily "1 2 3 4 5 6"
