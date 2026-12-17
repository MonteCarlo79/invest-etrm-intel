#!/usr/bin/env bash
# Register the daily 机制竞价 intake (lane 11 → lane 04) at 08:15 local time (owner, 2026-12-17).
#   bash services/lane_intake/setup_launchd.sh
# Logs: /tmp/jizhi_intake.log /tmp/jizhi_intake.err; result: ~/Library/Application Support/bess-platform/lane-intake/LAST_RESULT.json
set -euo pipefail
LABEL=ai.pjh-etrm.jizhi-intake
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PY="$HOME/.venvs/bess-platform/bin/python"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
cat > "$PLIST" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key><array>
    <string>$PY</string><string>$REPO/services/lane_intake/mechanism_auction.py</string>
  </array>
  <key>StartCalendarInterval</key><dict><key>Hour</key><integer>8</integer><key>Minute</key><integer>15</integer></dict>
  <key>EnvironmentVariables</key><dict><key>PATH</key><string>$HOME/.local/bin:/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin</string></dict>
  <key>StandardOutPath</key><string>/tmp/jizhi_intake.log</string>
  <key>StandardErrorPath</key><string>/tmp/jizhi_intake.err</string>
</dict></plist>
PL
launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$PLIST"
echo "registered $LABEL (daily 08:15) → $REPO/services/lane_intake/mechanism_auction.py"
