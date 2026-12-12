#!/bin/bash
# Register launchd agent ai.pjh-etrm.feishu-groups: lane-05 Feishu scan at
# 08:30 10:30 12:30 14:30 16:30 18:30 21:00 local (Asia/Shanghai), every day.
# Prereqs: ~/.venvs/bess-platform (playwright + chromium), ~/feishu-ingest/state.json,
# ~/feishu-scan/.env with ANTHROPIC_API_KEY (chmod 600).
set -euo pipefail
LABEL=ai.pjh-etrm.feishu-groups
PLIST=~/Library/LaunchAgents/$LABEL.plist
REPO=~/bess-platform-local
PY=~/.venvs/bess-platform/bin/python
mkdir -p ~/feishu-scan
slots=""
for hm in 8:30 10:30 12:30 14:30 16:30 18:30 21:0; do
  h=${hm%%:*}; m=${hm##*:}
  slots+="    <dict><key>Hour</key><integer>$h</integer><key>Minute</key><integer>$m</integer></dict>"$'\n'
done
cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key><array>
    <string>/usr/bin/caffeinate</string><string>-i</string>
    <string>$PY</string><string>$REPO/services/feishu_groups/run.py</string>
  </array>
  <key>WorkingDirectory</key><string>$REPO</string>
  <key>StartCalendarInterval</key><array>
$slots  </array>
  <key>StandardOutPath</key><string>$HOME/feishu-scan/launchd.out</string>
  <key>StandardErrorPath</key><string>$HOME/feishu-scan/launchd.err</string>
</dict>
</plist>
EOF
launchctl bootout gui/$(id -u)/$LABEL 2>/dev/null || true
launchctl bootstrap gui/$(id -u) "$PLIST"
launchctl print gui/$(id -u)/$LABEL | grep -E "state|path" | head -5
