#!/bin/bash
# Register launchd agent ai.pjh-etrm.codex-capture (owner, 2026-12-16): run Codex's 储能申报 capture tool at
# 06:30, 14:00 and 22:30, half an hour before each ai.pjh-etrm.capture-upload slot. The tool is Codex's code
# (read-only Feishu web session, local OCR, ledger in codex-capture/<group>/codex_state/); Claude Code owns only
# this schedule. Finished runs land in codex-capture/<group>/inbox/<run_id>/ for the upload job.
# The slots avoid the lane-05 Feishu scan (08:30 … 21:00) and the old nomination job (11/13/16/19), which
# share the Feishu web session (~/feishu-ingest/state.json). If Codex moves the tool, update TOOL and rerun.
set -euo pipefail
LABEL=ai.pjh-etrm.codex-capture
PLIST=~/Library/LaunchAgents/$LABEL.plist
TOOL="$HOME/Documents/Codex/2026-12-15/is-daily-scraping-of-mengxi-and"
PY=~/.venvs/bess-platform/bin/python
[ -f "$TOOL/capture.py" ] || { echo "capture.py not found in $TOOL" >&2; exit 1; }
slots=""
for hm in 6:30 14:0 22:30; do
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
    <string>$PY</string><string>$TOOL/capture.py</string><string>binzhou</string><string>mengxi</string>
  </array>
  <key>WorkingDirectory</key><string>$TOOL</string>
  <key>EnvironmentVariables</key><dict>
    <key>PATH</key><string>$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
  </dict>
  <key>StartCalendarInterval</key><array>
$slots  </array>
  <key>StandardOutPath</key><string>/tmp/codex_capture.log</string>
  <key>StandardErrorPath</key><string>/tmp/codex_capture.err</string>
</dict>
</plist>
EOF
launchctl bootout gui/$(id -u)/$LABEL 2>/dev/null || true
launchctl bootstrap gui/$(id -u) "$PLIST"
launchctl print gui/$(id -u)/$LABEL | grep -E "state|path" | head -5
