#!/bin/bash
# Register launchd agent ai.pjh-etrm.capture-upload: every 5 minutes, upload new Codex captures
# (codex-capture/<group>/READY.json) to AWS. See services/capture_upload/run.py.
# Prereqs: ~/.venvs/bess-platform, aws CLI in ~/.local/bin, Full Disk Access for the venv's python
# (the 蒙西 step scans the WeCom cache, like ai.pjh-etrm.wecom-nominations-daily).
set -euo pipefail
LABEL=ai.pjh-etrm.capture-upload
PLIST=~/Library/LaunchAgents/$LABEL.plist
REPO=~/bess-platform-local
PY=~/.venvs/bess-platform/bin/python
ROOT="$HOME/Library/Application Support/bess-platform/codex-capture"
mkdir -p "$ROOT/mengxi" "$ROOT/binzhou"
cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key><array>
    <string>$PY</string><string>$REPO/services/capture_upload/run.py</string>
  </array>
  <key>WorkingDirectory</key><string>$REPO</string>
  <key>EnvironmentVariables</key><dict>
    <key>WECOM_NOMINATION_ROOT</key><string>$HOME/Library/Application Support/bess-platform/nomination</string>
    <key>PATH</key><string>$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
  </dict>
  <key>StartInterval</key><integer>300</integer>
  <key>RunAtLoad</key><true/>
  <key>StandardOutPath</key><string>/tmp/capture_upload.log</string>
  <key>StandardErrorPath</key><string>/tmp/capture_upload.err</string>
</dict>
</plist>
EOF
launchctl bootout gui/$(id -u)/$LABEL 2>/dev/null || true
launchctl bootstrap gui/$(id -u) "$PLIST"
launchctl print gui/$(id -u)/$LABEL | grep -E "state|path" | head -5
