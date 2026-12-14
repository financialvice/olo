#!/bin/sh
set -eu
cd "$(dirname "$0")"
bun=$(command -v bun)
origin=${OLO_URL:-https://olo.clad-health.workers.dev}
label=health.clad.olo
app="$HOME/Applications/Olo.app"
exe="$app/Contents/MacOS/Olo"
plist="$HOME/Library/LaunchAgents/$label.plist"
domain="gui/$(id -u)"
mkdir -p "$app/Contents/MacOS" "$HOME/Library/LaunchAgents" "$HOME/.olo"
chmod 700 "$HOME/.olo"
swiftc -swift-version 6 -O Olo.swift -o "$exe.new"
launchctl bootout "$domain/$label" 2>/dev/null || true
mv "$exe.new" "$exe"
cat > "$app/Contents/Info.plist" <<EOF
<plist version="1.0"><dict>
<key>CFBundleIdentifier</key><string>$label</string>
<key>CFBundleName</key><string>Olo</string>
<key>CFBundleExecutable</key><string>Olo</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>LSUIElement</key><true/>
</dict></plist>
EOF
codesign --force --sign - "$app"
cat > "$plist" <<EOF
<plist version="1.0"><dict>
<key>Label</key><string>$label</string>
<key>ProgramArguments</key><array><string>$exe</string><string>$bun</string></array>
<key>KeepAlive</key><true/>
<key>EnvironmentVariables</key><dict>
<key>PATH</key><string>$(dirname "$bun"):/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
</dict>
<key>StandardErrorPath</key><string>$HOME/.olo/host.log</string>
</dict></plist>
EOF
plutil -insert EnvironmentVariables.OLO_URL -string "${origin%/}" "$plist"
plutil -lint "$plist"
launchctl bootstrap "$domain" "$plist"
