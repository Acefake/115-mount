#!/usr/bin/env bash
set -euo pipefail

BIN_PATH="${1:?usage: build-dmg.sh <binary_path> <version> <arch> <out_dmg>}"
VERSION="${2:?missing version}"
ARCH="${3:?missing arch}"
OUT_DMG="${4:?missing output dmg path}"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

APP_DIR="$WORK_DIR/YM-DRIVE.app"
mkdir -p "$APP_DIR/Contents/MacOS" "$APP_DIR/Contents/Resources"

cp "$BIN_PATH" "$APP_DIR/Contents/MacOS/YM-DRIVE"
chmod +x "$APP_DIR/Contents/MacOS/YM-DRIVE"

# 生成 macOS .icns 图标
ICONSET="$WORK_DIR/AppIcon.iconset"
mkdir -p "$ICONSET"
SRC_PNG="packaging/assets/icon.png"
for s in 16 32 128 256 512; do
  sips -z "$s" "$s" "$SRC_PNG" --out "$ICONSET/icon_${s}x${s}.png" >/dev/null
done
sips -z 32 32 "$SRC_PNG" --out "$ICONSET/icon_16x16@2x.png" >/dev/null
sips -z 64 64 "$SRC_PNG" --out "$ICONSET/icon_32x32@2x.png" >/dev/null
sips -z 256 256 "$SRC_PNG" --out "$ICONSET/icon_128x128@2x.png" >/dev/null
sips -z 512 512 "$SRC_PNG" --out "$ICONSET/icon_256x256@2x.png" >/dev/null
sips -z 1024 1024 "$SRC_PNG" --out "$ICONSET/icon_512x512@2x.png" >/dev/null
iconutil -c icns "$ICONSET" -o "$APP_DIR/Contents/Resources/AppIcon.icns"

cat > "$APP_DIR/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>zh_CN</string>
  <key>CFBundleExecutable</key>
  <string>YM-DRIVE</string>
  <key>CFBundleIconFile</key>
  <string>AppIcon</string>
  <key>CFBundleIdentifier</key>
  <string>com.acefake.ymdrive</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>YM-DRIVE</string>
  <key>CFBundleDisplayName</key>
  <string>YM-DRIVE</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>${VERSION}</string>
  <key>CFBundleVersion</key>
  <string>${VERSION}</string>
  <key>LSMinimumSystemVersion</key>
  <string>12.0</string>
  <key>LSUIElement</key>
  <true/>
  <key>NSHighResolutionCapable</key>
  <true/>
</dict>
</plist>
EOF

# Ad-hoc 签名，避免 Apple Silicon 本地运行被直接拦截
codesign --force --deep --sign - "$APP_DIR"

STAGING="$WORK_DIR/dmg"
mkdir -p "$STAGING"
cp -R "$APP_DIR" "$STAGING/"
ln -s /Applications "$STAGING/Applications"

mkdir -p "$(dirname "$OUT_DMG")"
hdiutil create -volname "YM-DRIVE ${VERSION} (${ARCH})" -srcfolder "$STAGING" -ov -format UDZO "$OUT_DMG"
echo "Created $OUT_DMG"
