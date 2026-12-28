!include "MUI2.nsh"

!ifndef VERSION
  !define VERSION "0.1.0"
!endif
!ifndef BINARY_PATH
  !define BINARY_PATH "..\..\dist\115-mount-windows-amd64.exe"
!endif
!ifndef OUT_FILE
  !define OUT_FILE "..\..\dist\115-mount-${VERSION}-windows-amd64-setup.exe"
!endif

Name "115-mount ${VERSION}"
OutFile "${OUT_FILE}"
Unicode True
; 安装在当前用户目录，免 UAC 提权且支持应用内自动更新原地替换
InstallDir "$LOCALAPPDATA\115-mount"
RequestExecutionLevel user

!define MUI_ICON "..\assets\icon.ico"
!define MUI_UNICON "..\assets\icon.ico"
!define MUI_FINISHPAGE_RUN "$INSTDIR\115-mount.exe"
!define MUI_FINISHPAGE_RUN_TEXT "立即启动 115-mount"

!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH

!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

!insertmacro MUI_LANGUAGE "SimpChinese"

Section "Install"
  SetOutPath "$INSTDIR"
  File "/oname=115-mount.exe" "${BINARY_PATH}"
  File "..\assets\icon.ico"

  WriteUninstaller "$INSTDIR\uninstall.exe"

  CreateDirectory "$SMPROGRAMS\115-mount"
  CreateShortcut "$SMPROGRAMS\115-mount\115-mount.lnk" "$INSTDIR\115-mount.exe" "" "$INSTDIR\icon.ico"
  CreateShortcut "$SMPROGRAMS\115-mount\卸载 115-mount.lnk" "$INSTDIR\uninstall.exe"
  CreateShortcut "$DESKTOP\115-mount.lnk" "$INSTDIR\115-mount.exe" "" "$INSTDIR\icon.ico"

  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\115-mount" "DisplayName" "115-mount"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\115-mount" "DisplayVersion" "${VERSION}"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\115-mount" "DisplayIcon" "$INSTDIR\icon.ico"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\115-mount" "UninstallString" "$INSTDIR\uninstall.exe"
SectionEnd

Section "Uninstall"
  Delete "$DESKTOP\115-mount.lnk"
  RMDir /r "$SMPROGRAMS\115-mount"
  Delete "$INSTDIR\115-mount.exe"
  Delete "$INSTDIR\115-mount.exe.old"
  Delete "$INSTDIR\icon.ico"
  Delete "$INSTDIR\uninstall.exe"
  RMDir "$INSTDIR"
  DeleteRegValue HKCU "Software\Microsoft\Windows\CurrentVersion\Run" "115-mount"
  DeleteRegKey HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\115-mount"
SectionEnd
