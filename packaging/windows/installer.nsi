!include "MUI2.nsh"

!ifndef VERSION
  !define VERSION "0.1.0"
!endif
!ifndef BINARY_PATH
  !define BINARY_PATH "..\..\dist\YM-DRIVE-windows-amd64.exe"
!endif
!ifndef OUT_FILE
  !define OUT_FILE "..\..\dist\YM-DRIVE-${VERSION}-windows-amd64-setup.exe"
!endif

Name "YM-DRIVE ${VERSION}"
OutFile "${OUT_FILE}"
Unicode True
; 安装在当前用户目录，免 UAC 提权且支持应用内自动更新原地替换
InstallDir "$LOCALAPPDATA\YM-DRIVE"
RequestExecutionLevel user

!define MUI_ICON "..\assets\icon.ico"
!define MUI_UNICON "..\assets\icon.ico"
!define MUI_FINISHPAGE_RUN "$INSTDIR\YM-DRIVE.exe"
!define MUI_FINISHPAGE_RUN_TEXT "立即启动 YM-DRIVE"

!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH

!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

!insertmacro MUI_LANGUAGE "SimpChinese"

Section "Install"
  SetOutPath "$INSTDIR"
  File "/oname=YM-DRIVE.exe" "${BINARY_PATH}"
  File "..\assets\icon.ico"

  WriteUninstaller "$INSTDIR\uninstall.exe"

  CreateDirectory "$SMPROGRAMS\YM-DRIVE"
  CreateShortcut "$SMPROGRAMS\YM-DRIVE\YM-DRIVE.lnk" "$INSTDIR\YM-DRIVE.exe" "" "$INSTDIR\icon.ico"
  CreateShortcut "$SMPROGRAMS\YM-DRIVE\卸载 YM-DRIVE.lnk" "$INSTDIR\uninstall.exe"
  CreateShortcut "$DESKTOP\YM-DRIVE.lnk" "$INSTDIR\YM-DRIVE.exe" "" "$INSTDIR\icon.ico"

  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\YM-DRIVE" "DisplayName" "YM-DRIVE"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\YM-DRIVE" "DisplayVersion" "${VERSION}"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\YM-DRIVE" "DisplayIcon" "$INSTDIR\icon.ico"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\YM-DRIVE" "UninstallString" "$INSTDIR\uninstall.exe"
SectionEnd

Section "Uninstall"
  Delete "$DESKTOP\YM-DRIVE.lnk"
  RMDir /r "$SMPROGRAMS\YM-DRIVE"
  Delete "$INSTDIR\YM-DRIVE.exe"
  Delete "$INSTDIR\YM-DRIVE.exe.old"
  Delete "$INSTDIR\icon.ico"
  Delete "$INSTDIR\uninstall.exe"
  RMDir "$INSTDIR"
  DeleteRegValue HKCU "Software\Microsoft\Windows\CurrentVersion\Run" "YM-DRIVE"
  DeleteRegValue HKCU "Software\Microsoft\Windows\CurrentVersion\Run" "115-mount"
  DeleteRegKey HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\YM-DRIVE"
SectionEnd
