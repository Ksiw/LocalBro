#!/usr/bin/env bash
set -euo pipefail

build_windows_installer() {
  need_cmd makensis
  local version="$1"
  local package_arch="$2"
  local target_triple="$3"
  local nsis_root="${BUILD_ROOT}/nsis"
  local stage="${nsis_root}/stage"
  case "${package_arch}" in
    x86_64) ;;
    *) fail "Unsupported architecture for NSIS: ${package_arch}" ;;
  esac
  local binary_path
  binary_path="$(binary_path_for_target "${target_triple}" ".exe")"
  mkdir -p "${stage}"
  install -m 0755 "${binary_path}" "${stage}/${BIN_NAME}.exe"
  install -m 0644 "${WINDOWS_ICON_FILE}" "${stage}/${APP_ID}.ico"
  install -m 0644 "${LICENSE_FILE}" "${stage}/LICENSE"
  install -m 0644 "${NOTICES_FILE}" "${stage}/THIRD_PARTY_NOTICES.txt"
  local out_file="${OUT_DIR}/${APP_ID}-${version}-${package_arch}-setup.exe"

  cat > "${nsis_root}/${APP_ID}.nsi" <<EOF
!include "MUI2.nsh"

Target amd64-unicode
Unicode True

Name "${DISPLAY_NAME}"
OutFile "${out_file}"
InstallDir "\$PROGRAMFILES64\\${DISPLAY_NAME}"
InstallDirRegKey HKLM "Software\\${DISPLAY_NAME}" "Install_Dir"
RequestExecutionLevel admin

!define MUI_ABORTWARNING
!define MUI_ICON "${stage}/${APP_ID}.ico"
!define MUI_UNICON "${stage}/${APP_ID}.ico"

!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_COMPONENTS
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH

!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

!insertmacro MUI_LANGUAGE "Russian"
!insertmacro MUI_LANGUAGE "English"

Section "${DISPLAY_NAME}" SecMain
  SectionIn RO
  SetOutPath "\$INSTDIR"
  File "${stage}/${BIN_NAME}.exe"
  File "${stage}/${APP_ID}.ico"
  File "${stage}/LICENSE"
  File "${stage}/THIRD_PARTY_NOTICES.txt"
  IfFileExists "\$INSTDIR\\broker.json" +2 0
    nsExec::ExecToLog '"\$INSTDIR\\${BIN_NAME}.exe" --init "\$INSTDIR\\broker.json"'
  WriteUninstaller "\$INSTDIR\\uninstall.exe"

  WriteRegStr HKLM "Software\\${DISPLAY_NAME}" "Install_Dir" "\$INSTDIR"
  WriteRegStr HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "DisplayName" "${DISPLAY_NAME}"
  WriteRegStr HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "DisplayIcon" "\$INSTDIR\\${APP_ID}.ico"
  WriteRegStr HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "DisplayVersion" "${version}"
  WriteRegStr HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "Publisher" "MQTT Control RS"
  WriteRegStr HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "UninstallString" '"\$INSTDIR\\uninstall.exe"'
  WriteRegStr HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "QuietUninstallString" '"\$INSTDIR\\uninstall.exe" /S'
  WriteRegDWORD HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "NoModify" 1
  WriteRegDWORD HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}" "NoRepair" 1

  SetShellVarContext all
  CreateDirectory "\$SMPROGRAMS\\${DISPLAY_NAME}"
  CreateShortcut "\$SMPROGRAMS\\${DISPLAY_NAME}\\${DISPLAY_NAME}.lnk" "\$INSTDIR\\${BIN_NAME}.exe" '--config "\$INSTDIR\\broker.json"' "\$INSTDIR\\${APP_ID}.ico" 0
  CreateShortcut "\$SMPROGRAMS\\${DISPLAY_NAME}\\Uninstall ${DISPLAY_NAME}.lnk" "\$INSTDIR\\uninstall.exe"
  CreateShortcut "\$DESKTOP\\${DISPLAY_NAME}.lnk" "\$INSTDIR\\${BIN_NAME}.exe" '--config "\$INSTDIR\\broker.json"' "\$INSTDIR\\${APP_ID}.ico" 0
SectionEnd

Section "Автозапуск демона в фоне" SecAutostart
  WriteRegStr HKCU "Software\\Microsoft\\Windows\\CurrentVersion\\Run" "${DISPLAY_NAME}" '"\$INSTDIR\\${BIN_NAME}.exe" --headless --config "\$INSTDIR\\broker.json"'
  Exec '"\$INSTDIR\\${BIN_NAME}.exe" --headless --config "\$INSTDIR\\broker.json"'
SectionEnd

Section "Uninstall"
  nsExec::ExecToLog 'taskkill /IM ${BIN_NAME}.exe /F'
  DeleteRegValue HKCU "Software\\Microsoft\\Windows\\CurrentVersion\\Run" "${DISPLAY_NAME}"

  SetShellVarContext all
  Delete "\$DESKTOP\\${DISPLAY_NAME}.lnk"
  Delete "\$SMPROGRAMS\\${DISPLAY_NAME}\\${DISPLAY_NAME}.lnk"
  Delete "\$SMPROGRAMS\\${DISPLAY_NAME}\\Uninstall ${DISPLAY_NAME}.lnk"
  RMDir "\$SMPROGRAMS\\${DISPLAY_NAME}"

  Delete "\$INSTDIR\\${BIN_NAME}.exe"
  Delete "\$INSTDIR\\${APP_ID}.ico"
  Delete "\$INSTDIR\\LICENSE"
  Delete "\$INSTDIR\\THIRD_PARTY_NOTICES.txt"
  Delete "\$INSTDIR\\uninstall.exe"
  RMDir "\$INSTDIR"

  DeleteRegKey HKLM "Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${DISPLAY_NAME}"
  DeleteRegKey HKLM "Software\\${DISPLAY_NAME}"
SectionEnd
EOF

  makensis -V2 "${nsis_root}/${APP_ID}.nsi"
  [[ -f "${out_file}" ]] || fail "NSIS installer was not created: ${out_file}"
  log "Built ${out_file}"
}
