#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="${ROOT_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
APP_ID="localbro"
BIN_NAME="localbro"
DISPLAY_NAME="LocalBro"
DESCRIPTION="Fast standalone MQTT 5.0 / 3.1.1 broker with TUI (by MQTT Control RS)"
MAINTAINER="Ksiw <stewhiki@gmail.com>"
LICENSE_NAME="MIT OR Apache-2.0"
URL="https://t.me/mqtt_control_rs"
BUILD_ROOT=""
OUT_DIR="${OUT_DIR:-${ROOT_DIR}/dist}"
DESKTOP_FILE="${ROOT_DIR}/packaging/linux/${APP_ID}.desktop"
SERVICE_FILE="${ROOT_DIR}/packaging/linux/${APP_ID}.service"
ICON_FILE="${ROOT_DIR}/icon.png"
WINDOWS_ICON_FILE="${ROOT_DIR}/icon.ico"
LICENSE_MIT="${ROOT_DIR}/LICENSE-MIT"
LICENSE_APACHE="${ROOT_DIR}/LICENSE-APACHE"
MQTT5_LICENSE="${ROOT_DIR}/third_party/mqtt5/LICENSE-MIT"
SERVICE_SETUP="${ROOT_DIR}/packaging/linux/configure-service.sh"
SERVICE_CONTROL_ACCESS="${ROOT_DIR}/packaging/linux/grant-control-access.sh"
NOTICES_FILE="${ROOT_DIR}/THIRD_PARTY_NOTICES.txt"
LINUX_X86_64_TARGET="x86_64-unknown-linux-gnu"
LINUX_ARM64_TARGET="aarch64-unknown-linux-gnu"
WINDOWS_X86_64_TARGET="x86_64-pc-windows-gnu"

usage() {
  cat <<'EOF'
Usage:
  scripts/build_packages.sh [all|windows|debian|fedora|arch|armbian]...

Examples:
  scripts/build_packages.sh all
  scripts/build_packages.sh debian fedora
  scripts/build_packages.sh windows
EOF
}

log() {
  printf '[pack] %s\n' "$*"
}

fail() {
  printf '[pack][error] %s\n' "$*" >&2
  exit 1
}

cleanup() {
  if [[ -n "${BUILD_ROOT}" ]]; then rm -rf -- "${BUILD_ROOT}"; fi
}

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || fail "Required tool not found: $1"
}

read_version() {
  sed -n 's/^version = "\(.*\)"/\1/p' "${ROOT_DIR}/Cargo.toml" | head -n1
}

map_deb_arch() {
  case "${1}" in
    x86_64) printf 'amd64' ;;
    aarch64|arm64) printf 'arm64' ;;
    *) fail "Unsupported architecture for deb: ${1}" ;;
  esac
}

map_rpm_arch() {
  case "${1}" in
    x86_64) printf 'x86_64' ;;
    aarch64|arm64) printf 'aarch64' ;;
    *) fail "Unsupported architecture for rpm: ${1}" ;;
  esac
}

require_packaging_assets() {
  [[ -f "${DESKTOP_FILE}" ]] || fail "Missing desktop file: ${DESKTOP_FILE}"
  [[ -f "${SERVICE_FILE}" ]] || fail "Missing systemd service file: ${SERVICE_FILE}"
  [[ -f "${ICON_FILE}" ]] || fail "Missing icon file: ${ICON_FILE}"
  [[ -f "${WINDOWS_ICON_FILE}" ]] || fail "Missing Windows icon file: ${WINDOWS_ICON_FILE}"
  [[ -f "${LICENSE_MIT}" && -f "${LICENSE_APACHE}" ]] || fail "Missing project licenses"
  [[ -f "${MQTT5_LICENSE}" ]] || fail "Missing mqtt5 license: ${MQTT5_LICENSE}"
  [[ -f "${SERVICE_SETUP}" ]] || fail "Missing service setup script: ${SERVICE_SETUP}"
  [[ -f "${SERVICE_CONTROL_ACCESS}" ]] || fail "Missing control access script: ${SERVICE_CONTROL_ACCESS}"
  [[ -f "${NOTICES_FILE}" ]] || fail "Missing notices file: ${NOTICES_FILE}"
}

prepare_dirs() {
  BUILD_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/localbro-package.XXXXXXXX")"
  mkdir -p "${OUT_DIR}"
}

build_release_binary() {
  local target_triple="$1"
  local remap_root="/workspace/${APP_ID}"
  local remap_home="/home/user"
  local rustflags=(
    "--remap-path-prefix=${ROOT_DIR}=${remap_root}"
    "--remap-path-prefix=${HOME}/.cargo=/cargo-home"
    "--remap-path-prefix=${HOME}/.rustup=/rustup-home"
    "--remap-path-prefix=${HOME}=${remap_home}"
  )
  local encoded_rustflags=""
  local flag
  for flag in "${rustflags[@]}"; do
    if [[ -n "${encoded_rustflags}" ]]; then
      encoded_rustflags+=$'\x1f'
    fi
    encoded_rustflags+="${flag}"
  done
  log "Building release binary for ${target_triple}"
  if [[ "${target_triple}" == "aarch64-unknown-linux-gnu" ]]; then
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER="${ROOT_DIR}/scripts/aarch64-linker.sh" \
    CARGO_ENCODED_RUSTFLAGS="${encoded_rustflags}" \
      cargo build --manifest-path "${ROOT_DIR}/Cargo.toml" --locked --release --target "${target_triple}"
  else
    CARGO_ENCODED_RUSTFLAGS="${encoded_rustflags}" \
      cargo build --manifest-path "${ROOT_DIR}/Cargo.toml" --locked --release --target "${target_triple}"
  fi
}

binary_path_for_target() {
  local target_triple="$1"
  local ext="$2"
  local p="${ROOT_DIR}/target/${target_triple}/release/${BIN_NAME}${ext}"
  [[ -f "${p}" ]] || fail "Built binary not found: ${p}"
  printf '%s' "${p}"
}

stage_rootfs() {
  local root="$1"
  local binary_path="$2"
  local systemd_dir="${3:-/usr/lib/systemd/system}"
  rm -rf "${root}"
  mkdir -p \
    "${root}/usr/bin" \
    "${root}/usr/share/applications" \
    "${root}/usr/share/icons/hicolor/256x256/apps" \
    "${root}/usr/share/${APP_ID}" \
    "${root}/usr/share/doc/${APP_ID}" \
    "${root}${systemd_dir}"
  install -m 0755 "${binary_path}" "${root}/usr/bin/${BIN_NAME}"
  install -m 0644 "${DESKTOP_FILE}" "${root}/usr/share/applications/${APP_ID}.desktop"
  install -m 0644 "${ICON_FILE}" "${root}/usr/share/icons/hicolor/256x256/apps/${APP_ID}.png"
  install -m 0644 "${SERVICE_FILE}" "${root}/usr/share/${APP_ID}/${APP_ID}.service"
  install -m 0644 "${LICENSE_MIT}" "${LICENSE_APACHE}" "${root}/usr/share/doc/${APP_ID}/"
  install -m 0644 "${MQTT5_LICENSE}" "${root}/usr/share/doc/${APP_ID}/LICENSE-mqtt5-MIT"
  install -Dm 0755 "${SERVICE_SETUP}" "${root}/usr/lib/${APP_ID}/configure-service"
  install -Dm 0755 "${SERVICE_CONTROL_ACCESS}" "${root}/usr/lib/${APP_ID}/grant-control-access"
  install -m 0644 "${NOTICES_FILE}" "${root}/usr/share/doc/${APP_ID}/THIRD_PARTY_NOTICES.txt"
  install -m 0644 "${SERVICE_FILE}" "${root}${systemd_dir}/${APP_ID}.service"
}
