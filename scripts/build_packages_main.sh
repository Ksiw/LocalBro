#!/usr/bin/env bash
set -euo pipefail

build_target_package() {
  local target="$1"
  local version="$2"
  case "${target}" in
    windows)
      build_release_binary "${WINDOWS_X86_64_TARGET}"
      build_windows_installer "${version}" "x86_64" "${WINDOWS_X86_64_TARGET}"
      ;;
    debian)
      build_release_binary "${LINUX_X86_64_TARGET}"
      build_deb "${version}" "x86_64" "${LINUX_X86_64_TARGET}"
      ;;
    fedora)
      build_release_binary "${LINUX_X86_64_TARGET}"
      build_rpm "${version}" "x86_64" "${LINUX_X86_64_TARGET}"
      ;;
    arch)
      build_release_binary "${LINUX_X86_64_TARGET}"
      build_arch_pkg "${version}" "x86_64" "${LINUX_X86_64_TARGET}"
      ;;
    armbian)
      build_release_binary "${LINUX_ARM64_TARGET}"
      build_deb "${version}" "aarch64" "${LINUX_ARM64_TARGET}"
      ;;
    *)
      fail "Unsupported build target: ${target}"
      ;;
  esac
}

main() {
  if [[ $# -eq 0 ]]; then
    set -- all
  fi
  local version targets=()
  version="$(read_version)"
  [[ -n "${version}" ]] || fail "Unable to read version from Cargo.toml"
  for arg in "$@"; do
    case "${arg}" in
      all)
        targets+=(debian fedora arch windows armbian)
        ;;
      windows|debian|fedora|arch|armbian)
        targets+=("${arg}")
        ;;
      deb)
        targets+=(debian)
        ;;
      rpm)
        targets+=(fedora)
        ;;
      exe)
        targets+=(windows)
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        fail "Unknown target: ${arg}"
        ;;
    esac
  done
  require_packaging_assets
  prepare_dirs
  for target in "${targets[@]}"; do
    build_target_package "${target}" "${version}"
  done
  log "Done. Packages are in ${OUT_DIR}"
}
