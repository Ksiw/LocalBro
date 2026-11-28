#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${ROOT_DIR}/scripts/build_packages_common.sh"
source "${ROOT_DIR}/scripts/build_packages_linux.sh"
source "${ROOT_DIR}/scripts/build_packages_windows.sh"
source "${ROOT_DIR}/scripts/build_packages_main.sh"

trap cleanup EXIT
main "$@"
