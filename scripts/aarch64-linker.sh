#!/usr/bin/env bash
set -euo pipefail

linker_args=()
for arg in "$@"; do
    case "$arg" in
        -fuse-ld=*)
            # Rust 1.93 adds this flag for the generic GCC linker flavor.
            # Let the cross GCC select its own aarch64 binutils instead.
            ;;
        *)
            linker_args+=("$arg")
            ;;
    esac
done

exec aarch64-linux-gnu-gcc "${linker_args[@]}"
