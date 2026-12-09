#!/usr/bin/env sh
set -eu

REPO="Ksiw/LocalBro"
MANIFEST_URL="https://github.com/${REPO}/releases/latest/download/release.json"

say() {
    printf '%s\n' "$*"
}

fail() {
    printf 'Error: %s\n' "$*" >&2
    exit 1
}

need_cmd() {
    command -v "$1" >/dev/null 2>&1 || fail "Required command not found: $1"
}

download() {
    url="$1"
    dest="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL "$url" -o "$dest"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "$dest" "$url"
    else
        fail "Neither curl nor wget is installed"
    fi
}

extract_field() {
    manifest="$1"
    platform="$2"
    field="$3"
    awk -v plat="\"$platform\"" -v key="\"$field\"" '
        $0 ~ plat "[[:space:]]*:[[:space:]]*\\{" { in_block = 1; next }
        in_block && /\}/ { exit }
        in_block && $0 ~ key "[[:space:]]*:" {
            line = $0
            sub(".*" key "[[:space:]]*:[[:space:]]*\"", "", line)
            sub("\".*", "", line)
            print line
            exit
        }
    ' "$manifest"
}

verify_sha256() {
    file="$1"
    expected="$2"
    [ -n "$expected" ] || return 0
    if command -v sha256sum >/dev/null 2>&1; then
        actual="$(sha256sum "$file" | awk '{print $1}')"
    elif command -v shasum >/dev/null 2>&1; then
        actual="$(shasum -a 256 "$file" | awk '{print $1}')"
    else
        say "Warning: sha256sum/shasum not found, skipping checksum verification"
        return 0
    fi
    [ "$actual" = "$expected" ] || fail "Checksum mismatch for $file (expected $expected, got $actual)"
}

main() {
    os="$(uname -s)"
    [ "$os" = "Linux" ] || fail "Unsupported OS: $os (this installer supports Linux only)"

    raw_arch="$(uname -m)"
    case "$raw_arch" in
        x86_64|amd64) arch="amd64" ;;
        aarch64|arm64) arch="arm64" ;;
        *) fail "Unsupported architecture: $raw_arch" ;;
    esac

    if command -v apt-get >/dev/null 2>&1 && command -v dpkg >/dev/null 2>&1; then
        pkg_mgr="apt"
        case "$arch" in
            amd64) platform="localbro-debian" ;;
            arm64) platform="localbro-armbian" ;;
        esac
    elif command -v dnf >/dev/null 2>&1; then
        pkg_mgr="dnf"
        [ "$arch" = "amd64" ] || fail "RPM packages are currently built for x86_64 only"
        platform="localbro-fedora"
    elif command -v yum >/dev/null 2>&1; then
        pkg_mgr="yum"
        [ "$arch" = "amd64" ] || fail "RPM packages are currently built for x86_64 only"
        platform="localbro-fedora"
    elif command -v pacman >/dev/null 2>&1; then
        pkg_mgr="pacman"
        [ "$arch" = "amd64" ] || fail "Arch packages are currently built for x86_64 only"
        platform="localbro-arch"
    else
        fail "No supported package manager found (apt, dnf, yum, or pacman)"
    fi

    if [ "$(id -u)" -eq 0 ]; then
        SUDO=""
    else
        need_cmd sudo
        SUDO="sudo"
    fi

    tmp_dir="$(mktemp -d)"
    trap 'rm -rf "$tmp_dir"' EXIT INT TERM

    manifest_path="${tmp_dir}/release.json"
    say "Fetching release metadata..."
    download "$MANIFEST_URL" "$manifest_path"

    pkg_filename="$(extract_field "$manifest_path" "$platform" "filename")"
    pkg_url="$(extract_field "$manifest_path" "$platform" "url")"
    pkg_sha256="$(extract_field "$manifest_path" "$platform" "sha256")"

    [ -n "$pkg_filename" ] && [ -n "$pkg_url" ] || fail "Package metadata for ${platform} not found in release.json"

    pkg_path="${tmp_dir}/${pkg_filename}"
    say "Downloading ${pkg_filename}..."
    download "$pkg_url" "$pkg_path"
    verify_sha256 "$pkg_path" "$pkg_sha256"

    say "Installing ${pkg_filename} via ${pkg_mgr}..."
    case "$pkg_mgr" in
        apt)
            $SUDO apt-get install -y "$pkg_path"
            ;;
        dnf|yum)
            $SUDO "$pkg_mgr" install -y "$pkg_path"
            ;;
        pacman)
            $SUDO pacman -U --noconfirm "$pkg_path"
            ;;
    esac

    say ""
    say "LocalBro installed successfully."
    say "Run 'localbro' to open the TUI, or 'sudo systemctl enable --now localbro.service' to run it as a background service."
}

main "$@"
