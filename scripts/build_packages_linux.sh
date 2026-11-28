#!/usr/bin/env bash
set -euo pipefail

build_deb() {
  need_cmd dpkg-deb
  local version="$1"
  local package_arch="$2"
  local target_triple="$3"
  local arch
  arch="$(map_deb_arch "${package_arch}")"
  local binary_path
  binary_path="$(binary_path_for_target "${target_triple}" "")"
  local pkg_root="${BUILD_ROOT}/deb/root"
  stage_rootfs "${pkg_root}" "${binary_path}" "/lib/systemd/system"
  mkdir -p "${pkg_root}/DEBIAN"
  cat > "${pkg_root}/DEBIAN/control" <<EOF
Package: ${APP_ID}
Version: ${version}
Section: net
Priority: optional
Architecture: ${arch}
Maintainer: ${MAINTAINER}
Description: ${DISPLAY_NAME}
 ${DESCRIPTION}
EOF
  cat > "${pkg_root}/DEBIAN/postinst" <<'EOF'
#!/bin/sh
set -e
mkdir -p /etc/localbro
if [ ! -f /etc/localbro/broker.json ]; then
    /usr/bin/localbro --init /etc/localbro/broker.json >/dev/null 2>&1 || true
fi
if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload || true
    systemctl enable localbro.service || true
    systemctl restart localbro.service || true
fi
EOF
  cat > "${pkg_root}/DEBIAN/prerm" <<'EOF'
#!/bin/sh
set -e
if [ "$1" = "remove" ] && [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl stop localbro.service || true
    systemctl disable localbro.service || true
fi
EOF
  chmod 0755 "${pkg_root}/DEBIAN/postinst" "${pkg_root}/DEBIAN/prerm"
  local out_file="${OUT_DIR}/${APP_ID}_${version}_${arch}.deb"
  dpkg-deb --build --threads-max=1 --root-owner-group "${pkg_root}" "${out_file}"
  log "Built ${out_file}"
}

build_rpm() {
  need_cmd rpmbuild
  local version="$1"
  local package_arch="$2"
  local target_triple="$3"
  local arch
  arch="$(map_rpm_arch "${package_arch}")"
  local binary_path
  binary_path="$(binary_path_for_target "${target_triple}" "")"
  local rpm_root="${BUILD_ROOT}/rpm"
  local rpm_tmp="${BUILD_ROOT}/rpm-tmp"
  local src_root="${rpm_root}/sources/${APP_ID}-${version}"
  mkdir -p "${rpm_root}/"{BUILD,BUILDROOT,RPMS,SOURCES,SPECS,SRPMS} "${rpm_tmp}"
  stage_rootfs "${src_root}" "${binary_path}" "/usr/lib/systemd/system"
  tar -C "${rpm_root}/sources" -czf "${rpm_root}/SOURCES/${APP_ID}-${version}.tar.gz" "${APP_ID}-${version}"
  cat > "${rpm_root}/SPECS/${APP_ID}.spec" <<EOF
Name:           ${APP_ID}
Version:        ${version}
Release:        1%{?dist}
Summary:        ${DESCRIPTION}
License:        ${LICENSE_NAME}
URL:            ${URL}
Source0:        %{name}-%{version}.tar.gz
BuildArch:      ${arch}

%description
${DISPLAY_NAME}. ${DESCRIPTION}.

%prep
%setup -q

%build

%install
mkdir -p %{buildroot}
cp -a usr %{buildroot}/

%post
mkdir -p /etc/localbro
if [ ! -f /etc/localbro/broker.json ]; then
    /usr/bin/localbro --init /etc/localbro/broker.json >/dev/null 2>&1 || true
fi
if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload >/dev/null 2>&1 || true
    systemctl enable --now localbro.service >/dev/null 2>&1 || true
fi

%preun
if [ \$1 -eq 0 ] && [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl disable --now localbro.service >/dev/null 2>&1 || true
fi

%files
/usr/bin/${BIN_NAME}
/usr/share/applications/${APP_ID}.desktop
/usr/share/icons/hicolor/256x256/apps/${APP_ID}.png
/usr/share/${APP_ID}/${APP_ID}.service
/usr/share/doc/${APP_ID}/LICENSE
/usr/share/doc/${APP_ID}/THIRD_PARTY_NOTICES.txt
/usr/lib/systemd/system/${APP_ID}.service
EOF
  rpmbuild -bb \
    --define "_topdir ${rpm_root}" \
    --define "_tmppath ${rpm_tmp}" \
    --define "_build_id_links none" \
    "${rpm_root}/SPECS/${APP_ID}.spec"
  local built_rpm
  built_rpm="$(find "${rpm_root}/RPMS" -name '*.rpm' | head -n1)"
  [[ -n "${built_rpm}" ]] || fail "Built RPM not found"
  local out_file="${OUT_DIR}/$(basename "${built_rpm}")"
  cp -f "${built_rpm}" "${out_file}"
  log "Built ${out_file}"
}

build_arch_pkg() {
  need_cmd fakeroot
  need_cmd tar
  need_cmd zstd
  local version="$1"
  local package_arch="$2"
  local target_triple="$3"
  local binary_path
  binary_path="$(binary_path_for_target "${target_triple}" "")"
  local arch_root="${BUILD_ROOT}/arch"
  local pkg_root="${arch_root}/pkgroot"
  local out_file="${OUT_DIR}/${APP_ID}-${version}-1-${package_arch}.pkg.tar.zst"
  rm -rf "${arch_root}"
  stage_rootfs "${pkg_root}" "${binary_path}" "/usr/lib/systemd/system"
  cat > "${pkg_root}/.INSTALL" <<'EOF'
post_install() {
  mkdir -p /etc/localbro
  if [ ! -f /etc/localbro/broker.json ]; then
    /usr/bin/localbro --init /etc/localbro/broker.json >/dev/null 2>&1 || true
  fi
  if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload || true
    systemctl enable --now localbro.service || true
  fi
}

pre_remove() {
  if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl disable --now localbro.service || true
  fi
}
EOF
  cat > "${pkg_root}/.PKGINFO" <<EOF
pkgname = ${APP_ID}
pkgbase = ${APP_ID}
pkgver = ${version}-1
pkgdesc = ${DESCRIPTION}
url = ${URL}
builddate = $(date +%s)
packager = ${MAINTAINER}
size = $(du -sb "${pkg_root}" | awk '{print $1}')
arch = ${package_arch}
license = ${LICENSE_NAME}
EOF
  (
    cd "${pkg_root}"
    fakeroot tar --sort=name --mtime='UTC 2026-03-29' --owner=0 --group=0 --numeric-owner \
      -I 'zstd -19 -T0' -cf "${out_file}" .
  )
  log "Built ${out_file}"
}
