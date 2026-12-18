#!/bin/sh
set -eu

if ! id localbro >/dev/null 2>&1; then
    useradd --system --user-group --home-dir /var/lib/localbro --no-create-home \
        --shell /usr/sbin/nologin localbro
fi
group=$(id -gn localbro)
install -d -o localbro -g "$group" -m 0700 /var/lib/localbro
# Remember the account that authorized the package installation. An unattended
# first install leaves the socket accessible only to the daemon and root.
installer_uid=${SUDO_UID:-${PKEXEC_UID:-}}
control_owner=/var/lib/localbro-access/control-owner
case "$installer_uid" in
    '' | *[!0-9]* | 0) ;;
    *)
        if [ ! -e "$control_owner" ]; then
            installer=$(getent passwd "$installer_uid" | cut -d: -f1)
            if [ -n "$installer" ] && [ "$(id -u "$installer")" = "$installer_uid" ]; then
                install -d -o root -g root -m 0755 /var/lib/localbro-access
                (umask 022; printf '%s %s\n' "$installer" "$installer_uid" > "$control_owner")
            fi
        fi
        ;;
esac
# Keep the old configuration in /etc for rollback. Stage outside the service
# account's writable directory before moving the copy into place.
first_install=false
if [ ! -e /var/lib/localbro/broker.json ] && [ -f /etc/localbro/broker.json ]; then
    staged=$(mktemp /var/lib/.localbro-config.XXXXXXXX)
    trap 'rm -f -- "$staged"' EXIT
    install -o localbro -g "$group" -m 0600 /etc/localbro/broker.json "$staged"
    mv -nT -- "$staged" /var/lib/localbro/broker.json
elif [ ! -e /var/lib/localbro/broker.json ]; then
    runuser -u localbro -- /usr/bin/localbro --init /var/lib/localbro/broker.json
    first_install=true
fi
if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload
    if [ "$first_install" = true ]; then
        systemctl enable --now localbro.service
    else
        systemctl try-restart localbro.service
    fi
fi
