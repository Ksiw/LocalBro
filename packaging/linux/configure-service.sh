#!/bin/sh
set -eu

if ! id localbro >/dev/null 2>&1; then
    useradd --system --user-group --home-dir /var/lib/localbro --no-create-home \
        --shell /usr/sbin/nologin localbro
fi
group=$(id -gn localbro)
install -d -o localbro -g "$group" -m 0700 /var/lib/localbro
# Keep the old configuration in /etc for rollback. Stage outside the service
# account's writable directory before moving the copy into place.
if [ ! -e /var/lib/localbro/broker.json ] && [ -f /etc/localbro/broker.json ]; then
    staged=$(mktemp /var/lib/.localbro-config.XXXXXXXX)
    trap 'rm -f -- "$staged"' EXIT
    install -o localbro -g "$group" -m 0600 /etc/localbro/broker.json "$staged"
    mv -nT -- "$staged" /var/lib/localbro/broker.json
elif [ ! -e /var/lib/localbro/broker.json ]; then
    runuser -u localbro -- /usr/bin/localbro --init /var/lib/localbro/broker.json
fi
if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload
    systemctl try-restart localbro.service
fi
