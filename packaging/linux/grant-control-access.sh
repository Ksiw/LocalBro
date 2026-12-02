#!/bin/sh
set -eu

control_owner=/var/lib/localbro-access/control-owner
[ -r "$control_owner" ] || exit 0
read -r installer uid < "$control_owner" || exit 0
case "$uid" in
    '' | *[!0-9]* | 0) exit 0 ;;
esac
[ "$(id -u "$installer" 2>/dev/null)" = "$uid" ] || exit 0

socket=/run/localbro/localbro.sock
attempt=0
while [ "$attempt" -lt 40 ]; do
    if [ -S "$socket" ] && /usr/bin/localbro ctl --socket "$socket" lang >/dev/null 2>&1; then
        setfacl -m "u:$uid:rw-" "$socket"
        setfacl -m "u:$uid:--x" /run/localbro
        exit 0
    fi
    attempt=$((attempt + 1))
    sleep 0.25
done

printf '%s\n' 'LocalBro control socket was not ready for installer access.' >&2
exit 1
