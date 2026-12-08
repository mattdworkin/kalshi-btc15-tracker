#!/bin/sh
# Install (or reinstall) the collector and the dashboard as systemd services,
# and the public sync if data/sync.env configures it.
# Run as root. Safe to run repeatedly.
set -eu

COLLECTOR=kalshi-btc15-tracker.service
DASHBOARD=kalshi-btc15-dashboard.service
SYNC=kalshi-btc15-sync.service
HERE=$(cd "$(dirname "$0")" && pwd)
MARKER=$HERE/../data/collector.disabled
VENV=$HERE/../.venv

if [ "$(id -u)" -ne 0 ]; then
    echo "Run as root: sudo sh $0" >&2
    exit 1
fi

UNITS="$COLLECTOR $DASHBOARD"
if [ -e "$MARKER" ]; then
    echo "Collection is disabled; not starting it. To re-enable: rm $MARKER"
    UNITS=$DASHBOARD  # can still serve what has been recorded
fi

install_psycopg() {
    python3 -m venv "$VENV" || return 1
    (
        # sudo drops the proxy settings that pip needs; take the unit's.
        for setting in $(sed -n 's/^Environment=//p' "$HERE/$SYNC"); do
            export "$setting"
        done
        if [ -r "${SSL_CERT_FILE:-}" ]; then
            export PIP_CERT="$SSL_CERT_FILE"
        fi
        "$VENV/bin/python" -m pip install -q -r "$HERE/../requirements.txt"
    )
}

if [ ! -e "$HERE/../data/sync.env" ]; then
    echo "Public sync is not configured (no data/sync.env); skipping it."
elif "$VENV/bin/python" -c 'import psycopg' 2>/dev/null || install_psycopg; then
    UNITS="$UNITS $SYNC"
else
    echo "Couldn't install psycopg in .venv; skipping public sync." >&2
fi

for unit in $UNITS; do
    install -m 644 "$HERE/$unit" "/etc/systemd/system/$unit"
done
systemctl daemon-reload
for unit in $UNITS; do
    systemctl reset-failed "$unit" 2>/dev/null || true
    systemctl enable "$unit"
    systemctl restart "$unit"
done
sleep 2
status=0
for unit in $UNITS; do
    systemctl --no-pager --full status "$unit" || status=$?
done
exit $status
