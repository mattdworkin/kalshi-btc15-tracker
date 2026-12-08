#!/bin/sh
# Install (or reinstall) the collector and the dashboard as systemd services,
# and the public sync if data/sync.env configures it.
# Run as root. Safe to run repeatedly: a service that is already running the
# current code is left alone.
set -eu

COLLECTOR=kalshi-btc15-tracker.service
DASHBOARD=kalshi-btc15-dashboard.service
SYNC=kalshi-btc15-sync.service
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/.." && pwd)
MARKER=$ROOT/data/collector.disabled
VENV=$ROOT/.venv
UNIT_DIR=${UNIT_DIR:-/etc/systemd/system}  # the tests change these two
STAMP_DIR=${STAMP_DIR:-/run/kalshi-btc15}  # /run: forgotten on reboot

if [ "$(id -u)" -ne 0 ]; then
    echo "Run as root: sudo sh $0" >&2
    exit 1
fi

status=0
started=

# What a service runs. Changes when it needs a restart.
fingerprint() {
    cat "$HERE/$1" "$ROOT"/*.py "$ROOT/data/sync.env" 2>/dev/null | cksum
}

# Install and start one unit. A failure must not keep the others from starting.
start() {
    started="$started $1"
    print=$(fingerprint "$1")
    if ! install -m 644 "$HERE/$1" "$UNIT_DIR/$1" || ! systemctl daemon-reload
    then
        echo "Couldn't install $1" >&2
        status=1
        return 0
    fi
    systemctl enable "$1" || status=1
    if systemctl is-active --quiet "$1" &&
            [ "$(cat "$STAMP_DIR/$1" 2>/dev/null)" = "$print" ]; then
        echo "$1 is already running the current code."
        return 0
    fi
    systemctl reset-failed "$1" 2>/dev/null || true
    if systemctl restart "$1"; then
        mkdir -p "$STAMP_DIR" && echo "$print" > "$STAMP_DIR/$1" || true
    else
        echo "Couldn't start $1" >&2
        status=1
    fi
}

install_psycopg() {
    # --clear: a new VM's Python may not match the one .venv was made with.
    python3 -m venv --clear "$VENV" || return 1
    (
        # sudo drops the proxy settings that pip needs; take the unit's.
        for setting in $(sed -n 's/^Environment=//p' "$HERE/$SYNC"); do
            export "$setting"
        done
        if [ -r "${SSL_CERT_FILE:-}" ]; then
            export PIP_CERT="$SSL_CERT_FILE"
        fi
        timeout 300 "$VENV/bin/python" -m pip install -q \
            -r "$ROOT/requirements.txt"
    )
}

# Every minute without the collector is lost data: start it before anything
# that can be slow or fail.
if [ -e "$MARKER" ]; then
    echo "Collection is disabled; not starting it. To re-enable: rm $MARKER"
else
    start "$COLLECTOR"
fi
start "$DASHBOARD"  # can serve what has been recorded, even if disabled

if [ ! -e "$ROOT/data/sync.env" ]; then
    echo "Public sync is not configured (no data/sync.env); skipping it."
elif "$VENV/bin/python" -c 'import psycopg' 2>/dev/null || install_psycopg; then
    start "$SYNC"
else
    echo "Couldn't install psycopg in .venv; skipping public sync." >&2
    status=1
fi

sleep 2
for unit in $started; do
    systemctl --no-pager --full status "$unit" || status=1
done
exit $status
