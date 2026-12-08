#!/bin/sh
# Install (or reinstall) the collector and the dashboard as systemd services.
# Run as root. Safe to run repeatedly.
set -eu

COLLECTOR=kalshi-btc15-tracker.service
DASHBOARD=kalshi-btc15-dashboard.service
HERE=$(cd "$(dirname "$0")" && pwd)
MARKER=$HERE/../data/collector.disabled

if [ "$(id -u)" -ne 0 ]; then
    echo "Run as root: sudo sh $0" >&2
    exit 1
fi

UNITS="$COLLECTOR $DASHBOARD"
if [ -e "$MARKER" ]; then
    echo "Collection is disabled; not starting it. To re-enable: rm $MARKER"
    UNITS=$DASHBOARD  # can still serve what has been recorded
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
