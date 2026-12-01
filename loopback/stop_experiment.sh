#!/usr/bin/env bash
set -uo pipefail

SESSION="${1:-pbft}"
REPORT="${2:-report.json}"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if (( $# > 2 )); then
    echo "Usage: $0 [tmux-session] [report-file]" >&2
    exit 2
fi

MARKER="$(mktemp)"
trap 'rm -f "$MARKER"' EXIT
NODE_IDS="$(tmux list-windows -t "$SESSION" -F '#{window_name}' 2>/dev/null | sed -n 's/^node\([0-9][0-9]*\)$/\1/p')"
CLIENT_IDS="$(tmux list-windows -t "$SESSION" -F '#{window_name}' 2>/dev/null | sed -n 's/^client\([0-9][0-9]*\)$/\1/p')"

"$DIR/print_all_latency_summaries.sh" "$SESSION" || echo "Warning: node latency export failed." >&2

"$DIR/export_client_report.sh" "$SESSION" "$REPORT" || echo "Warning: client report export failed." >&2

EXPORT_WAIT_SECONDS="${EXPORT_WAIT_SECONDS:-600}"
expected_files=()
if [ -z "$CLIENT_IDS" ]; then
    expected_files+=("$DIR/logs/latency$REPORT")
fi
for id in $CLIENT_IDS; do
    expected_files+=("$DIR/logs/client${id}_latency$REPORT")
done
for id in $NODE_IDS; do
    expected_files+=("$DIR/logs/node_${id}_latencylog.json")
done
deadline=$((SECONDS + EXPORT_WAIT_SECONDS))
while :; do
    missing=()
    for f in "${expected_files[@]}"; do
        [[ "$f" -nt "$MARKER" ]] || missing+=("$f")
    done
    (( ${#missing[@]} == 0 )) && break
    if (( SECONDS >= deadline )); then
        echo "Warning: exports still missing after ${EXPORT_WAIT_SECONDS}s: ${missing[*]}" >&2
        break
    fi
    sleep 1
done
sleep 1

if [ -n "$CLIENT_IDS" ]; then
    python3 "$DIR/scripts/merge_client_reports.py" "$DIR/logs" --report "$REPORT" --clients $CLIENT_IDS \
        || echo "Warning: merging the client reports failed." >&2
fi

if tmux has-session -t "$SESSION" 2>/dev/null; then
    echo "Killing tmux session '$SESSION'..."
    tmux kill-session -t "$SESSION"
else
    echo "tmux session '$SESSION' not found."
fi

NETEM_INTERFACE="lo"
if command -v tc >/dev/null 2>&1 && tc qdisc show dev "$NETEM_INTERFACE" 2>/dev/null | grep -Eq 'prio|netem'; then
    echo "Removing netem qdisc on $NETEM_INTERFACE..."
    sudo -n tc qdisc del dev "$NETEM_INTERFACE" root 2>/dev/null \
        || echo "Warning: could not remove qdisc (needs passwordless sudo); run: sudo tc qdisc del dev $NETEM_INTERFACE root" >&2
fi
