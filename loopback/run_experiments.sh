#!/usr/bin/env bash
set -uo pipefail

if (( $# < 2 )); then
    echo "Usage: $0 <duration: 600 | 10m | 7h20m> <config1.json> [config2.json ...]" >&2
    exit 2
fi

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_FILE="$DIR/run_experiments.out"

to_seconds() {
    local s="$1" total=0
    if [[ "$s" =~ ^[0-9]+$ ]]; then echo "$s"; return; fi
    [[ "$s" =~ ^([0-9]+h)?([0-9]+m)?([0-9]+s)?$ && -n "$s" ]] || return 1
    [[ "$s" =~ ([0-9]+)h ]] && total=$((total + ${BASH_REMATCH[1]} * 3600))
    [[ "$s" =~ ([0-9]+)m ]] && total=$((total + ${BASH_REMATCH[1]} * 60))
    [[ "$s" =~ ([0-9]+)s ]] && total=$((total + ${BASH_REMATCH[1]}))
    echo "$total"
}

if ! DURATION="$(to_seconds "$1")" || (( DURATION <= 0 )); then
    echo "Invalid duration '$1' (use e.g. 600, 10m, 1h30m, 7h20m)." >&2
    exit 2
fi
shift
CONFIGS=()
for cfg in "$@"; do
    if [[ ! -f "$cfg" ]]; then
        echo "Config not found: $cfg" >&2
        exit 2
    fi
    CONFIGS+=("$(realpath --relative-to="$DIR" "$cfg")")
done

PID_FILE="$DIR/.run_experiments.pid"
if [[ -z "${RUN_EXPERIMENTS_DETACHED:-}" && -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
    echo "Error: a batch is already running (pid $(cat "$PID_FILE")); wait for it or kill it first." >&2
    exit 1
fi

if [[ -z "${RUN_EXPERIMENTS_DETACHED:-}" && -z "${RUN_FOREGROUND:-}" ]]; then
    cd "$DIR"
    RUN_EXPERIMENTS_DETACHED=1 setsid nohup "$DIR/$(basename "$0")" "$DURATION" "${CONFIGS[@]}" >> "$OUT_FILE" 2>&1 < /dev/null &
    echo "Launched detached, pid $!  (${#CONFIGS[@]} config(s), ${DURATION}s each)"
    echo "Progress:              tail -f $OUT_FILE"
    echo "End early, save run:   kill $!"
    exit 0
fi

cd "$DIR"
echo $$ > "$PID_FILE"
trap 'rm -f "$PID_FILE"' EXIT

save_run() {
    local name="$1" cfg="$2" out="results/$1"
    ./loopback/stop_experiment.sh || echo "Warning: stop_experiment.sh failed for $name." >&2
    mkdir -p results
    rm -rf "$out"
    mv logs "$out" && mkdir -p logs
    cp "$cfg" "$out/config.json"
    echo "Saved results to $out"
}

current=""
current_cfg=""
sleep_pid=""
on_signal() {
    echo "[$(date '+%F %T')] interrupted"
    [[ -n "$sleep_pid" ]] && kill "$sleep_pid" 2>/dev/null
    [[ -n "$current" ]] && save_run "$current" "$current_cfg"
    echo "[$(date '+%F %T')] batch ended early"
    exit 130
}
trap on_signal INT TERM

for cfg in "${CONFIGS[@]}"; do
    name="$(basename "$cfg" .json)"
    echo "===== $(date --iso-8601=seconds) experiment '$name' ($cfg) for ${DURATION}s, ends about $(date -d "+${DURATION} seconds" '+%F %T') ====="
    current="$name"
    current_cfg="$cfg"
    NO_ATTACH=1 ./loopback/alt_run_project.sh "$cfg" || echo "Warning: alt_run_project.sh failed for $name." >&2
    sleep "$DURATION" &
    sleep_pid=$!
    wait "$sleep_pid"
    sleep_pid=""
    save_run "$name" "$cfg"
    current=""
done

echo "[$(date '+%F %T')] All experiments finished."
