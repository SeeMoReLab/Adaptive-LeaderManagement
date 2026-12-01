#!/usr/bin/env bash
# Run the paper's experiments on a cluster, in two modes:
#
#   experiment_configs/run.sh full --hosts <cluster.json> [--dry-run] [--native-lan DIR]
#                                   [--native-linear DIR] [--native-scale DIR] <experiment>
#   experiment_configs/run.sh mini --hosts <cluster.json> [--gens N] [--dry-run] BLOCK [BLOCK ...]
#
# full   runs every config in experiment_configs/<experiment>/ one after another, each saved to
#        results/<experiment>_<date>/<config name>/: the layout of paper_results/<experiment>/.
#        Experiments: lan_adaptivity, wan_adaptivity, portability, scalability, poisoning,
#        live_learners, pilot_agentsim, native_lan, native_linear, native_scale, native_wan.
#        When every run is done, it draws the batch's figures and tables into the batch folder
#        with the experiment's figures/ scripts, as figures/reproduce_all.sh does for the paper's
#        runs (pilot_agentsim: the pilot table and the simulated ablation, 1-2 CPU hours).
# --native-lan/--native-linear/--native-scale DIR  full only: the native tables those figures are
#        drawn against (lan_adaptivity, live_learners, pilot_agentsim: LAN; portability: linear;
#        scalability: LAN and scale). DIR holds table.json (scale: n10/ and n13/): a native batch
#        of yours after its own figures (results/native_lan_<date>), or the paper's, which
#        figures/reproduce_all.sh writes (default: paper_results/native/lan, linear, scale).
# mini   runs Taj (lan_adaptivity/Taj.json) on the blocks you list, saved to
#        results/mini_Taj_<blocks>_<date>/, then plots its throughput over time (mini_tput.pdf there).
#        BLOCK: H (no fault), PD (proposal delay), ND (network delay), NDC (network delay + f crashed),
#        TA (targeted attack). --gens N: generations per block (default 100; one is 75 s).
#
# --hosts  every machine of the cluster (scripts/cluster/cloudlab_bootstrap.py or make_hosts.py).
#          Each run gets the nodes and clients it needs cut from it, so one cluster serves every
#          experiment: 8 machines for the LAN ones and mini, 9 for wan_adaptivity, 14 for
#          scalability (n = 7, 10 and 13 in one batch). A smaller cluster is refused.
# --dry-run  print the plan (configs, roles, durations, results folders, total time); start nothing.
# --duration D  test only: cut every run to D (600, 10m, 1h30m), to check a cluster works without
#          the full run times. The runs are too short for the paper's figures.
#
# The batch runs detached: closing the terminal does not stop it. Progress: tail -f cluster_run.out.
# kill <pid> (printed at launch) stops the run in progress, saves its results, and ends the batch.
# Only one batch runs at a time (shared with scripts/cluster/run_experiments.sh).
set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER="$REPO/scripts/cluster"
OUT_FILE="$REPO/cluster_run.out"
PID_FILE="$REPO/.cluster/batch.pid"

usage() { sed -n '2,/^set -uo/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//' >&2; exit 2; }

# ---- the figures after a full batch ---------------------------------------------------------------
tables_needed() { # experiment: the native tables its figures are drawn against, one per line
    case "$1" in
        lan_adaptivity|live_learners|pilot_agentsim) echo "$NATIVE_LAN/table.json" ;;
        portability) echo "$NATIVE_LINEAR/table.json" ;;
        scalability) printf '%s\n' "$NATIVE_LAN/table.json" "$NATIVE_SCALE/n10/table.json" "$NATIVE_SCALE/n13/table.json" ;;
    esac
}

missing_tables() { # experiment: print each needed table that does not exist; status 1 if any
    local t bad=0
    while read -r t; do
        [[ -z "$t" || -f "$t" ]] && continue
        echo "$t"; bad=1
    done < <(tables_needed "$1")
    return "$bad"
}

fig() { # batch-folder script [args...]: figures/<script>.py, its printed output also saved there
    local b="$1" s="$2"
    shift 2
    echo "== figures/$s.py $*"
    python3 "figures/$s.py" "$@" | tee "$b/$s.out.txt"
    (( PIPESTATUS[0] == 0 )) || echo "Warning: figures/$s.py failed for $b." >&2
}

draw_figures() { # experiment batch-folder: the experiment's figures and tables, into the folder
    local exp="$1" b="$2" nc=()
    [[ -n "${RUN_SH_TEST:-}" ]] && nc=(--no-check) # --duration runs are shorter than the tables' 30 min
    export MPLBACKEND=Agg
    local miss
    if ! miss="$(missing_tables "$exp")"; then
        echo "Warning: no figures for $b: no native table at $(echo $miss). Draw them once you have it:" \
             "experiment_configs/README.md, \"Figures of a batch\"." >&2
        return
    fi
    case "$exp" in
        native_lan|native_linear|native_scale|native_wan) fig "$b" "$exp" "$b" --out "$b" "${nc[@]}" ;;
        lan_adaptivity) fig "$b" lan_adaptivity "$b" --out "$b" --table "$NATIVE_LAN/table.json" ;;
        wan_adaptivity) fig "$b" wan_adaptivity "$b" --out "$b" ;;
        portability) fig "$b" portability "$b" --out "$b" --table "$NATIVE_LINEAR/table.json" ;;
        scalability)
            fig "$b" scalability "$b" --out "$b" --table-n7 "$NATIVE_LAN/table.json" \
                --table-n10 "$NATIVE_SCALE/n10/table.json" --table-n13 "$NATIVE_SCALE/n13/table.json"
            fig "$b" switch_timing "$b" --out "$b" ;;
        poisoning) fig "$b" poisoning "$b" --out "$b" ;;
        live_learners) fig "$b" live_learners "$b" --table "$NATIVE_LAN/table.json" ;;
        pilot_agentsim)
            echo "== figures/pilot_agentsim.sh $b --out $b"
            figures/pilot_agentsim.sh "$b" --out "$b" --table "$NATIVE_LAN/table.json" \
                || echo "Warning: figures/pilot_agentsim.sh failed for $b." >&2 ;;
    esac
}

# ---- the detached copy: run the plan ------------------------------------------------------------
if [[ -n "${RUN_SH_DETACHED:-}" ]]; then
    PLAN="$1" MODE="$2"
    cd "$REPO"
    echo $$ > "$PID_FILE"
    trap 'rm -f "$PID_FILE"' EXIT
    current_hosts="" current_name="" sleep_pid=""
    on_signal() {
        echo "[$(date '+%F %T')] interrupted"
        [[ -n "$sleep_pid" ]] && kill "$sleep_pid" 2>/dev/null
        if [[ -n "$current_name" ]]; then
            "$CLUSTER/stop.sh" "$current_hosts" "$current_name" || echo "Warning: stop.sh failed for $current_name." >&2
        fi
        echo "[$(date '+%F %T')] batch ended early"
        exit 130
    }
    trap on_signal INT TERM
    # The plan on fd 3: ssh and rsync inside start.sh/stop.sh would read stdin and eat the rest of it.
    while IFS=$'\t' read -r hosts cfg dur name <&3; do
        batch="${name%%/*}"
        echo "===== $(date --iso-8601=seconds) $cfg for ${dur}s -> results/$name/ (ends about $(date -d "+$dur seconds" '+%F %T')) ====="
        current_hosts="$hosts" current_name="$name"
        "$CLUSTER/start.sh" "$hosts" "$cfg" < /dev/null
        status=$?
        if (( status == 3 )); then
            echo "Error: start.sh preflight failed for $cfg; ending the batch." >&2
            exit 1
        elif (( status == 4 )); then
            echo "Warning: start.sh failed for $cfg before starting anything; moving on." >&2
            current_name=""
            continue
        elif (( status != 0 )); then
            echo "Warning: start.sh failed for $cfg; stopping what started and moving on." >&2
        else
            sleep "$dur" &
            sleep_pid=$!
            wait "$sleep_pid"
            sleep_pid=""
        fi
        "$CLUSTER/stop.sh" "$hosts" "$name" < /dev/null || echo "Warning: stop.sh failed for $name." >&2
        current_name=""
        # After-run hook. mini: plot throughput over time into the run folder.
        if [[ "$MODE" == mini ]]; then
            python3 figures/mini.py "results/$name" || echo "Warning: figures/mini.py failed for $name." >&2
        fi
    done 3< "$PLAN"
    echo "[$(date '+%F %T')] All runs finished."
    if [[ "$MODE" == full ]]; then
        echo "[$(date '+%F %T')] Drawing the figures of results/$batch/"
        draw_figures "$RUN_SH_EXP" "results/$batch"
        echo "[$(date '+%F %T')] Figures done: results/$batch/"
    fi
    exit 0
fi

# ---- the first invocation: check, plan, detach --------------------------------------------------
MODE="${1:-}"
[[ "$MODE" == full || "$MODE" == mini ]] || usage
shift
HOSTS="" GENS=100 DRY=0 DURATION="" WHAT=() NATIVE_SET=0
NATIVE_LAN="$REPO/paper_results/native/lan"
NATIVE_LINEAR="$REPO/paper_results/native/linear"
NATIVE_SCALE="$REPO/paper_results/native/scale"
while (( $# )); do
    case "$1" in
        --hosts) HOSTS="${2:-}"; shift 2 ;;
        --gens) GENS="${2:-}"; shift 2 ;;
        --dry-run) DRY=1; shift ;;
        --duration) DURATION="${2:-}"; shift 2 ;;
        --native-lan) NATIVE_LAN="$(realpath -m "${2:-}")"; NATIVE_SET=1; shift 2 ;;
        --native-linear) NATIVE_LINEAR="$(realpath -m "${2:-}")"; NATIVE_SET=1; shift 2 ;;
        --native-scale) NATIVE_SCALE="$(realpath -m "${2:-}")"; NATIVE_SET=1; shift 2 ;;
        -h|--help) usage ;;
        -*) echo "Unknown option $1" >&2; usage ;;
        *) WHAT+=("$1"); shift ;;
    esac
done
[[ -n "$HOSTS" ]] || { echo "Error: --hosts <cluster.json> is required." >&2; exit 2; }
[[ -f "$HOSTS" ]] || { echo "Error: hosts file '$HOSTS' not found." >&2; exit 2; }
(( ${#WHAT[@]} )) || { echo "Error: name the experiment (full) or the blocks (mini)." >&2; exit 2; }
[[ "$MODE" == mini || "$GENS" == 100 ]] || { echo "Error: --gens is for mini only." >&2; exit 2; }
[[ "$MODE" == full || "$NATIVE_SET" == 0 ]] || { echo "Error: --native-* are for full only." >&2; exit 2; }
[[ "$GENS" =~ ^[1-9][0-9]*$ ]] || { echo "Error: --gens must be a positive integer, not '$GENS'." >&2; exit 2; }
DUR_ARGS=()
if [[ -n "$DURATION" ]]; then
    # "1h30m" / "10m" / "90s" / "600" -> seconds
    secs=0
    if [[ "$DURATION" =~ ^[0-9]+$ ]]; then secs="$DURATION"
    elif [[ "$DURATION" =~ ^([0-9]+h)?([0-9]+m)?([0-9]+s)?$ ]]; then
        [[ "$DURATION" =~ ([0-9]+)h ]] && secs=$((secs + ${BASH_REMATCH[1]} * 3600))
        [[ "$DURATION" =~ ([0-9]+)m ]] && secs=$((secs + ${BASH_REMATCH[1]} * 60))
        [[ "$DURATION" =~ ([0-9]+)s ]] && secs=$((secs + ${BASH_REMATCH[1]}))
    fi
    (( secs > 0 )) || { echo "Error: --duration '$DURATION': use e.g. 600, 10m, 1h30m." >&2; exit 2; }
    DUR_ARGS=(--duration "$secs")
fi

if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
    echo "Error: a batch is already running (pid $(cat "$PID_FILE")); wait for it or kill it first." >&2
    exit 1
fi

mkdir -p "$REPO/.cluster/plans"
PLAN="$REPO/.cluster/plans/$(date +%Y%m%d_%H%M%S)_$MODE.tsv"
python3 "$REPO/experiment_configs/plan.py" "$MODE" "${WHAT[@]}" --hosts "$(realpath "$HOSTS")" --gens "$GENS" "${DUR_ARGS[@]}" --plan "$PLAN" || exit 2
EXP="${WHAT[0]%/}" EXP="${EXP##*/}"
if [[ "$MODE" == full ]]; then
    if miss="$(missing_tables "$EXP")"; then
        tabs="$(tables_needed "$EXP" | sed "s|^$REPO/||" | paste -sd ' ')"
        echo "  figures:  drawn into the batch folder when it ends${tabs:+, against $tabs}"
    else
        echo "  figures:  Warning: no native table at $(echo $miss | sed "s|$REPO/||g")."
        echo "            The runs go ahead, but their figures need it: reproduce the paper's (figures/reproduce_all.sh)"
        echo "            or run that native batch and pass --native-lan/--native-linear/--native-scale <its folder>."
    fi
fi

if (( DRY )); then
    echo "Dry run: nothing started."
    exit 0
fi
RUN_SH_DETACHED=1 RUN_SH_EXP="$EXP" RUN_SH_TEST="${DURATION:+1}" NATIVE_LAN="$NATIVE_LAN" \
    NATIVE_LINEAR="$NATIVE_LINEAR" NATIVE_SCALE="$NATIVE_SCALE" \
    setsid nohup "$0" "$PLAN" "$MODE" >> "$OUT_FILE" 2>&1 < /dev/null &
echo "Launched detached, pid $!"
echo "Progress:              tail -f $OUT_FILE"
echo "End early, save run:   kill $!"
