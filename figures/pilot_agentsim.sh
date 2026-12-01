#!/usr/bin/env bash
# The simulated learner comparison (the paper's simulation regret table), in one command:
#   1. the pilot table: each (condition, action) pilot run's generations 3-32 as
#      [throughput, vc_rate, proposal interval] rows (figures/_pilot_table.py);
#   2. the ablation: every method x schedules A-F x seeds 11-16 simulated on that table
#      (agentsim/exploration/strategies.py), N runs at a time; results already in the output folder
#      are skipped, so an interrupted run resumes;
#   3. the summary: each method's mean regret per schedule, against the native LAN table's best
#      rates (figures/_pilot_summary.py), printed and saved as summary.txt.
#
#   figures/pilot_agentsim.sh [RUNS] [--out DIR] [-j N] [--methods m1,m2,...] [--table NATIVE_TABLE]
#
# RUNS      the pilot runs (default: paper_results/pilot_agentsim, the paper's; or a run.sh batch,
#           results/pilot_agentsim_<date>).
# --out     where the table, ablation/ and summary.txt go (default: RUNS itself, next to the pilot runs,
#           as figures/reproduce_all.sh writes next to its runs). Rerunning into the same folder resumes;
#           delete its ablation/ to start over.
# -j        runs at a time (default: every CPU). One run takes 1-12 s; all 468 about 1-2 CPU hours.
# --methods default: the paper's 13 (below).
# --table   the native LAN table to score against (default: paper_results/native/lan/table.json).
#
# Exact package versions matter (figures/requirements.txt): the seeds fix every random draw, but
# other numpy/scipy/scikit-learn versions can change the forests' and GPs' floating point and so a
# decision. With them, every result file is the same on any machine.
set -euo pipefail
FIG="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$FIG/.." && pwd)"
# PYTHON if set, else the repository's .venv/ (figures/unpack_and_reproduce.sh makes it), else python3.
PY="${PYTHON:-python3}"
[[ -z "${PYTHON:-}" && -x "$REPO/.venv/bin/python" ]] && PY="$REPO/.venv/bin/python"

# The paper's 13, in its table's order (name or name:setting, as agentsim/exploration/ablation_agents.py).
METHODS="ts_noctx,ucb_noctx:2,swucb:50,dts:0.95,quadrf_today,gp_n0.01,eps_gp:0.1,linucb:0.5,lints:0.1,reinforce:0.01,ppo:0.003,qlearn:0.5,0,random"
RUNS="" OUT="" J="$(nproc)" TABLE="$REPO/paper_results/native/lan/table.json"
while (( $# )); do
    case "$1" in
        --out) OUT="${2:-}"; shift 2 ;;
        -j) J="${2:-}"; shift 2 ;;
        --methods) METHODS="${2:-}"; shift 2 ;;
        --table) TABLE="${2:-}"; shift 2 ;;
        -h|--help) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
        -*) echo "Unknown option $1" >&2; exit 2 ;;
        *) RUNS="$1"; shift ;;
    esac
done
RUNS="$(realpath "${RUNS:-$REPO/paper_results/pilot_agentsim}")"
OUT="$(realpath -m "${OUT:-$RUNS}")"
TABLE="$(realpath "$TABLE")"
[[ -d "$RUNS" ]] || { echo "Error: no folder of pilot runs at $RUNS" >&2; exit 2; }
[[ -f "$TABLE" ]] || { echo "Error: no native LAN table at $TABLE" >&2; exit 2; }
[[ "$J" =~ ^[1-9][0-9]*$ ]] || { echo "Error: -j must be a positive integer" >&2; exit 2; }
mkdir -p "$OUT/ablation"
# The table keeps the paper's file name: each result file records it, so results stay comparable.
PILOT="$OUT/pilots30_lan_n7.json"

echo "== 1. Pilot table from $RUNS"
"$PY" "$FIG/_pilot_table.py" "$RUNS" --out "$PILOT"

# qlearn:0.5,0 has a comma in its setting: a piece that is only a number belongs to the method before it.
mapfile -t MLIST < <("$PY" -c '
import re, sys
out = []
for t in sys.argv[1].split(","):
    if out and re.fullmatch(r"[0-9.]+", t):
        out[-1] += "," + t
    elif t:
        out.append(t)
print("\n".join(out))' "$METHODS")
echo "== 2. Ablation: ${#MLIST[@]} methods x 6 schedules x 6 seeds, $J at a time -> $OUT/ablation"
for m in "${MLIST[@]}"; do for s in A B C D E F; do for seed in 11 12 13 14 15 16; do
    f="$OUT/ablation/$(echo "$m" | tr ':,' '__')__${s}__${seed}.json"
    [[ -s "$f" ]] || echo "$m $s $seed $f"
done; done; done | (cd "$REPO" && xargs -r -P "$J" -L 1 bash -c \
    'OMP_NUM_THREADS=1 PYTHONPATH=. '"$PY"' agentsim/exploration/strategies.py "$0" "$1" "$2" "$3" "'"$PILOT"'" 2>>"${3%.json}.err" && rm -f "${3%.json}.err"') || true
want=$(( ${#MLIST[@]} * 36 ))
have=$(find "$OUT/ablation" -name '*__*__*.json' -size +0 | wc -l)
if (( have < want )); then
    echo "Error: $have of $want results; the failed runs left .err files in $OUT/ablation. Rerun the same command to finish (it resumes in $OUT)." >&2
    exit 1
fi

echo "== 3. Summary against $TABLE"
"$PY" "$FIG/_pilot_summary.py" "$OUT/ablation" --pilot-table "$PILOT" --reference "$TABLE" | tee "$OUT/summary.txt"
echo "Saved: $OUT/summary.txt"
