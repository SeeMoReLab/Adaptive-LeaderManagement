#!/usr/bin/env bash
# Rebuild every table and figure of the paper's evaluation from the paper's runs, with the scripts in
# this folder, then compare each script's printed numbers with the ones recorded in expected/.
#
#   figures/reproduce_all.sh [DATA] [--out DIR]   # rebuild and compare; exit 1 if any output differs
#   figures/reproduce_all.sh [DATA] --write-expected   # (authors) record the outputs as expected/
#
# DATA: the paper's runs, as unpacked from the archive (default: paper_results/ in the repo). It
# holds native/{lan,linear,scale,wan}/ and lan_adaptivity/, wan_adaptivity/, portability/,
# scalability/, poisoning/, live_learners/.
# --out DIR: where the rebuilt tables, figures and printed outputs go (default: DATA itself, next to
# the runs). With --out the data stays as downloaded.
#
# 1. Native tables: native_lan.py, native_linear.py, native_scale.py (n10/ and n13/), native_wan.py
#    write OUT/native/<kind>/table.json; share_table.py prints the Section 2 table from the LAN and
#    WAN ones.
# 2. Figures: lan_adaptivity.py, wan_adaptivity.py, portability.py, scalability.py,
#    switch_timing.py, poisoning.py and live_learners.py (each learner's regret), each on its folder
#    of DATA, with the native tables of step 1 as their references.
#
# Each script's printed output is saved as OUT/<folder>/<script>.out.txt and compared with
# expected/<script>.txt. The same scripts draw your own runs: python3 figures/<script>.py <batch>.
# Needs Python 3 with figures/requirements.txt installed: the repository's .venv/ when there is one, else
# python3. PYTHON=<interpreter> picks another Python.
set -euo pipefail
FIG="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$FIG/.." && pwd)"
# PYTHON if set, else the repository's .venv/ (figures/unpack_and_reproduce.sh makes it), else python3.
PY="${PYTHON:-python3}"
[[ -z "${PYTHON:-}" && -x "$REPO/.venv/bin/python" ]] && PY="$REPO/.venv/bin/python"
export MPLBACKEND=Agg # no display needed

DATA="" OUT="" MODE=check
while (( $# )); do
    case "$1" in
        --out) OUT="${2:-}"; shift 2 ;;
        --write-expected) MODE=write; shift ;;
        -h|--help) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
        -*) echo "Unknown option $1" >&2; exit 2 ;;
        *) DATA="$1"; shift ;;
    esac
done
DATA="$(realpath "${DATA:-$REPO/paper_results}")"
OUT="$(realpath -m "${OUT:-$DATA}")"
for d in native/lan native/linear native/scale native/wan lan_adaptivity wan_adaptivity portability scalability poisoning live_learners; do
    [[ -d "$DATA/$d" ]] || { echo "Error: $DATA/$d not found: give the folder the paper's runs were unpacked into." >&2; exit 2; }
done
EXP="$FIG/expected"

STEPS=() # "<folder>/<script>", in the order run
step() { # folder script [args...]: run figures/<script>.py, its printed output saved in OUT/<folder>
    local dir="$1" script="$2"
    shift 2
    echo "== figures/$script.py $*"
    mkdir -p "$OUT/$dir"
    "$PY" "$FIG/$script.py" "$@" > "$OUT/$dir/$script.out.txt"
    STEPS+=("$dir/$script")
}

echo "# 1. Native tables"
step native/lan native_lan "$DATA/native/lan" --out "$OUT/native/lan"
step native/linear native_linear "$DATA/native/linear" --out "$OUT/native/linear"
step native/scale native_scale "$DATA/native/scale" --out "$OUT/native/scale"
step native/wan native_wan "$DATA/native/wan" --out "$OUT/native/wan"
step native share_table --latex --lan "$OUT/native/lan" --wan "$OUT/native/wan"

echo "# 2. Figures"
step lan_adaptivity lan_adaptivity "$DATA/lan_adaptivity" --out "$OUT/lan_adaptivity" --table "$OUT/native/lan/table.json"
step wan_adaptivity wan_adaptivity "$DATA/wan_adaptivity" --out "$OUT/wan_adaptivity"
step portability portability "$DATA/portability" --out "$OUT/portability" --table "$OUT/native/linear/table.json"
step scalability scalability "$DATA/scalability" --out "$OUT/scalability" --table-n7 "$OUT/native/lan/table.json" \
    --table-n10 "$OUT/native/scale/n10/table.json" --table-n13 "$OUT/native/scale/n13/table.json"
step scalability switch_timing "$DATA/scalability" --out "$OUT/scalability"
step poisoning poisoning "$DATA/poisoning" --out "$OUT/poisoning"
step live_learners live_learners "$DATA/live_learners" --table "$OUT/native/lan/table.json"

echo
if [[ "$MODE" == write ]]; then
    mkdir -p "$EXP"
    for s in "${STEPS[@]}"; do cp "$OUT/$s.out.txt" "$EXP/$(basename "$s").txt"; done
    echo "Recorded ${#STEPS[@]} expected outputs in $EXP/."
    exit 0
fi

echo "# Comparison with the recorded outputs (figures/expected/)"
bad=0
for s in "${STEPS[@]}"; do
    out="$OUT/$s.out.txt" exp="$EXP/$(basename "$s").txt"
    if [[ ! -f "$exp" ]]; then
        printf '%-32s NO EXPECTED OUTPUT\n' "$s"; bad=1
    elif cmp -s "$out" "$exp"; then
        printf '%-32s OK\n' "$s"
    else
        printf '%-32s DIFFERS (diff %s %s)\n' "$s" "$exp" "$out"; bad=1
    fi
done
if (( bad )); then
    echo "Some outputs differ from the recorded ones." >&2
    exit 1
fi
echo "Every table and figure reproduced: all ${#STEPS[@]} outputs match. Outputs: $OUT"
