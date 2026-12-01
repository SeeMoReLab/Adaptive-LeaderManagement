#!/usr/bin/env bash
# Run ablation methods over schedules A-F x seeds 11-16 on one table, <parallel> runs at a time.
#   agentsim/exploration/run_grid.sh <parallel> <table.json> <method> [<method> ...]     (from the repo root)
# e.g.
#   agentsim/exploration/run_grid.sh 28 agentsim/tables/pilots30_lan_n7.json gp_n0.01 linucb:0.5 quadrf_today
# Writes ablation_results/<table name>/<method>__<schedule>__<seed>.json next to this script (":" and ","
# in a method become "_") and skips runs already written there. Package versions: see strategies.py.
P=$1; TABLE=$2; shift 2
OUT="$(cd "$(dirname "$0")" && pwd)/ablation_results/$(basename "$TABLE" .json)"; mkdir -p "$OUT"
for v in "$@"; do for s in A B C D E F; do for seed in 11 12 13 14 15 16; do
  f="$OUT/$(echo "$v" | tr ':,' '__')__${s}__${seed}.json"; [ -s "$f" ] || echo "$v $s $seed $f $TABLE"
done; done; done | xargs -P "$P" -L 1 bash -c 'OMP_NUM_THREADS=1 PYTHONPATH=. python3 agentsim/exploration/strategies.py "$0" "$1" "$2" "$3" "$4" 2>>"${3%.json}.err" && rm -f "${3%.json}.err"'
echo "results in $OUT"
