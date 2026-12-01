#!/usr/bin/env python3
"""LAN native throughput table, Rule A: every arm under every scenario, one rule for every run.

Rule A: committed tx/s from --start seconds (default 150) after the client starts to the end of
the run, from the client's report.json (cumulative committed_total, one row per 0.1 s). Each run is at least 30 min long after the window start.

The ± is the standard deviation of the throughput over --bin-second bins (default 60) of the same
window: how steady the run is within itself, not a run-to-run error bar.

Check per run (the script stops if it fails, unless --no-check): the run lasts at least 30 min
after the window start.

  python3 throughput_table.py                     # every run folder next to this script
  python3 throughput_table.py --out table.json    # also write the levels as JSON
  python3 throughput_table.py --start 300         # another window start

Each run folder needs config.json (its one scenario and its action) and report.json.
Output: tx/s ± sd per (scenario, arm), its share of the scenario's best, and * for optimal (within
--alpha, default 0.05, of the best, on the unrounded values).
"""
import argparse
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
MIN_MEASURED_S = 30 * 60  # every run must last at least this long after the window start
ARMS = [("FixedRoundRobin", "PTO-RR"), ("PeriodicRoundRobin", "PER-RR"), ("PeriodicElection", "PER-EL"),
        ("PerformanceRoundRobin", "THR-RR"), ("PerformanceElection", "THR-EL")]
SCENARIOS = [("Healthy", "H"), ("ProposalDelay", "PD"), ("NetworkDelay", "ND"),
             ("NetworkDelayFCrash", "NDC"), ("Throttle", "TA")]


def throughput(run, start, width):
    """(tx/s from start to the end, sd over width-second bins of that window, measured seconds)."""
    rows = json.load(open(run / "report.json"))
    t = np.array([r["elapsed_sec"] for r in rows], dtype=float)
    c = np.array([r["committed_total"] for r in rows], dtype=float)
    t, idx = np.unique(t, return_index=True)  # sorted, one row per timestamp
    c = c[idx]
    end = t[-1]
    if end <= start + width:
        raise ValueError(f"{run.name}: run is {end:.0f} s, too short for the window start {start} s")
    tps = (np.interp(end, t, c) - np.interp(start, t, c)) / (end - start)
    edges = np.arange(start, end + 1e-9, width)          # whole bins only
    sd = (np.diff(np.interp(edges, t, c)) / width).std()
    return tps, sd, end - start


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="*", type=Path, help="run folders (default: every run folder next to this script)")
    ap.add_argument("--start", type=float, default=150, help="window start, s after client start (default 150)")
    ap.add_argument("--bin", type=float, default=60, help="bin width for the sd, s (default 60)")
    ap.add_argument("--alpha", type=float, default=0.05, help="tie tolerance for the optimal mark (default 0.05)")
    ap.add_argument("--out", type=Path, help="write {scenario: {arm: {tps, sd, share, optimal, run}}}")
    ap.add_argument("--no-check", action="store_true", help="report runs shorter than 30 min after the window start anyway")
    args = ap.parse_args()
    runs = args.runs or sorted(p for p in HERE.iterdir() if p.is_dir() and (p / "report.json").exists())

    table, failed = {}, False
    for run in runs:
        cfg = json.load(open(run / "config.json"))
        if len(cfg.get("scenarios", [])) != 1:
            sys.exit(f"{run}: scenarios {cfg.get('scenarios')}, want exactly one")
        scen, action = cfg["scenarios"][0], cfg["default_action"]
        tps, sd, meas = throughput(run, args.start, args.bin)
        problems = []
        if meas < MIN_MEASURED_S:
            problems.append(f"run lasts {meas / 60:.1f} min after the window start, less than 30")
        for p in problems:
            print(f"CHECK FAILED {run.name}: {p}", file=sys.stderr)
        if problems and not args.no_check:
            failed = True
            continue
        if action in table.get(scen, {}):
            sys.exit(f"{run.name}: second run for ({scen}, {action}); pass one run per cell")
        table.setdefault(scen, {})[action] = {"tps": round(float(tps), 1), "sd": round(float(sd), 1), "run": run.name}
    if failed:
        sys.exit("some runs failed the check (see above)")

    for row in table.values():
        best = max(v["tps"] for v in row.values())
        for v in row.values():
            v["share"] = round(100 * v["tps"] / best, 1)
            v["optimal"] = v["tps"] >= (1 - args.alpha) * best

    arms = [(a, s) for a, s in ARMS if any(a in r for r in table.values())]
    print(f"Committed tx/s ± sd over {args.bin:.0f} s bins, {args.start:.0f} s to the end of each run "
          f"(share of the scenario's best; * = within {100 * args.alpha:g}% of the best)")
    print(f"{'':6}" + "".join(f"{s:>23}" for _, s in arms))
    for scen, short in SCENARIOS:
        if scen not in table:
            continue
        cells = []
        for a, _ in arms:
            v = table[scen].get(a)
            cells.append(f"{'--':>23}" if v is None else
                         f"{v['tps']:>7,.0f} ±{v['sd']:<6,.0f}({v['share']:>3.0f}%){'*' if v['optimal'] else ' ':>2}")
        print(f"{short:<6}" + "".join(cells))
    if args.out:
        args.out.write_text(json.dumps(table, indent=2) + "\n")


if __name__ == "__main__":
    main()
