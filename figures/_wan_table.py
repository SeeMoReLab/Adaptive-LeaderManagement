#!/usr/bin/env python3
"""WAN native table, Rule A: every arm under every scenario, throughput and per-site latency.

Rule A, for every run: the window runs from --start seconds (default 150) after the client starts to
the end of the run. Each run is at least 30 min long
after the window start.

  Throughput: committed tx/s over the window, from report.json (both clients' cumulative commits,
    one row per 0.1 s), and its sd over --bin-second bins (default 60) of the same window: how
    steady the run is within itself, not a run-to-run error bar.
  Latency, per site: for each client, (latency_sum_ms at the end - at --start) / (latency_count at
    the end - at --start), from client<i>_report.json: the mean latency of the requests that client
    completed in the window. hosts.json's "wan" block says which client is at which site (near, far).

Optimal (*): within --alpha (default 0.05) of the scenario's best throughput, on the unrounded
values. Under Healthy every action ties on throughput, so the near-site latency decides among the
throughput ties: optimal = within --alpha of the lowest near-site latency among them. Outside
Healthy the clients offer more than the faulty deployment commits, so latency there is mostly
queueing; it is printed but does not decide.

Check per run (the script stops if it fails, unless --no-check): the run lasts at least 30 min
after the window start.

  python3 wan_table.py                    # every run folder next to this script
  python3 wan_table.py --out table.json   # also write the levels as JSON

Each run folder needs config.json, hosts.json, report.json, client1_report.json and
client2_report.json.
"""
import argparse
import json
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
MIN_MEASURED_S = 30 * 60  # every run must last at least this long after the window start
ARMS = [("FixedRoundRobin", "PTO-RR"), ("PeriodicRoundRobin", "PER-RR"), ("PeriodicElection", "PER-EL"),
        ("PerformanceRoundRobin", "THR-RR"), ("PerformanceElection", "THR-EL"), ("FixedAware", "PTO-AW")]
SCENARIOS = [("Healthy", "H"), ("NetworkDelay", "ND"), ("NetworkDelayFCrash", "NDC")]


def series(path, *keys):
    """elapsed_sec (sorted, one row per timestamp) and the given cumulative columns."""
    rows = json.load(open(path))
    t = np.array([r["elapsed_sec"] for r in rows], dtype=float)
    t, idx = np.unique(t, return_index=True)
    return t, [np.array([r[k] for r in rows], dtype=float)[idx] for k in keys]


def measure(run, start, width):
    """{tps, sd, measured_s, latency_ms: {site: ms}} for one run."""
    t, (c,) = series(run / "report.json", "committed_total")
    end = t[-1]
    if end <= start + width:
        raise ValueError(f"{run.name}: run is {end:.0f} s, too short for the window start {start} s")
    tps = (np.interp(end, t, c) - np.interp(start, t, c)) / (end - start)
    edges = np.arange(start, end + 1e-9, width)  # whole bins only
    sd = (np.diff(np.interp(edges, t, c)) / width).std()
    sites = {str(cl): site for site, s in json.load(open(run / "hosts.json"))["wan"]["sites"].items()
             for cl in s.get("clients", [])}
    lat = {}
    for cl, site in sorted(sites.items()):
        tc, (lsum, lcnt) = series(run / f"client{cl}_report.json", "latency_sum_ms", "latency_count")
        e = tc[-1]
        n = np.interp(e, tc, lcnt) - np.interp(start, tc, lcnt)
        lat[site] = float((np.interp(e, tc, lsum) - np.interp(start, tc, lsum)) / n) if n > 0 else float("nan")
    return {"tps": float(tps), "sd": float(sd), "measured_s": float(end - start), "latency_ms": lat}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="*", type=Path, help="run folders (default: every run folder next to this script)")
    ap.add_argument("--start", type=float, default=150, help="window start, s after client start (default 150)")
    ap.add_argument("--bin", type=float, default=60, help="bin width for the throughput sd, s (default 60)")
    ap.add_argument("--alpha", type=float, default=0.05, help="tie tolerance for the optimal mark (default 0.05)")
    ap.add_argument("--out", type=Path, help="write {scenario: {arm: {tps, sd, share, latency_ms, optimal, run}}}")
    ap.add_argument("--no-check", action="store_true", help="report runs shorter than 30 min after the window start anyway")
    args = ap.parse_args()
    runs = args.runs or sorted(p for p in HERE.iterdir() if p.is_dir() and (p / "report.json").exists())

    table, failed = {}, False
    for run in runs:
        cfg = json.load(open(run / "config.json"))
        if len(cfg.get("scenarios", [])) != 1:
            sys.exit(f"{run}: scenarios {cfg.get('scenarios')}, want exactly one")
        scen, action = cfg["scenarios"][0], cfg["default_action"]
        m = measure(run, args.start, args.bin)
        problems = []
        if m["measured_s"] < MIN_MEASURED_S:
            problems.append(f"run lasts {m['measured_s'] / 60:.1f} min after the window start, less than 30")
        for p in problems:
            print(f"CHECK FAILED {run.name}: {p}", file=sys.stderr)
        if problems and not args.no_check:
            failed = True
            continue
        if action in table.get(scen, {}):
            sys.exit(f"{run.name}: second run for ({scen}, {action}); pass one run per cell")
        table.setdefault(scen, {})[action] = {"tps": round(m["tps"], 1), "sd": round(m["sd"], 1),
                                              "latency_ms": {k: round(v, 2) for k, v in m["latency_ms"].items()},
                                              "run": run.name}
    if failed:
        sys.exit("some runs failed the check (see above)")

    for scen, row in table.items():
        best = max(v["tps"] for v in row.values())
        ties = {a for a, v in row.items() if v["tps"] >= (1 - args.alpha) * best}
        if scen == "Healthy":  # throughput ties everywhere: near-site latency decides among the ties
            low = min(row[a]["latency_ms"]["near"] for a in ties)
            ties = {a for a in ties if row[a]["latency_ms"]["near"] <= (1 + args.alpha) * low}
        for a, v in row.items():
            v["share"] = round(100 * v["tps"] / best, 1)
            v["optimal"] = a in ties

    arms = [(a, s) for a, s in ARMS if any(a in r for r in table.values())]
    star = lambda v: "*" if v["optimal"] else " "
    print(f"Window: {args.start:.0f} s to the end of each run. * = optimal (within {100 * args.alpha:g}% of the best "
          f"throughput; under Healthy, of the lowest near-site latency among those)\n")
    print(f"Committed tx/s ± sd over {args.bin:.0f} s bins (share of the scenario's best)")
    print(f"{'':5}" + "".join(f"{s:>23}" for _, s in arms))
    for scen, short in SCENARIOS:
        if scen in table:
            row = table[scen]
            print(f"{short:<5}" + "".join(
                f"{'--':>23}" if a not in row else
                f"{row[a]['tps']:>7,.0f} ±{row[a]['sd']:<6,.0f}({row[a]['share']:>3.0f}%){star(row[a]):>2}" for a, _ in arms))
    print("\nMean client latency, ms: near / far site")
    print(f"{'':5}" + "".join(f"{s:>23}" for _, s in arms))
    for scen, short in SCENARIOS:
        if scen in table:
            row = table[scen]
            print(f"{short:<5}" + "".join(
                f"{'--':>23}" if a not in row else
                f"{row[a]['latency_ms']['near']:>9,.1f} / {row[a]['latency_ms']['far']:<9,.1f}{star(row[a]):>2}" for a, _ in arms))
    if args.out:
        args.out.write_text(json.dumps(table, indent=2) + "\n")


if __name__ == "__main__":
    main()
