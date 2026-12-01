#!/usr/bin/env python3
"""Build the pilot table the simulated ablation draws from (agentsim/tables/pilots30_lan_n7.json for
the paper's runs) from a folder of pilot runs. figures/pilot_agentsim.sh calls it.

Usage: python3 figures/_pilot_table.py RUNS --out FILE [--skip 2] [--gens 30] [--ref-node 4]

Every run folder in RUNS holds one (scenario, arm) cell: its config.json names the scenario
(scenarios) and the arm (oracle_actions). From the reference node's log, each EPOCH STATS line
gives one row per generation, [tput, vc_rate, interval_ms]. Generations 1..skip are left out,
and the next `gens` are kept (3..32 by default).

Output: {"_row": [...], "generations": {scenario: {arm: [[tput, vc_rate, interval_ms], ...]}}}
"""

import argparse
import glob
import json
import os
import re

STATS = re.compile(r"EPOCH STATS gen=(\d+) .*?tput=([\d.]+) .*?interval_ms=([\d.]+) vc_rate=([\d.]+)")

ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
ap.add_argument("runs", help="the folder of pilot runs, e.g. paper_results/pilot_agentsim")
ap.add_argument("--skip", type=int, default=2)
ap.add_argument("--gens", type=int, default=30)
ap.add_argument("--ref-node", type=int, default=4)
ap.add_argument("--out", required=True)
a = ap.parse_args()

keep = range(a.skip + 1, a.skip + a.gens + 1)
table = {}
for cfg_path in sorted(glob.glob(os.path.join(a.runs, "*", "config.json"))):
    cfg = json.load(open(cfg_path))
    rows = {}
    for line in open(os.path.join(os.path.dirname(cfg_path), f"node_{a.ref_node}.log"), errors="replace"):
        m = STATS.search(line)
        if m:
            gen, tput, interval, vc = m.groups()
            rows[int(gen)] = [float(tput), float(vc), float(interval)]
    table.setdefault(cfg["scenarios"][0], {})[cfg["oracle_actions"][0]] = [rows[g] for g in keep if g in rows]

with open(a.out, "w") as f:
    json.dump({"_row": ["throughput tx/s", "vc_rate /s", "proposal_interval ms"], "generations": table},
              f, indent=1, sort_keys=True)
    f.write("\n")
print(f"{sum(len(v) for v in table.values())} cells -> {a.out}")
