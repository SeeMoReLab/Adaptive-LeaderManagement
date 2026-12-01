#!/usr/bin/env python3
"""Regret of each learning model per sequence against Table 2's best action.

Reads every folder named <model>_seq<S> in the data folder, each holding that run's node_4.log (<S> is the sequence).
From node 4's "EPOCH STATS" lines, for each of the 9 scenario blocks (generations 1-100, 101-200, ...,
switch generation included): block regret = 1 - mean(tput) / Table 2's best rate for the block's
scenario (the native LAN table). A run's regret is the plain mean of its 9 block regrets.

Usage:
  python3 figures/live_learners.py [DATA] [--table FILE]
DATA: paper_results/live_learners (the default, the paper's runs) or a batch of your own runs.
--table: the native LAN table (default: the data folder's table2_lan.json if it has one, else
paper_results/native/lan/table.json, from figures/native_lan.py).
"""
import argparse
import json
import re
from pathlib import Path

import numpy as np

REPO = Path(__file__).resolve().parent.parent
_ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
_ap.add_argument("data", nargs="?", type=Path, default=REPO / "paper_results" / "live_learners",
                 help="the folder of runs (default: paper_results/live_learners, the paper's runs)")
_ap.add_argument("--table", type=Path, help="the native LAN table (default: the data folder's table2_lan.json, "
                 "else paper_results/native/lan/table.json)")
_args = _ap.parse_args()
DATA = _args.data.resolve()
TABLE = _args.table or (DATA / "table2_lan.json" if (DATA / "table2_lan.json").exists()
                        else REPO / "paper_results" / "native" / "lan" / "table.json")
BLOCKS, GENS = 9, 100
FOLDER = re.compile(r"(.+)_seq(\w+)$")
STATS = re.compile(r"EPOCH STATS gen=(\d+) scenario=(\S+) action=\S+ .*? tput=(\S+)")
BEST = {s: max(v["tps"] for v in arms.values())
        for s, arms in json.loads(TABLE.read_text()).items()}


def regret(run):
    gens = {}
    with open(run / "node_4.log", errors="ignore") as f:
        for line in f:
            if "EPOCH STATS" in line and (m := STATS.search(line)):
                gens.setdefault(int(m[1]), (m[2], float(m[3])))
    blocks = []
    for b in range(BLOCKS):
        rows = [gens[g] for g in range(b * GENS + 1, (b + 1) * GENS + 1)]
        scenario = rows[0][0]
        assert all(s == scenario for s, _ in rows), f"{run.name}: block {b + 1} mixes scenarios"
        blocks.append(1 - np.mean([t for _, t in rows]) / BEST[scenario])
    return 100 * np.mean(blocks)


results = {}
for run in sorted(DATA.iterdir()):
    if run.is_dir() and (m := FOLDER.match(run.name)):
        results.setdefault(m[1], {})[m[2]] = regret(run)

sequences = sorted({s for r in results.values() for s in r})
print(f"{'model':<12}" + "".join(f"{'seq ' + s:>10}" for s in sequences))
for model, r in results.items():
    print(f"{model:<12}" + "".join(f"{r[s]:9.1f}%" if s in r else f"{'-':>10}" for s in sequences))
