#!/usr/bin/env python3
"""Generation switch time under PD at n = 7, 10 and 13: median (p50) ms per stage, from every node's
Taj-n<N>/node_<i>.log (each cut to the lines below). Writes switch_timing_pd.json here.

One sample per (PD generation g in 1..400, node), with g -> g+1 split at four log lines:
  report : first `EPOCH REPORT gen=g` at any node -> this node's `CP COMMIT gen=g`
  agent  : `CP COMMIT gen=g` -> `received learning-agent decision for generation g`
  newview: that decision -> this node's first view of generation g+1 installed
           (`Received and accepted new view message for view {g+1 c}` or `Became leader for new view (g+1,c)`)
  total  : first report -> that install
A generation's scenario is its EPOCH REPORT's. Intervals across nodes rely on the hosts' NTP clocks.

Usage:
  python3 figures/switch_timing.py [DATA] [--out DIR]
DATA: paper_results/scalability (the default) or a run.sh batch, results/scalability_<date>.
"""
import json
import re
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent

import argparse
REPO = Path(__file__).resolve().parent.parent
_ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
_ap.add_argument("data", nargs="?", type=Path, default=REPO / "paper_results" / "scalability",
                 help="the folder of runs (default: paper_results/scalability, the paper's runs)")
_ap.add_argument("--out", type=Path, help="where to write the figure (default: the data folder)")
_args = _ap.parse_args()
DATA = _args.data.resolve()
OUT = (_args.out or DATA).resolve()
OUT.mkdir(parents=True, exist_ok=True)
NS, GMAX = (7, 10, 13), 400
TS = r"^\[INFO\] (\S+ \S+) \[INFO\] "
PAT = {  # kind: (regex, group holding the generation, offset to the generation the switch leaves)
    "report": (re.compile(TS + r"EPOCH REPORT gen=(\d+) scenario=(\S+)"), 0),
    "commit": (re.compile(TS + r"CP COMMIT gen=(\d+) "), 0),
    "decision": (re.compile(TS + r"received learning-agent decision for generation (\d+):"), 0),
    "install": (re.compile(TS + r"(?:Received and accepted new view message for view \{|Became leader for new view \()(\d+)"), -1),
}


def load(n):
    """First time of each (kind, generation) per node, and each generation's scenario."""
    ev, scen = defaultdict(dict), {}
    for f in (DATA / f"Taj-n{n}").glob("node_*.log"):
        node = int(re.fullmatch(r"node_(\d+)\.log", f.name)[1])
        for line in open(f, errors="replace"):
            for kind, (p, off) in PAT.items():
                if m := p.match(line):
                    g = int(m[2]) + off
                    if kind == "report":
                        scen[g] = m[3]
                    ev[(node, kind)].setdefault(g, datetime.strptime(m[1], "%Y-%m-%d %H:%M:%S.%f").timestamp())
                    break
    return ev, scen


table = {}
for n in NS:
    ev, scen = load(n)
    stages = defaultdict(list)
    for g in range(1, GMAX + 1):
        if scen.get(g) != "ProposalDelay":
            continue
        first = min(ev[(i, "report")][g] for i in range(1, n + 1) if g in ev[(i, "report")])
        for i in range(1, n + 1):
            c, d, v = (ev[(i, k)].get(g) for k in ("commit", "decision", "install"))
            if None in (c, d, v):
                continue
            for k, x in (("report", c - first), ("agent", d - c), ("newview", v - d), ("total", v - first)):
                stages[k].append(1000 * x)
    table[f"n{n}"] = {k: round(float(np.median(x)), 1) for k, x in stages.items()} | {"samples": len(stages["total"])}

print(json.dumps(table, indent=2))
(OUT / "switch_timing_pd.json").write_text(json.dumps(table, indent=2) + "\n")
