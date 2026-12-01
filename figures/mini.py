#!/usr/bin/env python3
"""Throughput over time of a mini run (experiment_configs/run.sh mini, which calls this when the
run ends): committed tx/s per 60 s bin, the blocks shaded and
labelled with their conditions.

  python3 figures/mini.py results/mini_Taj_<blocks>_<time>

Reads the run folder that stop.sh saved: config.json (the block list and generations per block),
node_4.log (the block edges: node 4's first "scenario switch", at generation 1, then its
"TIMER: gen <k*G+1>" line, which it logs on entering every generation; a "scenario switch" line
appears only when the condition changes, so it would miss the edge between two equal blocks),
netem_schedule_node4.log (the node logs' time zone) and report.json (the client's cumulative
committed requests). Writes mini_tput.pdf/.png into the run
folder and prints each block's mean tx/s.
"""
import argparse
import json
import re
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

SHORT = {"Healthy": "H", "ProposalDelay": "PD", "NetworkDelay": "ND", "NetworkDelayFCrash": "NDC", "Throttle": "TA"}
SWITCH = re.compile(r"^\[INFO\] (\S+ \S+) \[INFO\] scenario switch gen=1 ")
TIMER = re.compile(r"^\[INFO\] (\S+ \S+) \[INFO\] TIMER: gen (\d+) ")
BIN_S = 60.0
TAJ, MUTED, RULE, SHADE = "#2a78d6", "#6b6a64", "#c9c8c1", "#f4f3ef"  # as the paper's figures

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("run", type=Path, help="the run folder, results/mini_Taj_...")
run = ap.parse_args().run

cfg = json.loads((run / "config.json").read_text())
blocks, gens = cfg["scenarios"], cfg["scenario_generations"]
first = (run / "netem_schedule_node4.log").read_text().split("\n", 1)[0]
offset = re.search(r"[+-]\d{2}:\d{2}(?=\s)", first)[0]
ts = lambda s: datetime.fromisoformat(s + offset).timestamp()
start, entered = None, {}  # generation 1's switch; {generation: time node 4 entered it}
with open(run / "node_4.log", errors="ignore") as f:
    for line in f:
        if start is None and "scenario switch gen=1 " in line and (m := SWITCH.match(line)):
            start = ts(m[1])
        elif "TIMER: gen " in line and (m := TIMER.match(line)):
            entered.setdefault(int(m[2]), ts(m[1]))
if start is None:
    raise SystemExit(f"{run}/node_4.log has no scenario switch at generation 1: did the run start?")

rows = json.loads((run / "report.json").read_text())
t = np.array([r["timestamp_unix_nano"] for r in rows]) / 1e9
c = np.array([r["committed_total"] for r in rows], float)
o = np.argsort(t)
t, c = t[o], c[o]

# block k (from 0) runs from generation k*gens + 1 to (k+1)*gens + 1; a block whose end node 4 never
# reached (the run stopped first) ends at the client's last report, and later blocks are left out
t0 = start
ends = [t0]
for k in range(1, len(blocks) + 1):
    ends.append(entered.get(k * gens + 1, t[-1]))
    if k * gens + 1 not in entered:
        break
nb = len(ends) - 1
names = [SHORT.get(b, b) for b in blocks[:nb]]
if nb < len(blocks) or (k * gens + 1) not in entered:
    print(f"note: the run stopped in block {nb} of {len(blocks)}; that block is cut at the client's last report")

x = np.arange(t0, ends[-1], BIN_S)
rate = np.diff(np.interp(x, t, c)) / BIN_S
block_mean = np.diff(np.interp(ends, t, c)) / np.diff(ends)

print(f"{'Block':<9} {'length':>8} {'mean tx/s':>10}")
for k in range(nb):
    print(f"{k + 1} {names[k]:<7} {(ends[k + 1] - ends[k]) / 60:>6.0f} min {block_mean[k]:>10,.0f}")

hours = (ends[-1] - t0) > 3 * 3600  # minutes on the axis for a short run
scale = 3600 if hours else 60
mid = ((x[:-1] + x[1:]) / 2 - t0) / scale
edges = [(e - t0) / scale for e in ends]

plt.rcParams.update({"font.size": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "pdf.fonttype": 42})
fig, ax = plt.subplots(figsize=(max(3.33, min(7.0, 0.8 * nb + 2)), 1.7))
for k in range(nb):
    if k % 2 == 0:
        ax.axvspan(edges[k], edges[k + 1], color=SHADE, linewidth=0, zorder=0)
    ax.text((edges[k] + edges[k + 1]) / 2, 1.01, names[k], transform=ax.get_xaxis_transform(),
            ha="center", va="bottom", fontsize=5, color=MUTED)
ax.plot(mid, rate, color=TAJ, linewidth=0.8, zorder=3, label="Taj")
ax.legend(loc="upper left", frameon=False, handlelength=1.6, borderaxespad=0.2)
ax.set_ylabel("Throughput (tx/s)")
ax.set_ylim(0, max(rate.max() * 1.25, 1))
ax.set_xlim(0, edges[-1])
ax.set_xlabel("Time (h)" if hours else "Time (min)")
ax.grid(axis="y", color="#ecebe6", linewidth=0.5)
ax.set_axisbelow(True)
for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(RULE)
    ax.spines[side].set_linewidth(0.6)
ax.tick_params(colors=MUTED, width=0.6, length=2.5)
for ext in ("pdf", "png"):
    fig.savefig(run / f"mini_tput.{ext}", dpi=300, bbox_inches="tight", facecolor="white")
print(f"wrote {run}/mini_tput.pdf and .png")
