#!/usr/bin/env python3
"""Adaptive (Taj) vs each action run natively, schedule A (PD ND NDC TA PD ND NDC TA H).

(a) committed requests over time, from each run's client report.json;
(b) the Taj generations whose action is outside Table 2's optimal set (table2_lan.json).

Block edges are node 4's "scenario switch" lines; node logs carry no time zone, so the offset is
taken from netem_schedule_node4.log (date --iso-8601). Writes adaptive_vs_native.pdf/.png here.

Usage:
  python3 figures/lan_adaptivity.py [DATA] [--out DIR] [--table FILE]
DATA: paper_results/lan_adaptivity (the default) or a run.sh batch, results/lan_adaptivity_<date>.
"""
import json
import re
from datetime import datetime
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import Rectangle

HERE = Path(__file__).resolve().parent

import argparse
REPO = Path(__file__).resolve().parent.parent
_ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
_ap.add_argument("data", nargs="?", type=Path, default=REPO / "paper_results" / "lan_adaptivity",
                 help="the folder of runs (default: paper_results/lan_adaptivity, the paper's runs)")
_ap.add_argument("--out", type=Path, help="where to write the figure (default: the data folder)")
_ap.add_argument("--table", type=Path, help="the LAN native table (default: the data folder's copy, else paper_results/native/lan/table.json)")
_args = _ap.parse_args()
DATA = _args.data.resolve()
OUT = (_args.out or DATA).resolve()
OUT.mkdir(parents=True, exist_ok=True)
TABLE = _args.table or (DATA / "table2_lan.json" if (DATA / "table2_lan.json").exists() else REPO / "paper_results/native/lan/table.json")
RUNS = [  # label, folder (= the config's name in experiment_configs/lan_adaptivity/), colour
    ("Taj", "Taj", "#2a78d6"),
    ("PTO-RR", "PTO-RR", "#1f1f1e"),
    ("PER-RR", "PER-RR", "#6250d6"),
    ("PER-EL", "PER-EL", "#1baf7a"),
    ("THR-RR", "THR-RR", "#eda100"),
    ("THR-EL", "THR-EL", "#e87ba4"),
]
SHORT = {"ProposalDelay": "PD", "NetworkDelay": "ND", "NetworkDelayFCrash": "NDC", "Throttle": "TA", "Healthy": "H"}
BLOCKS, GENS, EPOCH_H = 9, 100, 75 / 3600
SWITCH = re.compile(r"^\[INFO\] (\S+ \S+) \[INFO\] scenario switch gen=(\d+) \S+ -> (\S+)")
STATS = re.compile(r"EPOCH STATS gen=(\d+) scenario=(\S+) action=(\S+) ")
INK, MUTED, RULE, SHADE, OFF = "#1f1f1e", "#6b6a64", "#c9c8c1", "#f4f3ef", "#e34948"


def scan_node4(run):
    """Node 4's scenario switches [(gen, scenario, unix s)] and {gen: (scenario, action)}."""
    first = (run / "netem_schedule_node4.log").read_text().split("\n", 1)[0]
    offset = re.search(r"[+-]\d{2}:\d{2}(?=\s)", first)[0]
    switches, actions = [], {}
    with open(run / "node_4.log", errors="ignore") as f:
        for line in f:
            if "scenario switch gen=" in line and (m := SWITCH.match(line)):
                switches.append((int(m[2]), m[3], datetime.fromisoformat(m[1] + offset).timestamp()))
            elif "EPOCH STATS" in line and (m := STATS.search(line)):
                actions.setdefault(int(m[1]), (m[2], m[3]))
    return sorted(switches)[:BLOCKS + 1], actions


def cumulative(run, switches):
    """Committed requests every 10 s from the run's first switch to the end of block 9."""
    rows = json.loads((run / "report.json").read_text())
    t = np.array([r["timestamp_unix_nano"] for r in rows]) / 1e9
    c = np.array([r["committed_total"] for r in rows], float)
    o = np.argsort(t)
    t, c = t[o], c[o]
    t0 = switches[0][2]
    x = np.arange(t0, switches[-1][2], 10.0)
    return (x - t0) / 3600, np.interp(x, t, c) - np.interp(t0, t, c)


optimal = {s: {a for a, v in arms.items() if v["optimal"]}
           for s, arms in json.loads((TABLE).read_text()).items()}
LABEL = {"FixedRoundRobin": "PTO-RR", "PeriodicRoundRobin": "PER-RR", "PeriodicElection": "PER-EL",
         "PerformanceRoundRobin": "THR-RR", "PerformanceElection": "THR-EL"}
SCENARIO = {short: long for long, short in SHORT.items()}


def optimal_label(short):
    """Table 2's optimal actions for a block, one per line; "any" when every action is optimal."""
    arms = optimal[SCENARIO[short]]
    return "any" if len(arms) == len(LABEL) else "\n".join(sorted(LABEL[a] for a in arms))


curves = {}
for label, folder, _ in RUNS:
    switches, actions = scan_node4(DATA / folder)
    curves[label] = cumulative(DATA / folder, switches)
    if label == "Taj":
        edges = [(s[2] - switches[0][2]) / 3600 for s in switches]
        names = [SHORT[s[1]] for s in switches[:BLOCKS]]
        gp_actions = actions

plt.rcParams.update({"font.size": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 5.5,
                     "pdf.fonttype": 42})
fig, (ax, sx) = plt.subplots(2, 1, figsize=(3.33, 2.55), sharex=True,
                             gridspec_kw=dict(height_ratios=[5, 0.55], hspace=0.12))

# (a) cumulative committed requests
for k in range(BLOCKS):
    if k % 2 == 0:
        ax.axvspan(edges[k], edges[k + 1], color=SHADE, linewidth=0, zorder=0)
    ax.text((edges[k] + edges[k + 1]) / 2, 1.01, names[k], transform=ax.get_xaxis_transform(),
            ha="center", va="bottom", fontsize=5, color=MUTED)
    ax.text((edges[k] + edges[k + 1]) / 2, 0.97, optimal_label(names[k]), transform=ax.get_xaxis_transform(),
            ha="center", va="top", fontsize=4, color=MUTED, linespacing=1.15)
for label, _, colour in reversed(RUNS):  # Taj drawn last, on top
    x, y = curves[label]
    ax.plot(x, y, color=colour, linewidth=1.5 if label == "Taj" else 0.9, label=label)

# Cumulative executed requests at the end of block 9, as in AdaChain (one exponent for all rows)
totals = {label: y[-1] for label, (_, y) in curves.items()}
static = [label for label in totals if label != "Taj"]
best, worst = max(static, key=totals.get), min(static, key=totals.get)
print(f"{'Run':<22} Executed")
for label in sorted(totals, key=totals.get, reverse=True):
    note = " (best static)" if label == best else " (worst static)" if label == worst else ""
    print(f"{label + note:<22} {totals[label] / 1e8:.2f} x 10^8")

# Per block: each run's mean throughput (block's executed transactions / block length), and Taj's
# share of the best fixed action in that block, as ranges over the first visits to the faulty
# conditions, the revisits (a block whose condition came earlier) and the healthy block.
print(f"\n{'Block':<9} {'Taj tx/s':>9} {'Best fixed':>10} {'tx/s':>7} {'Taj/best':>9}")
groups = {"first visit, faulty": [], "revisit": [], "healthy": []}
for k in range(BLOCKS):
    tps = {label: (np.interp(edges[k + 1], x, y) - np.interp(edges[k], x, y)) / ((edges[k + 1] - edges[k]) * 3600)
           for label, (x, y) in curves.items()}
    top = max(static, key=tps.get)
    ratio = tps["Taj"] / tps[top]
    group = "healthy" if names[k] == "H" else "revisit" if names[k] in names[:k] else "first visit, faulty"
    groups[group].append(ratio)
    print(f"{k + 1} {names[k]:<7} {tps['Taj']:>9.0f} {top:>10} {tps[top]:>7.0f} {ratio:>9.3f}")
for group, ratios in groups.items():
    span = f"{100 * min(ratios):.1f}%" if len(ratios) == 1 else f"{100 * min(ratios):.1f}-{100 * max(ratios):.1f}%"
    print(f"Taj/best, {group}: {span}")
handles, labels = ax.get_legend_handles_labels()
ax.legend(handles[::-1], labels[::-1], loc="upper left", bbox_to_anchor=(0, 0.86), ncol=1, frameon=False, handlelength=1.4,
          columnspacing=0.9, borderaxespad=0.2, labelspacing=0.25)
ax.set_ylabel(r"Cumulative executed transactions ($\times10^8$)")
ax.set_ylim(0, max(y[-1] for _, y in curves.values()) * 1.32)
ax.set_yticks(np.arange(0, 3.01e8, 1e8))
ax.ticklabel_format(axis="y", style="sci", scilimits=(0, 0), useMathText=True)
ax.yaxis.get_offset_text().set_visible(False)  # the exponent is in the axis label
ax.grid(axis="y", color="#ecebe6", linewidth=0.5)
ax.set_axisbelow(True)

# (b) Taj generations off Table 2's optimal set
min_w = 0.6 / 72 / 3.0 * edges[-1]  # draw every mark at least ~0.6 pt wide
for g in range(1, BLOCKS * GENS + 1):
    scenario, action = gp_actions[g]
    if action not in optimal[scenario]:
        k, i = divmod(g - 1, GENS)
        w = max(EPOCH_H, min_w)
        sx.broken_barh([(edges[k] + (i + 0.5) * EPOCH_H - w / 2, w)], (0, 1), facecolor=OFF, linewidth=0)
for k in range(0, BLOCKS, 2):
    sx.axvspan(edges[k], edges[k + 1], color=SHADE, linewidth=0, zorder=0)

# The generations panel (b) marks, per block (generation index within the block, 1-based)
print(f"\n{'Block':<9} {'Off-optimal':<12} Generations")
for k in range(BLOCKS):
    off = [i + 1 for i in range(GENS) if gp_actions[k * GENS + i + 1][1] not in optimal[gp_actions[k * GENS + i + 1][0]]]
    print(f"{k + 1} {names[k]:<7} {len(off):>3}/{GENS:<8} {', '.join(map(str, off)) or '-'}")
sx.add_patch(Rectangle((0, 0), edges[-1], 1, fill=False, edgecolor="#9a988f", linewidth=0.4, clip_on=False))
sx.set_ylim(0, 1)
sx.set_yticks([])
sx.set_xlim(0, edges[-1])
sx.set_xticks(range(0, 19, 3))
sx.set_xlabel("Time (h)")

for a in (ax, sx):
    for side in ("top", "right"):
        a.spines[side].set_visible(False)
    a.tick_params(colors=MUTED, width=0.6, length=2.5)
for side in ("left", "bottom"):
    ax.spines[side].set_color(RULE)
    ax.spines[side].set_linewidth(0.6)
for side in ("left", "bottom"):
    sx.spines[side].set_visible(False)

for ext in ("pdf", "png"):
    fig.savefig(OUT / f"adaptive_vs_native.{ext}", dpi=300, bbox_inches="tight", facecolor="white")
