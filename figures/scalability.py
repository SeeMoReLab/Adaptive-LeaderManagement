#!/usr/bin/env python3
"""Taj at n = 7, 10 and 13 on the LAN, schedule PD NDC PD NDC: committed tx/s over time, one column wide,
panels top to bottom n = 7, 10, 13.

Throughput is the client's committed requests (Taj-n<N>/report.json) per 60 s bin. Each block draws all five
native arms as dashed lines at their levels from native_table_n<N>.json; arms within TIE tx/s of each other
alternate their dashes so every colour shows. Above each block: Taj's mean tx/s over the block against the
scenario's best native arm, in %.
Block edges are node 4's "scenario switch" lines; node logs carry no time zone, so the offset is taken
from netem_schedule_node4.log (date --iso-8601). Writes scale_tput.pdf/.png here.

Usage:
  python3 figures/scalability.py [DATA] [--out DIR] [--table-n7 FILE] [--table-n10 FILE] [--table-n13 FILE]
DATA: paper_results/scalability (the default) or a run.sh batch, results/scalability_<date>.
"""
import json
import re
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
from matplotlib.lines import Line2D
import numpy as np

HERE = Path(__file__).resolve().parent

import argparse
REPO = Path(__file__).resolve().parent.parent
_ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
_ap.add_argument("data", nargs="?", type=Path, default=REPO / "paper_results" / "scalability",
                 help="the folder of runs (default: paper_results/scalability, the paper's runs)")
_ap.add_argument("--out", type=Path, help="where to write the figure (default: the data folder)")
_ap.add_argument("--table-n7", type=Path, help="the n = 7 native table (default: the data folder's copy, else paper_results/native/lan/table.json)")
_ap.add_argument("--table-n10", type=Path, help="the n = 10 native table (default: the data folder's copy, else paper_results/native/scale/n10/table.json)")
_ap.add_argument("--table-n13", type=Path, help="the n = 13 native table (default: the data folder's copy, else paper_results/native/scale/n13/table.json)")
_args = _ap.parse_args()
DATA = _args.data.resolve()
OUT = (_args.out or DATA).resolve()
OUT.mkdir(parents=True, exist_ok=True)
TABLE_N7 = _args.table_n7 or (DATA / "native_table_n7.json" if (DATA / "native_table_n7.json").exists() else REPO / "paper_results/native/lan/table.json")
TABLE_N10 = _args.table_n10 or (DATA / "native_table_n10.json" if (DATA / "native_table_n10.json").exists() else REPO / "paper_results/native/scale/n10/table.json")
TABLE_N13 = _args.table_n13 or (DATA / "native_table_n13.json" if (DATA / "native_table_n13.json").exists() else REPO / "paper_results/native/scale/n13/table.json")
TABLES = {7: TABLE_N7, 10: TABLE_N10, 13: TABLE_N13}
NS, BLOCKS, BIN_S = (7, 10, 13), 4, 60.0
SHORT = {"ProposalDelay": "PD", "NetworkDelayFCrash": "NDC"}
SWITCH = re.compile(r"^\[INFO\] (\S+ \S+) \[INFO\] scenario switch gen=(\d+) \S+ -> (\S+)")
GP, MUTED, RULE, SHADE = "#2a78d6", "#6b6a64", "#c9c8c1", "#f4f3ef"
ARMS = [("FixedRoundRobin", "PTO-RR", "#1f1f1e"), ("PerformanceRoundRobin", "THR-RR", "#eda100"),
        ("PerformanceElection", "THR-EL", "#e87ba4"), ("PeriodicRoundRobin", "PER-RR", "#6250d6"),
        ("PeriodicElection", "PER-EL", "#1baf7a")]
LABEL = {arm: label for arm, label, _ in ARMS}
TIE, DASH = 250, 2.2  # arms closer than TIE tx/s share their dashes
YMAX, TOP_YMAX = 9000, 10500  # the top panel is taller, at the same tx/s per inch, to hold the legend


def load(n):
    """Block edges (h from the first switch), block names, 60 s bin midpoints (h), tx/s per bin, tx/s per block."""
    run = DATA / f"Taj-n{n}"  # = the config's name in experiment_configs/scalability/
    # node 4's scenario switches [(gen, scenario, unix s)]: block k runs from switch k to switch k + 1
    first = (run / "netem_schedule_node4.log").read_text().split("\n", 1)[0]
    offset = re.search(r"[+-]\d{2}:\d{2}(?=\s)", first)[0]
    switches = []
    with open(run / "node_4.log", errors="ignore") as f:
        for line in f:
            if "scenario switch gen=" in line and (m := SWITCH.match(line)):
                switches.append((int(m[2]), m[3], datetime.fromisoformat(m[1] + offset).timestamp()))
    switches = sorted(switches)[:BLOCKS + 1]
    t0 = switches[0][2]
    ends = np.array([s[2] for s in switches])

    # committed tx/s per 60 s bin, from the first switch to the end of the last block
    rows = json.loads((run / "report.json").read_text())
    t = np.array([r["timestamp_unix_nano"] for r in rows]) / 1e9
    c = np.array([r["committed_total"] for r in rows], float)
    o = np.argsort(t)
    x = np.arange(t0, ends[-1], BIN_S)
    rate = np.diff(np.interp(x, t[o], c[o])) / BIN_S
    mid = ((x[:-1] + x[1:]) / 2 - t0) / 3600
    # Taj's mean tx/s per block: committed between the block's two switches over its length
    block_mean = np.diff(np.interp(ends, t[o], c[o])) / np.diff(ends)
    return (ends - t0) / 3600, [s[1] for s in switches[:BLOCKS]], mid, rate, block_mean


data = {n: load(n) for n in NS}
table = {n: json.loads((TABLES[n]).read_text()) for n in NS}
best = {n: {s: max(table[n][s], key=lambda arm: table[n][s][arm]["tps"]) for s in table[n]} for n in NS}

# Taj's block mean against the scenario's best arm (diff: % above (+) or below (-) it)
print(f"{'n':>3} {'Block':<7} {'Taj':>8} {'Ref':>13} {'Diff':>7}")
for n in NS:
    _, names, _, _, block_mean = data[n]
    for k, name in enumerate(names):
        ref = table[n][name][best[n][name]]["tps"]
        print(f"{n:>3} {k + 1} {SHORT[name]:<5} {block_mean[k]:>8,.0f} {LABEL[best[n][name]]:>6} {ref:>6,.0f} "
              f"{100 * (block_mean[k] / ref - 1):>+6.1f}%")

plt.rcParams.update({"font.size": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 4.5,
                     "pdf.fonttype": 42})
ratios = [TOP_YMAX / YMAX, 1, 1]
fig, axes = plt.subplots(len(NS), 1, figsize=(3.33, 3.1 * sum(ratios) / 3), gridspec_kw={"height_ratios": ratios})
fig.subplots_adjust(hspace=0.45)
for i, (ax, n) in enumerate(zip(axes, NS)):
    edges, names, mid, rate, block_mean = data[n]
    for k, name in enumerate(names):
        xc = (edges[k] + edges[k + 1]) / 2
        if k % 2 == 0:
            ax.axvspan(edges[k], edges[k + 1], color=SHADE, linewidth=0, zorder=0)
        diff = f"{100 * (block_mean[k] / table[n][name][best[n][name]]['tps'] - 1):+.1f}%".replace("-", "−")
        ax.annotate(diff, xy=(xc, 1), xycoords=ax.get_xaxis_transform(), xytext=(0, 1.5),
                    textcoords="offset points", ha="center", va="bottom", fontsize=5, color=MUTED)
        if i == 0:  # scenario names once, above the top panel
            ax.annotate(SHORT[name], xy=(xc, 1), xycoords=ax.get_xaxis_transform(), xytext=(0, 9),
                        textcoords="offset points", ha="center", va="bottom", fontsize=5, color=MUTED)
        # group the arms into runs closer than TIE; each arm keeps its own level, the group staggers its dashes
        levels = sorted((table[n][name][arm]["tps"], colour) for arm, _, colour in ARMS)
        groups = [[levels[0]]]
        for level in levels[1:]:
            if level[0] - groups[-1][-1][0] <= TIE:
                groups[-1].append(level)
            else:
                groups.append([level])
        for group in groups:
            m = len(group)
            for j, (level, colour) in enumerate(group):
                gap = DASH * (m - 1) if m > 1 else 1.2
                ax.hlines(level, edges[k], edges[k + 1], color=colour, linewidth=1.1, zorder=4,
                          linestyle=(j * DASH, (DASH, gap)))
    ax.plot(mid, rate, color=GP, linewidth=0.5, alpha=0.7, zorder=3)

    ax.set_xlim(0, edges[-1])
    ax.set_ylim(0, TOP_YMAX if i == 0 else YMAX)
    ax.set_yticks([0, 4000, 8000])
    ax.xaxis.set_major_locator(mticker.MultipleLocator(4))
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v / 1000:g}k" if v else "0"))
    ax.grid(axis="y", color="#ecebe6", linewidth=0.5)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(RULE)
        ax.spines[side].set_linewidth(0.6)
    ax.tick_params(colors=MUTED, width=0.6, length=2)

handles = [Line2D([], [], color=colour, linewidth=1.3, linestyle=(0, (DASH, 1.2))) for _, _, colour in ARMS]
handles.insert(0, Line2D([], [], color=GP, linewidth=0.8))
axes[0].legend(handles, ["Taj"] + [label for _, label, _ in ARMS], loc="upper left", ncol=6, frameon=False,
               handlelength=1.2, columnspacing=0.6, handletextpad=0.4, borderaxespad=0.1)
fig.supylabel("Throughput (tx/s)", fontsize=6, x=0.0)
axes[-1].set_xlabel("Time (h)")

for ext in ("pdf", "png"):
    fig.savefig(OUT / f"scale_tput.{ext}", dpi=300, bbox_inches="tight", facecolor="white")
