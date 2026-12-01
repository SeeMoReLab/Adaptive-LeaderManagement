#!/usr/bin/env python3
"""BURNER, delete before the final commit. The portability figure (linear data plane, schedule A) shrunk
to the full text width of acmart sigconf (figure*, 7.0 in) and 1.28 in tall, with the legend inside the
plot at the right end (the H block). Same data as figures/portability.py (copied from it; same printed
table); writes only linear_tput_wide_short.pdf/.png, so the paper's linear_tput files are left alone.

Usage:
  python3 figures/portability_burner.py [DATA] [--out DIR] [--table FILE]
DATA: paper_results/portability (the default) or a run.sh batch, results/portability_<date>.
"""
import json
import re
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import numpy as np

HERE = Path(__file__).resolve().parent

import argparse
REPO = Path(__file__).resolve().parent.parent
_ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
_ap.add_argument("data", nargs="?", type=Path, default=REPO / "paper_results" / "portability",
                 help="the folder of runs (default: paper_results/portability, the paper's runs)")
_ap.add_argument("--out", type=Path, help="where to write the figure (default: the data folder)")
_ap.add_argument("--table", type=Path, help="the linear native table (default: the data folder's copy, else paper_results/native/linear/table.json)")
_args = _ap.parse_args()
DATA = _args.data.resolve()
OUT = (_args.out or DATA).resolve()
OUT.mkdir(parents=True, exist_ok=True)
TABLE = _args.table or (DATA / "linear_table.json" if (DATA / "linear_table.json").exists() else REPO / "paper_results/native/linear/table.json")
RUN = DATA / "Taj"  # the run (= the config's name in experiment_configs/portability/)
SHORT = {"ProposalDelay": "PD", "NetworkDelay": "ND", "NetworkDelayFCrash": "NDC", "Throttle": "TA", "Healthy": "H"}
BLOCKS, BIN_S = 9, 60.0
SWITCH = re.compile(r"^\[INFO\] (\S+ \S+) \[INFO\] scenario switch gen=(\d+) \S+ -> (\S+)")
GP, MUTED, RULE, SHADE = "#2a78d6", "#6b6a64", "#c9c8c1", "#f4f3ef"
ARMS = [("FixedRoundRobin", "PTO-RR", "#1f1f1e"), ("PerformanceRoundRobin", "THR-RR", "#eda100"),
        ("PerformanceElection", "THR-EL", "#e87ba4"), ("PeriodicRoundRobin", "PER-RR", "#6250d6"),
        ("PeriodicElection", "PER-EL", "#1baf7a")]
LABEL = {arm: label for arm, label, _ in ARMS}
TIE, DASH = 250, 2.2  # arms closer than TIE tx/s share their dashes

# node 4's scenario switches [(gen, scenario, unix s)]: block k runs from switch k to switch k + 1
first = (RUN / "netem_schedule_node4.log").read_text().split("\n", 1)[0]
offset = re.search(r"[+-]\d{2}:\d{2}(?=\s)", first)[0]
switches = []
with open(RUN / "node_4.log", errors="ignore") as f:
    for line in f:
        if "scenario switch gen=" in line and (m := SWITCH.match(line)):
            switches.append((int(m[2]), m[3], datetime.fromisoformat(m[1] + offset).timestamp()))
switches = sorted(switches)[:BLOCKS + 1]
t0 = switches[0][2]
edges = [(s[2] - t0) / 3600 for s in switches]
names = [s[1] for s in switches[:BLOCKS]]

# committed tx/s per 60 s bin, from the first switch to the end of block 9
rows = json.loads((RUN / "report.json").read_text())
t = np.array([r["timestamp_unix_nano"] for r in rows]) / 1e9
c = np.array([r["committed_total"] for r in rows], float)
o = np.argsort(t)
x = np.arange(t0, switches[-1][2], BIN_S)
rate = np.diff(np.interp(x, t[o], c[o])) / BIN_S
mid = ((x[:-1] + x[1:]) / 2 - t0) / 3600

# Taj's mean tx/s per block: committed between the block's two switches over its length
ends = np.array([s[2] for s in switches])
block_mean = np.diff(np.interp(ends, t[o], c[o])) / np.diff(ends)

table = json.loads((TABLE).read_text())
best = {s: max(table[s], key=lambda arm: table[s][arm]["tps"]) for s in table}  # each scenario's best native arm

# Taj's block mean against the scenario's best arm (gap: % below it) and against PTO-RR (ratio, and % higher: (Taj - PTO-RR) / PTO-RR)
print(f"{'Block':<9} {'Taj':>8} {'Best':>12} {'Gap':>6} {'PTO-RR':>7} {'Ratio':>6} {'Higher':>7}")
for k in range(BLOCKS):
    ref, pto = table[names[k]][best[names[k]]]["tps"], table[names[k]]["FixedRoundRobin"]["tps"]
    print(f"{k + 1} {SHORT[names[k]]:<7} {block_mean[k]:>8,.0f} {LABEL[best[names[k]]]:>6} {ref:>5,.0f} "
          f"{100 * (1 - block_mean[k] / ref):>5.1f}% {pto:>7,.0f} {block_mean[k] / pto:>5.1f}x "
          f"{round(100 * (block_mean[k] / pto - 1)):>6,}%")


from matplotlib.ticker import FuncFormatter
plt.rcParams.update({"font.size": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 5.5,
                     "pdf.fonttype": 42})


PAD = 0.01  # in


def draw(name, figsize, legend, fs_block, fs_gap, fs_leg, fs_lab, headroom, kticks, lw_arm, lw_taj):
    plt.rcParams.update({"xtick.labelsize": fs_lab, "ytick.labelsize": fs_lab, "axes.labelsize": fs_lab})
    fig, ax = plt.subplots(figsize=figsize)
    for k in range(BLOCKS):
        if k % 2 == 0:
            ax.axvspan(edges[k], edges[k + 1], color=SHADE, linewidth=0, zorder=0)
        xc = (edges[k] + edges[k + 1]) / 2
        ax.text(xc, 1.01, SHORT[names[k]], transform=ax.get_xaxis_transform(), ha="center", va="bottom",
                fontsize=fs_block, color=MUTED)
        top = table[names[k]][best[names[k]]]["tps"]
        ax.text(xc, top + (900 if names[k] == "Throttle" else 250), f"−{100 * (1 - block_mean[k] / top):.1f}%",
                ha="center", va="bottom", fontsize=fs_gap, color=MUTED, zorder=6)
        levels = sorted((table[names[k]][arm]["tps"], colour) for arm, _, colour in ARMS)
        groups = [[levels[0]]]
        for level in levels[1:]:
            if level[0] - groups[-1][-1][0] <= TIE:
                groups[-1].append(level)
            else:
                groups.append([level])
        for group in groups:
            n = len(group)
            for j, (level, colour) in enumerate(group):
                gap = DASH * (n - 1) if n > 1 else 1.2
                ax.hlines(level, edges[k], edges[k + 1], color=colour, linewidth=lw_arm, zorder=4,
                          linestyle=(j * DASH, (DASH, gap)))
    ax.plot(mid, rate, color=GP, linewidth=lw_taj, alpha=0.7, zorder=3)
    handles = [Line2D([], [], color=colour, linewidth=1.2, linestyle=(0, (DASH, 1.2))) for _, _, colour in ARMS]
    handles.insert(0, Line2D([], [], color=GP, linewidth=0.8))
    labels = ["Taj"] + [label for _, label, _ in ARMS]
    if legend == "right":
        ax.legend(handles, labels, loc="center left", bbox_to_anchor=(1.005, 0.5), ncol=1, frameon=False,
                  handlelength=2.2, borderaxespad=0, labelspacing=0.3, fontsize=fs_leg)
    elif legend == "inside_lr":  # inside, bottom right: the H block is empty below its one level
        ax.legend(handles, labels, loc="lower right", bbox_to_anchor=(1.0, 0.0), ncol=1, frameon=False,
                  handlelength=1.3 if figsize[0] < 4 else 2.2, handletextpad=0.25 if figsize[0] < 4 else 0.4, labelspacing=0.12, borderaxespad=0.1, fontsize=fs_leg)
    else:  # above the block labels
        ax.legend(handles, labels, loc="lower center", bbox_to_anchor=(0.5, 1.07), ncol=6, frameon=False,
                  handlelength=2.0, columnspacing=0.8, handletextpad=0.4, borderaxespad=0, fontsize=fs_leg)
    ax.set_ylabel("Throughput (tx/s)")
    ax.set_ylim(0, max(table[s][arm]["tps"] for s in set(names) for arm in table[s]) * headroom)
    if kticks:
        ax.set_yticks([0, 4000, 8000])
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v / 1000:.0f}k" if v else "0"))
    ax.set_xlim(0, edges[-1])
    ax.set_xticks(range(0, 19, 3))
    ax.set_xlabel("Time (h)")
    ax.grid(axis="y", color="#ecebe6", linewidth=0.5)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(RULE)
        ax.spines[side].set_linewidth(0.6)
    ax.tick_params(colors=MUTED, width=0.6, length=2.5)
    # make the cropped PDF exactly \columnwidth (241.15 pt) or \textwidth (506.295 pt) of acmart sigconf
    target = (241.15 if figsize[0] < 4 else 506.295) / 72.27 - 2 * PAD
    for _ in range(4):
        fig.canvas.draw()
        bb = fig.get_tightbbox(fig.canvas.get_renderer())
        w, h = fig.get_size_inches()
        fig.set_size_inches(w + target - bb.width, h)
    for ext in ("pdf", "png"):
        fig.savefig(OUT / f"{name}.{ext}", dpi=300, bbox_inches="tight", pad_inches=PAD, facecolor="white")
    plt.close(fig)


# full width, shorter, legend inside at the right end
draw("linear_tput_wide_short", (7.0, 1.15), "inside_lr", 5, 5, 4.5, 5.5, 1.17, False, 1.2, 0.6)
