#!/usr/bin/env python3
"""Taj under report poisoning, schedule A (PD ND NDC TA PD ND NDC TA H): committed requests over
time, from each run's client report.json. Colour is the lie strategy; mean aggregation is dashed.

Block edges are node 4's "scenario switch" lines; node logs carry no time zone, so the offset is
taken from netem_schedule_node4.log (date --iso-8601). Prints each run's total against the clean
median run. Writes poison_cumulative.pdf/.png here.

Usage:
  python3 figures/poisoning.py [DATA] [--out DIR]
DATA: paper_results/poisoning (the default) or a run.sh batch, results/poisoning_<date>.
"""
import json
import re
from datetime import datetime
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

HERE = Path(__file__).resolve().parent

import argparse
REPO = Path(__file__).resolve().parent.parent
_ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
_ap.add_argument("data", nargs="?", type=Path, default=REPO / "paper_results" / "poisoning",
                 help="the folder of runs (default: paper_results/poisoning, the paper's runs)")
_ap.add_argument("--out", type=Path, help="where to write the figure (default: the data folder)")
_args = _ap.parse_args()
DATA = _args.data.resolve()
OUT = (_args.out or DATA).resolve()
OUT.mkdir(parents=True, exist_ok=True)
CLEAN, TARGETED, RANDOM = "#2a78d6", "#e34948", "#eda100"
DASHED = (0, (3, 2))
RUNS = [  # label, folder (= the config's name in experiment_configs/poisoning/), colour, line style
    ("Median, no lies", "median-no-lies", CLEAN, "-"),
    ("Median, targeted lies", "median-targeted", TARGETED, "-"),
    ("Median, random lies", "median-random", RANDOM, "-"),
    ("Mean, targeted lies", "mean-targeted", TARGETED, DASHED),
    ("Mean, random lies", "mean-random", RANDOM, DASHED),
]
SHORT = {"ProposalDelay": "PD", "NetworkDelay": "ND", "NetworkDelayFCrash": "NDC", "Throttle": "TA", "Healthy": "H"}
BLOCKS = 9
SWITCH = re.compile(r"^\[INFO\] (\S+ \S+) \[INFO\] scenario switch gen=(\d+) \S+ -> (\S+)")
INK, MUTED, RULE, SHADE = "#1f1f1e", "#6b6a64", "#c9c8c1", "#f4f3ef"


def switches(run):
    """Node 4's scenario switches [(gen, scenario, unix s)]."""
    first = (run / "netem_schedule_node4.log").read_text().split("\n", 1)[0]
    offset = re.search(r"[+-]\d{2}:\d{2}(?=\s)", first)[0]
    out = []
    with open(run / "node_4.log", errors="ignore") as f:
        for line in f:
            if "scenario switch gen=" in line and (m := SWITCH.match(line)):
                out.append((int(m[2]), m[3], datetime.fromisoformat(m[1] + offset).timestamp()))
    return sorted(out)[:BLOCKS + 1]


def cumulative(run, sw):
    """Committed requests every 10 s from the run's first switch to the end of block 9."""
    rows = json.loads((run / "report.json").read_text())
    t = np.array([r["timestamp_unix_nano"] for r in rows]) / 1e9
    c = np.array([r["committed_total"] for r in rows], float)
    o = np.argsort(t)
    t, c = t[o], c[o]
    t0 = sw[0][2]
    x = np.arange(t0, sw[-1][2], 10.0)
    return (x - t0) / 3600, np.interp(x, t, c) - np.interp(t0, t, c)


curves = {}
for label, folder, _, _ in RUNS:
    sw = switches(DATA / folder)
    curves[label] = cumulative(DATA / folder, sw)
    if folder == "median-no-lies":
        edges = [(s[2] - sw[0][2]) / 3600 for s in sw]
        names = [SHORT[s[1]] for s in sw[:BLOCKS]]

plt.rcParams.update({"font.size": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 5.5,
                     "pdf.fonttype": 42})
fig, ax = plt.subplots(figsize=(3.33, 2.2))

for k in range(BLOCKS):
    if k % 2 == 0:
        ax.axvspan(edges[k], edges[k + 1], color=SHADE, linewidth=0, zorder=0)
    ax.text((edges[k] + edges[k + 1]) / 2, 1.01, names[k], transform=ax.get_xaxis_transform(),
            ha="center", va="bottom", fontsize=5, color=MUTED)
for label, _, colour, style in reversed(RUNS):  # clean drawn last, on top
    x, y = curves[label]
    ax.plot(x, y, color=colour, linestyle=style, linewidth=1.5 if colour == CLEAN else 0.9, label=label)

# Cumulative executed requests at the end of block 9, against the clean median run
totals = {label: y[-1] for label, (_, y) in curves.items()}
clean = totals["Median, no lies"]
print(f"{'Run':<24} {'Executed':<14} vs clean")
for label in sorted(totals, key=totals.get, reverse=True):
    print(f"{label:<24} {totals[label] / 1e8:.2f} x 10^8   {100 * (totals[label] - clean) / clean:+.1f}%")

handles, labels = ax.get_legend_handles_labels()
ax.legend(handles[::-1], labels[::-1], loc="upper left", ncol=1, frameon=False, handlelength=1.6,
          columnspacing=0.9, borderaxespad=0.2, labelspacing=0.25)
ax.set_ylabel(r"Cumulative executed transactions ($\times10^8$)")
ax.set_ylim(0, max(totals.values()) * 1.32)
ax.set_yticks(np.arange(0, 4.01e8, 1e8))
ax.ticklabel_format(axis="y", style="sci", scilimits=(0, 0), useMathText=True)
ax.yaxis.get_offset_text().set_visible(False)  # the exponent is in the axis label
ax.grid(axis="y", color="#ecebe6", linewidth=0.5)
ax.set_axisbelow(True)
ax.set_xlim(0, edges[-1])
ax.set_xticks(range(0, 19, 3))
ax.set_xlabel("Time (h)")

for side in ("top", "right"):
    ax.spines[side].set_visible(False)
for side in ("left", "bottom"):
    ax.spines[side].set_color(RULE)
    ax.spines[side].set_linewidth(0.6)
ax.tick_params(colors=MUTED, width=0.6, length=2.5)

for ext in ("pdf", "png"):
    fig.savefig(OUT / f"poison_cumulative.{ext}", dpi=300, bbox_inches="tight", facecolor="white")
