#!/usr/bin/env python3
"""BURNER, delete before the final commit. The WAN scatter and the merged near-site latency CDF side by
side in one VLDB column (3.33 x 1.45 in, \\columnwidth in acmart sigconf), with the CDF's legend inside
it. Same data and windows as figures/wan_adaptivity.py (copied from it); writes only
wan_side_by_side.pdf/.png, so the paper's wan_scatter and wan_latency_cdf_* files are left alone.

Usage:
  python3 figures/wan_burner.py [DATA] [--out DIR]
DATA: paper_results/wan_adaptivity (the default) or a run.sh batch, results/wan_adaptivity_<date>.
"""
import json
import re
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.ticker import ScalarFormatter

HERE = Path(__file__).resolve().parent

import argparse
REPO = Path(__file__).resolve().parent.parent
_ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
_ap.add_argument("data", nargs="?", type=Path, default=REPO / "paper_results" / "wan_adaptivity",
                 help="the folder of runs (default: paper_results/wan_adaptivity, the paper's runs)")
_ap.add_argument("--out", type=Path, help="where to write the figure (default: the data folder)")
_args = _ap.parse_args()
DATA = _args.data.resolve()
OUT = (_args.out or DATA).resolve()
OUT.mkdir(parents=True, exist_ok=True)
RUNS = [  # label, folder (= the config's name in experiment_configs/wan_adaptivity/), colour, scatter label offset (dx, dy, ha) in points
    ("Taj", "Taj", "#2a78d6", (5, -2, "left")),
    ("PTO-RR", "PTO-RR", "#1f1f1e", (5, -2, "left")),
    ("PTO-AW", "PTO-AW", "#008300", (5, -2, "left")),
    ("PER-RR", "PER-RR", "#6250d6", (-5, -2, "right")),
    ("PER-EL", "PER-EL", "#1baf7a", (0, 5, "center")),
    ("THR-RR", "THR-RR", "#eda100", (3, -10, "center")),
    ("THR-EL", "THR-EL", "#e87ba4", (-2, 8, "center")),
]
WINDOWS, HEALTHY = 6, (0, 3)
BLOCK = {0: "first", 3: "second"}  # the Healthy blocks
SITES = (("near", "client1"), ("far", "client2"))
SWITCH = re.compile(r"^\[INFO\] (\S+ \S+) \[INFO\] scenario switch gen=(\d+) ")
INK, MUTED, RULE, GRID = "#1f1f1e", "#6b6a64", "#c9c8c1", "#ecebe6"  # as figures/lan_adaptivity.py
FIGSIZE = (3.33, 1.5)


def load(run):
    """Committed at the 7 window edges, generations per scenario, {site: latency hist by gen}."""
    offset = re.search(r"[+-]\d{2}:\d{2}(?=\s)", (run / "netem_schedule_node4.log").read_text())[0]
    switches = []
    with open(run / "node_4.log", errors="ignore") as f:
        for line in f:
            if "scenario switch gen=" in line and (m := SWITCH.match(line)) and int(m[2]) > 1:
                switches.append((int(m[2]), datetime.fromisoformat(m[1] + offset).timestamp()))
    switches = sorted(switches)[:WINDOWS]
    assert len(switches) == WINDOWS, run
    rows = json.loads((run / "report.json").read_text())
    t = np.array([r["timestamp_unix_nano"] for r in rows]) / 1e9
    el = np.array([r["elapsed_sec"] for r in rows], float)
    c = np.array([r["committed_total"] for r in rows], float)
    o = np.argsort(el, kind="stable")
    t, el, c = t[o], el[o], c[o]
    start = t[0] - el[0]  # the client's elapsed 0
    edges = [0.0] + [s - start for _, s in switches]
    hist = {site: json.loads((run / f"{cl}_latencyreport.json").read_text())["latency_hist_by_gen_us"]
            for site, cl in SITES}
    return np.interp(edges, el, c), switches[0][0] - 1, hist


def merged(hist, gens):
    """One histogram [[lower_ms, width_ms, n], ...] over the given generations, sorted by bucket."""
    m = {}
    for g in gens:
        for lo, wd, n in hist.get(str(g), []):
            m[(lo, wd)] = m.get((lo, wd), 0) + n
    return np.array([[lo / 1000, wd / 1000, n] for (lo, wd), n in sorted(m.items())], float)


def mean_ms(h):
    return ((h[:, 0] + h[:, 1] / 2) * h[:, 2]).sum() / h[:, 2].sum()


def quantile_ms(h, q):
    """Upper edge of the bucket where the CDF reaches q."""
    return (h[:, 0] + h[:, 1])[np.searchsorted(np.cumsum(h[:, 2]), q * h[:, 2].sum())]


def share(h, mask):
    return h[mask, 2].sum() / h[:, 2].sum() * 100


runs = {}
for label, folder, _, _ in RUNS:
    committed, span, hist = load(DATA / folder)
    window = lambda k: range(k * span + 1, (k + 1) * span + 1)
    runs[label] = dict(total=committed[-1] - committed[0],
                       lat={(k, site): merged(hist[site], window(k)) for k in HEALTHY for site, _ in SITES},
                       near=merged(hist["near"], [g for k in HEALTHY for g in window(k)]))

for r in runs.values():
    r["y"] = mean_ms(r["near"])

def style(ax):
    ax.grid(color=GRID, linewidth=0.5)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(RULE)
        ax.spines[side].set_linewidth(0.6)
    ax.tick_params(colors=MUTED, width=0.6, length=2.5)


def save(fig, name):
    for ext in ("pdf", "png"):
        fig.savefig(OUT / f"{name}.{ext}", dpi=300, bbox_inches="tight", facecolor="white")
    plt.close(fig)


plt.rcParams.update({"font.size": 6, "xtick.labelsize": 5.5, "ytick.labelsize": 5.5, "legend.fontsize": 5.5,
                     "pdf.fonttype": 42})  # as figures/lan_adaptivity.py

def cdf(ax, h, **kw):
    ax.step(h[:, 0] + h[:, 1], np.cumsum(h[:, 2]) / h[:, 2].sum(), where="post", **kw)


# side by side in one VLDB column (\columnwidth = 241 pt = 3.33 in): (a) scatter, (b) merged CDF with its legend inside
from matplotlib.lines import Line2D
SIDE_OFF = {"Taj": (4, -1, "left"), "PTO-RR": (4, -1, "left"), "PTO-AW": (4, -1, "left"),
            "PER-RR": (-4, -1, "right"), "PER-EL": (0, 4.5, "center"), "THR-RR": (5, -6, "center"),
            "THR-EL": (3, 5, "center")}
plt.rcParams["axes.labelsize"] = 5
fig, (a, b) = plt.subplots(1, 2, figsize=(3.33, 1.45), gridspec_kw=dict(wspace=0.38))
for label, _, colour, (dx, dy, ha) in RUNS:
    taj = label == "Taj"
    x, y = runs[label]["total"], runs[label]["y"]
    a.scatter(x, y, s=12, color=colour, edgecolor="white", linewidth=0.5, zorder=3)
    dx, dy, ha = SIDE_OFF[label]
    a.annotate(label, (x, y), xytext=(dx, dy), textcoords="offset points", ha=ha, va="center", fontsize=3.8,
               color=INK, weight="bold" if taj else "normal")
style(a)
a.set_ylim(0, 60)
fmt = ScalarFormatter(useMathText=True)
fmt.set_powerlimits((8, 8))  # always x10^8, at the axis end
a.xaxis.set_major_formatter(fmt)
a.xaxis.get_offset_text().set_visible(False)  # drawn by hand, level with the tick labels
a.annotate(r"$\times 10^8$", (1, 0), xycoords="axes fraction", xytext=(0, -6), textcoords="offset points",
           ha="right", va="top", fontsize=5, color=MUTED)
a.set_xticks([1.2e8, 1.6e8, 2.0e8])
a.set_xlim(1.2e8, 2.35e8)
a.set_xlabel("transactions executed in 12.5 h")
a.set_ylabel("near-site mean latency (ms)")
a.text(0.98, 0.02, "better: right, down", transform=a.transAxes, ha="right", va="bottom", fontsize=3.8, color=MUTED)

for label, _, colour, _ in reversed(RUNS[1:]):
    cdf(b, runs[label]["near"], color=colour, linewidth=0.8)
for k, dash in ((HEALTHY[1], "-"), (HEALTHY[0], (0, (3, 1.5)))):
    cdf(b, runs["Taj"]["lat"][(k, "near")], color=RUNS[0][2], linewidth=1.3, linestyle=dash)
b.axhline(5 / 7, color=MUTED, linestyle=":", linewidth=0.7, zorder=1)
b.text(99, 5 / 7 + 0.01, "5/7", ha="right", va="bottom", fontsize=5, color=MUTED)
style(b)
b.set_xlim(0, 100)
b.set_xticks([0, 25, 50, 75, 100])
b.set_ylim(0, 1.01)
b.set_xlabel("near-site latency (ms)")
b.set_ylabel("fraction of transactions")

handles = [Line2D([], [], color=RUNS[0][2], linewidth=1.3, label="Taj, 2nd H"),
           Line2D([], [], color=RUNS[0][2], linewidth=1.3, linestyle=(0, (3, 1.5)), label="Taj, 1st H")]
LEGEND_ORDER = ["PTO-AW", "PTO-RR", "PER-RR", "PER-EL", "THR-RR", "THR-EL"]  # PTO-AW above PTO-RR
colour_of = {l: c for l, _, c, _ in RUNS}
handles += [Line2D([], [], color=colour_of[l], linewidth=0.8, label=l) for l in LEGEND_ORDER]
b.legend(handles=handles, loc="lower right", bbox_to_anchor=(1.02, -0.01), ncol=1, frameon=False,
         handlelength=2.6, handletextpad=0.4, labelspacing=0.15, borderaxespad=0.2, fontsize=3.8)
save(fig, "wan_side_by_side")
