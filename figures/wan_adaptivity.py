#!/usr/bin/env python3
"""Adaptive (Taj) vs each action run natively on the 5+2 WAN, schedule H ND NDC H ND NDC (own-agent-switch runs).

(a) scatter: total executed over the 6 blocks against the near-site mean latency over both Healthy
    blocks (blocks 1 and 4);
(b) near-site (client 1) latency CDF in each Healthy block, one figure per block;
(c) the same in one figure: each fixed action over both Healthy blocks pooled, Taj per block.

Window edges are node 4's "scenario switch" lines; node logs carry no time zone, so the offset is taken
from netem_schedule_node4.log (date --iso-8601). Generations per scenario come from the first switch
(100 for Taj and PTO-AW, 1 for the natives). Writes wan_scatter, wan_latency_cdf_block1,
wan_latency_cdf_block4 and wan_latency_cdf_merged (.pdf/.png) here.

Usage:
  python3 figures/wan_adaptivity.py [DATA] [--out DIR]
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
FIGSIZE = (3.33, 2.55)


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

print(f"Scatter data\n{'run':<8} {'x: executed (x 10^8)':>21} {'y: Healthy mean latency (ms)':>29}")
for label, r in runs.items():
    r["x"], r["y"] = r["total"] / 1e8, mean_ms(r["near"])
    print(f"{label:<8} {r['x']:>21.3f} {r['y']:>29.2f}")

QS = (0.1, 0.5, 0.9, 0.95, 0.99)
print("\nPTO-AW latency (ms)\n" + f"{'site':<5} {'block':<7} {'mean':>6}" + "".join(f"{f'p{round(q * 100)}':>7}" for q in QS))
for site, _ in SITES:
    for k in HEALTHY:
        h = runs["PTO-AW"]["lat"][(k, site)]
        print(f"{site:<5} {BLOCK[k]:<7} {mean_ms(h):>6.1f}" + "".join(f"{quantile_ms(h, q):>7.1f}" for q in QS))

print("\nTaj share at or above 50 ms (%)")
for site, _ in SITES:
    for k in HEALTHY:
        h = runs["Taj"]["lat"][(k, site)]
        print(f"{site:<5} {BLOCK[k]:<7} {share(h, h[:, 0] >= 50):>6.2f}")

print(f"\nPER-RR near-site share at or above 50 ms (%), against 2/7 = {200 / 7:.1f} (far leaders)")
for k in HEALTHY:
    h = runs["PER-RR"]["lat"][(k, "near")]
    print(f"near  {BLOCK[k]:<7} {share(h, h[:, 0] >= 50):>6.2f}")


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

# (a) throughput vs Healthy near-site latency
fig, ax = plt.subplots(figsize=FIGSIZE)
for label, _, colour, (dx, dy, ha) in RUNS:
    taj = label == "Taj"
    x, y = runs[label]["total"], runs[label]["y"]  # raw totals: the formatter puts x10^8 at the axis end
    ax.scatter(x, y, s=20, color=colour, edgecolor="white", linewidth=0.6, zorder=3)
    ax.annotate(label, (x, y), xytext=(dx, dy), textcoords="offset points", ha=ha, va="center", fontsize=5.5,
                color=INK, weight="bold" if taj else "normal")
ax.text(0.98, 0.04, "better: right and down", transform=ax.transAxes, ha="right", fontsize=5, color=MUTED)
style(ax)
fmt = ScalarFormatter(useMathText=True)
fmt.set_powerlimits((8, 8))  # always x10^8
ax.xaxis.set_major_formatter(fmt)
ax.xaxis.get_offset_text().set_fontsize(5.5)
ax.xaxis.get_offset_text().set_color(MUTED)
ax.set_xlabel("total transactions executed in 12.5 h")
ax.set_ylabel("near-site mean latency, healthy blocks (ms)")
ax.set_xlim(1.2e8, 2.3e8)
ax.set_ylim(0, 60)
save(fig, "wan_scatter")

def cdf(ax, h, **kw):
    ax.step(h[:, 0] + h[:, 1], np.cumsum(h[:, 2]) / h[:, 2].sum(), where="post", **kw)


def finish_cdf(fig, ax, name):
    ax.axhline(5 / 7, color=MUTED, linestyle=":", linewidth=0.7, zorder=1)  # share of near leaders (5 of 7)
    ax.text(79, 5 / 7 + 0.01, "5/7", ha="right", va="bottom", fontsize=5, color=MUTED)
    style(ax)
    ax.set_xlim(0, 80)
    ax.set_ylim(0, 1.01)
    ax.set_xlabel("near-site client latency (ms)")
    ax.set_ylabel("fraction of executed transactions")
    handles, labels = ax.get_legend_handles_labels()  # drawn bottom-up, listed top-down
    ax.legend(handles[::-1], labels[::-1], loc="lower right", frameon=False, handlelength=2,
              borderaxespad=0.2, labelspacing=0.25)
    save(fig, name)


# (b) near-site latency CDF, one figure per Healthy block
for k in HEALTHY:
    fig, ax = plt.subplots(figsize=FIGSIZE)
    for label, _, colour, _ in reversed(RUNS):  # Taj drawn last, on top
        cdf(ax, runs[label]["lat"][(k, "near")], color=colour, linewidth=1.5 if label == "Taj" else 0.9,
            label=label)
    finish_cdf(fig, ax, f"wan_latency_cdf_block{k + 1}")

# (c) one CDF for both Healthy blocks: each fixed action over both blocks pooled, Taj per block
fig, ax = plt.subplots(figsize=FIGSIZE)
for label, _, colour, _ in reversed(RUNS[1:]):
    cdf(ax, runs[label]["near"], color=colour, linewidth=0.9, label=label)
for k, dash, tag in ((HEALTHY[1], "-", "2nd"), (HEALTHY[0], (0, (3, 1.5)), "1st")):
    cdf(ax, runs["Taj"]["lat"][(k, "near")], color=RUNS[0][2], linewidth=1.5, linestyle=dash,
        label=f"Taj, {tag} H")
finish_cdf(fig, ax, "wan_latency_cdf_merged")
