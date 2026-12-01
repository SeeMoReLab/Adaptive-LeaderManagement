#!/usr/bin/env python3
"""Each method's mean regret per schedule, from one ablation_results/<table name>/ folder.

Usage: python3 figures/_pilot_summary.py DIR --pilot-table TABLE [--reference REF.json]
       (figures/pilot_agentsim.sh calls it; a copy of agentsim/exploration/summarize.py that takes the
       pilot table's path, and scores against the native LAN table by default)

Per run, regret = the mean over its 9 blocks of 1 - mean reward / best rate. Per schedule, the mean
over its seeds. Also: first visits (each scenario's first block; Healthy left out, as it occurs only
once per schedule), repeats, and locked blocks (under 50% on an optimal arm in the block's second half).

The best rate, and the optimal arms, are the simulated table's own (each run file's), unless
--reference names a table of measured rates, {scenario: {arm: {"tps": ..., "optimal": ...}}} such as
the live evaluation's Table 2: then the best rate is the reference's best tps for the scenario and the
optimal arms are its "optimal" ones, the definition the live runs are scored with. A block's mean
reward is recovered from its stored regret and the run table's best mean, so nothing is rerun.
"""
import argparse
import collections
import glob
import json
import os

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ap = argparse.ArgumentParser()
ap.add_argument("dir", help="the folder of ablation results, <method>__<schedule>__<seed>.json")
ap.add_argument("--pilot-table", required=True, help="the pilot table the ablation ran on")
ap.add_argument("--reference", default=os.path.join(HERE, "..", "paper_results", "native", "lan", "table.json"),
                help="table of measured rates to score against (default: paper_results/native/lan/table.json)")
args = ap.parse_args()
D = args.dir

LABEL = {
    "random": "random arm", "ts_noctx": "Thompson sampling, no state",
    "ucb_noctx_2": "UCB1, no state (c = 2)", "swucb_50": "sliding-window UCB (W = 50)",
    "dts_0.95": "discounted TS (γ = 0.95)", "quadrf_today": "Random Forest - TS",
    "linucb_0.5": "LinUCB (α = 0.5)", "lints_0.1": "LinTS (v = 0.1)", "eps_gp_0.1": "ε-greedy, GP mean (ε = 0.1)",
    "gp_n0.01": "GP-TS (gp_n7)",
    "reinforce_0.01": "REINFORCE (lr = 0.01)", "ppo_0.003": "PPO (lr = 0.003)",
    "qlearn_0.5_0": "Q-learning, optimistic (γ = 0.5, ε = 0)",
}
ORDER = list(LABEL)
SCHED = "ABCDEF"
GO_NAME = {"healthy": "Healthy", "proposal_delay": "ProposalDelay", "network_delay": "NetworkDelay",
           "network_delay_f_crash": "NetworkDelayFCrash", "throttle": "Throttle"}  # block scenario -> table key

ref = json.load(open(args.reference)) if args.reference else None
ref_best = {s: max(a["tps"] for a in arms.values()) for s, arms in ref.items()} if ref else None
ref_optimal = {s: {n for n, a in arms.items() if a["optimal"]} for s, arms in ref.items()} if ref else None
table_best = {}  # table file name -> {scenario: best arm's mean throughput}


def best_of(table_name):
    if table_name not in table_best:
        doc = json.load(open(args.pilot_table))
        table_best[table_name] = {s: max(np.mean([r[0] for r in rows]) for rows in arms.values())
                                  for s, arms in doc["generations"].items()}
    return table_best[table_name]


def rescore(doc):
    """The run's blocks with regret and optimal taken against the reference, when there is one."""
    if ref is None:
        return doc["blocks"]
    own = best_of(doc.get("table", "pilots30_lan_n7.json"))
    out = []
    for b in doc["blocks"]:
        s = GO_NAME[b["scenario"]]
        mean_reward = own[s] * (1 - b["regret"] / 100)
        out.append({**b, "regret": 100 * (1 - mean_reward / ref_best[s]), "optimal": sorted(ref_optimal[s])})
    return out


runs = collections.defaultdict(dict)  # method -> {(schedule, seed): blocks}
for f in glob.glob(os.path.join(D, "*__*__*.json")):
    v, s, seed = os.path.basename(f)[:-5].split("__")
    runs[v][(s, seed)] = rescore(json.load(open(f)))


def run_regret(blocks):
    return float(np.mean([b["regret"] for b in blocks]))


rows = []
for v in sorted(runs, key=lambda v: ORDER.index(v) if v in ORDER else 99):
    r = runs[v]
    per = {s: [run_regret(bl) for (ss, _), bl in r.items() if ss == s] for s in SCHED}
    blocks = [b for bl in r.values() for b in bl]
    first = [b["regret"] for b in blocks if b["first"] and b["scenario"] != "healthy"]
    rep = [b["regret"] for b in blocks if not b["first"]]
    locked = sum(sum(c in b["optimal"] for c in b["choices"][50:]) < 25 for b in blocks)
    rows.append((v, per, np.mean([run_regret(bl) for bl in r.values()]), np.mean(first), np.mean(rep), locked, len(r),
                 len(blocks)))

against = os.path.basename(args.reference) if args.reference else "the simulated table's own best arms"
print(f"Mean regret % per schedule (6 seeds each), {os.path.basename(os.path.normpath(D))}, against {against}")
print(f"{'method':42s} " + " ".join(f"{s:>5s}" for s in SCHED) + f" {'mean':>6s} {'first':>6s} {'repeat':>6s} {'locked':>7s} runs")
for v, per, mu, fi, re, lo, n, nb in rows:
    cells = " ".join(f"{np.mean(per[s]):5.1f}" if per[s] else "    -" for s in SCHED)
    print(f"{LABEL.get(v, v):42s} {cells} {mu:6.1f} {fi:6.1f} {re:6.1f} {lo:4d}/{nb} {n}")
