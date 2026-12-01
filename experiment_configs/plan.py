#!/usr/bin/env python3
"""Plan a run.sh batch: which configs, each one's hosts file cut from the cluster file, its
duration and its results folder. run.sh calls it; it starts nothing.

  plan.py full <experiment> --hosts <cluster.json> --plan <out.tsv>
  plan.py mini <BLOCK ...> [--gens N] --hosts <cluster.json> --plan <out.tsv>
  --duration S (either mode): cut every run to S seconds, for testing a cluster; such runs are too
  short for the figures.

The cluster file lists every machine (scripts/cluster/cloudlab_bootstrap.py or make_hosts.py).
For each config the hosts file takes, in the cluster file's order:
  - nodes 1..node_num: the cluster's nodes, then its clients after client 1 if more are needed;
  - client 1: the cluster's client 1, always (the machine the scripts treat as the client host);
  - client 2.. (client_num > 1): the next machines not already taken;
  - for a WAN experiment, the paper's 5+2 layout: nodes 1, 2 and client 2 far, 24 ms one way.
A batch needs as many machines as its largest config (node_num + client_num); a cluster file with
fewer is refused, and so is a batch whose configs do not all fit.

Duration per config: from the experiment folder's durations.json when it has one (the native
batches: their generation timer is set longer than the run on purpose, so the length is a choice,
35 min for the RoundRobin and Aware actions and 60 min for the Election ones, as the paper's runs).
Otherwise from the config: blocks x scenario_generations x epoch_timer_ms, plus 1 s per generation,
plus 10 min for startup and the final export. The 1 s is what a run without the epoch grid needs
(each generation then runs ~0.3-0.45 s past its timer: commit, decide, switch); a run on the grid
needs none, but gets it too, so one rule covers both and its run only ends a little later.

Writes the plan as TSV lines: hosts file, config, duration (s), results name (under results/).
"""
import argparse
import json
import os
import sys
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EC = os.path.join(REPO, "experiment_configs")
BLOCK = {"H": "Healthy", "PD": "ProposalDelay", "ND": "NetworkDelay", "NDC": "NetworkDelayFCrash", "TA": "Throttle"}
WAN_5_2 = {"far_nodes": [1, 2], "one_way_ms": 24}  # the paper's 5+2 layout
WAN_EXPERIMENTS = {"wan_adaptivity": WAN_5_2, "native_wan": WAN_5_2}
STARTUP_S, NO_GRID_SLACK_S = 600, 1.0


def fail(msg):
    print(f"Error: {msg}", file=sys.stderr)
    sys.exit(2)


def machines(cluster):
    """[(ip, ssh)] in the order roles are given out: client 1, then the nodes, then the other clients."""
    nodes = [cluster["nodes"][k] for k in sorted(cluster.get("nodes", {}), key=int)]
    clients = [cluster["clients"][k] for k in sorted(cluster.get("clients", {}), key=int)]
    if not clients:
        fail("the cluster file has no client: client 1 is the machine the clients run on")
    return clients[0], nodes + clients[1:]


def hosts_for(cluster, n, c, wan):
    """The hosts file for n nodes and c clients, cut from the cluster file."""
    client1, pool = machines(cluster)
    if n + c - 1 > len(pool):
        return None
    entry = lambda m: {"ip": m["ip"], "ssh": m.get("ssh") or m["ip"]}
    h = {"run_dir": cluster.get("run_dir", "pbft-run"),
         "nodes": {str(i + 1): entry(pool[i]) for i in range(n)},
         "clients": {"1": entry(client1), **{str(k + 2): entry(pool[n + k]) for k in range(c - 1)}}}
    if wan:
        far = wan["far_nodes"]
        sites = {"near": {"nodes": [i for i in range(1, n + 1) if i not in far], "clients": [1]},
                 "far": {"nodes": far}}
        if c >= 2:
            sites["far"]["clients"] = [2]
        h["wan"] = {"sites": sites, "one_way_ms": {"near-far": wan["one_way_ms"]}}
    return h


def duration(cfg):
    t = cfg["timer"]
    gens = len(cfg["scenarios"]) * cfg["scenario_generations"]
    run_s = gens * t["epoch_timer_ms"] / 1000
    slack = gens * NO_GRID_SLACK_S  # needed without the grid, harmless with it
    send_s = cfg["period"] * cfg["number_of_periods"] / (cfg["inject_speed"] / 0.024)  # client stops sending then
    return int(run_s + slack + STARTUP_S), run_s, send_s


def hm(s):
    return f"{int(s) // 3600} h {int(s) % 3600 // 60:02d} min"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["full", "mini"])
    ap.add_argument("what", nargs="+", help="full: the experiment folder; mini: the blocks")
    ap.add_argument("--hosts", required=True)
    ap.add_argument("--gens", type=int, default=100)
    ap.add_argument("--duration", type=int, help="test only: every run lasts this many seconds")
    ap.add_argument("--plan", required=True)
    a = ap.parse_args()

    cluster = json.load(open(a.hosts))
    stamp = time.strftime("%Y%m%d_%H%M%S")
    configs = []  # (config path, results name, wan layout)
    if a.mode == "full":
        if len(a.what) != 1:
            hint = (" For a mini run the mode is mini: experiment_configs/run.sh mini --hosts <cluster.json> "
                    "[--dry-run] BLOCK ...") if "mini" in a.what else ""
            fail(f"full takes one experiment folder, e.g. lan_adaptivity (given: {' '.join(a.what)})." + hint)
        exp = a.what[0].rstrip("/").split("/")[-1]
        d = os.path.join(EC, exp)
        names = sorted(f[:-5] for f in os.listdir(d) if f.endswith(".json") and f != "durations.json") if os.path.isdir(d) else []
        if exp == "mini" or not names:
            have = sorted(x for x in os.listdir(EC) if os.path.isdir(os.path.join(EC, x)) and x != "mini")
            fail(f"no experiment '{exp}'; choose one of: {', '.join(have)}")
        batch = f"{exp}_{stamp}"
        configs = [(os.path.join(d, f"{n}.json"), f"{batch}/{n}", WAN_EXPERIMENTS.get(exp)) for n in names]
        fixed = json.load(open(os.path.join(d, "durations.json"))) if os.path.exists(os.path.join(d, "durations.json")) else None
        if fixed is not None and sorted(fixed) != names:
            fail(f"{exp}/durations.json does not list exactly the folder's configs")
        title = f"{exp}: {len(names)} configs, run one after another"
    else:
        if a.gens < 1:
            fail("--gens must be at least 1")
        blocks = [b.upper() for b in a.what]
        bad = [b for b in blocks if b not in BLOCK]
        if bad:
            fail(f"unknown block {', '.join(bad)}; use {', '.join(BLOCK)}")
        cfg = json.load(open(os.path.join(EC, "lan_adaptivity", "Taj.json")))
        cfg["scenarios"] = [BLOCK[b] for b in blocks]
        cfg["scenario_generations"] = a.gens
        name = f"mini_Taj_{'-'.join(blocks)}_{stamp}"
        os.makedirs(os.path.join(EC, "mini"), exist_ok=True)  # holds only generated configs, so not in git
        path = os.path.join(EC, "mini", f"{name}.json")
        open(path, "w").write(json.dumps(cfg, indent=2))
        batch = name
        configs = [(path, name, None)]
        title = f"mini: Taj on the LAN, blocks {' '.join(blocks)} x {a.gens} generations"
        fixed = None

    # How many machines the batch needs: its largest config.
    _, pool = machines(cluster)
    have = 1 + len(pool)
    need = {p: json.load(open(p)) for p, _, _ in configs}
    largest = max(c["node_num"] + c.get("client_num", 1) for c in need.values())
    if largest > have:
        big = max(need.values(), key=lambda c: c["node_num"] + c.get("client_num", 1))
        fail(f"{title.split(':')[0]} needs {largest} machines (its largest config: {big['node_num']} nodes + "
             f"{big.get('client_num', 1)} client(s)); {a.hosts} has {have}")

    os.makedirs(os.path.join(REPO, ".cluster", "derived_hosts", batch), exist_ok=True)
    rows, total = [], 0
    print(title)
    print(f"  cluster:  {a.hosts} ({have} machines; this batch needs {largest})")
    if a.duration:
        print(f"  TEST: every run cut to {hm(a.duration)}, too short for the paper's figures")
    for path, rname, wan in configs:
        cfg = need[path]
        n, c = cfg["node_num"], cfg.get("client_num", 1)
        h = hosts_for(cluster, n, c, wan)
        dur, run_s, send_s = duration(cfg)
        if fixed is not None:  # the folder's durations.json: the length the paper's run had
            dur = run_s = fixed[os.path.basename(path)[:-5]]
        if a.duration:  # test only: the run is cut short
            dur = run_s = a.duration
        if run_s + STARTUP_S > send_s:
            fail(f"{os.path.relpath(path, REPO)} lasts {run_s / 3600:.1f} h; its client sends for {send_s / 3600:.0f} h")
        hp = os.path.join(REPO, ".cluster", "derived_hosts", batch, os.path.basename(path))
        json.dump(h, open(hp, "w"), indent=2)
        total += dur
        roles = (f"nodes {h['nodes']['1']['ssh']}..{h['nodes'][str(n)]['ssh']}, client {h['clients']['1']['ssh']}"
                 + "".join(f", client{k} {h['clients'][k]['ssh']}" for k in sorted(h["clients"], key=int)[1:])
                 + (", WAN 5+2 (nodes 1, 2 and client 2 far, 24 ms)" if wan else ""))
        print(f"  {os.path.relpath(path, REPO):<44} {hm(dur):>13}  {n} nodes + {c} client(s): {roles}")
        print(f"  {'':<44} {'':>13}  results/{rname}/")
        rows.append("\t".join([hp, os.path.relpath(path, REPO), str(dur), rname]))
    print(f"  total:    {hm(total)}")
    open(a.plan, "w").write("\n".join(rows) + "\n")


if __name__ == "__main__":
    main()
