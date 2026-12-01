#!/usr/bin/env python3
"""Section 2's WAN rows: committed tx/s and per-site latency of every action under every condition,
on the emulated 5+2 WAN (n = 7, two clients).

  python3 figures/native_wan.py [DATA] [--out DIR]

DATA: paper_results/native/wan (the default, the paper's runs) or a batch of your own native WAN
runs. Each run folder needs its hosts.json (the run's wan block: which client is at which site);
run.sh and stop.sh save it. Prints the table and writes table.json there (or into --out).
"""
import _native
import _wan_table

_native.main(__doc__, "WAN (5+2)", "paper_results/native/wan", _wan_table,
             lambda c: None if c["node_num"] == 7 and c.get("client_num", 1) == 2
             else f"n = {c['node_num']}, {c.get('client_num', 1)} client(s)")
