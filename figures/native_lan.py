#!/usr/bin/env python3
"""Section 2's LAN rows: committed tx/s of every action under every condition, n = 7, all-to-all.

  python3 figures/native_lan.py [DATA] [--out DIR]

DATA: paper_results/native/lan (the default, the paper's runs) or a batch of your own native LAN
runs. Prints the table and writes table.json there (or into --out): the reference the LAN
adaptivity and scalability (n = 7) figures read.
"""
import _native
import _throughput_table

_native.main(__doc__, "LAN (all-to-all, n = 7)", "paper_results/native/lan", _throughput_table,
             lambda c: None if _native.mode(c) == "all_to_all" and c["node_num"] == 7
             else f"data plane {_native.mode(c)}, n = {c['node_num']}")
