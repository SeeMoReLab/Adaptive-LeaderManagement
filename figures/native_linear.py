#!/usr/bin/env python3
"""The LAN table over the linear data plane: committed tx/s of every action under every condition,
n = 7.

  python3 figures/native_linear.py [DATA] [--out DIR]

DATA: paper_results/native/linear (the default, the paper's runs) or a batch of your own native
linear runs. Prints the table and writes table.json there (or into --out): the reference the
portability figure reads.
"""
import _native
import _throughput_table

_native.main(__doc__, "linear (n = 7)", "paper_results/native/linear", _throughput_table,
             lambda c: None if _native.mode(c) == "linear" and c["node_num"] == 7
             else f"data plane {_native.mode(c)}, n = {c['node_num']}")
