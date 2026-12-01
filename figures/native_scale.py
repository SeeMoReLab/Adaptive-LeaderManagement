#!/usr/bin/env python3
"""The native tables at n = 10 and n = 13 (ProposalDelay, NetworkDelayFCrash), all-to-all: one
table per n, from the same script as the LAN table.

  python3 figures/native_scale.py [DATA] [--out DIR]

DATA: paper_results/native/scale (the default, the paper's runs, in n10/ and n13/) or a batch of
your own native scale runs (any layout: runs are sorted by their config's node_num). Prints both
tables and writes n10/table.json and n13/table.json there (or into --out): the references the
scalability figure reads.
"""
import _native
import _throughput_table

_native.main(__doc__, "scale (all-to-all, n > 7)", "paper_results/native/scale", _throughput_table,
             lambda c: None if _native.mode(c) == "all_to_all" and c["node_num"] > 7
             else f"data plane {_native.mode(c)}, n = {c['node_num']}", group_by_n=True)
