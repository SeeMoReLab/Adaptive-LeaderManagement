#!/usr/bin/env python3
"""Cut a batch's node logs down to the lines its figure scripts read, in place. Only to save space
(the paper's shipped runs are cut this way): every figure script reads full logs just as well,
with the same result.

  python3 figures/trim_logs.py <experiment> <folder of runs>
  python3 figures/trim_logs.py lan_adaptivity results/lan_adaptivity_<date>

What each experiment keeps, in every run folder of <folder>:
  lan_adaptivity                      node_4.log: "scenario switch gen=" (block edges) and
                                      "EPOCH STATS" (each generation's action)
  live_learners                       node_4.log: "EPOCH STATS" (each generation's scenario and
                                      throughput)
  pilot_agentsim                      node_4.log: "EPOCH STATS" (each generation's throughput,
                                      VC rate and proposal interval, for the pilot table)
  wan_adaptivity, poisoning,          node_4.log: "scenario switch gen=" (block edges)
  portability
  scalability                         every node_<i>.log: the block edges, and the lines
                                      switch_timing.py times a generation switch by: "EPOCH REPORT
                                      gen=", "CP COMMIT gen=", "received learning-agent decision for
                                      generation", and a view install ("Received and accepted new view
                                      message for view", "Became leader for new view")
  native_lan, native_linear,          nothing: the table scripts read no log
  native_scale, native_wan

A line is kept if it contains one of the strings (as grep -a -F). Running it again on a cut log
changes nothing. Other files are left as they are.
"""
import argparse
import os
import sys
from pathlib import Path

SWITCH = b"scenario switch gen="
KEEP = {  # experiment: (log files in each run folder, strings a kept line contains)
    "lan_adaptivity": ("node_4.log", (SWITCH, b"EPOCH STATS")),
    "live_learners": ("node_4.log", (b"EPOCH STATS",)),
    "pilot_agentsim": ("node_4.log", (b"EPOCH STATS",)),
    "wan_adaptivity": ("node_4.log", (SWITCH,)),
    "poisoning": ("node_4.log", (SWITCH,)),
    "portability": ("node_4.log", (SWITCH,)),
    "scalability": ("node_*.log", (SWITCH, b"EPOCH REPORT gen=", b"CP COMMIT gen=",
                                   b"received learning-agent decision for generation",
                                   b"Received and accepted new view message for view",
                                   b"Became leader for new view")),
}
NATIVE = ("native_lan", "native_linear", "native_scale", "native_wan")


def trim(path, keep):
    tmp = path.with_name(path.name + ".tmp")
    before = path.stat().st_size
    with open(path, "rb") as src, open(tmp, "wb") as dst:
        for line in src:
            if any(k in line for k in keep):
                dst.write(line if line.endswith(b"\n") else line + b"\n")  # as grep prints it
    os.replace(tmp, path)
    return before, path.stat().st_size


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("experiment", choices=sorted(KEEP) + list(NATIVE))
    ap.add_argument("folder", type=Path, help="the folder of runs, e.g. results/lan_adaptivity_<date>")
    a = ap.parse_args()
    if a.experiment in NATIVE:
        print(f"{a.experiment}: nothing to cut; the native table scripts read no log")
        return
    pattern, keep = KEEP[a.experiment]
    runs = sorted(p.parent for p in a.folder.glob(f"*/{pattern}")) or \
        ([a.folder] if list(a.folder.glob(pattern)) else [])
    if not runs:
        sys.exit(f"{a.folder} has no run folders with {pattern}; give the folder of runs, "
                 f"e.g. results/{a.experiment}_<date>")
    total_before = total_after = 0
    for run in sorted(set(runs)):
        for log in sorted(run.glob(pattern)):
            b, s = trim(log, keep)
            total_before += b
            total_after += s
            print(f"{log}: {b:,} -> {s:,} bytes")
    print(f"{a.experiment}: {total_before / 1e6:,.2f} MB -> {total_after / 1e6:,.2f} MB")


if __name__ == "__main__":
    main()
