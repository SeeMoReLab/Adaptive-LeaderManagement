"""Shared by native_lan.py, native_linear.py, native_scale.py and native_wan.py: find a folder's
native runs, check they are the kind the script is for, and build each table with the table script
(_throughput_table.py for LAN, linear and scale; _wan_table.py for WAN).

A folder of runs is either the paper's (paper_results/native/<kind>) or a run.sh batch
(results/native_<kind>_<date>); run folders are the subfolders holding a report.json, one level
down (or two, for paper_results/native/scale's n10/ and n13/).
"""
import argparse
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent


def run_folders(data):
    found = sorted(p.parent for p in data.glob("*/report.json")) + sorted(p.parent for p in data.glob("*/*/report.json"))
    if not found:
        sys.exit(f"{data} holds no run folders (subfolders with a report.json); give the folder of native runs, "
                 f"e.g. paper_results/native/lan or results/native_lan_<date>")
    return found


def main(doc, kind, default, table_module, expect, group_by_n=False):
    """expect(config) -> None, or why this run does not belong in this table."""
    ap = argparse.ArgumentParser(description=doc, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("data", nargs="?", type=Path, default=REPO / default,
                    help=f"the folder of native runs (default: {default}, the paper's runs)")
    ap.add_argument("--out", type=Path, help="where to write table.json (default: the data folder)")
    ap.add_argument("--start", default="150", help="window start, s after client start (default 150)")
    ap.add_argument("--bin", default="60", help="bin width for the sd, s (default 60)")
    ap.add_argument("--alpha", default="0.05", help="tie tolerance for the optimal mark (default 0.05)")
    ap.add_argument("--no-check", action="store_true", help="report runs shorter than 30 min after the window start anyway")
    a = ap.parse_args()
    data = a.data.resolve()
    out = (a.out or data).resolve()
    runs = run_folders(data)
    groups = {}
    for r in runs:
        if not (r / "config.json").exists():
            sys.exit(f"{r} has no config.json, so it is not a native run; give the folder of native runs, "
                     f"e.g. paper_results/native/lan or results/native_lan_<date>")
        cfg = json.loads((r / "config.json").read_text())
        why = expect(cfg)
        if why:
            sys.exit(f"{r}: not a {kind} native run ({why})")
        groups.setdefault(cfg["node_num"] if group_by_n else None, []).append(r)
    for n, rs in sorted(groups.items(), key=lambda kv: kv[0] or 0):
        dest = out / f"n{n}" / "table.json" if group_by_n else out / "table.json"
        dest.parent.mkdir(parents=True, exist_ok=True)
        if group_by_n:
            print(f"== n = {n}: {len(rs)} runs")  # the two tables have the same rows and columns
        sys.argv = [table_module.__file__, *map(str, rs), "--out", str(dest), "--start", a.start,
                    "--bin", a.bin, "--alpha", a.alpha] + (["--no-check"] if a.no_check else [])
        table_module.main()
        if group_by_n:
            print()


def mode(cfg):
    return (cfg.get("data_plane") or {}).get("mode", "all_to_all")
