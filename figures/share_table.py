#!/usr/bin/env python3
"""Share-of-the-best table for the native baselines (Section 2's matrix table).

Reads the native tables (Rule A: 150 s to the end of each run):
  paper_results/native/lan/table.json   LAN rows, from figures/native_lan.py
  paper_results/native/wan/table.json   WAN rows, from figures/native_wan.py
Each has {scenario: {action: {"tps": committed tx/s, ...}}}; the WAN one also has
"latency_ms": {"near": ms, "far": ms} per action.

For every condition it prints each action's throughput as a share of the condition's best, and
marks an action optimal (*) if its share is at least 100 * (1 - alpha) %. The decision uses the
unrounded shares; the printed shares are rounded to the nearest percent. On WAN/H, where every
action ties on throughput, the row gives the near-site client's mean latency instead,
and the optimal action is the lowest latency among the throughput ties.

  python3 share_table.py                 # plain table
  python3 share_table.py --latex         # also the LaTeX rows of the table* body (\\opt / \\nopt)
  python3 share_table.py --alpha 0.05    # the tie tolerance (default 0.05, the alpha of Section 6)

Not from data: the "Fault" text and the "Decided by" column are fixed below (from Section 2's
tables and paragraphs). To refresh the numbers, rerun figures/native_lan.py and figures/native_wan.py
(figures/reproduce_all.sh does), then rerun this script.

Usage:
  python3 figures/share_table.py [--latex] [--lan TABLE] [--wan TABLE]
TABLE: a table.json, or a folder holding one (from figures/native_lan.py / native_wan.py).
"""
import argparse
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ARMS = [("PTO-RR", r"\TORR"), ("PER-RR", r"\PERRR"), ("PER-EL", r"\PERE"), ("THR-RR", r"\THRRR"),
        ("THR-EL", r"\THRE"), ("PTO-AW", r"\TOAW")]
ROWS = [  # (deployment, scenario key in the artifact tables, condition, fault text, decided by)
    ("LAN", "Healthy", "H", "no fault", "--"),
    ("LAN", "ProposalDelay", "PD", r"$\{1,2\}$ one proposal per 100\,ms", "trigger"),
    ("LAN", "NetworkDelay", "ND", r"$+170$\,ms on every message", "trigger"),
    ("LAN", "NetworkDelayFCrash", "NDC", r"$+170$\,ms, $\{3,5\}$ crashed", "both"),
    ("LAN", "Throttle", "TA", r"adversary throttles $f$ leaders", "both"),
    ("WAN", "Healthy", "H", r"no fault (near-site latency, ms)", "both"),
    ("WAN", "NetworkDelay", "ND", r"$+170$\,ms on every message", "trigger"),
    ("WAN", "NetworkDelayFCrash", "NDC", r"$+170$\,ms, $\{3,5\}$ crashed", "both"),
]
REPO = HERE.parent
TABLES = {  # the native tables (Rule A: 150 s to the end of each run); --lan / --wan replace them
    "LAN": REPO / "paper_results" / "native" / "lan" / "table.json",  # figures/native_lan.py
    "WAN": REPO / "paper_results" / "native" / "wan" / "table.json",  # figures/native_wan.py
}
NEAR = "near"  # WAN latency key: the near site's client (native_wan.py names sites from hosts.json)
SHORT = {"FixedRoundRobin": "PTO-RR", "PeriodicRoundRobin": "PER-RR", "PeriodicElection": "PER-EL",
         "PerformanceRoundRobin": "THR-RR", "PerformanceElection": "THR-EL", "FixedAware": "PTO-AW"}


def load(path):
    """An artifact table, with arms keyed by their short names."""
    return {s: {SHORT.get(a, a): v for a, v in row.items()} for s, row in json.load(open(path)).items()}


def row_cells(dep, scen, cells, alpha):
    """[(arm, text, optimal)] for one condition, plus the best throughput."""
    best = max(v["tps"] for v in cells.values())
    tied = {a for a, v in cells.items() if v["tps"] >= (1 - alpha) * best}
    latency_row = dep == "WAN" and scen == "Healthy"
    if latency_row:  # throughput ties everywhere: lowest near-site latency among the ties
        lat = {a: cells[a]["latency_ms"][NEAR] for a in tied}
        opt = {min(lat, key=lat.get)}
    else:
        opt = tied
    out = []
    for arm, _ in ARMS:
        if arm not in cells:
            out.append((arm, None, False))
            continue
        v = cells[arm]
        text = f"{v['latency_ms'][NEAR]:.1f}" if latency_row else f"{100 * v['tps'] / best:.0f}"
        out.append((arm, text, arm in opt))
    return out, best, tied


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--alpha", type=float, default=0.05, help="tie tolerance (default 0.05)")
    ap.add_argument("--latex", action="store_true", help="also print the LaTeX rows")
    ap.add_argument("--lan", type=Path, help="the LAN table: a table.json or a folder holding one "
                    "(default: paper_results/native/lan/table.json)")
    ap.add_argument("--wan", type=Path, help="the WAN table: a table.json or a folder holding one "
                    "(default: paper_results/native/wan/table.json)")
    args = ap.parse_args()
    for dep, p in (("LAN", args.lan), ("WAN", args.wan)):
        if p is not None:
            TABLES[dep] = p / "table.json" if p.is_dir() else p
    tables = {dep: load(p) for dep, p in TABLES.items() if p.exists()}
    for dep, p in TABLES.items():
        if dep not in tables:
            print(f"missing {p}: its rows are skipped")

    print(f"Share of the best throughput (%); * = optimal (within {100 * args.alpha:g}% of the best). "
          f"WAN/H: near-site latency (ms).")
    print(f"{'condition':<10}" + "".join(f"{a:>8}" for a, _ in ARMS) + f"{'best tx/s':>11}  ties (unrounded shares)")
    latex, gaps_tie, gaps_non = [], [], []
    for dep, scen, cond, fault, decided in ROWS:
        if dep not in tables or scen not in tables[dep]:
            continue
        cells = tables[dep][scen]
        out, best, tied = row_cells(dep, scen, cells, args.alpha)
        shares = {a: 100 * cells[a]["tps"] / best for a in cells}
        gaps_tie += [100 - shares[a] for a in tied]
        gaps_non += [100 - s for a, s in shares.items() if a not in tied]
        print(f"{dep + '/' + cond:<10}" + "".join(f"{(t + ('*' if o else '')) if t else '--':>8}" for _, t, o in out)
              + f"{best:>11,.0f}  " + ", ".join(f"{a} {shares[a]:.1f}" for a in sorted(tied, key=lambda a: -shares[a])))
        tex = "".join(" & " + (("\\opt{" if o else "\\nopt{") + t + "}" if t else "--") for _, t, o in out)
        name = rf"\textbf{{\cond{{{dep}}}{{{cond}}}}}" + (r"$^\dagger$" if dep == "WAN" and scen == "Healthy" else "")
        best_tex = f"{best:,.0f}".replace(",", "{,}")  # 8{,}134: only the number, not the fault text
        latex.append(f"    {name} & {fault}\n     {tex} & {best_tex} & {decided} \\\\")
    if gaps_tie and gaps_non:
        print(f"\nwidest tie: {max(gaps_tie):.1f}% below the best; closest non-tie: {min(gaps_non):.1f}% below. "
              f"Any alpha in [{max(gaps_tie):.1f}%, {min(gaps_non):.1f}%] gives the same optimal sets.")
    if args.latex:
        print("\n% LaTeX rows (paste between the group headers of the table* body)")
        print("\n".join(latex))


if __name__ == "__main__":
    main()
