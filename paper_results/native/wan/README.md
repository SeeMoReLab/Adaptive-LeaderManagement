# WAN native baselines: throughput and per-site latency of every action under every condition

This folder reproduces the WAN rows of the conditions table in Section 2 (Table 1): the
committed throughput of each of the six WAN leader-management actions under each of the three
WAN conditions, and the mean latency the near-site and the far-site client observe.

## Contents

- `table.json`: the table. It is not in the archive: `figures/native_wan.py` writes it here (section
  3 of the repository's README does that for you).
- 18 run folders, one per (condition, action). Each is one run of the protocol on an emulated
  wide-area deployment: n = 7 replicas (f = 2) in two sites, five near (replicas 3–7) and two far
  (replicas 1, 2), 24 ms one way between them, with one client at each site. Each folder holds:
  - `config.json`: the run's configuration. The script reads `scenarios` (the condition, exactly
    one) and `default_action` (the action).
  - `hosts.json`: the deployment. Its `wan` block says which client is at which site.
  - `report.json`: both clients' cumulative committed requests, one row every 0.1 s.
  - `client1_report.json`, `client2_report.json`: one per client, one row every 0.1 s, with running
    totals since the client started: how many of its requests have committed (`latency_count`) and
    the sum of their latencies, from send to commit (`latency_sum_ms`).

The folder names are `<condition>_<action>` (e.g. `H_PTO-AW` for the latency-aware action), with the
paper's action names, and are the names of the configs in `experiment_configs/native_wan/` that
reproduce them. The script places each run by its own `config.json`, not by its name.

## Requirements

Python 3 with numpy.

## Running

```bash
python3 figures/native_wan.py                              # these runs: prints both tables, writes table.json here
python3 figures/native_wan.py results/native_wan_<date>    # your own native WAN batch
```

Options: `--start S` (window start, default 150 s), `--bin B` (bin width of the throughput sd,
default 60 s), `--alpha A` (tie tolerance, default 0.05), `--no-check`.

## What it computes

**One rule for every run:**
- **The window** runs from 150 s after the clients start to the end of the run. Every run lasts at
  least 30 minutes after that start.
- **Throughput:** the committed requests of both clients in the window divided by its length, from
  `report.json`. The ± is its standard deviation over 60 s bins of the same window, which shows
  how steady the run is within itself; it is not a run-to-run error bar.
- **Latency per site:** for each client, (latency sum at the end − at the window start) /
  (request count at the end − at the window start), from its own `client<i>_report.json`. That is
  the mean latency of the requests the client completed in the window. `hosts.json` says which
  client is near and which is far.
- **Optimal (`*`):** within 5% of the condition's best throughput, decided on the unrounded values.
  - Without faults (`H`) every action ties on throughput, so the near-site latency decides among
    the throughput ties.

**Check.** The script stops if a run lasts less than 30 minutes after the window start, unless
`--no-check`.

## Output and the paper

The script prints two tables, one row per condition and one column per action:
- throughput, `tx/s ± sd (share)`;
- mean latency, `near / far` in ms.

Optimal actions are marked `*` in both.

The rows are the conditions, by their short names: H (Healthy), ND (Network delay) and NDC (Delay
and crashes). The columns use the paper's action names:
- PTO-RR: progress timeout, round-robin;
- PER-RR: periodic, round-robin;
- PER-EL: periodic, election;
- THR-RR: throughput, round-robin;
- THR-EL: throughput, election;
- PTO-AW: progress timeout, latency-aware.

In Table 1's WAN rows:
- **WAN/H:** every action ties on throughput, so the row shows each action's **near-site
  latency** in ms, from the latency table's first number.
- **WAN/ND and WAN/NDC:** each action cell is the throughput **share**, rounded to the nearest
  percent.
- **Bold** marks the optimal actions (`*`).
- **"Best"** is the highest tx/s in the row.

The far-site latency, the ± and the absolute tx/s are not in the table, and are given here for
reference.
