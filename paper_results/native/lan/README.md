# LAN native baselines: throughput of every action under every condition

This folder reproduces the LAN rows of the conditions table in Section 2 (Table 1): the
committed throughput of each of the five LAN leader-management actions under each of the five
LAN conditions, as a share of the condition's best, with the optimal actions marked.

## Contents

- `table.json`: the table. It is not in the archive: `figures/native_lan.py` writes it here (section
  3 of the repository's README does that for you).
- 25 run folders, one per (condition, action). Each is one run of the protocol: n = 7 replicas
  (f = 2) on a LAN, one action, one condition applied from startup. Each folder holds:
  - `config.json`: the run's configuration. The script reads `scenarios` (the condition, exactly
    one) and `default_action` (the action).
  - `report.json`: the client's cumulative committed requests, one row every 0.1 s.

The folder names are `<condition>_<action>` (e.g. `PD_THR-RR`), with the paper's action names, and are
the names of the configs in `experiment_configs/native_lan/` that reproduce them. The script places each run by
its own `config.json`, not by its name.

## Requirements

Python 3 with numpy.

## Running

```bash
python3 figures/native_lan.py                              # these runs: prints the table, writes table.json here
python3 figures/native_lan.py results/native_lan_<date>    # your own native LAN batch
```

`figures/native_linear.py` (`native/linear/`) and `figures/native_scale.py` (`native/scale/`, one
table per n) compute the same table for the linear and n = 10/13 runs.

Options:
- `--start S`: the window start, in seconds after the client starts (default 150).
- `--bin B`: the bin width of the standard deviation (default 60 s).
- `--alpha A`: the tie tolerance (default 0.05).
- `--no-check`: report runs even if they fail the length check.

## What it computes

**One rule for every run:**
- **The window** runs from 150 s after the client starts to the end of the run. Every run lasts
  at least 30 minutes after that start.
- **Throughput** is the committed requests in the window divided by its length, from
  `report.json`.
- **The ±** is the standard deviation of the throughput over 60 s bins of the same window. It
  shows how steady the run is within itself; it is not a run-to-run error bar.
- **Share** is each action's throughput divided by the condition's best.
- **Optimal (`*`)** means within 5% of the condition's best, decided on the unrounded values.

**Check.** The script stops if a run lasts less than 30 minutes after the window start, unless
`--no-check`.

## Output and the paper

The printed table has one row per condition and one column per action. Each cell is
`tx/s ± sd (share)`, with `*` for optimal.

The rows are the conditions, by their short names: H (Healthy), PD (Proposal delay), ND (Network
delay), NDC (Delay and crashes) and TA (Targeted attack). The columns use the paper's action names:
- PTO-RR: progress timeout, round-robin;
- PER-RR: periodic, round-robin;
- PER-EL: periodic, election;
- THR-RR: throughput, round-robin;
- THR-EL: throughput, election.

In Table 1's LAN rows:
- each action cell is the **share**, rounded to the nearest percent;
- a bold cell is an optimal action (`*`);
- the "Best" column is the highest tx/s in the row.

The `±` and the absolute tx/s of the other actions are not in the table, and are given here for
reference.
