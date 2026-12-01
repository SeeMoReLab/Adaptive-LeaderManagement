# Taj: the paper's runs

These are the runs behind every table and figure of the paper's evaluation. The code that turns them
into the tables and figures is in the repository, in `figures/`. To reproduce them, unpack this
archive at the root of the repository, so that this folder is `paper_results/`, and follow section
3 of the repository's `README.md`. Section 2 there says which folder gives which table and figure.

Each run folder is named after the config that produced it, in the repository's
`experiment_configs/<folder>/`. For example, `poisoning/median-no-lies/` comes from
`experiment_configs/poisoning/median-no-lies.json`.

## What a run folder holds

Each run folder is trimmed to the files its script reads:

- **`config.json`** (native and pilot runs): the run's configuration, as it ran.
- **`report.json`**: the client's cumulative committed requests, one row every 0.1 s. The two-client
  WAN runs also have `client<i>_report.json` and `client<i>_latencyreport.json` per client.
- **`hosts.json`** (WAN natives): which client is at which site.
- **`node_4.log`** (adaptive and pilot runs): replica 4's log, cut to the lines the script reads:
  - the scenario switches;
  - `lan_adaptivity` also keeps the per-generation `EPOCH STATS` lines;
  - `live_learners` and `pilot_agentsim` keep only those.
- **`node_<i>.log`** (`scalability`): every replica's log, cut to the switch-timing lines.
- **`netem_schedule_node4.log`**: the time zone of the node logs.

`figures/trim_logs.py <experiment> <folder>` makes these cuts. Applied to the full logs, it gives
these files byte for byte. The cut only saves space: every script reads full logs too, with the same
result.

The two `README.md` files in `native/lan/` and `native/wan/` describe how the native tables are
computed.
