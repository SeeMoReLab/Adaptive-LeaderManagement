# Running the paper's experiments

This folder has one sub-folder per experiment. Each holds the exact configs behind the paper's runs,
named as in the paper's figures and tables (`lan_adaptivity/Taj.json`, `lan_adaptivity/PTO-RR.json`, …).
The native batches and the pilots also have a `durations.json`, which gives each run's fixed length.
`run.sh` runs a batch on your cluster and draws its figures.

Before you start, set up the cluster as in section 5 of the [main README](../README.md). You need
the cluster file `hosts.cluster.json`. Every command below is run from the repository root, on the
machine you set up from.

## Start with a mini run

A mini run is a short Taj run on the scenario blocks you choose. It tests the whole path in about half
an hour: build, start, the scenario faults, the agent switching actions, collecting the logs and
drawing the figure.

```bash
experiment_configs/run.sh mini --hosts hosts.cluster.json --gens 10 PD ND
```

- **Blocks:**
  - `H`: no fault;
  - `PD`: proposal delay;
  - `ND`: network delay;
  - `NDC`: network delay with f crashed nodes;
  - `TA`: targeted attack.

  List one or more blocks, in the order they should run. The config is `lan_adaptivity/Taj.json` with
  only its blocks and their length changed.
- **`--gens N`:** generations per block. Each generation takes 75 s. The default and the paper's
  value is 100, so a block takes about 2 h. With `--gens 10`, two blocks take about 35 min. That is
  enough to see the system run and switch, but too few generations for the agent to settle.
- **The result** goes to `results/mini_Taj_PD-ND_<date>/`. It has every host's logs and
  `mini_tput.pdf`/`.png`: the throughput over time, with the block edges marked.

To see Taj converge, run one block as long as the paper's, 100 generations (about 2 h 15 min):

```bash
experiment_configs/run.sh mini --hosts hosts.cluster.json ND
```

This is the first ND visit of the paper's LAN sequence. Taj explores the actions at first, then
settles on a PER action, the optimal ones under ND, and the throughput climbs to their level.

The cluster needs 8 machines.

## The full batches

```bash
experiment_configs/run.sh full --hosts hosts.cluster.json --dry-run lan_adaptivity   # the plan only
experiment_configs/run.sh full --hosts hosts.cluster.json lan_adaptivity
```

`full` runs every config of one experiment, one after another. Each run goes to
`results/<experiment>_<date>/<config name>/`, the same layout as `paper_results/<experiment>/`.
`--dry-run` prints the plan and starts nothing: every config, which machines it runs on, how long it
runs, where its results go and the total time. `run.sh` refuses a batch the cluster is too small for.

| Experiment | What it runs | Runs | Machines | Time |
|---|---|---|---|---|
| `native_lan` | each action pinned, in each LAN scenario: the native LAN table | 25 | 8 | 18 h 45 min |
| `native_linear` | the same on the linear data plane | 25 | 8 | 18 h 45 min |
| `native_scale` | the same at n = 10 and 13, in PD and NDC | 20 | 14 | 15 h |
| `native_wan` | each action pinned, in each scenario of the emulated 5+2 WAN | 18 | 9 | 13 h |
| `lan_adaptivity` | Taj and each action pinned, over the LAN scenario sequence | 6 | 8 | 113 h 45 min |
| `wan_adaptivity` | the same on the 5+2 WAN | 7 | 9 | 89 h |
| `portability` | Taj on the linear data plane | 1 | 8 | 19 h 10 min |
| `scalability` | Taj at n = 7, 10 and 13 | 3 | 14 | 36 h 56 min |
| `poisoning` | Taj with lying reporters, median and mean aggregation | 5 | 8 | 95 h 50 min |
| `live_learners` | six learning models, on sequences A and D | 12 | 8 | 230 h |
| `pilot_agentsim` | each action pinned, in each LAN scenario: the simulated ablation's input | 25 | 8 | 18 h 45 min, then 1–2 CPU hours |

The times are wall clock, from `--dry-run`: each run's generations × the epoch timer, plus 1 s per
generation and 10 min for startup and collecting the logs (the native and pilot runs have fixed
lengths, from `durations.json`). Reserve the cluster for at least that long. On a cluster
with more machines, every batch runs on the first machines it needs, with the same roles.

### What the native batches are for

A native batch runs each action alone, pinned, in each scenario. Its table, `table.json`, gives each
action's throughput there and marks the best actions. The other figures use the tables as follows:

- **The motivation table (Section 2):** each action's throughput as a share of the best, from the LAN
  and WAN tables (`figures/share_table.py`, below).
- **LAN adaptivity:** panel (b), the convergence panel, counts the Taj generations whose action is
  outside the block's optimal set. The optimal actions over each block come from the LAN table too.
- **Portability:** the dashed reference lines in each block are the five linear-plane actions'
  levels. The gap printed above each block is Taj's mean against the best of them.
- **Scalability:** the same reference lines and gap, per panel, from the LAN table at n = 7 and the
  scale tables at n = 10 and 13.
- **Live learners and the simulated ablation:** each block's regret is measured against the best
  rate in the LAN table for that block's scenario.

The WAN table is used only by the motivation table. That table needs both the LAN and the WAN table,
so no batch hook draws it. Draw it once both exist:

```bash
python3 figures/share_table.py --lan results/native_lan_<date> --wan results/native_wan_<date>
```

### Watching and stopping a batch

- **It runs detached:** closing the terminal does not stop it. The launch prints its pid.
- **Progress:** `tail -f cluster_run.out`.
- **Stopping:** `kill <pid>` stops the run in progress, saves its results, and ends the batch. No
  figures are drawn then.
- **One batch at a time:** a second launch is refused while a batch runs.
- **Quick test:** `--duration D` cuts every run to D (`600`, `10m`, `1h30m`). Use it to check that a
  batch starts and collects on your cluster, e.g. `--duration 5m lan_adaptivity`. The figures are
  still attempted, but the runs are too short to mean anything, and some scripts may fail on them.

## Figures of a batch

When the last run of a `full` batch is done, `run.sh` draws the batch's figures and tables into
`results/<experiment>_<date>/`. It uses the same `figures/` scripts that `figures/reproduce_all.sh`
runs on the paper's data. Each script's printed numbers are saved next to its figures as
`<script>.out.txt`, and also appear in `cluster_run.out`. Compare them with the paper's, in
`figures/expected/<script>.txt`.

| Experiment | Scripts | Native table it compares against |
|---|---|---|
| `native_lan`, `native_linear`, `native_scale`, `native_wan` | `native_<kind>.py`: writes the batch's `table.json` (`native_scale`: `n10/` and `n13/`) | none |
| `lan_adaptivity` | `lan_adaptivity.py` | LAN |
| `wan_adaptivity` | `wan_adaptivity.py` | none |
| `portability` | `portability.py` | linear |
| `scalability` | `scalability.py`, `switch_timing.py` | LAN, scale |
| `poisoning` | `poisoning.py` | none |
| `live_learners` | `live_learners.py`: each learner's regret | LAN |
| `pilot_agentsim` | `pilot_agentsim.sh`: the pilot table, the simulated ablation and its regret table | LAN |

### Which native table

The adaptive figures measure Taj against the best pinned action of each scenario, taken from a native
table. A batch needs only the table its figures use, not the other batches: `lan_adaptivity`, for
example, runs and draws its figure on its own. There are two choices:

- **Ours (the default).** These are the tables in `paper_results/native/lan`, `linear` and `scale`,
  built from our native runs. Section 3 of the main README builds them all there, so after it no
  option is needed. Without section 3, but with our data unpacked into `paper_results/`, build only
  the one you need, in a few seconds:

  ```bash
  python3 figures/native_lan.py        # paper_results/native/lan/table.json
  python3 figures/native_linear.py     # paper_results/native/linear/table.json, for portability
  python3 figures/native_scale.py      # paper_results/native/scale/n10, n13, for scalability
  ```
- **Yours.** Run the native batch first: its own figures write `table.json` into its folder. Then pass
  that folder:

  ```bash
  experiment_configs/run.sh full --hosts hosts.cluster.json --native-lan results/native_lan_<date> lan_adaptivity
  ```

  `--native-linear` and `--native-scale` work the same way, for portability and scalability. On
  hardware other than xl170, your own tables are the fair reference, since both sides then ran on
  the same machines.

If a table the batch needs is missing, `run.sh` warns at launch. The runs still go ahead, but their
figures are skipped.

### Drawing by hand

Each script takes a batch folder, so you can draw a batch again, for example against another table:

```bash
python3 figures/lan_adaptivity.py results/lan_adaptivity_<date> --table results/native_lan_<date>/table.json
python3 figures/native_lan.py results/native_lan_<date>
figures/pilot_agentsim.sh results/pilot_agentsim_<date>
```

`python3 figures/<script>.py --help` lists each script's options.

### Names in the configs and the outputs

The figures and printed tables use the paper's names. The configs and the logs use the internal ones:

| Paper | In the configs and logs |
|---|---|
| PTO-RR | `FixedRoundRobin` |
| PER-RR | `PeriodicRoundRobin` |
| PER-EL | `PeriodicElection` |
| THR-RR | `PerformanceRoundRobin` |
| THR-EL | `PerformanceElection` |
| PTO-AW | `FixedAware` |
| TA (scenario) | `Throttle` |
| Taj | learning model `gp_n7` (`gp_wan` on the WAN) |

The learners are named differently in two places. `live_learners.py` uses its run folders' names:
`gp_ts` is Taj, `forest_ts` is the random forest with Thompson sampling, `gp_eps` is ε-greedy on the
GP's mean, `lints` is LinTS, `linucb` is LinUCB and `ppo` is PPO. `pilot_agentsim.sh` prints Taj as
"GP-TS (gp_n7)" and the forest as "Random Forest - TS".
