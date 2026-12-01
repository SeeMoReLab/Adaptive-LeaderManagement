# Taj

**Paper artifact:** the release [`vl2027`](https://github.com/MHamzaKhawaja/pbft/releases/tag/vl2027)
holds the tagged code and our results (`taj-results.tar.gz`).

## 1. What Taj is

This repository is the artifact of the paper *Who Leads Next, and When? Adaptive Leader Management in
BFT Data Management Systems*.

Distributed data management systems in untrusted environments order transactions with Byzantine
fault-tolerant (BFT) consensus protocols. Most of these protocols are leader-based, so their
performance depends on two decisions: when to replace the leader, and which replica leads next. No
fixed combination of the two performs best across fault conditions and deployments.

Taj adapts both decisions at run time:

- **Leader management apart from replication.** Taj separates leader management from replication
  behind a narrow interface, so it runs unchanged on different replication protocols.
- **A learning agent on each replica.** Each replica runs a learning agent, a contextual multi-armed
  bandit, that chooses the next combination from measurements the replicas agree on.
- **No central coordinator.** Correct replicas therefore choose the same combination, even when
  Byzantine replicas report false measurements, and switching never compromises safety.

## 2. Claims, experiments and figures

Each table and figure of the paper, the experiments behind it, and the script that draws it. The
experiments are folders of `experiment_configs/`, and the scripts are in `figures/`.

| Paper | What it shows | Experiments | Script | Machines | Run time |
|---|---|---|---|---|---|
| §2, Table 1 | no fixed combination is best in every condition, LAN and WAN | `native_lan`, `native_wan` | `share_table.py` | 8, 9 | 18 h 45 min, 13 h |
| §7.2, Table 2 | the learners compared, in simulation and live | `pilot_agentsim`, `live_learners` | `pilot_agentsim.sh`, `live_learners.py` | 8 | 18 h 45 min, 230 h |
| §7.3, Figure 3 | Taj against every fixed combination on the LAN: cumulative transactions, and convergence to each condition's best | `lan_adaptivity` | `lan_adaptivity.py` | 8 | 113 h 45 min |
| §7.4, Figure 4 | the same on the emulated WAN: throughput against latency (`wan_scatter.pdf`), and the latency CDF (`wan_latency_cdf_merged.pdf`) | `wan_adaptivity` | `wan_adaptivity.py` | 9 | 89 h |
| §7.5, Figure 5 | Taj on another replication protocol (the linear data plane) | `portability`, `native_linear` | `portability.py` | 8 | 19 h 10 min, 18 h 45 min |
| §7.6, Figure 6 | Taj when Byzantine replicas report false measurements | `poisoning` | `poisoning.py` | 8 | 95 h 50 min |
| §7.7, Figure 7 | Taj at n = 7, 10 and 13 | `scalability`, `native_scale` | `scalability.py` | 14 | 36 h 56 min, 15 h |
| §7.7, Table 3 | the time of each step of a switch | `scalability` | `switch_timing.py` | 14 | the same batch |

The adaptive figures compare Taj with fixed combinations measured alone, in the native experiments:
`native_linear` for Figure 5, `native_scale` for Figure 7 at n = 10 and 13, and `native_lan` for
Figure 3, Table 2 and Figure 7 at n = 7.

Every row can be checked in two ways:

- **From our data, in minutes:** sections 3 and 4 rebuild every table and figure from our runs.
- **By rerunning the experiments:** sections 5 and 6 cover running them on a cluster. The run times
  are wall clock for one batch.

## 3. Reproducing every figure from our data

<!-- TODO: the release vl2027 on MHamzaKhawaja/pbft (here and at the top of this file) is a test; the
repository is still private. Before submission: the final release, and the download checked signed out. -->
Our runs are attached to the release `vl2027` as `taj-results.tar.gz`. The archive
holds the data only: a 625 MB download, 4.1 GB unpacked. The scripts that turn it into the paper's
tables and figures are in this repository, in `figures/`. Any machine with Python 3 works: no
cluster is needed.

From the root of this repository, download the archive and check it:

```bash
curl -L -o taj-results.tar.gz https://github.com/MHamzaKhawaja/pbft/releases/download/vl2027/taj-results.tar.gz
echo "eba605da9d6d940b37b35eab54cbf50d1b50bb79e9aa5ad12ecb1399ca663ba2  taj-results.tar.gz" | sha256sum -c   # TODO: redo if the archive is rebuilt
```

The second command should print `taj-results.tar.gz: OK`. Then one command does the rest:

```bash
figures/unpack_and_reproduce.sh
```

It runs three steps:

1. **The data:** it unpacks `taj-results.tar.gz` into `paper_results/`. `--archive FILE` takes it
   from elsewhere.
2. **The packages:** it installs `figures/requirements.txt`, the exact versions the paper's figures
   were made with, into `.venv/`. Where Python cannot make a venv (Ubuntu without `python3-venv`), it
   installs them for the current user instead.
3. **Every table and figure:** it runs `figures/reproduce_all.sh`. That builds the native tables
   from the native runs, and from them the motivation table of Section 2, then draws every figure of
   the evaluation against those tables.

Each script's printed numbers are compared with the ones recorded in `figures/expected/`. The last
line should read:

```
Every table and figure reproduced: all 12 outputs match.
```

Any output that differs is named, and the script exits with status 1. The tables, figures and
printed numbers are written next to the runs, in each folder of `paper_results/`; the runs
themselves are only read. Running it again rebuilds the same files.

Which folder gives which table and figure is in section 2. What a run folder holds, and how its
logs were trimmed, is in [`paper_results/README.md`](paper_results/README.md). The same scripts draw your own runs too
(section 6).

## 4. The simulated ablation

The simulated comparison of the 13 learners runs on the pilot runs in our data, in
`paper_results/pilot_agentsim/`. It needs section 3 first: the archive unpacked, the packages
installed, and the native LAN table that `reproduce_all.sh` built in `paper_results/native/lan/`.
Like section 3, it uses the packages in `.venv/` when there is one.

```bash
figures/pilot_agentsim.sh
```

It runs three steps:

1. **The pilot table.** From each of the 25 pilot runs (one per condition and action), generations
   3–32 become rows of [throughput, view-change rate, proposal interval]. This is the table the
   simulated world draws its states and rewards from.
2. **The ablation.** 13 methods × 6 schedules (A–F) × 6 seeds (11–16): 468 simulated runs, one per CPU at a
   time (`-j N` to use fewer). All of them take about 1–2 CPU hours. Results already in the output folder are skipped, so
   an interrupted run resumes when you run the same command again.
3. **The regret table.** It gives each method's mean regret per schedule, against the best rate of
   each condition in the native LAN table. It is printed and saved as `summary.txt`.

The output goes next to the pilot runs, in `paper_results/pilot_agentsim/`: the pilot table
`pilots30_lan_n7.json`, `ablation/` with the 468 result files, and `summary.txt`. `--out DIR` writes it
elsewhere. To start over instead of resuming, delete `paper_results/pilot_agentsim/ablation/`.

The seeds fix every random draw, so with the package versions of `figures/requirements.txt` the
result files should be the same as ours. Other numpy, scipy or scikit-learn versions can change a
decision.

## 5. Running experiments yourself: setup

### The cluster

Everything runs on one [CloudLab](https://www.cloudlab.us) experiment, or on a cluster of your own
("Another cluster", below). On CloudLab, any profile works, as long as:

- **Every machine is on one experiment LAN.**
- **There are enough machines for the batches you want to run:**

  | Machines | Enough for |
  |---|---|
  | 8 | the LAN experiments and the mini run: 7 nodes and 1 client |
  | 9 | the WAN experiments: 7 nodes and 2 clients, on the emulated 5+2 WAN |
  | 14 | scalability: up to 13 nodes and 1 client |

- **Use xl170 machines, all of one type.** The paper's runs and the protocol's timers come from
  xl170. Another single type also runs every experiment, but with different absolute numbers. Mixed
  types run too, with a warning.
- **Use a stock Ubuntu image.** The paper's runs used Ubuntu 22.04.

The simplest is CloudLab's default `small-lan` profile. It puts every machine on one LAN; set the
number of machines and the hardware type (xl170) in its parameters, with an Ubuntu image (the
paper's runs used 22.04), and use physical machines, not virtual ones.

You log in to one machine of the experiment, any one, and you run everything from it. That machine
becomes client 1, and every other machine becomes a node. To log in, from the experiment's page in
the CloudLab portal:

- **ssh, recommended:** the List View gives every machine's ssh command. It works once your public
  key is under "Manage SSH Keys" in the portal. Add the key before you create the experiment,
  and CloudLab installs it on every machine.
- **A shell in the browser:** in the Topology View, clicking a machine opens a terminal on it. It is
  meant for short tasks; batches run detached, so it is enough to start one.

No ssh agent forwarding is needed.

### Setup, once per cluster

On that machine:

```bash
git clone <repository URL> pbft && cd pbft        # TODO: the code release
scripts/cluster/cloudlab_bootstrap.py -o hosts.cluster.json
scripts/cluster/setup.sh hosts.cluster.json
python3 -m pip install --user -r figures/requirements.txt
```

1. **`cloudlab_bootstrap.py`** writes the cluster file `hosts.cluster.json` from the experiment's
   manifest (`geni-get manifest`). Client 1 is this machine, and every other machine is a node in
   order of its LAN address. The script prints the mapping and which batches the cluster is big
   enough for. It also gives this machine passwordless ssh to every host, through CloudLab's
   per-experiment root key. Run it again at any time: it rewrites the file.
2. **`setup.sh`** prepares every host: it installs Go (on this machine, to build the binary), the
   tools the harness uses (tmux, rsync, pip, tc, ping), the netem kernel modules and the learning
   agent's Python packages. It also sets the `performance` CPU governor and measures the RTT
   between hosts. A host it cannot set up fails the script. **Run it again after any reboot**,
   because its settings do not persist.
3. **`figures/requirements.txt`** pins the exact package versions the paper's figures and the
   simulated ablation were made with. After a batch, this machine draws the figures with them.

### Another cluster

The harness runs on any Linux cluster. Only `cloudlab_bootstrap.py` is specific to CloudLab. It does
two things that you do by hand elsewhere:

1. **The cluster file:** it takes the machines and their addresses from CloudLab's list of the
   experiment's machines. Elsewhere, `make_hosts.py` writes the file from the addresses you give it.
2. **ssh from client 1 to every machine:** it creates a key on client 1 and adds the public key on
   every machine, logging in as root with a key CloudLab places on all of them. Elsewhere,
   `ssh-keygen` and `ssh-copy-id` do the same, with the access you already have to each machine.

After that, everything is the same.

The cluster needs:

- **One network:** the same machine counts as above, on one LAN, each with a fixed IP the others can
  reach.
- **The software:** Linux with bash, `python3` and `pip`. `setup.sh` installs the rest with `apt-get`
  where it exists. Without `apt-get`, it names what to install.
- **Passwordless `sudo -n` on every host,** for netem, the CPU governor and the TCP settings.
- **netem in the kernel** (`sch_prio`, `sch_netem`, `cls_flower`), which some VMs and containers do
  not allow. Without it, the network-delay scenarios cannot run.
- **Synced clocks** (NTP) on every host.

On the machine that will be client 1:

```bash
git clone <repository URL> pbft && cd pbft        # TODO: the code release
ssh-keygen -t ed25519 -N '' -f ~/.ssh/id_ed25519   # if it has no key yet
for h in <every other machine> <this machine>; do ssh-copy-id -i ~/.ssh/id_ed25519.pub "$h"; done
scripts/cluster/make_hosts.py --nodes <ip>,<ip>,... --clients <this machine's ip> -o hosts.cluster.json
scripts/cluster/setup.sh hosts.cluster.json
python3 -m pip install --user -r figures/requirements.txt
```

- **ssh:** this machine needs passwordless ssh, as the same user, to every host, itself included.
- **`make_hosts.py`:** list every other machine after `--nodes`, in the order you want them
  numbered. As with the bootstrap, each batch then takes the nodes it needs from the front.
  `--node-ssh` and `--client-ssh` give names for ssh if the IPs are not how you reach the hosts.
- **No CPU frequency control** (common on VMs): put `ALLOW_NO_GOVERNOR=1` in front of `setup.sh` and
  of the batch commands.

The paper's results were measured on xl170 machines, so on other hardware the end-to-end results
may vary.

## 6. Running batches and drawing their figures

See [`experiment_configs/README.md`](experiment_configs/README.md): start with a mini run, which takes
about half an hour and draws its own figure, then the full batches.

## 7. Repository map

**The system (Go)**

| Path | What it is |
|---|---|
| `main.go` | one binary for replicas and clients |
| `controller/` | starts a replica or a client |
| `node/` | the replica: PBFT, view changes, triggers and policies, the coordination plane, generations and switching |
| `client/` | the client: sends SmallBank transactions, measures throughput and latency |
| `core/` | shared types: actions, views, scenarios, messages |
| `config/` | config parsing and validation |
| `execution/` | the SmallBank state machine |
| `crypto/`, `vr/` | signatures, and the verifiable random function the election policy draws from |
| `transportpb/`, `proto/`, `learningagentpb/` | the gRPC messages between replicas, and between a replica and its learning agent |
| `network/`, `logger/`, `utils/` | small helpers |
| `setup_crypto/` | generates the replicas' and clients' keys |

**The learning agent and the simulator (Python)**

| Path | What it is |
|---|---|
| `learningagent/` | the learning agent each replica runs: the GP (Taj) and the other models of Table 2 |
| `requirements.txt` | the agent's Python packages, installed on every host by `setup.sh` |
| `agentsim/` | the simulated learner comparison (section 4), with our 468 results in `exploration/ablation_results/` |

**Experiments and figures**

| Path | What it is |
|---|---|
| `experiment_configs/` | every batch's configs, and `run.sh` to run them (section 6) |
| `scripts/cluster/` | the cluster harness: `cloudlab_bootstrap.py`, `make_hosts.py`, `setup.sh`, `start.sh`, `stop.sh` (section 5) |
| `scripts/` | helpers the harness uses: the network-delay emulation, the CPU check, merging two clients' reports |
| `export_client_report.sh`, `print_all_latency_summaries.sh` | run on every host at the end of a run, to export its results |
| `figures/` | every script that draws a table or figure, `reproduce_all.sh`, the expected outputs and `requirements.txt` (sections 3 and 4) |
| `paper_results/` | where our data unpacks (section 3) |
