"""Run one agent of the pilot-30 ablation through one schedule and score it.

Usage (from the repo root):
    PYTHONPATH=. OMP_NUM_THREADS=1 python3 agentsim/exploration/strategies.py <method> <schedule> <seed> <out.json> [table.json]
e.g.
    PYTHONPATH=. OMP_NUM_THREADS=1 python3 agentsim/exploration/strategies.py gp_n0.01 A 11 out.json agentsim/tables/pilots30_lan_n7.json

  method    an agent from ablation_agents.py, e.g. gp_n0.01, quadrf_today, linucb:0.5
  schedule  A-F, the order of the scenario blocks (below)
  seed      seeds both the agent and the simulated world; the ablation uses 11-16
  table     the table file, default agentsim/tables/pilots30_lan_n7.json; any table in its shape works
            ({"generations": {scenario: {arm: [[throughput, vc_rate, interval_ms], ...]}}}, as written by
            results/agentsim_run/make_table.py from a folder of pinned runs)

Requirements: pip install -r requirements.txt. The seeds fix every random draw, so a run is the same on
any hardware, but other package versions can change the forests' and GPs' floating point and so a
decision. The ablation results were produced with:
  Python 3.10.12, numpy 2.2.6, scipy 1.15.3, scikit-learn 1.7.2, threadpoolctl 3.8.0,
  grpcio 1.85.4, protobuf 7.36.2 (grpcio and protobuf only because learningagent.server imports them)

The table (config/pilots30_lan_n7) holds, for each of the 5 scenarios and 5 arms, 30 measured
generations of [throughput tx/s, vc_rate /s, proposal_interval ms]: what the nodes reported to the
agent in a run pinned to that arm.

Each generation of the simulated run:
  1. state  = [vc_rate, interval] of a random row of (scenario, the arm the agent ran last)
  2. the agent picks an arm from (state, last arm)
  3. reward = throughput of a random row of (scenario, picked arm), times (1 + 0.01 N(0, 1))
  4. the agent records (state, last arm, picked arm, reward) at once
The first "last arm" is FixedRoundRobin.

A schedule is 9 blocks of 100 generations, each block one scenario:
  A  PD ND NDF TH PD ND NDF TH H      D  NDF PD ND TH H NDF PD ND TH
  B  TH H NDF PD ND TH PD NDF ND      E  ND TH PD NDF H ND TH PD NDF
  C  TH H ND PD NDF TH PD ND NDF      F  H TH NDF ND PD TH NDF ND PD
(H Healthy, PD ProposalDelay, ND NetworkDelay, NDF NetworkDelayFCrash, TH Throttle)

Scoring, per block: regret = 1 - the block's mean reward / the best arm's table mean in that scenario.
The arms within 3% of the best mean are the block's optimal arms.

Output JSON: {method, table, schedule, seed, blocks: [{scenario, first, regret, choices, optimal}]},
one entry per block; first = the scenario's first block in the schedule, choices = the arm picked in
each of its 100 generations. run_grid.sh (next to this file) runs methods over every schedule and seed
11-16 into ablation_results/<table name>/; summarize.py gives each method's mean regret per schedule.
"""
import json
import os
import sys
import warnings

import numpy as np

from learningagent.protocols import LAN_ACTIONS, Action
from learningagent.scenario_sync import GO_SCENARIO_NAMES

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import world  # noqa: E402
from ablation_agents import make_agent  # noqa: E402

warnings.filterwarnings("ignore")  

P, N, F, T, H = world.PDELAY, world.NDELAY, world.NDFCRASH, world.THROTTLE, world.HEALTHY
SCHEDULES = {"A": [P, N, F, T, P, N, F, T, H], "B": [T, H, F, P, N, T, P, F, N], "C": [T, H, N, P, F, T, P, N, F],
             "D": [F, P, N, T, H, F, P, N, T], "E": [N, T, P, F, H, N, T, P, F], "F": [H, T, F, N, P, T, F, N, P]}
BLOCK = 100  # generations per block
DEFAULT_TABLE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tables", "pilots30_lan_n7.json")


def read_table(path):
    """A table file as {Scenario: {Action: [row, ...]}}, and its arms in the order the agents are built with
    (the live agent's action list first; the agents' random picks land on list positions)."""
    doc = json.load(open(path))
    table = {GO_SCENARIO_NAMES[s]: {Action(a): [tuple(r) for r in rows] for a, rows in arms.items()}
             for s, arms in doc["generations"].items()}
    present = {a for arms in table.values() for a in arms}
    order = [Action(a) for a in LAN_ACTIONS] + [a for a in Action if a.value not in LAN_ACTIONS]
    return table, [a for a in order if a in present]


method, schedule, seed, out = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
table_path = sys.argv[5] if len(sys.argv) > 5 else DEFAULT_TABLE
order = SCHEDULES[schedule]
table, actions = read_table(table_path)
arms = [a.value for a in actions]
agent = make_agent(method, arms, seed, order, table, world)

optimal = {s: world.optimal_actions(s, actions, table) for s in world.SCENARIOS}
best = {s: max(world.mean_throughput(s, a, table) for a in actions) for s in world.SCENARIOS}

rng = np.random.default_rng(seed + 1)  # the world's draws
blocks, seen, prev = [], set(), world.INIT_PROTOCOL.value
for step in range(len(order) * BLOCK):
    scen = order[step // BLOCK]
    if step % BLOCK == 0:
        blocks.append({"scenario": str(scen).split(".")[-1], "first": scen not in seen, "rewards": [], "choices": []})
        seen.add(scen)
    state = world.generate_state(scen, Action(prev), rng, table)
    action = agent.predict(state, prev)
    reward = world.generate_reward(Action(action), scen, rng, table)
    agent.record(state, prev, action, reward)
    blocks[-1]["rewards"].append(reward)
    blocks[-1]["choices"].append(action)
    prev = action

res = [{"scenario": b["scenario"], "first": b["first"], "regret": 100 * (1 - np.mean(b["rewards"]) / best[s]),
        "choices": b["choices"], "optimal": sorted(a.value for a in optimal[s])} for b, s in zip(blocks, order)]
with open(out, "w") as f:
    json.dump({"method": method, "table": os.path.basename(table_path), "schedule": schedule, "seed": seed, "blocks": res}, f)
