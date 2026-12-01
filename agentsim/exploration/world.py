"""The ablation's simulated world: state and reward drawn from a pilot table, and the scoring rule."""
import numpy as np

from learningagent.protocols import Action
from learningagent.scenario_sync import Scenario

HEALTHY = Scenario.Healthy
PDELAY = Scenario.ProposalDelay
NDELAY = Scenario.NetworkDelay
NDFCRASH = Scenario.NetworkDelayFCrash
THROTTLE = Scenario.Throttle
SCENARIOS = [HEALTHY, PDELAY, NDELAY, NDFCRASH, THROTTLE]

INIT_PROTOCOL = Action.FixedRoundRobin
OPTIMAL_TOLERANCE = 0.03  # an arm within 3% of the best mean is optimal
THROUGHPUT_NOISE = 0.01


def mean_throughput(scenario, action, table):
    return float(np.mean([row[0] for row in table[scenario][action]]))


def optimal_actions(scenario, actions, table):
    means = {a: mean_throughput(scenario, a, table) for a in actions}
    best = max(means.values())
    return {a for a, t in means.items() if t >= (1 - OPTIMAL_TOLERANCE) * best}


def generate_state(scenario, prev_action, rng, table):
    """[vc_rate, interval_ms] of a random row of (scenario, previous arm)."""
    rows = table[scenario][prev_action]
    _, vc_rate, interval = rows[rng.integers(len(rows))]
    return np.asarray([vc_rate, interval], dtype=np.float64)


def generate_reward(action, scenario, rng, table):
    """Throughput of a random row of (scenario, picked arm), times (1 + 0.01 N(0, 1))."""
    rows = table[scenario][action]
    throughput = rows[rng.integers(len(rows))][0]
    return max(0.0, throughput * (1.0 + THROUGHPUT_NOISE * rng.standard_normal()))
