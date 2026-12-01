"""Scenario schedule shared with the nodes.

The nodes derive their scenario from the ViewID generation:

    scenarios[((gen - 1) / span) % len(scenarios)]

The learning agent sees the same number as ``sequence_id``, so reading the same config JSON and applying the
same formula keeps both sides on the same scenario without extra messages.
"""

from __future__ import annotations

import json
from pathlib import Path

from learningagent.protocols import KNOWN_ACTIONS, LAN_ACTIONS, WAN_ACTIONS

try:
    from enum import StrEnum  # Python 3.11+
except ImportError:
    from strenum import StrEnum  # Python 3.10


class Scenario(StrEnum):
    Healthy = "healthy"
    ProposalDelay = "proposal_delay"
    NetworkDelay = "network_delay"
    NetworkDelayFCrash = "network_delay_f_crash"
    # Client-driven proposal throttling.
    Throttle = "throttle"


SCENARIOS = [s.value for s in Scenario]

# Scenario names as the config JSON spells them.
GO_SCENARIO_NAMES = {
    "Healthy": Scenario.Healthy,
    "ProposalDelay": Scenario.ProposalDelay,
    "NetworkDelay": Scenario.NetworkDelay,
    "NetworkDelayFCrash": Scenario.NetworkDelayFCrash,
    "Throttle": Scenario.Throttle,
}

# scenario_generations when the config leaves it out.
DEFAULT_SCENARIO_GENERATIONS = 100


def _read_config(config_path: Path) -> dict:
    try:
        return json.loads(config_path.read_text())
    except OSError as error:
        raise RuntimeError(f"cannot read experiment config {config_path}: {error}") from error
    except json.JSONDecodeError as error:
        raise RuntimeError(f"invalid JSON in experiment config {config_path}: {error}") from error


def load_scenario_schedule(config_path: str | Path) -> tuple[list[Scenario], int]:
    """Read the scenario list and span from the experiment config.

    Raises on anything unreadable or unrecognised so a mismatch with the nodes
    fails at startup instead of silently training against the wrong scenario.
    """
    config_path = Path(config_path)
    config = _read_config(config_path)

    names = config.get("scenarios") or []
    scenarios = []
    for name in names:
        if name not in GO_SCENARIO_NAMES:
            raise RuntimeError(
                f"unknown scenario {name!r} in {config_path}; "
                f"known scenarios: {', '.join(GO_SCENARIO_NAMES)}"
            )
        scenarios.append(GO_SCENARIO_NAMES[name])

    if not config.get("scenario_mode", False):

        return [scenarios[0] if scenarios else Scenario.Healthy], 1

    if not scenarios:
        raise RuntimeError(f"scenario_mode is enabled but scenarios is empty in {config_path}")

    span = int(config.get("scenario_generations", 0) or DEFAULT_SCENARIO_GENERATIONS)
    if span <= 0:
        raise RuntimeError(f"scenario_generations must be positive in {config_path}, got {span}")

    return scenarios, span


def scenario_for_sequence(sequence_id: int, scenarios: list[Scenario], span: int) -> Scenario:
    """Scenario for a sequence id (== the node's generation), starting at 1."""
    if sequence_id < 1:
        raise ValueError(f"sequence_id must be at least 1, got {sequence_id}")
    return scenarios[((sequence_id - 1) // span) % len(scenarios)]


# Learning-agent models, as learning_agent_model names them.
QUADRF_N7 = "quadrf_n7"
QUADRF_WAN = "quadrf_wan"
GP_N7 = "gp_n7"  # gp.GPTS
EPS_GP_N7 = "eps_gp_n7"  # gp.GPEpsGreedy
LINUCB_N7 = "linucb_n7"  # linear.LinearBandit
LINTS_N7 = "lints_n7"  # linear.LinearBandit
PPO_N7 = "ppo_n7"  # ppo.PPOAgent
GP_WAN = "gp_wan"  # gp.GPTSMultiObjective
KNOWN_MODELS = (QUADRF_N7, QUADRF_WAN, GP_N7, EPS_GP_N7, LINUCB_N7, LINTS_N7, PPO_N7, GP_WAN)
# The models that learn latency as well as throughput: they default
# to the WAN actions, and the nodes refuse to run them without latency_sample_every.
MULTI_OBJECTIVE_MODELS = (QUADRF_WAN, GP_WAN)
# The models that draw their Thompson samples from a bootstrap, so learning_agent_sampling applies.
QUADRF_MODELS = (QUADRF_N7, QUADRF_WAN)

# How QuadRF draws the bootstrap behind each Thompson sample (learning_agent_sampling): resample
# rows with replacement (the default), or keep every row with an Exp(1) weight.
SAMPLING_RESAMPLE = "resample"
SAMPLING_EXP_WEIGHTS = "exp_weights"

# The only value learning_agent_data may have; any other is rejected.
LIVE_DATA = "live"


def load_agent_model(config_path: str | Path) -> str:
    """Read learning_agent_model from the experiment config (default quadrf_n7).

    Raises on an unknown model, and on a learning_agent_data other than live, so the
    agent fails at startup like the nodes do.
    """
    config_path = Path(config_path)
    config = _read_config(config_path)

    model = config.get("learning_agent_model") or QUADRF_N7
    if model not in KNOWN_MODELS:
        raise RuntimeError(
            f"unknown learning_agent_model {model!r} in {config_path}; known: {', '.join(KNOWN_MODELS)}"
        )
    data = config.get("learning_agent_data")
    if data and data != LIVE_DATA:
        raise RuntimeError(
            f"learning_agent_data {data!r} in {config_path} is no longer supported: the agent learns "
            f"only from live data; remove the key"
        )
    return model


def load_agent_sampling(config_path: str | Path) -> str:
    """Read learning_agent_sampling (default resample); raises on an unknown value, as
    the nodes do."""
    config_path = Path(config_path)
    sampling = _read_config(config_path).get("learning_agent_sampling") or SAMPLING_RESAMPLE
    if sampling not in (SAMPLING_RESAMPLE, SAMPLING_EXP_WEIGHTS):
        raise RuntimeError(
            f"unknown learning_agent_sampling {sampling!r} in {config_path}; "
            f"known: {SAMPLING_RESAMPLE}, {SAMPLING_EXP_WEIGHTS}"
        )
    model = load_agent_model(config_path)
    if sampling != SAMPLING_RESAMPLE and model not in QUADRF_MODELS:
        raise RuntimeError(
            f"learning_agent_sampling {sampling!r} in {config_path} applies only to the quadrf models; "
            f"remove it for {model}"
        )
    return sampling


def load_agent_actions(config_path: str | Path) -> list[str]:
    """Read learning_agent_actions, the actions the agent may pick, in order, or the
    model's default list when absent. Same rules as the nodes:
    known names, no repeats, at least two, and the nodes' default_action among them
    (the first generation's previous action)."""
    config_path = Path(config_path)
    config = _read_config(config_path)

    actions = config.get("learning_agent_actions") or (
        WAN_ACTIONS if load_agent_model(config_path) in MULTI_OBJECTIVE_MODELS else LAN_ACTIONS
    )
    actions = list(actions)
    unknown = [a for a in actions if a not in KNOWN_ACTIONS]
    if unknown:
        raise RuntimeError(
            f"unknown learning_agent_actions {unknown} in {config_path}; known: {', '.join(sorted(KNOWN_ACTIONS))}"
        )
    if len(set(actions)) != len(actions):
        raise RuntimeError(f"learning_agent_actions {actions} in {config_path} lists an action twice")
    if len(actions) < 2:
        raise RuntimeError(f"learning_agent_actions in {config_path} needs at least 2 actions, got {actions}")
    # An unset default_action starts in FixedRoundRobin.
    default_action = config.get("default_action") or "FixedRoundRobin"
    # Only when the agent decides: an oracle run may start in an action the agent never picks.
    agent_decides = config.get("epoch_mode", False) and not config.get("oracle_mode", False)
    if agent_decides and default_action not in actions:
        raise RuntimeError(
            f"default_action {default_action!r} is not in learning_agent_actions {actions} in {config_path}"
        )
    return actions
