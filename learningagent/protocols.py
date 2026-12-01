"""Action names and the records the models learn from, shared by the server and the models.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
from numpy.typing import NDArray

try:
    from enum import StrEnum  # Python 3.11+
except ImportError:
    from strenum import StrEnum  # Python 3.10


class Action(StrEnum):
    # Every action the nodes know, spelled as they spell it (a node refuses an unknown name).
    FixedRoundRobin = "FixedRoundRobin"
    PeriodicRoundRobin = "PeriodicRoundRobin"
    PeriodicElection = "PeriodicElection"
    PerformanceElection = "PerformanceElection"
    PerformanceRoundRobin = "PerformanceRoundRobin"
    FixedAware = "FixedAware"
    FixedElection = "FixedElection"  # in no default list


KNOWN_ACTIONS = frozenset(a.value for a in Action)


LAN_ACTIONS = [
    Action.PeriodicRoundRobin.value,
    Action.PeriodicElection.value,
    Action.PerformanceRoundRobin.value,
    Action.PerformanceElection.value,
    Action.FixedRoundRobin.value,
]
WAN_ACTIONS = [
    Action.FixedRoundRobin.value,
    Action.FixedAware.value,
    Action.PeriodicRoundRobin.value,
    Action.PeriodicElection.value,
    Action.PerformanceRoundRobin.value,
    Action.PerformanceElection.value,
]


@dataclass(frozen=True, slots=True)
class LearningData:
    """One generation's experience for a model: the state the decision was made
    in, the action that then ran, and what it got. QuadRF learns from throughput
    only; QuadRFMultiObjective also needs latency (ms, lower is better) and refuses
    a record without it."""

    sequence_id: int
    current_protocol: str  # the action that ran, as the node spells it
    throughput: float  # tx/s, higher is better
    state: NDArray[np.float64]  # 1d array
    latency: float | None = None


@dataclass(frozen=True, slots=True)
class NodeEpochData:
    """What a node sends the agent for one generation (one SendLearningData call):
    the medians measured while current_protocol ran. A LearningData record is built
    from it one generation later (server.LiveStep).

    
    """

    sequence_id: int
    current_protocol: str  # the action that ran in this generation
    throughput: float  # tx/s; the node sends it under the "reward" key
    state: NDArray[np.float64]  # over server.LEARNING_DATA_STATE_KEYS
    reports: int = -1
    latency: float | None = None
