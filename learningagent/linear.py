"""LinUCB and LinTS ("linucb_n7", "lints_n7"): a ridge-regression reward model per action over
[1, scaled log vc_rate, scaled log interval, previous action]; UCB bonus or posterior draw; seeded and single-threaded."""

from __future__ import annotations

import logging
import math

import numpy as np
from numpy.typing import NDArray
from threadpoolctl import threadpool_limits

from learningagent.protocols import LAN_ACTIONS, LearningData

LOGGER = logging.getLogger(__name__)

LINUCB = "linucb"
LINTS = "lints"
LINUCB_ALPHA = 0.5
LINTS_V = 0.1
MIN_REWARD_SD = 1000.0


def checked_state(state: NDArray[np.float64]) -> NDArray[np.float64]:
    state = np.asarray(state, dtype=np.float64)
    if state.ndim != 1 or len(state) < 2:
        raise ValueError(f"state must be one-dimensional with at least 2 entries, got shape {state.shape}")
    return state


def linear_features(state: NDArray[np.float64], prev_protocol: str, actions: list[str]) -> NDArray[np.float64]:
    vc, interval = float(state[0]), float(state[1])
    return np.array(
        [(math.log10(max(vc, 0.0) + 0.01) + 1) / 0.5, (math.log10(max(interval, 1.0)) - 1) / 0.5]
        + [1.0 if prev_protocol == a else 0.0 for a in actions]
    )


class RewardNorm:

    def __init__(self) -> None:
        self.ys: list[float] = []

    def add(self, reward: float) -> None:
        self.ys.append(float(reward))

    @property
    def mu(self) -> float:
        return float(np.mean(self.ys)) if self.ys else 0.0

    @property
    def sd(self) -> float:
        return max(float(np.std(self.ys)) if len(self.ys) > 1 else 0.0, MIN_REWARD_SD)


class LinearBandit:

    def __init__(self, actions: list[str] = LAN_ACTIONS, kind: str = LINTS, param: float | None = None,
                 seed: int | None = None) -> None:
        if kind not in (LINUCB, LINTS):
            raise ValueError(f"kind must be {LINUCB!r} or {LINTS!r}, got {kind!r}")
        param = (LINUCB_ALPHA if kind == LINUCB else LINTS_V) if param is None else float(param)
        if param < 0:
            raise ValueError(f"{kind} parameter must be non-negative, got {param}")
        self.actions = list(actions)
        self.kind, self.param = kind, param
        self.rng = np.random.default_rng(seed)
        self.norm = RewardNorm()
        self.X: dict[str, list[NDArray[np.float64]]] = {a: [] for a in self.actions}
        self.r: dict[str, list[float]] = {a: [] for a in self.actions}

    def x(self, state: NDArray[np.float64], prev_protocol: str) -> NDArray[np.float64]:
        return np.concatenate([[1.0], linear_features(state, prev_protocol, self.actions)])

    def record_state_action_reward(self, data: LearningData, prev_protocol: str) -> None:
        action = data.current_protocol
        self.X[action].append(self.x(checked_state(data.state), prev_protocol))
        self.r[action].append(float(data.throughput))
        self.norm.add(data.throughput)

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str:
        x = self.x(checked_state(state), prev_protocol)
        mu, sd = self.norm.mu, self.norm.sd
        scores: dict[str, float] = {}
        with threadpool_limits(limits=1):
            for a in self.actions:
                X = np.array(self.X[a]).reshape(-1, len(x))
                y = (np.array(self.r[a]) - mu) / sd
                Ainv = np.linalg.inv(np.eye(len(x)) + X.T @ X)
                theta = Ainv @ (X.T @ y) if len(y) else np.zeros(len(x))
                if self.kind == LINUCB:
                    scores[a] = float(theta @ x + self.param * math.sqrt(max(float(x @ Ainv @ x), 0.0)))
                else:
                    scores[a] = float(self.rng.multivariate_normal(theta, self.param ** 2 * Ainv) @ x)
        best = max(scores.values())
        tied = [a for a, v in scores.items() if v == best]
        choice = tied[self.rng.integers(len(tied))]
        LOGGER.info(
            "prev %s: choice=%s %s_%s=%s",
            prev_protocol,
            choice,
            self.kind,
            "scores" if self.kind == LINUCB else "samples",
            {a: round(v, 3) for a, v in scores.items()},
        )
        return choice
