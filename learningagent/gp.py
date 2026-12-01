"""GP Thompson sampling agents: GPTS ("gp_n7", one GP per action over log vc_rate, log interval and the
previous action), GPEpsGreedy ("eps_gp_n7", epsilon-greedy on the posterior mean) and GPTSMultiObjective
("gp_wan", throughput within delta of the best, then lowest log10 latency); seeded and single-threaded."""

from __future__ import annotations

import logging
import math

import numpy as np
from numpy.typing import NDArray
from threadpoolctl import threadpool_limits

from learningagent.protocols import LAN_ACTIONS, LearningData

LOGGER = logging.getLogger(__name__)

GP_NOISE = 0.01
MIN_PRIOR_SD = 1000.0
JITTER = 1e-10


def gp_posterior(Z: NDArray[np.float64], y: NDArray[np.float64], z: NDArray[np.float64], noise: float) -> tuple[float, float]:
    d = ((Z[:, None, :] - Z[None, :, :]) ** 2).sum(-1)
    K = np.exp(-d / 2) + (noise + JITTER) * np.eye(len(y))
    k = np.exp(-((Z - z) ** 2).sum(-1) / 2)
    L = np.linalg.cholesky(K)
    alpha = np.linalg.solve(L.T, np.linalg.solve(L, y))
    v = np.linalg.solve(L, k)
    return float(k @ alpha), math.sqrt(max(1.0 - float(v @ v), 1e-12))


class GPTS:
    def __init__(self, actions: list[str] = LAN_ACTIONS, seed: int | None = None, noise: float = GP_NOISE) -> None:
        if noise <= 0:
            raise ValueError(f"noise must be positive, got {noise}")
        self.actions = list(actions)
        self.noise = noise
        self.rng = np.random.default_rng(seed)
        self.Z: dict[str, list[NDArray[np.float64]]] = {a: [] for a in self.actions}
        self.y: dict[str, list[float]] = {a: [] for a in self.actions}
        self.all_y: list[float] = []

    def features(self, state: NDArray[np.float64], prev_protocol: str) -> NDArray[np.float64]:
        vc, interval = float(state[0]), float(state[1])
        return np.array(
            [math.log10(max(vc, 0.0) + 0.01) / 0.25, math.log10(max(interval, 1.0)) / 0.1]
            + [1.0 if prev_protocol == a else 0.0 for a in self.actions]
        )

    def record_state_action_reward(self, data: LearningData, prev_protocol: str) -> None:
        action = data.current_protocol
        self.Z[action].append(self.features(np.asarray(data.state, dtype=np.float64), prev_protocol))
        self.y[action].append(float(data.throughput))
        self.all_y.append(float(data.throughput))

    def posterior(self, action: str, z: NDArray[np.float64], mu: float, sd: float) -> tuple[float, float]:
        mean, std = gp_posterior(np.array(self.Z[action]), (np.array(self.y[action]) - mu) / sd, z, self.noise)
        return mu + sd * mean, sd * std

    def prior(self) -> tuple[float, float]:
        mu = float(np.mean(self.all_y)) if self.all_y else 0.0
        sd = max(float(np.std(self.all_y)) if len(self.all_y) > 1 else 0.0, MIN_PRIOR_SD)
        return mu, sd

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str:
        state = np.asarray(state, dtype=np.float64)
        if state.ndim != 1 or len(state) < 2:
            raise ValueError(f"state must be one-dimensional with at least 2 entries, got shape {state.shape}")
        z = self.features(state, prev_protocol)
        mu, sd = self.prior()
        samples: dict[str, float] = {}
        with threadpool_limits(limits=1):
            for a in self.actions:
                if not self.y[a]:
                    samples[a] = mu + sd * float(self.rng.standard_normal())
                    continue
                mean, std = self.posterior(a, z, mu, sd)
                samples[a] = mean + std * float(self.rng.standard_normal())
        best = max(samples.values())
        tied = [a for a, r in samples.items() if r == best]
        choice = tied[self.rng.integers(len(tied))]
        LOGGER.info(
            "prev %s: choice=%s gp_samples=%s",
            prev_protocol,
            choice,
            {a: round(r, 1) for a, r in samples.items()},
        )
        return choice


EPS_GP_EPSILON = 0.1


class GPEpsGreedy(GPTS):

    def __init__(self, actions: list[str] = LAN_ACTIONS, seed: int | None = None,
                 epsilon: float = EPS_GP_EPSILON, noise: float = GP_NOISE) -> None:
        super().__init__(actions, seed=seed, noise=noise)
        if not 0.0 <= epsilon <= 1.0:
            raise ValueError(f"epsilon must be in [0, 1], got {epsilon}")
        self.epsilon = epsilon

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str:
        state = np.asarray(state, dtype=np.float64)
        if state.ndim != 1 or len(state) < 2:
            raise ValueError(f"state must be one-dimensional with at least 2 entries, got shape {state.shape}")
        z = self.features(state, prev_protocol)
        mu, sd = self.prior()
        with threadpool_limits(limits=1):
            means = {a: self.posterior(a, z, mu, sd)[0] if self.y[a] else mu for a in self.actions}
        explore = bool(self.rng.random() < self.epsilon)
        if explore:
            choice = self.actions[self.rng.integers(len(self.actions))]
        else:
            best = max(means.values())
            tied = [a for a, m in means.items() if m == best]
            choice = tied[self.rng.integers(len(tied))]
        LOGGER.info(
            "prev %s: choice=%s explore=%s gp_means=%s",
            prev_protocol,
            choice,
            explore,
            {a: round(m, 1) for a, m in means.items()},
        )
        return choice


MIN_LOG_LATENCY_SD = 0.3


class GPTSMultiObjective(GPTS):

    def __init__(self, actions: list[str], delta: float = 0.05, seed: int | None = None, noise: float = GP_NOISE,
                 latency_cap_ms: float | None = None, min_log_latency_sd: float = 0.3,
                 latency_noise: float | None = None) -> None:
        super().__init__(actions, seed=seed, noise=noise)
        if not 0.0 <= delta < 1.0:
            raise ValueError(f"delta must be in [0, 1), got {delta}")
        self.delta = delta
        self.latency_cap_ms, self.min_log_latency_sd = latency_cap_ms, min_log_latency_sd
        self.latency_noise = noise if latency_noise is None else latency_noise
        self.lat: dict[str, list[float]] = {a: [] for a in self.actions}
        self.all_lat: list[float] = []

    def record_state_action_reward(self, data: LearningData, prev_protocol: str) -> None:
        if data.latency is None:
            raise ValueError(f"GPTSMultiObjective needs a latency; sequence {data.sequence_id} has none")
        super().record_state_action_reward(data, prev_protocol)
        lat = float(data.latency) if self.latency_cap_ms is None else min(float(data.latency), self.latency_cap_ms)
        ll = math.log10(max(lat, 0.01))
        self.lat[data.current_protocol].append(ll)
        self.all_lat.append(ll)

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str:
        state = np.asarray(state, dtype=np.float64)
        if state.ndim != 1 or len(state) < 2:
            raise ValueError(f"state must be one-dimensional with at least 2 entries, got shape {state.shape}")
        z = self.features(state, prev_protocol)
        mu_t = float(np.mean(self.all_y)) if self.all_y else 0.0
        sd_t = max(float(np.std(self.all_y)) if len(self.all_y) > 1 else 0.0, MIN_PRIOR_SD)
        mu_l = float(np.mean(self.all_lat)) if self.all_lat else 1.0
        sd_l = max(float(np.std(self.all_lat)) if len(self.all_lat) > 1 else 0.0, self.min_log_latency_sd)
        draws: dict[str, tuple[float, float]] = {}
        with threadpool_limits(limits=1):
            for a in self.actions:
                if not self.y[a]:
                    t = mu_t + sd_t * float(self.rng.standard_normal())
                    l = mu_l + sd_l * float(self.rng.standard_normal())
                else:
                    Z = np.array(self.Z[a])
                    m, s = gp_posterior(Z, (np.array(self.y[a]) - mu_t) / sd_t, z, self.noise)
                    t = mu_t + sd_t * (m + s * float(self.rng.standard_normal()))
                    m, s = gp_posterior(Z, (np.array(self.lat[a]) - mu_l) / sd_l, z, self.latency_noise)
                    l = mu_l + sd_l * (m + s * float(self.rng.standard_normal()))
                draws[a] = (t, l)
        best_t = max(t for t, _ in draws.values())
        feasible = {a: l for a, (t, l) in draws.items() if t >= (1 - self.delta) * best_t}
        lowest = min(feasible.values())
        tied = [a for a, l in feasible.items() if l == lowest]
        choice = tied[self.rng.integers(len(tied))]
        LOGGER.info("prev %s: choice=%s gp_draws=%s", prev_protocol, choice,
                    {a: (round(t, 1), round(10 ** l, 1)) for a, (t, l) in draws.items()})
        return choice
