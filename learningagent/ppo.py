"""PPO ("ppo_n7"): actor-critic policy gradient (32 tanh units each, Adam, PPO-clip, GAE) over the linear
features; each record rewards the previous predict; seeded and single-threaded."""

from __future__ import annotations

import logging
import math

import numpy as np
from numpy.typing import NDArray
from threadpoolctl import threadpool_limits

from learningagent.linear import RewardNorm, checked_state, linear_features
from learningagent.protocols import LAN_ACTIONS, LearningData

LOGGER = logging.getLogger(__name__)

PPO_LR = 0.003
HIDDEN = 32


class MLP:

    def __init__(self, n_in: int, n_hidden: int, n_out: int, rng: np.random.Generator, scale: float = 0.5) -> None:
        self.p = {"W1": rng.standard_normal((n_hidden, n_in)) * scale / math.sqrt(n_in), "b1": np.zeros(n_hidden),
                  "W2": rng.standard_normal((n_out, n_hidden)) * 0.01, "b2": np.zeros(n_out)}
        self.m = {k: np.zeros_like(v) for k, v in self.p.items()}
        self.v = {k: np.zeros_like(v) for k, v in self.p.items()}
        self.t = 0

    def forward(self, X: NDArray[np.float64]) -> tuple[NDArray[np.float64], NDArray[np.float64]]:
        H = np.tanh(X @ self.p["W1"].T + self.p["b1"])
        return H, H @ self.p["W2"].T + self.p["b2"]

    def step(self, X: NDArray[np.float64], H: NDArray[np.float64], dOut: NDArray[np.float64], lr: float) -> None:
        g = {"W2": dOut.T @ H, "b2": dOut.sum(0)}
        dH = (dOut @ self.p["W2"]) * (1 - H ** 2)
        g["W1"], g["b1"] = dH.T @ X, dH.sum(0)
        self.t += 1
        for k in self.p:
            self.m[k] = 0.9 * self.m[k] + 0.1 * g[k]
            self.v[k] = 0.999 * self.v[k] + 0.001 * g[k] ** 2
            mh, vh = self.m[k] / (1 - 0.9 ** self.t), self.v[k] / (1 - 0.999 ** self.t)
            self.p[k] -= lr * mh / (np.sqrt(vh) + 1e-8)


class PPOAgent:
    ROLLOUT, EPOCHS, CLIP, GAMMA, LAM, ENT = 16, 4, 0.2, 0.9, 0.9, 0.01

    def __init__(self, actions: list[str] = LAN_ACTIONS, seed: int | None = None, lr: float = PPO_LR) -> None:
        if lr <= 0:
            raise ValueError(f"lr must be positive, got {lr}")
        self.actions = list(actions)
        self.lr = float(lr)
        self.rng = np.random.default_rng(seed)
        self.norm = RewardNorm()
        n_in = 2 + len(self.actions)
        self.actor = MLP(n_in, HIDDEN, len(self.actions), self.rng)
        self.critic = MLP(n_in, HIDDEN, 1, self.rng)
        self.buf: list[tuple[NDArray[np.float64], int, float, float]] = []
        self.last: tuple[NDArray[np.float64], NDArray[np.float64]] | None = None

    def policy(self, X: NDArray[np.float64]) -> tuple[NDArray[np.float64], NDArray[np.float64]]:
        H, z = self.actor.forward(X)
        z = z - z.max(1, keepdims=True)
        p = np.exp(z)
        return H, p / p.sum(1, keepdims=True)

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str:
        x = linear_features(checked_state(state), prev_protocol, self.actions)
        with threadpool_limits(limits=1):
            if len(self.buf) >= self.ROLLOUT:
                self.update(x)
            _, p = self.policy(x[None])
        i = int(self.rng.choice(len(self.actions), p=p[0]))
        self.last = (x, p[0])
        LOGGER.info(
            "prev %s: choice=%s ppo_probs=%s",
            prev_protocol,
            self.actions[i],
            {a: round(float(q), 3) for a, q in zip(self.actions, p[0])},
        )
        return self.actions[i]

    def record_state_action_reward(self, data: LearningData, prev_protocol: str) -> None:
        if self.last is None:
            raise ValueError(f"PPO record for sequence {data.sequence_id} with no decision before it")
        x, probs = self.last
        i = self.actions.index(data.current_protocol)
        self.norm.add(data.throughput)
        self.buf.append((x, i, math.log(probs[i] + 1e-12), (float(data.throughput) - self.norm.mu) / self.norm.sd))

    def update(self, x_next: NDArray[np.float64]) -> None:
        X = np.array([b[0] for b in self.buf])
        A_idx = np.array([b[1] for b in self.buf])
        old = np.array([b[2] for b in self.buf])
        R = np.array([b[3] for b in self.buf])
        _, V = self.critic.forward(np.vstack([X, x_next[None]]))
        V = V[:, 0]
        adv, gae = np.zeros(len(R)), 0.0
        for t in reversed(range(len(R))):
            gae = R[t] + self.GAMMA * V[t + 1] - V[t] + self.GAMMA * self.LAM * gae
            adv[t] = gae
        ret = adv + V[:-1]
        adv = (adv - adv.mean()) / (adv.std() + 1e-8)
        n, rows = len(R), np.arange(len(R))
        for _ in range(self.EPOCHS):
            H, p = self.policy(X)
            logp = np.log(p[rows, A_idx] + 1e-12)
            ratio = np.exp(logp - old)
            active = ~(((adv > 0) & (ratio > 1 + self.CLIP)) | ((adv < 0) & (ratio < 1 - self.CLIP)))
            dlogp = np.where(active, -adv * ratio, 0.0) / n
            onehot = np.zeros_like(p)
            onehot[rows, A_idx] = 1.0
            dz = dlogp[:, None] * (onehot - p)
            ent = -(p * np.log(p + 1e-12)).sum(1, keepdims=True)
            dz += self.ENT * p * (np.log(p + 1e-12) + ent) / n
            self.actor.step(X, H, dz, self.lr)
            Hc, Vc = self.critic.forward(X)
            self.critic.step(X, Hc, (Vc[:, 0] - ret)[:, None] / n, self.lr)
        LOGGER.info("PPO UPDATE n=%d mean_reward=%.3f", n, float(R.mean()))
        self.buf = []
