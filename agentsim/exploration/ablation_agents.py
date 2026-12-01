"""The agents compared in the pilot-30 ablation. strategies.py runs them; see its docstring for the setup.

Every agent picks one of the arms (the five actions) once per generation:
    predict(state, prev) -> arm      state = [vc_rate, proposal_interval_ms] measured while prev ran
    record(state, prev, arm, reward) reward = the throughput (tx/s) of the generation that ran arm
Rewards are normalized by the mean and sd of all rewards seen so far (sd at least 1000 tx/s).

make_agent(spec, ...) builds one from "name" or "name:setting". The settings below are the ones the
ablation uses; each method runs with that one fixed value.

  Baselines, no state
    random            a uniformly random arm every generation
    fixed_best        the one arm with the best table mean over the schedule's blocks (hindsight), always
    ts_noctx          Gaussian Thompson sampling per arm
    ucb_noctx:2       UCB1, exploration constant c = 2
    swucb:50          UCB1 (c = 1) over the last W = 50 decisions only
    dts:0.95          Gaussian Thompson sampling with each past reward discounted by gamma = 0.95 per decision
  Contextual bandits (state + previous arm)
    quadrf_today      QuadRF, the live agent's model (learningagent.server.QuadRF): a random forest per
                      (previous arm, candidate) pair, Thompson sampling by bootstrap resampling
    gp_n0.01          GP Thompson sampling, one GP per arm (as the live gp_n7)
    eps_gp:0.1        the live GP's posterior, best mean, a random arm with probability eps = 0.1 (live eps_gp_n7)
    linucb:0.5        a linear model per arm (ridge), pick mean + alpha * width, alpha = 0.5
    lints:0.1         the same linear model, Thompson sampling with posterior scale v = 0.1
  Reinforcement learning
    reinforce:0.01    softmax policy linear in the state, REINFORCE, learning rate 0.01
    ppo:0.003         actor-critic PPO (32 tanh units), learning rate 0.003
    qlearn:0.5,0      tabular Q-learning on a binned state, optimistic start, gamma = 0.5, eps = 0
"""

from __future__ import annotations

import math

import numpy as np
from sklearn.gaussian_process import GaussianProcessRegressor
from sklearn.gaussian_process.kernels import RBF, ConstantKernel, WhiteKernel

from learningagent.gp import GPTS as LiveGPTS
from learningagent.protocols import Action, LearningData
from learningagent.server import QuadRF

NOISE = 0.01  


class Norm:
    """Running mean and sd of every reward seen (sd at least 1000 tx/s), to normalize rewards."""

    def __init__(self):
        self.ys: list[float] = []

    def add(self, r):
        self.ys.append(float(r))

    @property
    def mu(self):
        return float(np.mean(self.ys)) if self.ys else 0.0

    @property
    def sd(self):
        return max(float(np.std(self.ys)) if len(self.ys) > 1 else 0.0, 1000.0)


def gp_state(state):
    """The GPs' state inputs: log vc_rate and log interval, scaled."""
    vc, interval = state
    return [math.log10(vc + 0.01) / 0.25, math.log10(max(interval, 1.0)) / 0.1]


def std_x(state, prev, arms):
    """The linear and RL agents' inputs: standardized log vc_rate, log interval, previous-arm one-hot."""
    vc, iv = float(state[0]), float(state[1])
    return np.array([(math.log10(max(vc, 0.0) + 0.01) + 1) / 0.5, (math.log10(max(iv, 1.0)) - 1) / 0.5]
                    + [1.0 if prev == a else 0.0 for a in arms])


def argmax_random(scores: dict, rng):
    best = max(scores.values())
    tied = [a for a, v in scores.items() if v == best]
    return tied[rng.integers(len(tied))]


# ---------------------------------------------------------------- baselines

class RandomArm:
    def __init__(self, arms, seed):
        self.arms, self.rng = arms, np.random.default_rng(seed)

    def predict(self, state, prev):
        return self.arms[self.rng.integers(len(self.arms))]

    def record(self, *a):
        pass


class FixedBest:
    """The one arm whose table mean, summed over the schedule's blocks, is highest; played every generation."""

    def __init__(self, arms, order, table, sim):
        self.arm = max(arms, key=lambda a: sum(sim.mean_throughput(s, Action(a), table) for s in order))

    def predict(self, state, prev):
        return self.arm

    def record(self, *a):
        pass


class NonContextual:
    """Per-arm reward statistics, no state. kind: ts (Gaussian TS), ucb (UCB1, constant c), swucb (UCB1 over
    the last W decisions), dts (Gaussian TS with rewards discounted by gamma per decision)."""

    def __init__(self, arms, seed, kind, param=None):
        self.arms, self.kind, self.param = arms, kind, param
        self.rng = np.random.default_rng(seed)
        self.norm = Norm()
        self.hist: list[tuple[str, float]] = []  # (arm, reward) in order

    def predict(self, state, prev):
        mu, sd = self.norm.mu, self.norm.sd
        hist = self.hist[-int(self.param):] if self.kind == "swucb" else self.hist
        t = len(hist) + 1
        scores = {}
        for a in self.arms:
            ys = np.array([(r - mu) / sd for arm, r in hist if arm == a])
            if self.kind in ("ucb", "swucb"):
                if len(ys) == 0:
                    return a
                c = 1.0 if self.kind == "swucb" else self.param
                scores[a] = ys.mean() + c * math.sqrt(2 * math.log(t) / len(ys))
                continue
            if self.kind == "dts":
                ages = np.array([len(self.hist) - i for i, (arm, _) in enumerate(self.hist) if arm == a])
                w = self.param ** ages if len(ages) else np.array([])
            else:
                w = np.ones(len(ys))
            n_eff, s = float(w.sum()), float((w * ys).sum()) if len(ys) else 0.0
            var = 1.0 / (1.0 + n_eff / NOISE)
            scores[a] = var * s / NOISE + math.sqrt(var) * self.rng.standard_normal()
        return argmax_random(scores, self.rng)

    def record(self, state, prev, action, reward):
        self.hist.append((action, float(reward)))
        self.norm.add(reward)


# ---------------------------------------------------------------- contextual bandits

class QuadRFAgent:
    """The live QuadRF (learningagent.server.QuadRF, 100 trees of depth 5, bootstrap resample)."""

    def __init__(self, arms, seed):
        self.m = QuadRF(arms, seed=seed, sampling="resample")

    def predict(self, state, prev):
        return self.m.predict(np.asarray(state), prev)

    def record(self, state, prev, action, reward):
        self.m.record_state_action_reward(
            LearningData(sequence_id=0, current_protocol=action, throughput=reward, state=np.asarray(state)), prev)


class GPPerArm:
    """GP Thompson sampling with one GP per arm over [state, previous-arm one-hot] (RBF, length scale 1), on rewards normalized by all rewards seen. An arm with no data draws from the prior.
    Makes the same decisions as the live learningagent.gp.GPTS (gp_n7)."""

    def __init__(self, arms, seed):
        self.arms = arms
        self.rng = np.random.default_rng(seed)
        self.Z = {a: [] for a in arms}
        self.y = {a: [] for a in arms}
        self.all_y = []

    def z(self, state, prev):
        return np.array(gp_state(state) + [1.0 if prev == a else 0.0 for a in self.arms])

    def predict(self, state, prev):
        zq = self.z(state, prev).reshape(1, -1)
        mu = float(np.mean(self.all_y)) if self.all_y else 0.0
        sd = max(float(np.std(self.all_y)) if len(self.all_y) > 1 else 0.0, 1000.0)
        samples = {}
        for a in self.arms:
            if not self.y[a]:
                samples[a] = mu + sd * self.rng.standard_normal()
                continue
            kernel = ConstantKernel(1.0, "fixed") * RBF(1.0, "fixed") + WhiteKernel(NOISE, "fixed")
            gp = GaussianProcessRegressor(kernel=kernel, optimizer=None, normalize_y=False)
            gp.fit(np.array(self.Z[a]), (np.array(self.y[a]) - mu) / sd)
            m, s = gp.predict(zq, return_std=True)
            s = np.sqrt(np.maximum(s ** 2 - gp.kernel_.k2.noise_level, 1e-12))  # the arm's mean, without the noise
            samples[a] = mu + sd * (m[0] + s[0] * self.rng.standard_normal())
        best = max(samples.values())
        tied = [a for a, v in samples.items() if v == best]
        return tied[self.rng.integers(len(tied))]

    def record(self, state, prev, action, reward):
        self.Z[action].append(self.z(state, prev))
        self.y[action].append(reward)
        self.all_y.append(reward)


class GPSelect(LiveGPTS):
    """The live GP's posterior (learningagent.gp.GPTS) with epsilon-greedy selection: the best posterior
    mean, or a random arm with probability param."""

    def __init__(self, arms, seed, param):
        super().__init__(list(arms), seed=seed)
        self.param = float(param)

    def predict(self, state, prev):
        z = self.features(np.asarray(state, dtype=float), prev)
        mu = float(np.mean(self.all_y)) if self.all_y else 0.0
        sd = max(float(np.std(self.all_y)) if len(self.all_y) > 1 else 0.0, 1000.0)
        means, sds = {}, {}
        for a in self.actions:
            if self.y[a]:
                means[a], sds[a] = self.posterior(a, z, mu, sd)
            else:
                means[a], sds[a] = mu, sd
        if self.rng.random() < self.param:
            return self.actions[self.rng.integers(len(self.actions))]
        return argmax_random(means, self.rng)

    def record(self, state, prev, action, reward):
        self.record_state_action_reward(
            LearningData(sequence_id=0, current_protocol=action, throughput=reward, state=np.asarray(state)), prev)


class Linear:
    """A ridge-regression model per arm on [1, std_x] (prior I): LinUCB (alpha) or LinTS (v)."""

    def __init__(self, arms, seed, kind, param):
        self.arms, self.kind, self.param = arms, kind, float(param)
        self.rng = np.random.default_rng(seed)
        self.norm = Norm()
        self.X = {a: [] for a in arms}
        self.r = {a: [] for a in arms}

    def predict(self, state, prev):
        x = np.concatenate([[1.0], std_x(state, prev, self.arms)])
        mu, sd = self.norm.mu, self.norm.sd
        scores = {}
        for a in self.arms:
            X = np.array(self.X[a]).reshape(-1, len(x))
            y = (np.array(self.r[a]) - mu) / sd
            Ainv = np.linalg.inv(np.eye(len(x)) + X.T @ X)
            theta = Ainv @ (X.T @ y) if len(y) else np.zeros(len(x))
            if self.kind == "linucb":
                scores[a] = float(theta @ x + self.param * math.sqrt(max(float(x @ Ainv @ x), 0.0)))
            else:
                th = self.rng.multivariate_normal(theta, self.param ** 2 * Ainv)
                scores[a] = float(th @ x)
        return argmax_random(scores, self.rng)

    def record(self, state, prev, action, reward):
        self.X[action].append(np.concatenate([[1.0], std_x(state, prev, self.arms)]))
        self.r[action].append(float(reward))
        self.norm.add(reward)


# ---------------------------------------------------------------- reinforcement learning

class Reinforce:
    """Softmax policy linear in [1, std_x], REINFORCE with a running-average baseline."""

    def __init__(self, arms, seed, lr):
        self.arms, self.lr = arms, float(lr)
        self.rng = np.random.default_rng(seed)
        self.norm = Norm()
        self.theta = np.zeros((len(arms), 2 + len(arms) + 1))
        self.baseline = 0.0
        self.last = None

    def probs(self, x):
        z = self.theta @ x
        p = np.exp(z - z.max())
        return p / p.sum()

    def predict(self, state, prev):
        x = np.concatenate([[1.0], std_x(state, prev, self.arms)])
        p = self.probs(x)
        i = int(self.rng.choice(len(self.arms), p=p))
        self.last = (x, p, i)
        return self.arms[i]

    def record(self, state, prev, action, reward):
        self.norm.add(reward)
        x, p, i = self.last
        r = (reward - self.norm.mu) / self.norm.sd
        adv = r - self.baseline
        self.baseline += 0.05 * (r - self.baseline)
        grad = -np.outer(p, x)
        grad[i] += x
        self.theta += self.lr * adv * grad


class MLP:
    """One hidden tanh layer, manual gradients, Adam."""

    def __init__(self, n_in, n_hidden, n_out, rng, scale=0.5):
        self.p = {"W1": rng.standard_normal((n_hidden, n_in)) * scale / math.sqrt(n_in), "b1": np.zeros(n_hidden),
                  "W2": rng.standard_normal((n_out, n_hidden)) * 0.01, "b2": np.zeros(n_out)}
        self.m = {k: np.zeros_like(v) for k, v in self.p.items()}
        self.v = {k: np.zeros_like(v) for k, v in self.p.items()}
        self.t = 0

    def forward(self, X):
        H = np.tanh(X @ self.p["W1"].T + self.p["b1"])
        return H, H @ self.p["W2"].T + self.p["b2"]

    def step(self, X, H, dOut, lr):
        g = {"W2": dOut.T @ H, "b2": dOut.sum(0)}
        dH = (dOut @ self.p["W2"]) * (1 - H ** 2)
        g["W1"], g["b1"] = dH.T @ X, dH.sum(0)
        self.t += 1
        for k in self.p:
            self.m[k] = 0.9 * self.m[k] + 0.1 * g[k]
            self.v[k] = 0.999 * self.v[k] + 0.001 * g[k] ** 2
            mh, vh = self.m[k] / (1 - 0.9 ** self.t), self.v[k] / (1 - 0.999 ** self.t)
            self.p[k] -= lr * mh / (np.sqrt(vh) + 1e-8)


class PPO:
    """Actor-critic PPO-clip over consecutive generations: rollouts of 16 decisions, GAE (gamma 0.9,
    lambda 0.9), 4 epochs, clip 0.2, entropy bonus 0.01."""

    T, EPOCHS, CLIP, GAMMA, LAM, ENT = 16, 4, 0.2, 0.9, 0.9, 0.01

    def __init__(self, arms, seed, lr):
        self.arms, self.lr = arms, float(lr)
        self.rng = np.random.default_rng(seed)
        self.norm = Norm()
        n_in = 2 + len(arms)
        self.actor = MLP(n_in, 32, len(arms), self.rng)
        self.critic = MLP(n_in, 32, 1, self.rng)
        self.buf: list[tuple] = []  # (x, arm index, old log-probability, normalized reward)
        self.last = None

    def policy(self, X):
        H, z = self.actor.forward(X)
        p = np.exp(z - z.max(1, keepdims=True))
        return H, p / p.sum(1, keepdims=True)

    def predict(self, state, prev):
        x = std_x(state, prev, self.arms)
        if len(self.buf) >= self.T:
            self.update(x)
        _, p = self.policy(x[None])
        i = int(self.rng.choice(len(self.arms), p=p[0]))
        self.last = (x, i, math.log(p[0, i] + 1e-12))
        return self.arms[i]

    def record(self, state, prev, action, reward):
        self.norm.add(reward)
        x, i, logp = self.last
        self.buf.append((x, i, logp, (reward - self.norm.mu) / self.norm.sd))

    def update(self, x_next):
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
            ratio = np.exp(np.log(p[rows, A_idx] + 1e-12) - old)
            active = ~(((adv > 0) & (ratio > 1 + self.CLIP)) | ((adv < 0) & (ratio < 1 - self.CLIP)))
            dlogp = np.where(active, -adv * ratio, 0.0) / n
            onehot = np.zeros_like(p)
            onehot[rows, A_idx] = 1.0
            dz = dlogp[:, None] * (onehot - p)
            ent = -(p * np.log(p + 1e-12)).sum(1, keepdims=True)
            dz += self.ENT * p * (np.log(p + 1e-12) + ent) / n  # gradient of -ENT * entropy
            self.actor.step(X, H, dz, self.lr)
            Hc, Vc = self.critic.forward(X)
            self.critic.step(X, Hc, (Vc[:, 0] - ret)[:, None] / n, self.lr)
        self.buf = []


class QLearn:
    """Tabular Q-learning on (interval bin, vc_rate bin, previous arm), optimistic start (10000 tx/s, above
    every arm), step 0.3, discount gamma over the next generation, eps-greedy."""

    IV_EDGES = [6.5, 8, 11, 14, 17, 25, 60, 200]
    VC_EDGES = [0.05, 0.1, 0.13, 0.25, 0.6, 1.0]

    def __init__(self, arms, seed, gamma, eps, q0=10000.0, alpha=0.3):
        self.arms, self.gamma, self.eps, self.q0, self.alpha = arms, float(gamma), float(eps), q0, alpha
        self.rng = np.random.default_rng(seed)
        self.Q: dict = {}
        self.pending = None  # (s, a, r) waiting for the next state

    def s(self, state, prev):
        return (int(np.searchsorted(self.IV_EDGES, state[1])), int(np.searchsorted(self.VC_EDGES, state[0])), prev)

    def q(self, s, a):
        return self.Q.get((s, a), self.q0)

    def predict(self, state, prev):
        s = self.s(state, prev)
        if self.pending is not None:
            ps, pa, r = self.pending
            target = r + self.gamma * max(self.q(s, a) for a in self.arms)
            self.Q[(ps, pa)] = self.q(ps, pa) + self.alpha * (target - self.q(ps, pa))
            self.pending = None
        if self.rng.random() < self.eps:
            return self.arms[self.rng.integers(len(self.arms))]
        return argmax_random({a: self.q(s, a) for a in self.arms}, self.rng)

    def record(self, state, prev, action, reward):
        self.pending = (self.s(state, prev), action, float(reward))


def make_agent(spec, arms, seed, order, table, sim):
    """Build the agent named by spec ("name" or "name:setting", see the module docstring)."""
    name, _, p = spec.partition(":")
    if name == "random":
        return RandomArm(arms, seed)
    if name == "fixed_best":
        return FixedBest(arms, order, table, sim)
    if name == "ts_noctx":
        return NonContextual(arms, seed, "ts")
    if name in ("ucb_noctx", "swucb", "dts"):
        return NonContextual(arms, seed, {"ucb_noctx": "ucb"}.get(name, name), float(p))
    if name == "quadrf_today":
        return QuadRFAgent(arms, seed)
    if name == "gp_n0.01":
        return GPPerArm(arms, seed)
    if name == "eps_gp":
        return GPSelect(arms, seed, p)
    if name in ("linucb", "lints"):
        return Linear(arms, seed, name, p)
    if name == "reinforce":
        return Reinforce(arms, seed, p)
    if name == "ppo":
        return PPO(arms, seed, p)
    if name == "qlearn":
        g, e = p.split(",")
        return QLearn(arms, seed, g, e)
    raise SystemExit(f"unknown method {spec!r}; see the list in ablation_agents.py")
