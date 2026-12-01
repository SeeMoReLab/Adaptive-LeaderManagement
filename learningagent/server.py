from __future__ import annotations

import argparse
import logging
import queue
import signal
import threading
from concurrent import futures
import numpy as np
from numpy.typing import NDArray
from collections.abc import Callable
from typing import Protocol

from sklearn.ensemble import RandomForestRegressor
import grpc

from learningagent import learning_agent_pb2
from learningagent import learning_agent_pb2_grpc
from learningagent.address import (
    REMOTE_MODE,
    SUPPORTED_MODES,
    load_hosts,
    node_address,
    server_address,
)
from learningagent.gp import GPTS, GPEpsGreedy, GPTSMultiObjective
from learningagent.linear import LINTS, LINUCB, LinearBandit
from learningagent.ppo import PPOAgent
from learningagent.protocols import LAN_ACTIONS, LearningData, NodeEpochData
from learningagent.scenario_sync import (
    EPS_GP_N7,
    GP_N7,
    GP_WAN,
    LINTS_N7,
    LINUCB_N7,
    PPO_N7,
    QUADRF_WAN,
    SAMPLING_EXP_WEIGHTS,
    SAMPLING_RESAMPLE,
    Scenario,
    load_agent_actions,
    load_agent_model,
    load_agent_sampling,
    load_scenario_schedule,
    scenario_for_sequence,
)

LOGGER = logging.getLogger(__name__)
GRACEFUL_STOP_SECONDS = 5
NODE_RPC_TIMEOUT_SECONDS = 1.0
MAX_REPLAY_LENGTH = -1
LEARNING_DATA_REWARD_KEY = "reward"  # the throughput (NodeEpochData.throughput)
LEARNING_DATA_REPORTS_KEY = "reports"
# Leader PrePrepare -> commit certificate, ms; 0 from a node that does not measure it.
LEARNING_DATA_LATENCY_KEY = "latency_ms"
# Must match the keys the node puts in LearningDecision.Data.
LEARNING_DATA_STATE_KEYS = ("vc_rate", "proposal_interval", "inactive_nodes")
# The state the models learn from: inactive_nodes is not measured (always 0), so it
# is left out.
LIVE_STATE_KEYS = ("vc_rate", "proposal_interval")
# The latency a record carries when the node sent none. QuadRF ignores latency; the
# multi-objective models always get a measured one.
LIVE_LATENCY_MS = 0.0
# Seed of every model (each node's agent uses it, so they agree) and quadrf_wan's delta.
AGENT_SEED = 5
QUADRF_WAN_DELTA = 0.05
# gp_wan's delta, the same as quadrf_wan's.
GP_WAN_DELTA = QUADRF_WAN_DELTA
DEFAULT_CONFIG_PATH = "config/run2new.json"


class StopEvent(Protocol):
    def is_set(self) -> bool: ...

    def wait(self, timeout: float | None = None) -> bool: ...

    def set(self) -> None: ...


DecisionQueue = queue.Queue[NodeEpochData | None]


class Model(Protocol):
    """What LiveStep needs from a learning_agent_model (build_model)."""

    actions: list[str]

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str: ...

    def record_state_action_reward(self, data: LearningData, prev_protocol: str) -> None: ...


def replay_len(experiences):
    if MAX_REPLAY_LENGTH < 0:
        return len(experiences)
    return min(len(experiences), MAX_REPLAY_LENGTH)


def check_sampling(sampling: str) -> str:
    if sampling not in (SAMPLING_RESAMPLE, SAMPLING_EXP_WEIGHTS):
        raise ValueError(f"sampling must be {SAMPLING_RESAMPLE!r} or {SAMPLING_EXP_WEIGHTS!r}, got {sampling!r}")
    return sampling


def bootstrap_draw(
    rng: np.random.Generator, sampling: str, X: NDArray[np.float64], y: NDArray[np.float64]
) -> tuple[NDArray[np.float64], NDArray[np.float64], NDArray[np.float64] | None]:
   
    n = len(y)
    if sampling == SAMPLING_EXP_WEIGHTS:
        return X, y, rng.exponential(1.0, size=n)
    idx = rng.choice(n, size=n, replace=True)
    return X[idx], y[idx], None


class QuadRF:
   

    def __init__(
        self,
        actions: list[str] = LAN_ACTIONS,
        seed: int | None = None,
        n_estimators: int = 100,
        max_depth: int = 5,
        sampling: str = SAMPLING_RESAMPLE,
    ) -> None:
        self.actions = list(actions)
        self.sampling = check_sampling(sampling)
        self.rng = np.random.default_rng(seed)
        self.n_estimators = n_estimators
        self.max_depth = max_depth
        self.experiences_X = {p: {a: [] for a in self.actions} for p in self.actions}
        self.experiences_y = {p: {a: [] for a in self.actions} for p in self.actions}
        # untried pairs already chosen, waiting for their first record
        self.on_hold_pairs: set[tuple[str, str]] = set()

    def record_state_action_reward(self, data: LearningData, prev_protocol: str) -> None:
        current_protocol = data.current_protocol
        self.experiences_X[prev_protocol][current_protocol].append(data.state)
        self.experiences_y[prev_protocol][current_protocol].append(data.throughput)
        self.on_hold_pairs.discard((prev_protocol, current_protocol))

    def sample(self, state: NDArray[np.float64], prev_protocol: str, protocol: str) -> float:
        """One Thompson sample of the reward for a tried bucket: fit on a bootstrap
        of the bucket and predict at state."""
        X = np.asarray(self.experiences_X[prev_protocol][protocol], dtype=np.float64)
        y = np.asarray(self.experiences_y[prev_protocol][protocol], dtype=np.float64)
        replay_length = replay_len(y)
        X, y = X[-replay_length:], y[-replay_length:]
        bX, by, weights = bootstrap_draw(self.rng, self.sampling, X, y)
        model = RandomForestRegressor(
            n_estimators=self.n_estimators,
            max_depth=self.max_depth,
            random_state=int(self.rng.integers(2**31 - 1)),
        )
        model.fit(bX, by, sample_weight=weights)
        return float(model.predict(np.asarray(state, dtype=np.float64).reshape(1, -1))[0])

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str:
        state = np.asarray(state, dtype=np.float64)
        if state.ndim != 1:
            raise ValueError(f"state must be one-dimensional, got shape {state.shape}")

        untried = [
            a
            for a in self.actions
            if not self.experiences_y[prev_protocol][a] and (prev_protocol, a) not in self.on_hold_pairs
        ]
        if untried:
            choice = untried[self.rng.integers(len(untried))]
            LOGGER.info("Exploring untried pair %s -> %s", prev_protocol, choice)
            self.on_hold_pairs.add((prev_protocol, choice))
            return choice

        samples = {
            a: self.sample(state, prev_protocol, a)
            for a in self.actions
            if self.experiences_y[prev_protocol][a]  
        }
        best_reward = max(samples.values())
        tied = [a for a, r in samples.items() if r == best_reward]
        choice = tied[self.rng.integers(len(tied))]
        LOGGER.info(
            "prev %s: choice=%s samples=%s",
            prev_protocol,
            choice,
            {a: round(r, 1) for a, r in samples.items()},
        )
        return choice


class QuadRFMultiObjective:
    """QuadRF with two objectives: throughput is a constraint, latency is optimized.

    One RandomForestRegressor per (previous action,
    candidate action) bucket, so the context is the state plus a one-step
    dependency on the action just run. Each forest has two outputs,
    y = [throughput, latency].

   
    """

    def __init__(
        self,
        actions: list[str],
        delta: float = 0.05,
        seed: int | None = None,
        n_estimators: int = 100,
        max_depth: int = 5,
        sampling: str = SAMPLING_RESAMPLE,
    ) -> None:
        if not 0.0 <= delta < 1.0:
            raise ValueError(f"delta must be in [0, 1), got {delta}")
        self.actions = list(actions)
        self.sampling = check_sampling(sampling)
        self.delta = delta
        self.rng = np.random.default_rng(seed)
        self.n_estimators = n_estimators
        self.max_depth = max_depth
        self.experiences_X = {p: {a: [] for a in self.actions} for p in self.actions}
        self.experiences_y = {p: {a: [] for a in self.actions} for p in self.actions}
        # untried pairs already chosen, waiting for their first record
        self.on_hold_pairs: set[tuple[str, str]] = set()

    def record_state_action_reward(self, data: LearningData, prev_protocol: str) -> None:
        if data.latency is None:
            raise ValueError(f"QuadRFMultiObjective needs a latency; sequence {data.sequence_id} has none")
        current_protocol = data.current_protocol
        self.experiences_X[prev_protocol][current_protocol].append(data.state)
        self.experiences_y[prev_protocol][current_protocol].append([data.throughput, data.latency])
        self.on_hold_pairs.discard((prev_protocol, current_protocol))

    def sample(self, state: NDArray[np.float64], prev_protocol: str, protocol: str) -> tuple[float, float]:
        """One Thompson sample (throughput, latency) for a tried bucket: fit on a
        bootstrap of the bucket (`sampling`) and predict at state."""
        X = np.asarray(self.experiences_X[prev_protocol][protocol], dtype=np.float64)
        y = np.asarray(self.experiences_y[prev_protocol][protocol], dtype=np.float64)
        replay_length = replay_len(y)
        X, y = X[-replay_length:], y[-replay_length:]
        bX, by, weights = bootstrap_draw(self.rng, self.sampling, X, y)
        scale = by.std(axis=0)
        scale[scale == 0] = 1.0
        model = RandomForestRegressor(
            n_estimators=self.n_estimators,
            max_depth=self.max_depth,
            random_state=int(self.rng.integers(2**31 - 1)),
        )
        model.fit(bX, by / scale, sample_weight=weights)
        throughput, latency = model.predict(np.asarray(state, dtype=np.float64).reshape(1, -1))[0] * scale
        return float(throughput), float(latency)

    def predict(self, state: NDArray[np.float64], prev_protocol: str) -> str:
        state = np.asarray(state, dtype=np.float64)
        if state.ndim != 1:
            raise ValueError(f"state must be one-dimensional, got shape {state.shape}")

        untried = [
            a
            for a in self.actions
            if not self.experiences_y[prev_protocol][a] and (prev_protocol, a) not in self.on_hold_pairs
        ]
        if untried:
            choice = untried[self.rng.integers(len(untried))]
            LOGGER.info("Exploring untried pair %s -> %s", prev_protocol, choice)
            self.on_hold_pairs.add((prev_protocol, choice))
            return choice

        samples = {
            a: self.sample(state, prev_protocol, a)
            for a in self.actions
            if self.experiences_y[prev_protocol][a] # skip on-hold pairs: picked by the untried branch, record not in yet, empty bucket can't be fit
        }
        bar = (1.0 - self.delta) * max(t for t, _ in samples.values())
        feasible = [a for a, (t, _) in samples.items() if t >= bar]
        best_latency = min(samples[a][1] for a in feasible)
        tied = [a for a in feasible if samples[a][1] == best_latency]
        choice = tied[self.rng.integers(len(tied))]
        LOGGER.info(
            "prev %s: bar=%.1f feasible=%s choice=%s samples=%s",
            prev_protocol,
            bar,
            feasible,
            choice,
            {a: (round(t, 1), round(l, 2)) for a, (t, l) in samples.items()},
        )
        return choice


DecisionStep = Callable[[NodeEpochData, Scenario], str]


def run_decision_loop(
    node_id: int,
    node_stub: learning_agent_pb2_grpc.LearningAgentNodeStub,
    request_queue: DecisionQueue,
    scenarios: list,
    scenario_span: int,
    step: DecisionStep,
) -> None:
    """Hand each generation's data to step, in order, and send the node the action
    step returns; returns on the None run_server puts on shutdown."""
    sequence_id = 0
    last_scenario = None
    while True:
        task = request_queue.get()
        try:
            if task is None:
                return
            try:
                # The node sends one epoch per generation, in order, with no gaps.
                assert task.sequence_id == sequence_id + 1, (
                    f"node {node_id} decision sequence {task.sequence_id} out of order "
                    f"(expected {sequence_id + 1})"
                )
                sequence_id = task.sequence_id
                scenario = scenario_for_sequence(sequence_id, scenarios, scenario_span)
                if scenario != last_scenario:
                    LOGGER.info(
                        "node %d scenario %s -> %s at sequence %d",
                        node_id,
                        last_scenario.value if last_scenario else "none",
                        scenario.value,
                        sequence_id,
                    )
                    last_scenario = scenario
                send_decision(node_stub, node_id, sequence_id, step(task, scenario))
            except Exception:
                LOGGER.exception(
                    "node %d decision sequence %d failed unexpectedly",
                    node_id,
                    task.sequence_id,
                )
        finally:
            request_queue.task_done()


class LiveStep:
    """Learn from the node's own measurements, each reward one generation late.

    The data for sequence g is what generation g measured while ran_g ran: state_g
    and its throughput T_g. T_g is the reward of the decision made at g-1, so step g
    first records (state_{g-1}, ran_g, T_g) under prev ran_{g-1}, then predicts
    generation g+1's action from (state_g, prev ran_g). 

    A placeholder (reports 0) has no state or reward: nothing is recorded for g-1 or
    g, 

    The record's latency is generation g's, like its throughput: the measured
    leader PrePrepare -> commit certificate time, or LIVE_LATENCY_MS when the node
    sent none.
    """

    def __init__(
        self,
        node_id: int,
        model: Model,
        state_keys: tuple[str, ...] = LIVE_STATE_KEYS,
    ) -> None:
        self.node_id = node_id
        self.model = model
        self.state_index = [LEARNING_DATA_STATE_KEYS.index(key) for key in state_keys]
        self.pending: tuple[NDArray[np.float64], str] | None = None  # (state_{g-1}, ran_{g-1})
        self.last_selected: str | None = None

    def __call__(self, task: NodeEpochData, scenario: Scenario) -> str:
        ran = str(task.current_protocol)
        if self.last_selected is not None and ran != self.last_selected:
            LOGGER.warning(
                "LIVE: node %d generation %d ran %s but this agent picked %s",
                self.node_id,
                task.sequence_id,
                ran,
                self.last_selected,
            )
        state = np.asarray(task.state, dtype=np.float64)[self.state_index]
        recorded = "nothing"
        if task.reports == 0:
            LOGGER.warning(
                "LIVE PLACEHOLDER node %d seq=%d: no data for generation %d, nothing recorded; "
                "this node's model now differs from the other nodes'",
                self.node_id,
                task.sequence_id,
                task.sequence_id,
            )
            self.pending = None
        else:
            if self.pending is not None:
                prev_state, prev_ran = self.pending
                latency = LIVE_LATENCY_MS if task.latency is None else task.latency
                self.model.record_state_action_reward(
                    LearningData(
                        sequence_id=task.sequence_id,
                        current_protocol=ran,
                        throughput=task.throughput,
                        state=prev_state,
                        latency=latency,
                    ),
                    prev_ran,
                )
                recorded = f"(prev {prev_ran}, action {ran}, reward {task.throughput:.2f}, latency {latency:.2f})"
            self.pending = (state, ran)
        selected = str(self.model.predict(state, ran))
        self.last_selected = selected
        LOGGER.info(
            "node %d sequence %d scenario %s ran %s -> selected %s live_state %s reward %.2f reports %d recorded %s",
            self.node_id,
            task.sequence_id,
            scenario.value,
            ran,
            selected,
            np.array2string(state, precision=2),
            task.throughput,
            task.reports,
            recorded,
        )
        return selected


def run_decision_worker(
    node_id: int,
    node_stub: learning_agent_pb2_grpc.LearningAgentNodeStub,
    request_queue: DecisionQueue,
    model: Model,
    scenarios: list,
    scenario_span: int,
) -> None:
    """Drive the model from the node's live measurements (LiveStep) and send each
    decision back to the node, which applies it."""
    run_decision_loop(node_id, node_stub, request_queue, scenarios, scenario_span, LiveStep(node_id, model))


def send_decision(
    node_stub: learning_agent_pb2_grpc.LearningAgentNodeStub,
    node_id: int,
    sequence_id: int,
    protocol: str,
) -> None:
    """Send one decision to the node and log whether it was accepted. An RPC
    failure is logged and dropped: the node handles a missing decision itself."""
    try:
        ack = node_stub.SendDecision(
            learning_agent_pb2.LearningDecision(
                node_id=node_id,
                sequence_id=sequence_id,
                next_protocol=protocol,
            ),
            timeout=NODE_RPC_TIMEOUT_SECONDS,
        )
    except grpc.RpcError as error:
        LOGGER.error("node %d decision sequence %d RPC failed: %s", node_id, sequence_id, error)
        return
    if ack.accepted:
        LOGGER.info("node %d accepted decision sequence %d protocol %s", node_id, sequence_id, protocol)
    else:
        LOGGER.warning(
            "node %d rejected decision sequence %d protocol %s: %s", node_id, sequence_id, protocol, ack.error
        )


class LearningAgentService(learning_agent_pb2_grpc.LearningAgentServicer):
    def __init__(
        self,
        node_id: int,
        node_stub: learning_agent_pb2_grpc.LearningAgentNodeStub | None = None,
        decision_queue: DecisionQueue | None = None,
    ):
        self.node_id = node_id
        self.node_stub = node_stub  # to send messages to node server
        self.decision_queue = decision_queue

    def Exchange(self, request, context):
        if request.node_id != self.node_id:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"server for node {self.node_id} cannot serve node {request.node_id}",
            )
        return learning_agent_pb2.NodeResponse(
            node_id=self.node_id,
            payload=request.payload,
        )

    def SendLearningData(self, request, context):
        if request.node_id != self.node_id:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"server for node {self.node_id} cannot serve node {request.node_id}",
            )

        required_keys = (LEARNING_DATA_REWARD_KEY, *LEARNING_DATA_STATE_KEYS)
        missing_keys = [key for key in required_keys if key not in request.data]
        if missing_keys:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "learning data is missing required key(s): " + ", ".join(missing_keys),
            )

        throughput = request.data[LEARNING_DATA_REWARD_KEY]
        state = np.asarray(
            [request.data[key] for key in LEARNING_DATA_STATE_KEYS],
            dtype=np.float64,
        )

        try:
            self.enqueue_decision(
                sequence_id=request.sequence_id,
                current_protocol=request.next_protocol,
                throughput=throughput,
                state=state,
                # the node always sends it; 0 marks a placeholder
                reports=int(request.data.get(LEARNING_DATA_REPORTS_KEY, -1)),
                latency=request.data.get(LEARNING_DATA_LATENCY_KEY),
            )
        except Exception as e:
            context.abort(
                grpc.StatusCode.INTERNAL,
                f"failed to enqueue learning data: {e}",
            )
        return learning_agent_pb2.DecisionAck(
            node_id=self.node_id,
            sequence_id=request.sequence_id,
            accepted=True,
        )

    def send_decision(
        self,
        sequence_id: int,
        current_protocol: str,
        timeout: float = NODE_RPC_TIMEOUT_SECONDS,
    ) -> learning_agent_pb2.DecisionAck:
        if self.node_stub is None:
            raise RuntimeError("learning-agent node callback client is not configured")
        return self.node_stub.SendDecision(
            learning_agent_pb2.LearningDecision(
                node_id=self.node_id,
                sequence_id=sequence_id,
                next_protocol=current_protocol,
            ),
            timeout=timeout,
        )

    def enqueue_decision(
        self,
        sequence_id: int,
        current_protocol: str,
        throughput: float,
        state: NDArray[np.float64],
        reports: int = -1,
        latency: float | None = None,
    ) -> None:
        if self.decision_queue is None:
            raise RuntimeError("learning-agent decision worker queue is not configured")
        self.decision_queue.put_nowait(
            NodeEpochData(
                sequence_id=sequence_id,
                current_protocol=current_protocol,
                throughput=throughput,
                state=state,
                reports=reports,
                latency=latency,
            )
        )


def build_server(
    node_id: int,
    address: str,
    node_stub: learning_agent_pb2_grpc.LearningAgentNodeStub | None = None,
    decision_queue: DecisionQueue | None = None,
) -> tuple[grpc.Server, int]:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    learning_agent_pb2_grpc.add_LearningAgentServicer_to_server(
        LearningAgentService(node_id, node_stub, decision_queue), server
    )
    bound_port = server.add_insecure_port(address)
    if bound_port == 0:
        raise RuntimeError(f"could not bind learning-agent server to {address}")
    return server, bound_port


def build_model(agent_model: str, actions: list[str], sampling: str) -> Model:
    """The learning_agent_model's model over actions, seeded with AGENT_SEED so every node's agent makes
    the same decisions. sampling applies to the quadrf models only (load_agent_sampling refuses it
    for the others)."""
    if agent_model == QUADRF_WAN:
        return QuadRFMultiObjective(actions, delta=QUADRF_WAN_DELTA, seed=AGENT_SEED, n_estimators=100,
                                    sampling=sampling)
    if agent_model == GP_N7:
        return GPTS(actions, seed=AGENT_SEED)
    if agent_model == GP_WAN:
        return GPTSMultiObjective(actions, delta=GP_WAN_DELTA, seed=AGENT_SEED)
    if agent_model == EPS_GP_N7:
        return GPEpsGreedy(actions, seed=AGENT_SEED)
    if agent_model == LINUCB_N7:
        return LinearBandit(actions, LINUCB, seed=AGENT_SEED)
    if agent_model == LINTS_N7:
        return LinearBandit(actions, LINTS, seed=AGENT_SEED)
    if agent_model == PPO_N7:
        return PPOAgent(actions, seed=AGENT_SEED)
    return QuadRF(actions, seed=AGENT_SEED, sampling=sampling)


def run_server(
    node_id: int,
    mode: str,
    stop_event: StopEvent,
    config_path: str = DEFAULT_CONFIG_PATH,
    hosts_path: str | None = None,
) -> None:
    hosts = load_hosts(hosts_path) if mode == REMOTE_MODE and hosts_path else None
    address = server_address(node_id, mode, hosts)
    callback_address = node_address(node_id, mode, hosts)
    # Read the same schedule the nodes use; raises here if it disagrees.
    scenarios, scenario_span = load_scenario_schedule(config_path)
    agent_model = load_agent_model(config_path)
    actions = load_agent_actions(config_path)
    sampling = load_agent_sampling(config_path)
    LOGGER.info(
        "node %d scenario schedule from %s: %s every %d generations; learning_agent_model %s actions %s sampling %s",
        node_id,
        config_path,
        ", ".join(scenario.value for scenario in scenarios),
        scenario_span,
        agent_model,
        ", ".join(actions),
        sampling,
    )
    model = build_model(agent_model, actions, sampling)
    node_channel = grpc.insecure_channel(callback_address)
    decision_queue: DecisionQueue = queue.Queue()
    server = None
    worker = None
    worker_started = False
    try:
        node_stub = learning_agent_pb2_grpc.LearningAgentNodeStub(node_channel)
        server, _ = build_server(node_id, address, node_stub, decision_queue)
        server.start()
        worker = threading.Thread(
            target=run_decision_worker,
            args=(node_id, node_stub, decision_queue, model, scenarios, scenario_span),
            name=f"learning-agent-node-callback-{node_id}",
            daemon=False,
        )
        worker.start()
        worker_started = True
        LOGGER.info(
            "node %d learning-agent server listening on %s; node callback target %s",
            node_id,
            address,
            callback_address,
        )
        stop_event.wait()
    finally:
        try:
            if server is not None:
                LOGGER.info("stopping node %d learning-agent server", node_id)
                server.stop(GRACEFUL_STOP_SECONDS).wait()
        finally:
            try:
                if worker_started:
                    decision_queue.put(None)
                    decision_queue.join()
                    worker.join()
            finally:
                node_channel.close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run one node's learning-agent server")
    parser.add_argument("--node-id", type=int, required=True)
    parser.add_argument("--mode", choices=SUPPORTED_MODES, required=True)
    parser.add_argument(
        "--config",
        default=DEFAULT_CONFIG_PATH,
        help="PBFT experiment config the nodes run with (scenario schedule)",
    )
    parser.add_argument(
        "--hosts",
        help="hosts file with every node's IP; required with --mode remote",
    )
    args = parser.parse_args()
    if args.mode == REMOTE_MODE and not args.hosts:
        parser.error("--mode remote needs --hosts")
    return args


def main() -> int:
    args = _parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(processName)s %(levelname)s %(message)s",
    )
    stop_event = threading.Event()

    def request_stop(_signum, _frame) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    run_server(args.node_id, args.mode, stop_event, args.config, args.hosts)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
