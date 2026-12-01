package config

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"

	"github.com/michael112233/pbft/core"
)

// EpochAggregatorNodeID is the coordination plane's leader at CP view 0, which
// proposes every generation's report set until a CP view change replaces it
// (node/coordplane.go)
const EpochAggregatorNodeID = 4

type Config struct {
	MaxTxNum              int64 `json:"max_tx_num"`
	InjectSpeed           int64 `json:"inject_speed"`
	MaxBlockSize          int64 `json:"max_block_size"`
	PendingQueueCapacity  int   `json:"pending_queue_capacity"`
	ClientMsgPaddingBytes int   `json:"client_msg_padding_bytes"`
	// ClientNum is how many client processes split inject_speed; client i is
	// colocated with node i (config/clients.go). 0 or 1 is the legacy single client.
	ClientNum int `json:"client_num"`
	// Accounts, AccountAccess and AccountSchema shape the state and the client's
	// transfers (config/workload.go).
	Accounts      int    `json:"accounts"`
	AccountAccess string `json:"account_access"`
	AccountSchema string `json:"account_schema"`

	NodeNum         int64        `json:"node_num"`
	NodesDead       map[int]bool `json:"nodes_dead"`
	Periodic        bool         `json:"periodic"`
	Period          int64        `json:"period"`
	NumberOfPeriods int          `json:"number_of_periods"`
	PeakTpsTest     bool         `json:"peak_tps_test"`
	LeaderType      string       `json:"leader_type"`
	FarNodeID       int          `json:"far_node_id"`
	FarNodeDelayMs  int64        `json:"far_node_delay_ms"`
	LeaderTypeEnum  core.VCType
	ActiveL         bool `json:"active_l"`

	ProposalDelayNodes map[int]bool `json:"proposal_delay_nodes"`
	// ProposalDelayIntervalMs is that spacing; 0 means 100.
	ProposalDelayIntervalMs int `json:"proposal_delay_interval_ms"`
	// ProposalDelayLateTicketMs (rv_rank only; 0 = off) makes a slow node also hold
	// back its election ticket by this long, so every honest vote window waits for it
	// instead of closing once all n tickets are in. Fault injection, not protocol.
	ProposalDelayLateTicketMs int   `json:"proposal_delay_late_ticket_ms"`
	GC                        bool  `json:"gc"`
	Logging                   bool  `json:"logging"`
	CarryState                bool  `json:"carry_state"`
	LogShares                 bool  `json:"log_shares"`
	RetrySleep                int   `json:"retry_sleep"`
	MaxInflightSeq            int64 `json:"max_inflight_seq"`
	Fixed                     bool  `json:"fixed"`
	PeriodicReq               bool  `json:"periodic_req"`
	CompleteSuite             bool  `json:"complete_suite"`
	LatencyLog                bool  `json:"node_latency_logger"`
	MaxBatchSize              int   `json:"max_batch_size"`
	ConsensusChanSize         int   `json:"consensus_chan_size"`
	ParallelWorkers           bool  `json:"parallel_workers"`

	PilotExecTrace bool `json:"pilot_exec_trace"`

	ProgressStats *bool `json:"progress_stats"`

	Performance PerformanceConfig `json:"performance"`

	// Trigger timeouts (config/timer.go).
	Timer TimerConfig `json:"timer"`

	ProposalMinIntervalMs int            `json:"proposal_min_interval_ms"`
	ProposalGateAtStart   bool           `json:"proposal_gate_at_start"`
	Throttle              ThrottleConfig `json:"throttle"`

	// OracleMode
	OracleMode    bool     `json:"oracle_mode"`
	OracleActions []string `json:"oracle_actions"`
	OracleRandom  bool     `json:"oracle_random"`
	OracleSeed    int64    `json:"oracle_seed"`
	// OracleDecisionDelayMs is how long the oracle sleeps before answering, t
	OracleDecisionDelayMs int `json:"oracle_decision_delay_ms"`

	ViewChangeFetchDelayMs int `json:"view_change_fetch_delay_ms"`

	CheckpointFetch CheckpointFetchConfig `json:"checkpoint_fetch"`

	DataPlane DataPlaneConfig `json:"data_plane"`

	Election          ElectionConfig `json:"election"`
	OracleActionsEnum []core.Action

	EpochMode bool `json:"epoch_mode"`

	ClientRetry           bool   `json:"client_retry"`
	ClientRetryMode       string `json:"client_retry_mode"`
	ClientRetryIntervalMs int    `json:"client_retry_interval_ms"`
	ClientRetryMaxMs      int    `json:"client_retry_max_ms"`

	// DefaultAction names the action (trigger mode + leader policy) every node
	// starts in, e.g. "FixedRoundRobin". Empty keeps the legacy PerformanceRoundRobin.
	DefaultAction string `json:"default_action"`

	// ScenarioMode cycles through Scenarios, moving to the next one every
	// ScenarioGenerations generations. Needs EpochMode, since only epochs move
	// the generation.
	ScenarioMode        bool     `json:"scenario_mode"`
	Scenarios           []string `json:"scenarios"`
	ScenarioGenerations uint64   `json:"scenario_generations"`
	ScenariosEnum       []core.Scenario
	// ScenarioNetworkDelayMs is the one-way delay NetworkDelay and
	// NetworkDelayFCrash add to every node pair; 0 means 170. On an emulated WAN
	// (the hosts file's wan block) it comes on top of each pair's base delay.
	ScenarioNetworkDelayMs int `json:"scenario_network_delay_ms"`

	// Latency-aware leader policy (Aware). Zero values fall back to the defaults
	// in config/aware.go.
	LatencyProbe         bool    `json:"latency_probe"`
	AwareProbeIntervalMs int     `json:"aware_probe_interval_ms"`
	AwareProbeTimeoutMs  int     `json:"aware_probe_timeout_ms"`
	AwareRTTWindowS      int     `json:"aware_rtt_window_s"`
	AwareGraceMs         int     `json:"aware_grace_ms"`
	AwareStalenessEpochs uint64  `json:"aware_staleness_epochs"`
	AwareAlpha           float64 `json:"aware_alpha"`
	AwareEpsilonMs       float64 `json:"aware_epsilon_ms"`
	AwareCandidates      string  `json:"aware_candidates"`

	LearningAgentModel string `json:"learning_agent_model"`

	LearningAgentActions []string `json:"learning_agent_actions"`

	LearningAgentSampling string `json:"learning_agent_sampling"`

	LatencySampleEveryN int64 `json:"latency_sample_every"`

	LearningAgentData string `json:"learning_agent_data"`
	// Poisoning falsifies epoch reports from fixed liar nodes and picks the
	// aggregation every node uses (config/poisoning.go, node/poison.go).
	Poisoning PoisoningConfig `json:"poisoning"`
}

const DefaultScenarioGenerations = 100

const defaultScenarioNetworkDelayMs = 170

// ScenarioNetworkDelay is the NetworkDelay scenarios' one-way delay in ms.
func (c *Config) ScenarioNetworkDelay() int {
	if c.ScenarioNetworkDelayMs > 0 {
		return c.ScenarioNetworkDelayMs
	}
	return defaultScenarioNetworkDelayMs
}

// InitialAction returns the action nodes start in.
func (c *Config) InitialAction() core.Action {
	if c.DefaultAction == "" {
		return core.FixedRoundRobin
	}
	return core.StringtoAction(c.DefaultAction)
}

func ReadCfg(filename string) *Config {
	jsonData, err := os.ReadFile(filename)
	if err != nil {
		fmt.Printf("error reading json file: %v\n", err)
		os.Exit(1)
	}

	config := &Config{}
	err = json.Unmarshal(jsonData, config)
	if err != nil {
		fmt.Printf("error unmarshaling json: %v\n", err)
		os.Exit(1)
	}
	if config.DefaultAction != "" && core.ActiontoString(core.StringtoAction(config.DefaultAction)) != config.DefaultAction {
		fmt.Printf("Invalid default_action in config: %s\n", config.DefaultAction)
		os.Exit(1)
	}

	if config.OracleMode {
		config.OracleActionsEnum = make([]core.Action, len(config.OracleActions))
		for i, actionStr := range config.OracleActions {
			action, err := core.ParseAction(actionStr)
			if err != nil {
				fmt.Printf("Invalid oracle config: oracle_actions: %v\n", err)
				os.Exit(1)
			}
			config.OracleActionsEnum[i] = action
		}
		if len(config.OracleActionsEnum) == 0 {
			fmt.Printf("Invalid oracle config: oracle_actions must be non-empty when oracle_mode is enabled\n")
			os.Exit(1)
		}
	}

	if err := config.ParseScenarios(); err != nil {
		fmt.Printf("Invalid scenario config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateClients(); err != nil {
		fmt.Printf("Invalid client config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateClientRetry(); err != nil {
		fmt.Printf("Invalid client retry config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateThrottle(); err != nil {
		fmt.Printf("Invalid throttle config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidatePerformance(); err != nil {
		fmt.Printf("Invalid performance config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateTimer(); err != nil {
		fmt.Printf("Invalid timer config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateAware(); err != nil {
		fmt.Printf("Invalid aware config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateCheckpointFetch(); err != nil {
		fmt.Printf("Invalid checkpoint_fetch config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateDataPlane(); err != nil {
		fmt.Printf("Invalid data_plane config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateElection(); err != nil {
		fmt.Printf("Invalid election config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateWorkload(); err != nil {
		fmt.Printf("Invalid workload config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateLearningAgent(); err != nil {
		fmt.Printf("Invalid learning agent config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidateLatency(); err != nil {
		fmt.Printf("Invalid latency config: %v\n", err)
		os.Exit(1)
	}

	if err := config.ValidatePoisoning(); err != nil {
		fmt.Printf("Invalid poisoning config: %v\n", err)
		os.Exit(1)
	}

	// config.FaultyNodesNum = (config.NodeNum - 1) / 3

	// // 设置TCP缓冲区默认值（256KB = 256 * 1024 bytes）
	// if config.TCPReadBufferSize == 0 {
	// 	config.TCPReadBufferSize = 256 * 1024
	// }
	// if config.TCPWriteBufferSize == 0 {
	// 	config.TCPWriteBufferSize = 256 * 1024
	// }

	return config
}

// ParseScenarios fills ScenariosEnum and rejects scenario configs that could
// never take effect or would clash with other netem users.
func (c *Config) ParseScenarios() error {
	if !c.ScenarioMode {
		return nil
	}
	if len(c.Scenarios) == 0 {
		return fmt.Errorf("scenarios must be non-empty when scenario_mode is enabled")
	}
	if !c.EpochMode {
		return fmt.Errorf("scenario_mode needs epoch_mode, otherwise the generation never changes")
	}
	if c.ScenarioGenerations == 0 {
		c.ScenarioGenerations = DefaultScenarioGenerations
	}
	if c.ScenarioNetworkDelayMs < 0 {
		return fmt.Errorf("scenario_network_delay_ms must be >= 0 (0 means %d), got %d", defaultScenarioNetworkDelayMs, c.ScenarioNetworkDelayMs)
	}
	c.ScenariosEnum = make([]core.Scenario, len(c.Scenarios))
	for i, name := range c.Scenarios {
		scenario, ok := core.StringToScenario(name)
		if !ok {
			return fmt.Errorf("unknown scenario %q", name)
		}
		if scenario == core.ScenarioProposalDelay {
			if err := c.validateScenarioProposalDelayNodes(); err != nil {
				return err
			}
		}
		if scenario == core.ScenarioNetworkDelayFCrash {
			if err := c.validateScenarioDeadNodes(); err != nil {
				return err
			}
		}
		if scenario == core.ScenarioThrottle {
			if err := c.validateScenarioThrottle(); err != nil {
				return err
			}
		}
		c.ScenariosEnum[i] = scenario
	}
	if c.Throttle.Enabled {
		// In scenario mode the scenario owns the throttle, as it owns dead and
		// proposalDelay: nodes only allow a gate in Throttle generations, so a
		// throttle enabled outside that scenario would never bite.
		return fmt.Errorf("throttle.enabled is for runs without scenario_mode; in scenario mode list \"Throttle\" in scenarios instead")
	}
	return nil
}

// ThrottleScenarioMode reports whether the throttle is driven by the Throttle
// scenario: the client runs its throttle manager only in Throttle generations,
// with the strategy taken from each generation's leader policy.
// ProgressStatsEnabled reports whether nodes log the PROGRESS lines: on unless
// progress_stats is set to false.
func (c *Config) ProgressStatsEnabled() bool {
	return c.ProgressStats == nil || *c.ProgressStats
}

func (c *Config) ThrottleScenarioMode() bool {
	for _, s := range c.ScenariosEnum {
		if s == core.ScenarioThrottle {
			return true
		}
	}
	return false
}

// validateScenarioThrottle checks what the Throttle scenario needs
func (c *Config) validateScenarioThrottle() error {
	if c.ProposalMinIntervalMs <= 0 {
		return fmt.Errorf("Throttle needs proposal_min_interval_ms > 0, otherwise the gate does nothing")
	}
	if c.ProposalGateAtStart {
		return fmt.Errorf("Throttle and proposal_gate_at_start both drive the gate; proposal_gate_at_start is for calibration runs with no controller")
	}
	if k := c.ThrottleSlots(); k < 1 || int64(k) > c.NodeNum {
		return fmt.Errorf("Throttle needs 1..%d slots, got %d", c.NodeNum, k)
	}
	return nil
}

// validateScenarioDeadNodes checks the nodes_dead set NetworkDelayFCrash will
// crash: exactly f nodes
func (c *Config) validateScenarioDeadNodes() error {
	dead, err := c.exactlyFNodes(core.ScenarioNetworkDelayFCrash, "nodes_dead", c.NodesDead)
	if err != nil {
		return err
	}
	for _, id := range dead {
		if id == EpochAggregatorNodeID {
			return fmt.Errorf("NetworkDelayFCrash: node %d cannot be dead, it leads the coordination plane", EpochAggregatorNodeID)
		}
	}
	return nil
}

// validateScenarioProposalDelayNodes checks the proposal_delay_nodes set the
// ProposalDelay scenario slows down: exactly f nodes
func (c *Config) validateScenarioProposalDelayNodes() error {
	_, err := c.exactlyFNodes(core.ScenarioProposalDelay, "proposal_delay_nodes", c.ProposalDelayNodes)
	return err
}

// exactlyFNodes returns the ids set true in set, sorted, after checking that
// each is in 1..node_num and that there are exactly f = (node_num-1)/3 of them.
// Explicit false entries are ignored.
func (c *Config) exactlyFNodes(scenario core.Scenario, key string, set map[int]bool) ([]int, error) {
	name := core.ScenarioToString(scenario)
	f := int((c.NodeNum - 1) / 3)
	if f == 0 {
		return nil, fmt.Errorf("%s needs node_num >= 4 so f >= 1, got node_num %d", name, c.NodeNum)
	}
	var ids []int
	for id, on := range set {
		if !on {
			continue
		}
		if id < 1 || int64(id) > c.NodeNum {
			return nil, fmt.Errorf("%s: %s has node %d outside 1..%d", name, key, id, c.NodeNum)
		}
		ids = append(ids, id)
	}
	// set is a map, so iteration order is random; sort for a stable message.
	sort.Ints(ids)
	if len(ids) != f {
		return nil, fmt.Errorf("%s needs exactly f = %d nodes set in %s for node_num %d, got %d %v",
			name, f, key, c.NodeNum, len(ids), ids)
	}
	return ids, nil
}
