package config

// Report-poisoning experiment harness (node/poison.go): up to f liars, node 4 among them, falsify epoch reports.

import (
	"fmt"
	"sort"

	"github.com/michael112233/pbft/core"
)

const (
	PoisonNone          = "none"
	PoisonRandom        = "random"
	PoisonTargetedWorst = "targeted_worst"

	AggregationMedian = "median"
	AggregationMean   = "mean"
)

const (
	defaultPoisonRandomFactor     = 5.0
	defaultPoisonTargetedHighRate = 41667.0
)

type PoisoningConfig struct {
	Strategy         string              `json:"strategy"`
	Aggregation      string              `json:"aggregation"`
	Liars            map[int]bool        `json:"liars"`
	Seed             int64               `json:"seed"`
	RandomFactor     float64             `json:"random_factor"`
	TargetedHighRate float64             `json:"targeted_high_rate"`
	Promote          map[string][]string `json:"promote"`
}

func (c *Config) PoisonStrategy() string {
	if c.Poisoning.Strategy == "" {
		return PoisonNone
	}
	return c.Poisoning.Strategy
}

func (c *Config) EpochAggregation() string {
	if c.Poisoning.Aggregation == "" {
		return AggregationMedian
	}
	return c.Poisoning.Aggregation
}

func (c *Config) PoisonRandomFactor() float64 {
	if c.Poisoning.RandomFactor > 0 {
		return c.Poisoning.RandomFactor
	}
	return defaultPoisonRandomFactor
}

func (c *Config) PoisonTargetedHighRate() float64 {
	if c.Poisoning.TargetedHighRate > 0 {
		return c.Poisoning.TargetedHighRate
	}
	return defaultPoisonTargetedHighRate
}

func (c *Config) PoisonLiars() []int {
	if c.PoisonStrategy() == PoisonNone {
		return nil
	}
	var ids []int
	for id, on := range c.Poisoning.Liars {
		if on {
			ids = append(ids, id)
		}
	}
	sort.Ints(ids)
	return ids
}

func (c *Config) PoisonPromoted(scenario string, action core.Action) bool {
	for _, name := range c.Poisoning.Promote[scenario] {
		if core.StringtoAction(name) == action {
			return true
		}
	}
	return false
}

func (c *Config) ValidatePoisoning() error {
	switch c.EpochAggregation() {
	case AggregationMedian, AggregationMean:
	default:
		return fmt.Errorf("poisoning.aggregation must be %q or %q, got %q", AggregationMedian, AggregationMean, c.Poisoning.Aggregation)
	}
	strategy := c.PoisonStrategy()
	switch strategy {
	case PoisonNone:
		return nil
	case PoisonRandom, PoisonTargetedWorst:
	default:
		return fmt.Errorf("poisoning.strategy must be %q, %q or %q, got %q", PoisonNone, PoisonRandom, PoisonTargetedWorst, c.Poisoning.Strategy)
	}
	if !c.EpochMode {
		return fmt.Errorf("poisoning.strategy %s needs epoch_mode: it falsifies epoch reports", strategy)
	}
	if c.Poisoning.RandomFactor < 0 || c.Poisoning.TargetedHighRate < 0 {
		return fmt.Errorf("poisoning.random_factor and poisoning.targeted_high_rate must be >= 0 (0 means the default)")
	}
	f := int((c.NodeNum - 1) / 3)
	liars := c.PoisonLiars()
	if len(liars) < 1 || len(liars) > f {
		return fmt.Errorf("poisoning.liars must hold 1..f = %d nodes, got %v", f, liars)
	}
	hasLeader := false
	for _, id := range liars {
		if id < 1 || int64(id) > c.NodeNum {
			return fmt.Errorf("poisoning.liars has node %d outside 1..%d", id, c.NodeNum)
		}
		if id == EpochAggregatorNodeID {
			hasLeader = true
		}
		if c.NodesDead[id] && (!c.ScenarioMode || c.scenarioListed(core.ScenarioNetworkDelayFCrash)) {
			return fmt.Errorf("poisoning.liars: node %d is also in nodes_dead; a liar must stay up to report", id)
		}
	}
	if !hasLeader {
		return fmt.Errorf("poisoning.liars must include the coordination-plane leader, node %d: it builds the lies", EpochAggregatorNodeID)
	}
	for scenario, actions := range c.Poisoning.Promote {
		if _, ok := core.StringToScenario(scenario); !ok {
			return fmt.Errorf("poisoning.promote: unknown scenario %q", scenario)
		}
		for _, name := range actions {
			if core.ActiontoString(core.StringtoAction(name)) != name {
				return fmt.Errorf("poisoning.promote[%s]: unknown action %q", scenario, name)
			}
		}
	}
	return nil
}

func (c *Config) scenarioListed(scenario core.Scenario) bool {
	if !c.ScenarioMode {
		return false
	}
	for _, name := range c.Scenarios {
		if s, ok := core.StringToScenario(name); ok && s == scenario {
			return true
		}
	}
	return false
}
