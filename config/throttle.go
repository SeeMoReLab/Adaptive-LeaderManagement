package config

// Targeted proposal throttling (client/throttlemanager.go, node/proposalgate.go): k = f slots aimed at leaders.

import (
	"fmt"
	"time"
)

const (
	ThrottleStrategyRoundRobin = "roundrobin"
	ThrottleStrategyElection   = "election"

	defaultThrottlePrep   = 2 * time.Second
	defaultThrottleTenure = 10 * time.Second
)

type ThrottleConfig struct {
	Enabled  bool   `json:"enabled"`
	Strategy string `json:"strategy"`
	Slots    int    `json:"slots"`
	PrepMs   int    `json:"prep_ms"`
	TenureMs int    `json:"tenure_ms"`
}

func (c *Config) ThrottlePrep() time.Duration {
	if c.Throttle.PrepMs > 0 {
		return time.Duration(c.Throttle.PrepMs) * time.Millisecond
	}
	return defaultThrottlePrep
}

func (c *Config) ThrottleTenure() time.Duration {
	if c.Throttle.TenureMs > 0 {
		return time.Duration(c.Throttle.TenureMs) * time.Millisecond
	}
	return defaultThrottleTenure
}

func (c *Config) ThrottleSlots() int {
	if c.Throttle.Slots > 0 {
		return c.Throttle.Slots
	}
	return int((c.NodeNum - 1) / 3)
}

func (c *Config) ProposalMinInterval() time.Duration {
	if c.ProposalMinIntervalMs > 0 {
		return time.Duration(c.ProposalMinIntervalMs) * time.Millisecond
	}
	return 0
}

func (c *Config) ValidateThrottle() error {
	if c.ProposalMinIntervalMs < 0 {
		return fmt.Errorf("proposal_min_interval_ms must not be negative, got %d", c.ProposalMinIntervalMs)
	}
	if c.ProposalGateAtStart && c.ProposalMinIntervalMs <= 0 {
		return fmt.Errorf("proposal_gate_at_start needs proposal_min_interval_ms > 0")
	}
	if !c.Throttle.Enabled {
		return nil
	}
	switch c.Throttle.Strategy {
	case ThrottleStrategyRoundRobin, ThrottleStrategyElection:
	default:
		return fmt.Errorf("throttle.strategy must be %q or %q, got %q",
			ThrottleStrategyRoundRobin, ThrottleStrategyElection, c.Throttle.Strategy)
	}
	if c.ProposalMinIntervalMs <= 0 {
		return fmt.Errorf("throttle.enabled needs proposal_min_interval_ms > 0, otherwise the gate does nothing")
	}
	if k := c.ThrottleSlots(); k < 1 || int64(k) > c.NodeNum {
		return fmt.Errorf("throttle needs 1..%d slots, got %d", c.NodeNum, k)
	}
	if c.Throttle.Slots < 0 {
		return fmt.Errorf("throttle.slots must not be negative, got %d", c.Throttle.Slots)
	}
	if c.ProposalGateAtStart {
		return fmt.Errorf("throttle.enabled and proposal_gate_at_start both drive the gate; proposal_gate_at_start is for calibration runs with no controller")
	}
	return nil
}
