package config

// Election policy config: mode ("rv_rank" default, or "vdf"), VDF range, rv_rank vote window, VRF beacon.

import (
	"fmt"
	"time"
)

const (
	ElectionModeVDF    = "vdf"
	ElectionModeRVRank = "rv_rank"
)

const defaultElectionBeacon = "pbft-testbed-beacon"

const defaultElectionWindowMs = 350

type ElectionConfig struct {
	Mode            string `json:"mode"`
	SingleCandidate *bool  `json:"single_candidate"`
	MinVDFDelay     *int   `json:"min_vdf_delay"`
	MaxVDFDelay     *int   `json:"max_vdf_delay"`
	WindowMs        int    `json:"window_ms"`
	WindowStepMs    int    `json:"window_step_ms"`
	WindowCapMs     int    `json:"window_cap_ms"`
	Beacon          string `json:"beacon"`
}

func (c *Config) ElectionRVRank() bool {
	return c.Election.Mode == "" || c.Election.Mode == ElectionModeRVRank
}

func (c *Config) ElectionWindow() time.Duration {
	ms := c.Election.WindowMs
	if ms == 0 {
		ms = defaultElectionWindowMs
	}
	return time.Duration(ms) * time.Millisecond
}

func (c *Config) ElectionWindowStep() time.Duration {
	return time.Duration(c.Election.WindowStepMs) * time.Millisecond
}

func (c *Config) ElectionWindowCap() time.Duration {
	return msOrDefault(c.Election.WindowCapMs, c.PeriodicTriggerTimeout())
}

func (c *Config) ElectionBeacon() string {
	if c.Election.Beacon == "" {
		return defaultElectionBeacon
	}
	return c.Election.Beacon
}

func (c *Config) ElectionSingleCandidateEnabled() bool {
	return c.Election.SingleCandidate == nil || *c.Election.SingleCandidate
}

func (c *Config) ElectionMinVDFDelay() int { return intOrZero(c.Election.MinVDFDelay) }
func (c *Config) ElectionMaxVDFDelay() int { return intOrZero(c.Election.MaxVDFDelay) }

func intOrZero(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

func (c *Config) ValidateElection() error {
	if min, max := c.ElectionMinVDFDelay(), c.ElectionMaxVDFDelay(); min < 0 || min > max {
		return fmt.Errorf("election VDF range must satisfy 0 <= min_vdf_delay <= max_vdf_delay, got %d..%d", min, max)
	}
	switch c.Election.Mode {
	case "", ElectionModeVDF, ElectionModeRVRank:
	default:
		return fmt.Errorf("election.mode must be %q or %q, got %q", ElectionModeVDF, ElectionModeRVRank, c.Election.Mode)
	}
	if c.Election.WindowMs < 0 {
		return fmt.Errorf("election.window_ms must be >= 0, got %d", c.Election.WindowMs)
	}
	if c.Election.WindowStepMs < 0 || c.Election.WindowCapMs < 0 {
		return fmt.Errorf("election.window_step_ms and window_cap_ms must be >= 0 (cap 0 means periodic_trigger_timeout_ms), got %d and %d",
			c.Election.WindowStepMs, c.Election.WindowCapMs)
	}
	if c.ElectionRVRank() && c.Election.WindowStepMs > 0 && c.ElectionWindowCap() < c.ElectionWindow() {
		return fmt.Errorf("election.window_cap_ms %v is below window_ms %v", c.ElectionWindowCap(), c.ElectionWindow())
	}
	if c.ProposalDelayLateTicketMs < 0 {
		return fmt.Errorf("proposal_delay_late_ticket_ms must be >= 0, got %d", c.ProposalDelayLateTicketMs)
	}
	if c.ProposalDelayLateTicketMs > 0 && !c.ElectionRVRank() {
		return fmt.Errorf("proposal_delay_late_ticket_ms needs election.mode %q", ElectionModeRVRank)
	}
	return nil
}

func (c *Config) ProposalDelayLateTicket() time.Duration {
	return time.Duration(c.ProposalDelayLateTicketMs) * time.Millisecond
}
