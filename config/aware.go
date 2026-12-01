package config

import (
	"fmt"
	"time"

	"github.com/michael112233/pbft/core"
)

// Aware candidate-list rules (aware_candidates).
const (
	// AwareCandidatesPad: threshold set padded with the next-best nodes by
	// (score, id) up to 2f+1, ordered by (score, id). The pilot rule.
	AwareCandidatesPad = "pad"
	// AwareCandidatesThresholdOrAll: threshold set if it has 2f+1 nodes, else
	// every node; ordered by id.
	AwareCandidatesThresholdOrAll = "threshold_or_all"
	// AwareCandidatesAllByScore: every node, ordered by (score, id). Each
	// generation starts at the best node and a view change moves one down the
	// list (cands[(c-1) mod n]), so a healthy generation keeps the best node.
	AwareCandidatesAllByScore = "all_by_score"
)

const (
	defaultAwareProbeInterval   = 500 * time.Millisecond
	defaultAwareProbeTimeout    = 2 * time.Second
	defaultAwareRTTWindow       = 10 * time.Second
	defaultAwareGrace           = 500 * time.Millisecond
	defaultAwareStalenessEpochs = 3
	defaultAwareAlpha           = 0.1
	defaultAwareEpsilonMs       = 1.0
	defaultAwareCandidates      = AwareCandidatesThresholdOrAll
)

func (c *Config) AwareProbeInterval() time.Duration {
	if c.AwareProbeIntervalMs > 0 {
		return time.Duration(c.AwareProbeIntervalMs) * time.Millisecond
	}
	return defaultAwareProbeInterval
}

func (c *Config) AwareProbeTimeout() time.Duration {
	if c.AwareProbeTimeoutMs > 0 {
		return time.Duration(c.AwareProbeTimeoutMs) * time.Millisecond
	}
	return defaultAwareProbeTimeout
}

func (c *Config) AwareRTTWindow() time.Duration {
	if c.AwareRTTWindowS > 0 {
		return time.Duration(c.AwareRTTWindowS) * time.Second
	}
	return defaultAwareRTTWindow
}

func (c *Config) AwareGrace() time.Duration {
	if c.AwareGraceMs > 0 {
		return time.Duration(c.AwareGraceMs) * time.Millisecond
	}
	return defaultAwareGrace
}

func (c *Config) AwareStaleness() uint64 {
	if c.AwareStalenessEpochs > 0 {
		return c.AwareStalenessEpochs
	}
	return defaultAwareStalenessEpochs
}

func (c *Config) AwareAlphaFraction() float64 {
	if c.AwareAlpha > 0 {
		return c.AwareAlpha
	}
	return defaultAwareAlpha
}

func (c *Config) AwareEpsilon() float64 {
	if c.AwareEpsilonMs > 0 {
		return c.AwareEpsilonMs
	}
	return defaultAwareEpsilonMs
}

func (c *Config) AwareCandidateRule() string {
	if c.AwareCandidates != "" {
		return c.AwareCandidates
	}
	return defaultAwareCandidates
}

func (c *Config) AwareCoordination() bool {
	// Aware needs epoch_mode: its RTT rows reach every node only through the
	// committed report sets. Without epochs there are no reports, no coordination
	// plane and no candidate list, so FixedAware falls back to rotating over all n
	// nodes (awareState.leader), and there is nothing for the grace or rotation to
	// protect.
	if !c.EpochMode {
		return false
	}
	if c.InitialAction().Policy == core.PolicyAware {
		return true
	}
	names := c.LearningAgentActionNames()
	if c.OracleMode {
		names = c.OracleActions
	}
	for _, name := range names {
		if action, err := core.ParseAction(name); err == nil && action.Policy == core.PolicyAware {
			return true
		}
	}
	return false
}

func (c *Config) ValidateAware() error {
	switch c.AwareCandidateRule() {
	case AwareCandidatesPad, AwareCandidatesThresholdOrAll, AwareCandidatesAllByScore:
	default:
		return fmt.Errorf("aware_candidates must be %q, %q or %q, got %q",
			AwareCandidatesPad, AwareCandidatesThresholdOrAll, AwareCandidatesAllByScore, c.AwareCandidates)
	}

	if f := uint64((c.NodeNum - 1) / 3); c.AwareCoordination() && c.AwareStaleness() < f {
		return fmt.Errorf("aware_staleness_epochs must be at least f = %d when an Aware action can run (CP leader rotation), got %d",
			f, c.AwareStaleness())
	}
	return nil
}
