package config

import "fmt"

// Latency reward

// LatencySampleEvery is k: every k-th slot is measured, 0 = off (also for a nil
// config, as some hub tests build nodes without one).
func (c *Config) LatencySampleEvery() int64 {
	if c != nil && c.LatencySampleEveryN > 0 {
		return c.LatencySampleEveryN
	}
	return 0
}

// LatencySampled reports whether slot seq carries a latency sample.
func (c *Config) LatencySampled(seq int64) bool {
	k := c.LatencySampleEvery()
	return k > 0 && seq%k == 0
}

func (c *Config) ValidateLatency() error {
	if c.LatencySampleEveryN < 0 {
		return fmt.Errorf("latency_sample_every must be >= 0, got %d", c.LatencySampleEveryN)
	}
	if c.LatencySampleEvery() > 0 && c.DataPlaneLinear() {
		return fmt.Errorf("latency_sample_every is not implemented for data_plane.mode %q", DataPlaneLinear)
	}
	// A multi-objective agent must never run on a placeholder latency.
	if model := c.LearningAgentModelName(); c.usesLearningAgent() && isMultiObjectiveModel(model) && c.LatencySampleEvery() == 0 {
		return fmt.Errorf("learning_agent_model %q needs latency_sample_every > 0 (it learns from the measured latency)", model)
	}
	return nil
}
