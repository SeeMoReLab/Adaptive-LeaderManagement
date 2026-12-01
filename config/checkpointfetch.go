package config

import (
	"fmt"
	"time"
)

const defaultCheckpointFetchDelay = 200 * time.Millisecond

type CheckpointFetchConfig struct {
	Enabled bool `json:"enabled"`
	DelayMs int  `json:"delay_ms"`
}

func (c *Config) CheckpointFetchDelay() time.Duration {
	return msOrDefault(c.CheckpointFetch.DelayMs, defaultCheckpointFetchDelay)
}

const checkpointFetchRetryFactor = 5

func (c *Config) CheckpointFetchRetry() time.Duration {
	return checkpointFetchRetryFactor * c.CheckpointFetchDelay()
}

func (c *Config) ValidateCheckpointFetch() error {
	if c.CheckpointFetch.DelayMs < 0 {
		return fmt.Errorf("checkpoint_fetch.delay_ms must be >= 0 (0 means 200), got %d", c.CheckpointFetch.DelayMs)
	}
	return nil
}
