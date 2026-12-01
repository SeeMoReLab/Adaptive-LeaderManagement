package config

// Timer config: trigger timeouts (node/triggerManager.go), Fixed/Perf backoff, epoch and coordination-plane timers.

import (
	"fmt"
	"time"
)

const (
	defaultPeriodicTriggerTimeout = 10 * time.Second
	defaultFixedTriggerTimeout    = 150 * time.Millisecond
	defaultEpochTimer             = 45 * time.Second
	defaultCoordTimeout           = 5 * time.Second
)

type TimerConfig struct {
	PeriodicTriggerTimeoutMs     int                `json:"periodic_trigger_timeout_ms"`
	FixedTriggerTimeoutMs        int                `json:"fixed_trigger_timeout_ms"`
	FixedNewViewTimeoutMs        int                `json:"fixed_new_view_timeout_ms"`
	FixedTimersShared            bool               `json:"fixed_timers_shared"`
	RelaxedFixedTriggerTimeoutMs int                `json:"relaxed_fixed_trigger_timeout_ms"`
	EpochTimerMs                 int                `json:"epoch_timer_ms"`
	FirstEpochMs                 int                `json:"first_epoch_ms"`
	EpochGrid                    bool               `json:"epoch_grid"`
	FixedBackoff                 FixedBackoffConfig `json:"fixed_backoff"`
	CoordTimeoutMs               int                `json:"coord_timeout_ms"`
}

type FixedBackoffConfig struct {
	Enabled bool `json:"enabled"`
	StepMs  int  `json:"step_ms"`
	CapMs   int  `json:"cap_ms"`
}

func (c *Config) EpochTimer() time.Duration {
	return msOrDefault(c.Timer.EpochTimerMs, defaultEpochTimer)
}

func (c *Config) EpochTimerFor(gen uint64) time.Duration {
	if gen == 1 && c.Timer.FirstEpochMs > 0 {
		return time.Duration(c.Timer.FirstEpochMs) * time.Millisecond
	}
	return c.EpochTimer()
}

func (c *Config) CoordTimeout() time.Duration {
	return msOrDefault(c.Timer.CoordTimeoutMs, defaultCoordTimeout)
}

const defaultOracleDecisionDelay = 100 * time.Millisecond

func (c *Config) OracleDecisionDelay() time.Duration {
	return msOrDefault(c.OracleDecisionDelayMs, defaultOracleDecisionDelay)
}

func (c *Config) PeriodicTriggerTimeout() time.Duration {
	return msOrDefault(c.Timer.PeriodicTriggerTimeoutMs, defaultPeriodicTriggerTimeout)
}

func (c *Config) fixedTimeouts() (progress, newView time.Duration) {
	progress = msOrDefault(c.Timer.FixedTriggerTimeoutMs, defaultFixedTriggerTimeout)
	return progress, msOrDefault(c.Timer.FixedNewViewTimeoutMs, progress)
}

func (c *Config) FixedProgressTimeout() time.Duration {
	progress, newView := c.fixedTimeouts()
	if c.Timer.FixedTimersShared {
		return max(progress, newView)
	}
	return progress
}

func (c *Config) FixedNewViewTimeout() time.Duration {
	progress, newView := c.fixedTimeouts()
	if c.Timer.FixedTimersShared {
		return max(progress, newView)
	}
	return newView
}

func (c *Config) FixedBackoffStep() time.Duration {
	return msOrDefault(c.Timer.FixedBackoff.StepMs, c.FixedProgressTimeout())
}

func (c *Config) FixedBackoffCap() time.Duration {
	return msOrDefault(c.Timer.FixedBackoff.CapMs, c.PeriodicTriggerTimeout())
}

const defaultProposalDelayInterval = 100 * time.Millisecond

func (c *Config) ProposalDelayInterval() time.Duration {
	return msOrDefault(c.ProposalDelayIntervalMs, defaultProposalDelayInterval)
}

const defaultViewChangeFetchDelay = 20 * time.Millisecond

func (c *Config) ViewChangeFetchDelay() time.Duration {
	return msOrDefault(c.ViewChangeFetchDelayMs, defaultViewChangeFetchDelay)
}

func msOrDefault(ms int, def time.Duration) time.Duration {
	if ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return def
}

func (c *Config) ValidateTimer() error {
	t := c.Timer
	if t.PeriodicTriggerTimeoutMs < 0 || t.FixedTriggerTimeoutMs < 0 || t.FixedNewViewTimeoutMs < 0 || t.EpochTimerMs < 0 || t.CoordTimeoutMs < 0 {
		return fmt.Errorf("timer: timeouts must be >= 0 (0 means default), got %+v", t)
	}
	if t.FirstEpochMs < 0 {
		return fmt.Errorf("timer: first_epoch_ms must be >= 0 (0 means epoch_timer_ms), got %d", t.FirstEpochMs)
	}
	if t.FirstEpochMs > 0 && t.EpochGrid {
		return fmt.Errorf("timer: first_epoch_ms (%d) cannot be combined with epoch_grid, which assumes equal epochs",
			t.FirstEpochMs)
	}
	if t.RelaxedFixedTriggerTimeoutMs != 0 {
		return fmt.Errorf("timer: relaxed_fixed_trigger_timeout_ms was removed (Fixed/Perf timeouts no longer "+
			"depend on the scenario); set fixed_trigger_timeout_ms (progress) and fixed_new_view_timeout_ms instead, got %d",
			t.RelaxedFixedTriggerTimeoutMs)
	}
	if b := t.FixedBackoff; b.StepMs < 0 || b.CapMs < 0 {
		return fmt.Errorf("timer: fixed_backoff step_ms and cap_ms must be >= 0 (0 means default), got %+v", b)
	}
	if t.FixedBackoff.Enabled {
		if cp := c.FixedBackoffCap(); cp < c.FixedProgressTimeout() || cp < c.FixedNewViewTimeout() {
			return fmt.Errorf("timer: fixed_backoff cap %v is below the Fixed timeouts (progress %v, new-view %v)",
				cp, c.FixedProgressTimeout(), c.FixedNewViewTimeout())
		}
	}
	if c.ProposalDelayIntervalMs < 0 {
		return fmt.Errorf("proposal_delay_interval_ms must be >= 0 (0 means 100), got %d", c.ProposalDelayIntervalMs)
	}
	if c.OracleDecisionDelayMs < 0 {
		return fmt.Errorf("oracle_decision_delay_ms must be >= 0 (0 means 100), got %d", c.OracleDecisionDelayMs)
	}
	if c.ViewChangeFetchDelayMs < 0 {
		return fmt.Errorf("view_change_fetch_delay_ms must be >= 0 (0 means 20), got %d", c.ViewChangeFetchDelayMs)
	}
	return nil
}
