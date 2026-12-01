package config

// Perf trigger config: per-view throughput measurement and the bar (node/perftimer.go).

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

const (
	PerfViewStrategyMax  = "max"
	PerfViewStrategyMean = "mean"

	defaultPerfIntervalSlots = 250
	defaultPerfWindowDelay   = 3
	defaultPerfGrace         = 1 * time.Second

	defaultPerfMaxThroughput = 160.0
	defaultPerfBarFactor     = 0.91
	defaultPerfViewStrategy  = PerfViewStrategyMax
)

type PerformanceConfig struct {
	Enabled              bool    `json:"enabled"`
	ViewStrategy         string  `json:"view_strategy"`
	WindowDelaySlots     int64   `json:"window_delay_slots"`
	IntervalSlots        int64   `json:"interval_slots"`
	GraceMs              int     `json:"grace_ms"`
	BarFactor            float64 `json:"bar_factor"`
	DefaultMaxThroughput float64 `json:"default_max_throughput"`
}

func (p *PerformanceConfig) UnmarshalJSON(data []byte) error {
	switch string(bytes.TrimSpace(data)) {
	case "true":
		*p = PerformanceConfig{Enabled: true}
		return nil
	case "false", "null":
		*p = PerformanceConfig{}
		return nil
	}
	type plain PerformanceConfig
	var v plain
	if err := json.Unmarshal(data, &v); err != nil {
		return fmt.Errorf("performance: want true/false or an object: %w", err)
	}
	*p = PerformanceConfig(v)
	return nil
}

func (c *Config) PerfIntervalSlots() int64 {
	if c.Performance.IntervalSlots > 0 {
		return c.Performance.IntervalSlots
	}
	return defaultPerfIntervalSlots
}

func (c *Config) PerfWindowDelaySlots() int64 {
	switch {
	case c.Performance.WindowDelaySlots > 0:
		return c.Performance.WindowDelaySlots
	case c.Performance.WindowDelaySlots < 0:
		return 0
	}
	return defaultPerfWindowDelay
}

func (c *Config) PerfGrace() time.Duration {
	switch {
	case c.Performance.GraceMs > 0:
		return time.Duration(c.Performance.GraceMs) * time.Millisecond
	case c.Performance.GraceMs < 0:
		return 0
	}
	return defaultPerfGrace
}

func (c *Config) PerfBarFactor() float64 {
	if c.Performance.BarFactor > 0 {
		return c.Performance.BarFactor
	}
	return defaultPerfBarFactor
}

func (c *Config) PerfDefaultMaxThroughput() float64 {
	if c.Performance.DefaultMaxThroughput > 0 {
		return c.Performance.DefaultMaxThroughput
	}
	return defaultPerfMaxThroughput
}

func (c *Config) PerfDefaultBar() float64 {
	return c.PerfBarFactor() * c.PerfDefaultMaxThroughput()
}

func (c *Config) PerfViewStrategy() string {
	if c.Performance.ViewStrategy != "" {
		return c.Performance.ViewStrategy
	}
	return defaultPerfViewStrategy
}

func (c *Config) ValidatePerformance() error {
	switch c.PerfViewStrategy() {
	case PerfViewStrategyMax, PerfViewStrategyMean:
	default:
		return fmt.Errorf("performance.view_strategy must be %q or %q, got %q",
			PerfViewStrategyMax, PerfViewStrategyMean, c.Performance.ViewStrategy)
	}
	if c.Performance.IntervalSlots < 0 {
		return fmt.Errorf("performance.interval_slots must be >= 0, got %d", c.Performance.IntervalSlots)
	}
	if f := c.Performance.BarFactor; f < 0 || f > 1 {
		return fmt.Errorf("performance.bar_factor must be in (0, 1], got %g", f)
	}
	if c.Performance.DefaultMaxThroughput < 0 {
		return fmt.Errorf("performance.default_max_throughput must be >= 0, got %g", c.Performance.DefaultMaxThroughput)
	}
	return nil
}
