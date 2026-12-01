package config

// Learning-agent config (model, sampling, data, actions): read by the Python agent, validated here.

import (
	"fmt"
	"slices"
	"strings"

	"github.com/michael112233/pbft/core"
)

const (
	LearningAgentQuadRFN7  = "quadrf_n7"
	LearningAgentQuadRFWAN = "quadrf_wan"
	LearningAgentGPN7      = "gp_n7"
	LearningAgentEpsGPN7   = "eps_gp_n7"
	LearningAgentLinUCBN7  = "linucb_n7"
	LearningAgentLinTSN7   = "lints_n7"
	LearningAgentPPON7     = "ppo_n7"
	LearningAgentGPWAN     = "gp_wan"
)

var learningAgentModels = []string{
	LearningAgentQuadRFN7, LearningAgentQuadRFWAN, LearningAgentGPN7, LearningAgentEpsGPN7,
	LearningAgentLinUCBN7, LearningAgentLinTSN7, LearningAgentPPON7, LearningAgentGPWAN,
}

func isMultiObjectiveModel(model string) bool {
	return model == LearningAgentQuadRFWAN || model == LearningAgentGPWAN
}

func isQuadRFModel(model string) bool {
	return model == LearningAgentQuadRFN7 || model == LearningAgentQuadRFWAN
}

const (
	LearningAgentSamplingResample   = "resample"
	LearningAgentSamplingExpWeights = "exp_weights"
)

const LearningAgentDataLive = "live"

var (
	defaultQuadRFN7Actions = []string{
		"PeriodicRoundRobin", "PeriodicElection", "PerformanceRoundRobin",
		"PerformanceElection", "FixedRoundRobin",
	}
	defaultQuadRFWANActions = []string{
		"FixedRoundRobin", "FixedAware", "PeriodicRoundRobin",
		"PeriodicElection", "PerformanceRoundRobin", "PerformanceElection",
	}
)

func (c *Config) LearningAgentModelName() string {
	if c.LearningAgentModel != "" {
		return c.LearningAgentModel
	}
	return LearningAgentQuadRFN7
}

func (c *Config) LearningAgentSamplingName() string {
	if c.LearningAgentSampling != "" {
		return c.LearningAgentSampling
	}
	return LearningAgentSamplingResample
}

func (c *Config) LearningAgentActionNames() []string {
	if len(c.LearningAgentActions) > 0 {
		return c.LearningAgentActions
	}
	if isMultiObjectiveModel(c.LearningAgentModelName()) {
		return defaultQuadRFWANActions
	}
	return defaultQuadRFN7Actions
}

func (c *Config) LearningAgentActionAllowed(action core.Action) bool {
	for _, name := range c.LearningAgentActionNames() {
		if name == core.ActiontoString(action) {
			return true
		}
	}
	return false
}

func (c *Config) usesLearningAgent() bool {
	return c.EpochMode && !c.OracleMode
}

func (c *Config) ValidateLearningAgent() error {
	model := c.LearningAgentModelName()
	if !slices.Contains(learningAgentModels, model) {
		return fmt.Errorf("learning_agent_model must be one of %s, got %q",
			strings.Join(learningAgentModels, ", "), c.LearningAgentModel)
	}
	if !isQuadRFModel(model) && c.LearningAgentSamplingName() != LearningAgentSamplingResample {
		return fmt.Errorf("learning_agent_sampling %q applies only to the quadrf models; remove it for %q",
			c.LearningAgentSampling, model)
	}
	switch c.LearningAgentSamplingName() {
	case LearningAgentSamplingResample, LearningAgentSamplingExpWeights:
	default:
		return fmt.Errorf("learning_agent_sampling must be %q or %q, got %q",
			LearningAgentSamplingResample, LearningAgentSamplingExpWeights, c.LearningAgentSampling)
	}
	if c.LearningAgentData != "" && c.LearningAgentData != LearningAgentDataLive {
		return fmt.Errorf("learning_agent_data %q is no longer supported: the agent learns only from "+
			"live data; remove the key", c.LearningAgentData)
	}
	actions := c.LearningAgentActionNames()
	if len(actions) < 2 {
		return fmt.Errorf("learning_agent_actions needs at least 2 actions, got %v", actions)
	}
	seen := make(map[string]bool, len(actions))
	for _, name := range actions {
		if _, err := core.ParseAction(name); err != nil {
			return fmt.Errorf("learning_agent_actions: %v", err)
		}
		if seen[name] {
			return fmt.Errorf("learning_agent_actions lists %q twice", name)
		}
		seen[name] = true
	}
	if c.usesLearningAgent() && !c.LearningAgentActionAllowed(c.InitialAction()) {
		return fmt.Errorf("default_action %q is not in learning_agent_actions %v",
			core.ActiontoString(c.InitialAction()), actions)
	}
	return nil
}
