package node

import (
	"fmt"
	"time"

	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/logger"
)

type NodeTrigger interface {
	stopPerfTimer()
}

type TriggerManager struct {
	progressTimeoutValue time.Duration
	newViewTimeoutValue  time.Duration
	triggerMode          core.TriggerMode
	log                  *logger.Logger
	node                 NodeTrigger

	// From the config's timer block (config/timer.go), fixed for the run.
	// Periodic uses periodicTimeout for both timers; Fixed and Perf use their own
	// progress and new-view timeouts (Perf keeps the progress one as its floor).
	periodicTimeout      time.Duration
	fixedProgressTimeout time.Duration
	fixedNewViewTimeout  time.Duration
}

// setTimeoutsForMode gives Periodic its long timeout for both timers, and Fixed
// and Perf the configured progress and new-view timeouts.
func (tm *TriggerManager) setTimeoutsForMode(mode core.TriggerMode) {
	if mode == core.PeriodicTrigger {
		tm.progressTimeoutValue = tm.periodicTimeout
		tm.newViewTimeoutValue = tm.periodicTimeout
		return
	}
	tm.progressTimeoutValue = tm.fixedProgressTimeout
	tm.newViewTimeoutValue = tm.fixedNewViewTimeout
}

func NewTriggerManager(log *logger.Logger, triggerMode core.TriggerMode, node NodeTrigger, periodicTimeout, fixedProgressTimeout, fixedNewViewTimeout time.Duration) *TriggerManager {
	tm := &TriggerManager{
		triggerMode:          triggerMode,
		log:                  log,
		node:                 node,
		periodicTimeout:      periodicTimeout,
		fixedProgressTimeout: fixedProgressTimeout,
		fixedNewViewTimeout:  fixedNewViewTimeout,
	}
	tm.setTimeoutsForMode(triggerMode)
	return tm
}

// SwitchTriggerMode sets the mode for the generation being entered, and with it
// the timeouts.
func (tm *TriggerManager) SwitchTriggerMode(newMode core.TriggerMode) {
	// no need to stop perf already going to call view change when jump gen by amplification or model
	// if tm.triggerMode == core.PerfTrigger && newMode != core.PerfTrigger {
	// 	tm.node.stopPerfTimer()
	// }
	tm.triggerMode = newMode
	if newMode != core.NullTrigger {
		tm.setTimeoutsForMode(newMode)
	}
}

func (tm *TriggerManager) GetProgressTimeout() time.Duration {
	return tm.progressTimeoutValue
}

func (tm *TriggerManager) GetNewViewTimeout() time.Duration {
	return tm.newViewTimeoutValue
}

func (tm *TriggerManager) GetTriggerMode() core.TriggerMode {
	return tm.triggerMode
}

// ResetOnProgress records this node's progress at seq in the installed view: it
// resets the Fixed backoff (lastProgressView, timer.fixed_backoff)
func (n *Node) ResetOnProgress(seq int64) {
	if n.viewID.GreaterThan(n.lastProgressView) {
		n.lastProgressView = n.viewID
	}
	n.ResetOnExecution(seq)
}

func (n *Node) ResetOnExecution(seq int64) {
	if n.IsLeader() {
		return
	}
	if n.triggerManager.GetTriggerMode() == core.FixedTrigger || n.triggerManager.GetTriggerMode() == core.PerfTrigger {
		n.resetLeaderProgressTimer()
	} else if n.triggerManager.GetTriggerMode() == core.PeriodicTrigger && seq == 1 {
		n.resetLeaderProgressTimer()
	}

}

func (n *Node) IsPerformanceTrigger() bool {
	return n.triggerManager.GetTriggerMode() == core.PerfTrigger
}

// GetProgressTimeout and GetNewViewTimeout are read only when the timer is armed
// (node/viewtimers.go), so the Fixed backoff is applied there, against forView.
func (n *Node) GetProgressTimeout() time.Duration {
	return n.backedOffTimeout(n.triggerManager.GetProgressTimeout(), "progress")
}

func (n *Node) GetNewViewTimeout() time.Duration {
	return n.backedOffTimeout(n.triggerManager.GetNewViewTimeout(), "new-view")
}

// backsOff reports whether timer.fixed_backoff applies under mode: the Fixed
// trigger, and the Perf trigger, whose floor is the same progress timer.
func (n *Node) backsOff(mode core.TriggerMode) bool {
	return n.cfg.Timer.FixedBackoff.Enabled && (mode == core.FixedTrigger || mode == core.PerfTrigger)
}

// backedOffTimeout applies timer.fixed_backoff to base under the Fixed and Perf
// triggers and logs the escalated value. Loop-owned.
func (n *Node) backedOffTimeout(base time.Duration, timer string) time.Duration {
	if !n.backsOff(n.triggerManager.GetTriggerMode()) {
		return base
	}
	view := n.GetForViewID()
	k := fixedBackoffSteps(view, n.lastProgressView)
	if k == 0 {
		return base
	}
	timeout := fixedBackoffTimeout(base, n.cfg.FixedBackoffStep(), n.cfg.FixedBackoffCap(), k)
	n.log.Info("BACKOFF: view (%d,%d) timer=%s k=%d timeout=%v last_progress=(%d,%d)",
		view.Generation, view.Counter, timer, k, timeout, n.lastProgressView.Generation, n.lastProgressView.Counter)
	return timeout
}

func fixedBackoffSteps(view, lastProgress core.ViewID) int {
	if lastProgress.Generation != view.Generation {
		return int(view.Counter) - 1
	}
	if view.Counter <= lastProgress.Counter {
		return 0
	}
	return int(view.Counter-lastProgress.Counter) - 1
}

// fixedBackoffTimeout is base + k·step, at most cap (never below base).
func fixedBackoffTimeout(base, step, cap time.Duration, k int) time.Duration {
	t := base + time.Duration(k)*step
	if t > cap {
		t = max(cap, base)
	}
	return t
}

// SwitchTriggerMode switches to newMode for generation gen.
func (n *Node) SwitchTriggerMode(newMode core.TriggerMode, gen uint64) {
	n.triggerManager.SwitchTriggerMode(newMode)
	backoff := ""
	if n.backsOff(newMode) {
		backoff = fmt.Sprintf(" backoff=on step=%v cap=%v", n.cfg.FixedBackoffStep(), n.cfg.FixedBackoffCap())
	}
	n.log.Info("TIMER: gen %d scenario %s mode %d progress timeout %v new-view timeout %v%s dp=%s",
		gen, n.scenarioNameForGeneration(gen), newMode, n.triggerManager.GetProgressTimeout(), n.triggerManager.GetNewViewTimeout(), backoff, n.cfg.DataPlaneModeName())
}

func (n *Node) scenarioNameForGeneration(gen uint64) string {
	if !n.cfg.ScenarioMode {
		return "none"
	}
	return core.ScenarioToString(scenarioForGeneration(gen, n.cfg.ScenariosEnum, n.cfg.ScenarioGenerations))
}
