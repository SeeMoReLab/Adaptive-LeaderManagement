package node

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/michael112233/pbft/core"
)

// Proposal spacing, shared by two impairments of a leader:
//   - the proposal-rate gate: the node-side half of the targeted proposal
//     throttling experiment (see config/throttle.go and client/throttlemanager.go),
//     standing in for a network throttle on this node's outbound proposals;
//   - the ProposalDelay scenario's slow nodes (proposal_delay_interval_ms).
//

//

//
// All of this state is loop-owned, like the other timers: no locking.

// throttleGateCmd carries a gate command from the gRPC handler goroutine to the
// event loop. The handler blocks on applied so the unary Ack reports that the
// loop actually applied the change, which is what the controller's slot state
// machine needs before it reuses a slot.
type throttleGateCmd struct {
	enable bool

	applied chan error

	claimed *atomic.Bool
}

// claim returns true for the single caller that wins the right to decide this
// command's fate.
func (c throttleGateCmd) claim() bool {
	return c.claimed.CompareAndSwap(false, true)
}

var errThrottleGateOutsideScenario = errors.New("throttle gate enable refused: node is not in the Throttle scenario")

func (n *Node) throttleGateAllowed() bool {
	return !n.scenarioMode || (n.scenarioApplied && n.currScenario == core.ScenarioThrottle)
}

// clearThrottleGateOnScenarioSwitch turns the gate off when the node leaves the
// Throttle scenario.
func (n *Node) clearThrottleGateOnScenarioSwitch(next core.Scenario) {
	if next == core.ScenarioThrottle || !n.proposalGateOn {
		return
	}
	n.proposalGateOn = false
	n.log.Info("GATE enabled=false: left the Throttle scenario for %s", core.ScenarioToString(next))
}

func (n *Node) resetProposalGateTimer(wait time.Duration) {
	n.proposalGateTimerCh = resetOneShotTimer(&n.proposalGateTimer, wait)
}

func (n *Node) stopProposalGateTimer() {
	stopOneShotTimer(n.proposalGateTimer)
	n.proposalGateTimerCh = nil
}

// proposalSpacing is the least time allowed between this leader's proposals: the
// ProposalDelay interval while proposalDelay is on,
func (n *Node) proposalSpacing() time.Duration {
	var spacing time.Duration
	if n.proposalDelay {
		spacing = n.proposalDelayInterval
	}
	if n.proposalGateOn {
		spacing = max(spacing, n.proposalMinInterval)
	}
	return spacing
}

func (n *Node) proposalGateBlocks() bool {
	spacing := n.proposalSpacing()
	if spacing <= 0 || n.lastProposalAt.IsZero() {
		return false
	}
	wait := spacing - time.Since(n.lastProposalAt)
	if wait <= 0 {
		return false
	}
	n.resetProposalGateTimer(wait)
	return true
}

func (n *Node) handleProposalGateTimeout() {
	n.stopProposalGateTimer()
	n.tryPropose(true)
}

// handleThrottleGateCmd applies an enable/disable command on the event loop.

func (n *Node) handleThrottleGateCmd(cmd throttleGateCmd) {
	// event loop comes here
	if !cmd.claim() {

		n.log.Info("GATE_RPC cancelled enable=%v: client deadline expired before the loop applied it", cmd.enable)
		return
	}
	view := n.GetViewID()
	if cmd.enable && !n.throttleGateAllowed() {
		cmd.applied <- errThrottleGateOutsideScenario
		n.log.Info("GATE enable refused: scenario %s is not Throttle view=(%d,%d)",
			core.ScenarioToString(n.currScenario), view.Generation, view.Counter)
		return
	}
	cmd.applied <- nil

	if n.proposalGateOn == cmd.enable {
		n.log.Info("GATE unchanged enabled=%v interval=%v view=(%d,%d)",
			cmd.enable, n.proposalMinInterval, view.Generation, view.Counter)
		return
	}
	n.proposalGateOn = cmd.enable
	n.log.Info("GATE enabled=%v interval=%v view=(%d,%d) leader=%v",
		cmd.enable, n.proposalMinInterval, view.Generation, view.Counter, n.IsLeader())

	if !cmd.enable {
		n.stopProposalGateTimer()
		n.tryPropose(true)
	}
}

// ReceiveThrottleGateCmd hands a gate command to the event loop and waits for it
// to be applied.
func (n *Node) ReceiveThrottleGateCmd(ctx context.Context, enable bool) error {
	cmd := throttleGateCmd{enable: enable, applied: make(chan error, 1), claimed: &atomic.Bool{}}

	select {
	case n.throttleGateCh <- cmd: // send to loop
	case <-ctx.Done():

		n.log.Info("GATE_RPC expired before enqueue enable=%v: not applied", enable)
		return ctx.Err()
	case <-n.eventLoopStopCh:
		return errEventLoopStopped
	}

	select {
	case err := <-cmd.applied: // happy path, or refused outside the Throttle scenario
		return err
	case <-ctx.Done():

		if cmd.claim() {
			n.log.Info("GATE_RPC expired after enqueue enable=%v: cancelled, not applied", enable)
			return ctx.Err()
		}

		if err := <-cmd.applied; err != nil {
			return err // refused, so nothing was applied after all
		}
		n.log.Error("GATE_RPC expired after enqueue enable=%v: APPLIED ANYWAY, controller recorded a failure", enable)
		return nil
	case <-n.eventLoopStopCh:
		cmd.claim() // the loop is going away; make sure a queued command cannot apply
		return errEventLoopStopped
	}
}

func throttleGateEnableFor(eventType string) (enable bool, ok bool) {
	switch eventType {
	case core.EventTypeThrottleGateOn:
		return true, true
	case core.EventTypeThrottleGateOff:
		return false, true
	default:
		return false, false
	}
}
