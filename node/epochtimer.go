package node

import (
	"time"

	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/transportpb"
)

// startEpoch enters gen's epoch: it opens
// gen's report window, arms the epoch timer, and lets the epoch manager and the
// coordination plane enter gen. Every path into a generation goes through it, and
// nothing else arms the epoch timer or opens a window:
//   - genesis: Start, before the event loop runs; with timer.epoch_grid, seq 1
//     instead (startEpochGrid);
//   - a switch
//
// Grid is just experiment methdology to compare System with native baselines and not an actual part of the protocol.
// A node that enters gen already holding f+1 reports for it reports at once
// (reportsHeld, from the epoch manager's EnterGeneration).
func (n *Node) startEpoch(gen uint64) {
	n.epochStats.reset(gen, time.Now())
	n.armEpochTimer(gen)
	n.epochManager.EnterGeneration(gen)
	n.coordPlane.EnterGeneration(gen)
}

// startEpochGrid is genesis under timer.epoch_grid: at seq 1 it records the grid
// anchor and enters the generation the node is in then. The grid is experiment
// methodology, so it keeps the old start at seq 1, where the
// anchor is.
func (n *Node) startEpochGrid() {
	gen := n.GetForViewID().Generation
	n.epochAnchor = time.Now()
	n.epochAnchorGen = gen
	n.startEpoch(gen)
}

func (n *Node) armEpochTimer(gen uint64) {
	period := n.cfg.EpochTimer()
	if !n.cfg.Timer.EpochGrid || n.epochAnchor.IsZero() {
		period = n.cfg.EpochTimerFor(gen) // first_epoch_ms for gen 1 (never with the grid)
		n.epochTimerCh = resetOneShotTimer(&n.epochTimer, period)
		return
	}
	delay, late := epochGridDelay(n.epochAnchor, n.epochAnchorGen, gen, period, time.Now())
	if late > 0 {

		n.log.Warn("EPOCH GRID: deadline for generation %d missed by %v; firing now", gen, late)
	}
	n.epochTimerCh = resetOneShotTimer(&n.epochTimer, delay)
}

func epochGridDelay(anchor time.Time, anchorGen, gen uint64, period time.Duration, now time.Time) (delay, late time.Duration) {
	if gen < anchorGen {
		gen = anchorGen
	}
	deadline := anchor.Add(time.Duration(gen-anchorGen+1) * period)
	delay = deadline.Sub(now)
	if delay < 0 {
		return 0, -delay
	}
	return delay, 0
}

func (n *Node) stopEpochTimer() {
	stopOneShotTimer(n.epochTimer)
	n.epochTimerCh = nil
}

func (n *Node) handleEpochTimerTimeout() {
	n.stopEpochTimer()
	forView := n.GetForViewID()
	if n.epochReportGen == forView.Generation {
		return
	}
	n.log.Info("Epoch timer fired for view (%d,%d), sending epoch data message", forView.Generation, forView.Counter)
	n.sendEpochReport(forView.Generation)
}

// reportsHeld runs the two rules that fire once this node holds f+1 reports for
// gen, the generation it is in or entering: the coordination plane starts its timer, and the node sends its own
// report if it hasn't yet.
func (n *Node) reportsHeld(gen uint64, count int) {
	n.coordPlane.OnReports(gen, count)
	if count < n.fNodes+1 || n.epochReportGen == gen {
		return
	}
	forView := n.GetForViewID()
	n.log.Info("Epoch report on f+1 reports for view (%d,%d) held=%d", gen, epochReportCounter(forView, gen), count)
	n.sendEpochReport(gen)
}

// epochReportCounter is the counter to log with gen: forView's, or 1 while the
// node is entering gen (incrementGeneration moves forView after startEpoch).
func epochReportCounter(forView core.ViewID, gen uint64) uint64 {
	if forView.Generation == gen {
		return forView.Counter
	}
	return 1
}

// skipEpochReport marks gen's report as not needed: gen's report set is committed
// (deliverCommitted), so neither the timer nor the f+1 trigger sends one.
func (n *Node) skipEpochReport(gen uint64) {
	n.stopEpochTimer()
	n.epochReportGen = gen
}

// sendEpochReport signs this node's report for gen and sends it to every node, once per generation: on the epoch
// timer or on f+1 reports, whichever comes first.
func (n *Node) sendEpochReport(gen uint64) {
	if n.epochStats.gen != gen {

		n.log.Error("EPOCH REPORT: window is for generation %d, not %d; not reporting", n.epochStats.gen, gen)
		return
	}
	n.epochReportGen = gen
	n.stopEpochTimer()
	epochMsg := n.CreateEpochMsg(gen)
	epochMsg.Report = n.epochStats.report(time.Now())
	n.log.Info("%s", formatEpochReport(gen, n.scenarioNameForGeneration(gen),
		core.ActiontoString(n.GetCurrAction()), epochMsg.Report))
	if n.cfg.LatencyProbe {
		epochMsg.RTTms = n.rttVec.snapshot(int(n.cfg.NodeNum), n.GetNodeID(), time.Now())
		n.log.Info("AWARE: sending rtt vector gen=%d rtt_ms=%v", gen, epochMsg.RTTms)
	}
	payloadBytes, err := marshalDeterministic(transportpb.EpochDataMsgToPB(*epochMsg))
	if err != nil {
		n.log.Error("Failed to marshal epoch data message for signing: %v", err)
		return
	}
	signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())

	n.HandleEpochDataMsg(*epochMsg, signature)
	n.asyncBroadCast(core.MsgEpochDataMessage, *epochMsg, signature)
}
