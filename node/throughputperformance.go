package node

import (
	"time"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
)

type ThroughputPerf struct {
	// viewThroughputs holds each view's throughput record (slots/s), written by
	// observeExecutedSlotForViewThroughput and read by maxRecentViewThroughput.
	viewThroughputs map[core.ViewID]float64

	maxCounterByGeneration map[uint64]uint64

	// Perf window. It opens at the first executed slot at or past
	// timedIntervalStartSeq (maxSeq + PerfWindowDelaySlots() of the NewView).
	// The perf timer measures the average since timedIntervalStart once a second
	// and raises timedTargetThroughput (the bar) while the leader beats it.
	timedIntervalStart      time.Time
	timedIntervalStartSeq   int64
	timedTargetThroughput   float64
	timedObservationStarted bool

	// record measures the current view's throughput record.
	record viewRecord
}

// viewRecord is the measurement state for one view's throughput record: back-to-back
// intervals of PerfIntervalSlots executed slots, the first starting at the anchor.
type viewRecord struct {
	view             core.ViewID
	anchored         bool
	anchorSeq        int64
	anchorTime       time.Time
	lastBoundarySeq  int64
	lastBoundaryTime time.Time
	intervals        int
	fastest          float64 // fastest complete interval, slots/s
}

// observeExecutedSlotForTimedThroughput only opens the measurement window for the
// timed trigger
func (n *Node) observeExecutedSlotForTimedThroughput(seq int64, now time.Time) {
	if seq >= n.throughputPerf.timedIntervalStartSeq && !n.throughputPerf.timedObservationStarted {
		n.log.Info("Timed trigger: interval start seq %d reached at seq %d, starting timing and perf timer", n.throughputPerf.timedIntervalStartSeq, seq)
		n.throughputPerf.timedIntervalStart = now
		n.throughputPerf.timedIntervalStartSeq = seq
		n.throughputPerf.timedObservationStarted = true
		n.resetPerfTimer()
	}
}

func (n *Node) resetViewRecord(view core.ViewID) {
	n.throughputPerf.record = viewRecord{view: view}
}

// observeExecutedSlotForViewThroughput measures the current view's throughput
// record
func (n *Node) observeExecutedSlotForViewThroughput(seq int64, now time.Time) {
	if !n.throughputPerf.timedObservationStarted {
		return
	}
	r := &n.throughputPerf.record
	if !r.anchored {
		if now.Sub(n.throughputPerf.timedIntervalStart) < n.cfg.PerfGrace() {
			return
		}
		r.anchored = true
		r.anchorSeq, r.anchorTime = seq, now
		r.lastBoundarySeq, r.lastBoundaryTime = seq, now
		return
	}

	slots := seq - r.lastBoundarySeq
	elapsed := now.Sub(r.lastBoundaryTime).Seconds()
	if slots < n.cfg.PerfIntervalSlots() || elapsed <= 0 {
		return
	}
	rate := float64(slots) / elapsed
	r.intervals++
	r.lastBoundarySeq, r.lastBoundaryTime = seq, now
	if rate > r.fastest {
		r.fastest = rate
	}

	record := r.fastest
	if n.cfg.PerfViewStrategy() == config.PerfViewStrategyMean {
		record = float64(seq-r.anchorSeq) / now.Sub(r.anchorTime).Seconds()
	}
	n.throughputPerf.viewThroughputs[r.view] = record
	if r.view.Counter > n.throughputPerf.maxCounterByGeneration[r.view.Generation] {
		n.throughputPerf.maxCounterByGeneration[r.view.Generation] = r.view.Counter
	}
	n.log.Info("PERF RECORD: view (%d,%d) interval %d: %d slots in %.3f s = %.2f slots/s; view record %.2f (%s of %d intervals)",
		r.view.Generation, r.view.Counter, r.intervals, slots, elapsed, rate, record, n.cfg.PerfViewStrategy(), r.intervals)
}
