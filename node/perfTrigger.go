package node

import (
	"fmt"

	"github.com/michael112233/pbft/core"
)

// maxCounterForGeneration returns the highest counter recorded for the given
// generation
func (n *Node) maxCounterForGeneration(generation uint64) uint64 {
	return n.throughputPerf.maxCounterByGeneration[generation]
}

func (n *Node) maxRecentViewThroughput(currentView core.ViewID) (maxRecent float64, fromDefault bool) {
	window := int64(3*n.fNodes + 1)

	maxThroughput := 0.0
	found := false
	concatStr := ""

	generation := currentView.Generation
	counter := currentView.Counter
	for i := int64(0); i < window; i++ {
		counter--
		for counter < 1 {
			if generation <= 1 {
				break
			}
			generation--

			counter = n.maxCounterForGeneration(generation)
		}
		if counter < 1 {
			break
		}

		view := core.ViewID{Generation: generation, Counter: counter}
		if throughput, exists := n.throughputPerf.viewThroughputs[view]; exists {
			// for same generation for few counters throughput maynot exists
			if !found || throughput > maxThroughput {
				maxThroughput = throughput
				found = true
			}
			concatStr += fmt.Sprintf("view (%d,%d): final throughput %.2f, ", view.Generation, view.Counter, throughput)
		} else {
			concatStr += fmt.Sprintf("view (%d,%d): no throughput data, ", view.Generation, view.Counter)
		}
	}

	if !found {
		def := n.cfg.PerfDefaultMaxThroughput()

		return def, true
	}

	return maxThroughput, false
}

func perfBarSource(fromDefault bool) string {
	if fromDefault {
		return "default"
	}
	return "recorded"
}

func (n *Node) newviewUpdatePerf(maxSeq int64, view core.ViewID) float64 {
	maxRecentThroughput := 0.0
	if n.cfg.Performance.Enabled {
		var fromDefault bool
		maxRecentThroughput, fromDefault = n.maxRecentViewThroughput(view)
		if maxRecentThroughput <= 100 {

		}
		n.resetTimedPerfWindow(maxSeq, view, maxRecentThroughput)
		n.log.Info("Max recent throughput for new view (%d,%d) is %.2f; target throughput set to %.2f (source=%s)", view.Generation, view.Counter, maxRecentThroughput, n.throughputPerf.timedTargetThroughput, perfBarSource(fromDefault))
	}
	return maxRecentThroughput

}

func (n *Node) handleNewViewUpdatePerf(maxSeq int64, view core.ViewID, throughput float64) {
	if n.cfg.Performance.Enabled {
		maxRecentThroughput := throughput

		// fromDefault := maxRecentThroughput == n.cfg.PerfDefaultMaxThroughput()

		n.resetTimedPerfWindow(maxSeq, view, maxRecentThroughput)
		// n.log.Info("Max recent throughput for new view (%d,%d) is %.2f; target throughput set to %.2f (source=%s)", view.Generation, view.Counter, maxRecentThroughput, n.throughputPerf.timedTargetThroughput, perfBarSource(fromDefault))
	}
}
