package node

import (
	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
)

// SelectAware is the Aware policy's view-change quorum hook, mirroring
// SelectRoundRobin: arm the new-view timer, and if this node is the Aware leader
// of forView, build the NewView.
func (n *Node) SelectAware(forView, view core.ViewID, currAction core.Action, path string) {
	n.log.Info("In select aware from path %s and starting new view timer for view (%d,%d)", path, forView.Generation, forView.Counter)
	n.startNewViewTimer()

	expectedLeader := n.awareLeader(forView)
	if expectedLeader == n.GetNodeID() {
		n.log.Info("Node %d is the aware leader for view (%d,%d); starting new view in %s", expectedLeader, forView.Generation, forView.Counter, path)
		n.newview()
	}
}

func (n *Node) awareLeader(view core.ViewID) int {
	return n.aware.leader(view, int(n.cfg.NodeNum), n.cfg.AwareCandidateRule() == config.AwareCandidatesAllByScore)
}

// stores g-1 and wait to switch to g to apply g-1
// same as storing g and wait to switch to g+1 to apply g
// storeAwareAggregate holds the RTT vectors carried in generation gen's committed

func (n *Node) storeAwareAggregate(gen uint64, sigs []core.EpochDataMsgSig) {
	rows := make([]core.AwareRow, 0, len(sigs))
	for _, sig := range sigs {
		msg := sig.EpochDataMsg

		rows = append(rows, core.AwareRow{Node: msg.From, RTTms: msg.RTTms})
	}
	n.aware.pending[gen] = rows
}

// applyPendingAwareAggregate runs when the node leaves generation fromGen (from
// incrementGeneration, on every path into the next generation).
func (n *Node) applyPendingAwareAggregate(fromGen uint64) {
	// aggregate of g-1 is taken from pending
	// pending called with g-1 before increasing gen in increment gen
	rows, ok := n.aware.takePending(fromGen)
	if !ok {
		return
	}
	gen := fromGen + 1
	for i := range rows {
		rows[i].Gen = gen
	}

	n.aware.applyRows(rows)

	n.computeAwareCandidates(gen, "aggregate")
}

func (n *Node) computeAwareCandidates(gen uint64, source string) {
	rule := n.cfg.AwareCandidateRule()
	D, scores, cands := n.aware.computeCandidates(gen, int(n.cfg.NodeNum), n.fNodes, n.cfg.AwareStaleness(), n.cfg.AwareAlphaFraction(), n.cfg.AwareEpsilon(), rule)
	n.log.Info("AWARE: source=%s gen=%d rule=%s rows=%v D=%v scores=%v candidates=%v", source, gen, rule, n.aware.snapshotRows(), D, scores, cands)
}
