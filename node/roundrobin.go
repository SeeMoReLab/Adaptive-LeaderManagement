package node

import (
	"sort"
	"time"

	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/transportpb"
)

// func (n *Node) PathString() string {
// 	path := ""
// 	if n.vcType == core.VCTypeElection {
// 		path = "election-VC"
// 	} else if n.vcType == core.VCTypeRoundRobin {
// 		path = "round-robin-VC"
// 	}
// 	return path
// }

// forView would be updated when enter here
func (n *Node) VC(forView, view core.ViewID, currAction core.Action) {
	// rv_rank: send the ~200 B VRF ticket (node/rvrank.go) before the ViewChange is even
	// built. Both go out on the same per-peer stream, and a ticket queued behind a
	// ~600 KiB ViewChange can miss the receivers' vote windows.
	if currAction.Policy == core.PolicyElection && n.cfg.ElectionRVRank() {
		n.rvSendTicket(forView)
	}
	checkpoint, proof, _ := n.GetLastStableCheckpointwithProofandState()

	preparedCerts := n.createVCContent(checkpoint.seq, forView, view)

	vcPayload := core.ViewChangeMsg{
		ViewNumber:          forView,
		CheckpointSeqNumber: checkpoint.seq,
		CheckpointDigest:    checkpoint.digest,
		CheckpointProof:     proof,
		From:                n.GetNodeID(),
		PreparedCerts:       preparedCerts,
		Action:              currAction,
	}

	pbMsg := transportpb.ViewChangeToPB(vcPayload)
	payloadBytes, err := marshalDeterministic(pbMsg)
	if err != nil {
		n.log.Error("Failed to marshal ViewChange message for signing: %v", err)
		// return
	}
	signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
	// size from the bytes just signed; proto.Size would walk the message again
	n.log.Info("VC sent view=(%d,%d) certs=%d size_bytes=%d size_mib=%.3f",
		forView.Generation, forView.Counter, len(preparedCerts), len(payloadBytes), float64(len(payloadBytes))/(1024*1024))
	// n.log.FeatureInfo("Time taken to marshal and sign round robin vc message is %d ms", time.Since(timeStart).Milliseconds())
	// n.viewMu.Lock()

	vcMsg := &core.ViewChangeMsgSig{
		ViewChangeMsg: vcPayload,
		Signature:     signature,
		Digest:        viewChangeDigest(payloadBytes),
	}
	n.asyncBroadCast(core.MsgViewChangeMessage, vcPayload, signature)
	n.appendViewChangeIfNew(vcMsg)

	n.maybeHandleViewChangeQuorum(forView, view, currAction, "enter-VC-PATH")
}

// digest is sha256 of the signed bytes, computed in Deliver.
func (n *Node) HandleViewChangeRoundRobin(viewChange core.ViewChangeMsg, signature []byte, digest [32]byte) {
	view := n.GetViewID()
	forView := n.GetForViewID()
	if viewChange.ViewNumber.LessThanOrEqual(view) {
		return
	}
	// Below forView nothing reads it (pruneBelowForView), so drop it before verifyVC:
	// checking certs of a ViewChange that is thrown away is wasted CPU.
	if viewChange.ViewNumber.LessThan(forView) {
		n.log.Error("Received view change for view (%d,%d) which is lower than my for view (%d,%d), dropping", viewChange.ViewNumber.Generation, viewChange.ViewNumber.Counter, forView.Generation, forView.Counter)
		return
	}
	// A node enters a generation only on its own decision, so a view change greater than own generation is parked.
	if viewChange.ViewNumber.Generation > forView.Generation+1 {

		return
	}
	// This generation's action is known, so a ViewChange naming another one never

	if viewChange.ViewNumber.Generation == forView.Generation && viewChange.Action != n.GetCurrAction() {
		n.logActionMismatch(&viewChange, n.GetCurrAction())
		return
	}
	// One ViewChange per sender per view counts. Checked before verifyVC so a repeat

	if existing := n.viewChangeFrom(viewChange.ViewNumber, viewChange.From); existing != nil {
		if existing.Digest == digest {
			n.log.Debug("Ignoring duplicate view change from node %d for view (%d,%d)", viewChange.From, viewChange.ViewNumber.Generation, viewChange.ViewNumber.Counter)
			return
		}
		// A second, different ViewChange from the same sender:
		if !n.pendingNewViewWants(viewChange.ViewNumber, viewChange.From, digest) {
			n.log.Warn("VC EQUIVOCATION: node %d sent a second, different view change for view (%d,%d); dropping", viewChange.From, viewChange.ViewNumber.Generation, viewChange.ViewNumber.Counter)
			return
		}
		if !n.verifyVC(viewChange) {
			n.log.Error("Failed to verify forwarded view change from node %d for view (%d,%d)", viewChange.From, viewChange.ViewNumber.Generation, viewChange.ViewNumber.Counter)
			return
		}
		n.storeAltViewChange(&core.ViewChangeMsgSig{ViewChangeMsg: viewChange, Signature: signature, Digest: digest})
		n.retryPendingNewView(viewChange.ViewNumber)
		return
	}
	// path := n.PathString()
	// n.log.Info("received vc as %s from node %d for view %d", path, viewChange.From, viewChange.ViewNumber)
	verifiedVC := n.verifyVC(viewChange)
	if !verifiedVC {
		n.log.Error("Failed to verify view change message from node %d for view (%d,%d)", viewChange.From, viewChange.ViewNumber.Generation, viewChange.ViewNumber.Counter)
		return
	}

	if !n.appendViewChangeIfNew(&core.ViewChangeMsgSig{
		ViewChangeMsg: viewChange,
		Signature:     signature,
		Digest:        digest,
	}) {
		n.log.Debug("Ignoring duplicate view change from node %d for view (%d,%d)", viewChange.From, viewChange.ViewNumber.Generation, viewChange.ViewNumber.Counter)
		return
	}
	// This may be a ViewChange a pending NewView was waiting for; retry it once the
	// quorum and f+1 handling below has run.
	defer n.retryPendingNewView(viewChange.ViewNumber)

	if forView.Equal(viewChange.ViewNumber) {
		// if viewChange.Type == core.VCTypeRoundRobin {
		// 	n.maybeHandleViewChangeQuorum(viewChange.ViewNumber, "round-robin-HandleVC")
		// } else if viewChange.Type == core.VCTypeElection {
		// 	n.ElectionLogic(viewChange.ViewNumber)
		// }
		n.maybeHandleViewChangeQuorum(forView, view, n.currAction, "HandleVC")

	} else if forView.LessThan(viewChange.ViewNumber) { // can be less in generation or counter , generation happens slow so +2 there unlikely
		n.log.Info("Received view change for view (%d,%d), which is higher than my for view (%d,%d)", viewChange.ViewNumber.Generation, viewChange.ViewNumber.Counter, forView.Generation, forView.Counter)
		switch {
		case viewChange.ViewNumber.Generation == forView.Generation+1:
			// higher generation parked
		default:
			// Same generation, higher counter: amplification
			if target, senders, ok := n.higherViewTarget(forView); ok {
				n.log.Info("VC JOIN on arrival from=(%d,%d) to=(%d,%d) senders=%v", forView.Generation, forView.Counter,
					target.Generation, target.Counter, senders)
				n.enterViewChange(target)
			}
		}
	}

}

func (n *Node) higherViewTarget(base core.ViewID) (core.ViewID, []int, bool) {
	highest := make(map[int]uint64)
	for view, vcs := range n.viewChangeMsgsLog {
		if view.Generation != base.Generation || view.Counter <= base.Counter {
			continue
		}
		for _, vc := range vcs {
			from := vc.ViewChangeMsg.From
			if from == n.GetNodeID() {
				continue
			}
			if view.Counter > highest[from] {
				highest[from] = view.Counter
			}
		}
	}
	if len(highest) < n.fNodes+1 {
		return base, nil, false
	}
	counters := make([]uint64, 0, len(highest))
	for _, c := range highest {
		counters = append(counters, c)
	}
	sort.Slice(counters, func(i, j int) bool { return counters[i] > counters[j] })
	target := core.ViewID{Generation: base.Generation, Counter: counters[n.fNodes]}
	senders := make([]int, 0, len(highest))
	for from, c := range highest {
		if c >= target.Counter {
			senders = append(senders, from)
		}
	}
	sort.Ints(senders)
	return target, senders, true
}

// viewToEnter raises a view the node is about to enter to higherViewTarget's, so
// a timeout,
func (n *Node) viewToEnter(requested core.ViewID) core.ViewID {
	target, senders, ok := n.higherViewTarget(requested)
	if !ok {
		return requested
	}
	n.log.Info("VC JOIN from=(%d,%d) to=(%d,%d) senders=%v", requested.Generation, requested.Counter,
		target.Generation, target.Counter, senders)
	return target
}

// dropMismatchedViewChanges removes the logged ViewChanges of generation gen that

func (n *Node) dropMismatchedViewChanges(gen uint64, action core.Action) {
	for view, vcs := range n.viewChangeMsgsLog {
		if view.Generation != gen {
			continue
		}
		kept := make([]*core.ViewChangeMsgSig, 0, len(vcs))
		for _, vc := range vcs {
			if vc.ViewChangeMsg.Action != action {
				n.logActionMismatch(&vc.ViewChangeMsg, action)
				continue
			}
			kept = append(kept, vc)
		}
		if len(kept) == len(vcs) {
			continue
		}
		if len(kept) == 0 {
			delete(n.viewChangeMsgsLog, view)
		} else {
			n.viewChangeMsgsLog[view] = kept
		}
	}
}

func (n *Node) logActionMismatch(vc *core.ViewChangeMsg, mine core.Action) {
	n.log.Warn("VC ACTION MISMATCH from=%d view=(%d,%d) action=%s mine=%s; dropping", vc.From,
		vc.ViewNumber.Generation, vc.ViewNumber.Counter, core.ActiontoString(vc.Action), core.ActiontoString(mine))
}

func (n *Node) appendViewChangeIfNew(viewChange *core.ViewChangeMsgSig) bool {
	view := viewChange.ViewChangeMsg.ViewNumber
	// One ViewChange per sender per view: createO / createOReplica pick the
	// highest-view prepared cert per seq across these messages and count them toward
	// the 2f+1 quorum, so a duplicate sender would double-count and could skew the
	// O-set, and one node could make up a quorum on its own.
	if n.viewChangeFrom(view, viewChange.ViewChangeMsg.From) != nil {
		return false
	}

	n.viewChangeMsgsLog[view] = append(n.viewChangeMsgsLog[view], viewChange)
	return true
}

func (n *Node) uniqueViewChangeCount(view core.ViewID) int {

	return len(n.viewChangeMsgsLog[view])
}

// --------------- The SELECT INTERFACE for NEW-VIEW -----------------

// maybeHandleViewChangeQuorum runs the policy's selection for forView once this node
// holds 2f+1 ViewChanges for it, and only once per view.
func (n *Node) maybeHandleViewChangeQuorum(forView, view core.ViewID, currAction core.Action, path string) {

	if n.uniqueViewChangeCount(forView) >= n.QuorumSize() && !n.quorumHandled[forView] {
		if n.quorumHandled == nil {
			n.quorumHandled = make(map[core.ViewID]bool)
		}
		n.quorumHandled[forView] = true
		n.log.Info("Received 2f+1 view-change messages for view (%d,%d); current view (%d,%d); path: %s and currAction: %s", forView.Generation, forView.Counter, view.Generation, view.Counter, path, core.ActiontoString(currAction))
		n.progressQuorum(forView)
		switch currAction.Policy {
		case core.PolicyRoundRobin:
			n.SelectRoundRobin(forView, view, currAction, path)
		case core.PolicyElection:
			if n.cfg.ElectionRVRank() { //VRF USED
				n.rvOpenWindow(forView)
				n.rvMaybeWin(forView) // grants may have come before this 2f+1
			} else {
				n.ElectionLogic(forView, view, currAction, path) // VDF not used anymore
			}
			// n.SelectElection(forView, view, currAction, path)
		case core.PolicyAware:
			n.SelectAware(forView, view, currAction, path)
		default:
			n.log.Error("Unknown policy %v for view change quorum handling", currAction.Policy)
		}
	}
}

func (n *Node) SelectRoundRobin(forView, view core.ViewID, currAction core.Action, path string) {

	n.log.Info("In select round robin from path %s and starting new view timer for view (%d,%d)", path, forView.Generation, forView.Counter)
	n.startNewViewTimer()

	expectedLeader := n.primaryForView(forView.Counter)
	if expectedLeader == n.GetNodeID() {
		n.log.Info("Node %d is the round robin leader for view (%d,%d); starting new view in %s", expectedLeader, forView.Generation, forView.Counter, path)
		n.newview()
	}
}

// obsolete code
func (n *Node) SelectElection(forView, view core.ViewID, currAction core.Action, path string) {
	n.log.Info("In select election from path %s and starting new view timer for view (%d,%d)", path, forView.Generation, forView.Counter)
	time.Sleep(100 * time.Millisecond) // Simulate election
	n.startNewViewTimer()
	expectedLeader := 3
	if expectedLeader == n.GetNodeID() {
		n.log.Info("Node %d is the election leader for view (%d,%d); starting new view in %s", expectedLeader, forView.Generation, forView.Counter, path)
		n.newview()
	}
}

func (n *Node) primaryForView(counter uint64) int {

	if counter == 0 {
		return 1
	}
	return int((counter-1)%uint64(n.cfg.NodeNum)) + 1
}
