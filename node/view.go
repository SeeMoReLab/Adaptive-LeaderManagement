package node

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/transportpb"
)

func (n *Node) incrementCounter() core.ViewID {
	forView := n.GetForViewID()
	return core.ViewID{Generation: forView.Generation, Counter: forView.Counter + 1}
}

// incrementGeneration moves the node into the next generation with action. The only
// path into it is the node's own decision (handleLearningAgentDecision), which
// follows its own commit of the generation being left: by then that generation's
// set has been fed to the decider and its Aware rows are stored.
func (n *Node) incrementGeneration(action core.Action) core.ViewID {
	forView := n.GetForViewID()
	// The gate (step 6): a node enters g+1 only holding g's committed set, which
	// deliverCommitted has handed to the decider. Every caller makes sure of it.
	if n.cfg.EpochMode && n.deciderSentGen != forView.Generation {
		n.log.Error("GATE: entering generation %d without having fed generation %d's committed set (decider at %d)",
			forView.Generation+1, forView.Generation, n.deciderSentGen)
	}
	n.SetCurrAction(action)
	n.SwitchTriggerMode(action.TriggerMode, forView.Generation+1)
	// After the action is set, so a report sent at once on entry names it.
	n.startEpoch(forView.Generation + 1)
	// The next generation's action is known now: ViewChanges logged for it that
	// name another action never count (step 7).
	n.dropMismatchedViewChanges(forView.Generation+1, action)
	// Leaving forView.Generation: apply its stored aggregate now, so rows and
	// candidates for the next generation appear together with the switch.
	n.applyPendingAwareAggregate(forView.Generation)
	return core.ViewID{Generation: forView.Generation + 1, Counter: 1}
}

// ---------- Policy Interface - Verify ----------------

// the NewView's sender
// must be its view's leader under its action's policy, computed the way that
// policy's own code picks the leader, so the two can't drift apart. Every honest
// node in the generation computes the same leader: same action
// and, for Aware, candidates from the same committed set. r
func (n *Node) newViewLeaderErr(nv core.NewViewMsg) (reason string, err error) {
	view := nv.NewViewNumber
	switch nv.Action.Policy {
	case core.PolicyRoundRobin:
		if want := n.primaryForView(view.Counter); nv.From != want { // SelectRoundRobin
			return "leader", fmt.Errorf("round-robin leader of the view is node %d", want)
		}
	case core.PolicyElection:
		switch {
		case n.cfg.ElectionRVRank(): // only vrf election used
			// 2f+1 grants naming the sender for this view (node/rvrank.go).
			if err := n.rvVerifyCert(nv); err != nil {
				return "cert", err
			}
		case n.cfg.ElectionSingleCandidateEnabled(): // not used anymore
			if !standsAsCandidate(n.cfg, view, nv.From) { // handleElectionVDFResult
				excluded := electionExcludedForGeneration(n.cfg, view.Generation)
				return "leader", fmt.Errorf("election candidate of the view is node %d", electionCandidateForView(view, int(n.cfg.NodeNum), excluded))
			}
		default:

		}
	case core.PolicyAware:
		if want := n.awareLeader(view); nv.From != want { // SelectAware
			return "leader", fmt.Errorf("aware leader of the view is node %d", want)
		}
	default:
		return "policy", fmt.Errorf("unknown policy %d", nv.Action.Policy)
	}
	return "", nil
}

// pruneViewChangeState drops per-view bookkeeping for every view <= installed once
// installed is the node's viewID.
func (n *Node) pruneViewChangeState(installed core.ViewID) {
	for view := range n.viewChangeMsgsLog {
		if view.LessThanOrEqual(installed) {
			delete(n.viewChangeMsgsLog, view)
		}
	}
	for view := range n.quorumHandled {
		if view.LessThanOrEqual(installed) {
			delete(n.quorumHandled, view)
		}
	}
	n.pruneNewViewRefState(func(view core.ViewID) bool { return view.LessThanOrEqual(installed) })
	// only written, never read (leaderForView is hardcoded); kept as a record of the
	// current view's leader only
	for view := range n.leaderIdForView {
		if view.LessThan(installed) {
			delete(n.leaderIdForView, view)
		}
	}
}

// pruneBelowForView drops per-view bookkeeping for every view below forView,
// installing locally in newview every nodeNum views.
func (n *Node) pruneBelowForView(forView core.ViewID) {
	for view := range n.viewChangeMsgsLog {
		if view.LessThan(forView) {
			delete(n.viewChangeMsgsLog, view)
		}
	}
	for view := range n.quorumHandled {
		if view.LessThan(forView) {
			delete(n.quorumHandled, view)
		}
	}
	n.pruneNewViewRefState(func(view core.ViewID) bool { return view.LessThan(forView) })
	n.electionManager.pruneBelow(forView)
	n.pruneBufferedBelow(forView)
}

func (n *Node) enterViewChange(forView core.ViewID) {
	forView = n.viewToEnter(forView)
	n.progressViewEnd("view_change", time.Now())
	n.stopViewTimers()
	n.stopPerfTimer()
	// if n.lastExecuted >= 11500 {
	// 	n.log.Info("Node %d has executed %d requests, stopping further view changes", n.GetNodeID(), n.lastExecuted)
	// 	return
	// }
	n.viewChangeRunning = true
	n.SetForViewID(forView)
	n.epochStats.onViewChange(forView)
	n.pendingLatencyCerts = nil // certified slots of the view being left go unmeasured
	// assuming generation slow so only plus one will later fix other paths
	view := n.GetViewID()
	// n.forView = n.forView + 1
	action := n.GetCurrAction()

	n.VC(forView, view, action)
}

func (n *Node) createVCContent(stableCheckpointSeq int64, forView, view core.ViewID) map[int64]*core.PreparedCert {
	preparedCerts := make(map[int64]*core.PreparedCert)
	lastStableCheckpointSeq := n.GetLastStableCheckpointSeq()

	iterations := 0
	for seq := lastStableCheckpointSeq + 1; seq <= n.consensusLog.maxSeqNum; seq++ {
		slot, exists := n.consensusLog.GetLogEntry(seq)
		if !exists || slot.preparedProof == nil {
			continue
		}
		preparedCerts[seq] = slot.preparedProof
		iterations++
	}
	n.log.Info("createVCContent carried %d prepared certs; forView (%d, %d), n.view (%d, %d)", iterations, forView.Generation, forView.Counter, view.Generation, view.Counter)
	return preparedCerts
}

func (n *Node) warnRetainedDurableSlots(retained, committedAbove []int64, maxSeq int64, path string, view core.ViewID) {
	for _, seq := range committedAbove {
		n.log.Error("new-view %s: COMMITTED slot seq %d was above maxSeq %d in view (%d, %d)", path, seq, maxSeq, view.Generation, view.Counter)
	}
	for _, seq := range retained {
		slot, ok := n.consensusLog.GetLogEntry(seq)
		if !ok {
			continue
		}
		n.log.Warn("new-view %s: prepared slot seq %d (preparedView %d) retained above maxSeq %d in view (%d, %d)", path, seq, slot.preparedView, maxSeq, view.Generation, view.Counter)
	}
}

// verifyVC checks a ViewChange's prepared certs. Most prepares in a peer's cert are
// ones this node already verified when they arrived, so certsLeftToVerify first
// drops every byte-identical copy of one (on the event loop: it reads
// consensusLog), and only the rest are signature-checked.
//
// The ViewChange's checkpoint proof was already checked on the hub
// (verifyCheckpointProof). It carries no state: a node that adopts the checkpoint
// from a NewView fetches it (adoptCheckpoint).
func (n *Node) verifyVC(vc core.ViewChangeMsg) bool {
	start := time.Now()
	checks, cached, ok := n.certsLeftToVerify(vc.PreparedCerts)
	if !ok {
		return false
	}
	var verified bool
	if n.cfg.ParallelWorkers {
		verified = n.verifyCertChecksParallel(checks)
	} else {
		verified = n.verifyCertChecks(checks)
	}
	toVerify := 0
	for _, c := range checks {
		toVerify += len(c.prepares)
	}
	n.log.Info("VC CERTS from=%d view=(%d,%d) certs=%d prepares cached=%d to_verify=%d ok=%v took=%v",
		vc.From, vc.ViewNumber.Generation, vc.ViewNumber.Counter, len(vc.PreparedCerts), cached, toVerify, verified, time.Since(start))
	return verified
}

// certCheck is what is left to verify of one prepared cert after the cache pass.
type certCheck struct {
	seq      int64
	view     core.ViewID
	digest   [32]byte
	need     int                        // valid prepares still needed for 2f
	prepares map[int]core.PrepareMsgSig // the cert's prepares this node has not verified before
}

// certsLeftToVerify does the per-cert checks that need no signature (cert present,
// map key matches its pre-prepare's seq, enough prepares) and counts every prepare
// this node already verified toward the cert's 2f.
func (n *Node) certsLeftToVerify(certs map[int64]*core.PreparedCert) ([]certCheck, int, bool) {
	required := n.QuorumSize() - 1
	var checks []certCheck
	cached := 0
	for certSeq, cert := range certs {
		if cert == nil {
			return nil, cached, false
		}
		ok, view, seq, digest := n.verifyPreprepare(cert.PreprepareMsg)
		if !ok {
			return nil, cached, false
		}
		if seq != certSeq {
			n.log.Error("prepared cert seq mismatch: map key=%d preprepare seq=%d", certSeq, seq)
			return nil, cached, false
		}
		if required <= 0 {
			continue
		}
		if len(cert.PrepareLog) < required {
			n.log.Error("prepared cert seq %d has %d prepares, need %d", seq, len(cert.PrepareLog), required)
			return nil, cached, false
		}
		known := 0
		var rest map[int]core.PrepareMsgSig
		for from, p := range cert.PrepareLog {
			m := p.PrepareMsg
			if m.From == from && m.View.Equal(view) && m.SeqNum == seq && m.Digest == digest && n.prepareAlreadyVerified(p) {
				known++
				continue
			}
			if rest == nil {
				rest = make(map[int]core.PrepareMsgSig, len(cert.PrepareLog))
			}
			rest[from] = p
		}
		cached += known
		if known >= required {
			continue
		}
		checks = append(checks, certCheck{seq: seq, view: view, digest: digest, need: required - known, prepares: rest})
	}
	return checks, cached, true
}

// prepareAlreadyVerified reports whether this node holds exactly this prepare (same
// message, same signature bytes) as one it already verified. Every prepare in
// slot.prepares is this node's own or came through Deliver, which checked its
// signature against its sender and that the sender is PrepareMsg.From; preparedProof
// is built from slot.prepares.
func (n *Node) prepareAlreadyVerified(p core.PrepareMsgSig) bool {
	slot, ok := n.consensusLog.GetLogEntry(p.PrepareMsg.SeqNum)
	if !ok {
		return false
	}
	if slot.view.Equal(p.PrepareMsg.View) {
		if held, ok := slot.prepares[p.PrepareMsg.From]; ok && held.PrepareMsg == p.PrepareMsg && bytes.Equal(held.Signature, p.Signature) {
			return true
		}
	}
	if cert := slot.preparedProof; cert != nil && slot.preparedView.Equal(p.PrepareMsg.View) {
		if held, ok := cert.PrepareLog[p.PrepareMsg.From]; ok && held.PrepareMsg == p.PrepareMsg && bytes.Equal(held.Signature, p.Signature) {
			return true
		}
	}
	return false
}

func (n *Node) verifyPrepareLog(prepareLog map[int]core.PrepareMsgSig, view core.ViewID, seq int64, digest [32]byte) bool {
	return n.verifyPrepareLogNeed(prepareLog, view, seq, digest, n.QuorumSize()-1)
}

// verifyPrepareLogNeed checks signatures in prepareLog until need of them are valid
// prepares for (view, seq, digest) from the node their map key names.
func (n *Node) verifyPrepareLogNeed(prepareLog map[int]core.PrepareMsgSig, view core.ViewID, seq int64, digest [32]byte, need int) bool {
	if need <= 0 {
		return true
	}
	if len(prepareLog) < need {
		n.log.Error("not enough prepare messages to verify: have=%d need=%d view=(%d,%d) seq=%d", len(prepareLog), need, view.Generation, view.Counter, seq)
		return false
	}

	validCount := 0
	for from, prepareMsgSig := range prepareLog {
		if prepareMsgSig.PrepareMsg == (core.PrepareMsg{}) {
			continue
		}

		prepareMsg := prepareMsgSig.PrepareMsg
		if prepareMsg.View.NotEqual(view) || prepareMsg.SeqNum != seq || prepareMsg.Digest != digest {
			continue
		}
		if prepareMsg.From != from {
			n.log.Error("prepare sender mismatch: map key=%d payload from=%d", from, prepareMsg.From)
			continue
		}

		senderPubKey, exists := n.encryptionKeyStore.GetPublicKey(from)
		if !exists {
			n.log.Error("public key not found for prepare sender node ID: %d", from)
			continue
		}

		payloadBytes, err := marshalDeterministic(transportpb.PrepareToPB(prepareMsg))
		if err != nil {
			n.log.Error("prepare payload marshal failed: err=%v", err)
			continue
		}
		if !crypto.VerifySignatureEd25519(payloadBytes, prepareMsgSig.Signature, senderPubKey) {
			n.log.Error("prepare signature verification failed for node ID: %d", from)
			continue
		}

		validCount++
		if validCount >= need {
			return true
		}
	}

	n.log.Error("not enough valid prepare messages: valid=%d need=%d view=(%d,%d) seq=%d", validCount, need, view.Generation, view.Counter, seq)
	return false
}

func (n *Node) verifyCertChecks(checks []certCheck) bool {
	for _, c := range checks {
		if !n.verifyPrepareLogNeed(c.prepares, c.view, c.seq, c.digest, c.need) {
			return false
		}
	}
	return true
}

// verifyCertChecksParallel is the parallel counterpart to verifyCertChecks. Each
// check only reads its own prepares, the read-only public keys and the logger, so
// the checks can be fanned out across a worker pool.
func (n *Node) verifyCertChecksParallel(checks []certCheck) bool {
	if len(checks) == 0 {
		return true
	}

	workers := runtime.NumCPU()
	if workers > len(checks) {
		workers = len(checks)
	}
	if workers < 1 {
		workers = 1
	}
	chunkSize := (len(checks) + workers - 1) / workers
	// ceil(a/b) = (a + b - 1) / b
	// 10/3 gives 3 but we want 4
	// if a evenly divides by b then adding b-1 doesnt change quotient

	var wg sync.WaitGroup
	var failed atomic.Bool

	for start := 0; start < len(checks); start += chunkSize {
		end := start + chunkSize
		if end > len(checks) {
			end = len(checks)
		}
		wg.Add(1)
		go func(chunk []certCheck) {
			defer wg.Done()
			for _, c := range chunk {
				if failed.Load() {
					return
				}
				if !n.verifyPrepareLogNeed(c.prepares, c.view, c.seq, c.digest, c.need) {
					failed.Store(true)
					return
				}
			}
		}(checks[start:end])
	}
	wg.Wait()

	return !failed.Load()
}

func (n *Node) verifyPreprepare(preprepareMsg core.PreprepareMsgSig) (bool, core.ViewID, int64, [32]byte) {
	// not needed as the preprepare and P set quorum checks cover it
	view := preprepareMsg.PreprepareMsgMini.View
	seq := preprepareMsg.PreprepareMsgMini.SeqNum
	digest := preprepareMsg.PreprepareMsgMini.DigestClientMsg
	return true, view, seq, digest
}

// verifyOSet checks the primary's O-set against the one recomputed from the same

func verifyOSet(Ocreated map[int64]core.PreprepareMsgSig, Oreceived []core.PreprepareMsgSig) bool {
	if len(Oreceived) != len(Ocreated) {
		return false
	}
	seen := make(map[int64]struct{}, len(Oreceived))
	for _, preprepareMsgSig := range Oreceived {
		if _, dup := seen[preprepareMsgSig.PreprepareMsgMini.SeqNum]; dup {
			return false
		}
		seen[preprepareMsgSig.PreprepareMsgMini.SeqNum] = struct{}{}
		if o, exists := Ocreated[preprepareMsgSig.PreprepareMsgMini.SeqNum]; !exists {
			return false
		} else {
			if o.PreprepareMsgMini.View != preprepareMsgSig.PreprepareMsgMini.View ||
				o.PreprepareMsgMini.SeqNum != preprepareMsgSig.PreprepareMsgMini.SeqNum ||
				o.PreprepareMsgMini.DigestClientMsg != preprepareMsgSig.PreprepareMsgMini.DigestClientMsg {
				return false
			}
		}
	}
	return true
}

func (n *Node) leaderForView(view core.ViewID) int {
	return 1
	// if view <= 0 {
	// 	return 0
	// }
	// if leaderID, exists := n.leaderIdForView[view]; exists {
	// 	return leaderID
	// }
	// if n.vcType == core.VCTypeRoundRobin {
	// 	return n.primaryForView(view, -1)
	// }
	// return 0
}

func (n *Node) newview() {
	timeStart := time.Now()
	oldView := n.GetViewID()

	view := n.GetForViewID()
	n.SetViewID(view)
	n.leaderId = n.GetNodeID()
	n.leaderIdForView[view] = n.leaderId
	n.viewChangeRunning = false

	n.log.Info("Became leader for new view (%d,%d) and my id is %d", view.Generation, view.Counter, n.GetNodeID())

	O, maxSeq, latestStableCheckpoint, checkpointProof := n.createO(n.viewChangeMsgsLog[view], view, oldView)
	mylatestStableCheckpointSeq := n.GetLastStableCheckpointSeq()
	if latestStableCheckpoint.seq > mylatestStableCheckpointSeq {
		n.log.Debug("stable checkpoint %d ahead of my last stable checkpoint %d; stabilizing checkpoint at new-view primary", latestStableCheckpoint.seq, mylatestStableCheckpointSeq)
		n.adoptCheckpoint(latestStableCheckpoint, checkpointProof, "primary")

	} else if latestStableCheckpoint.seq < mylatestStableCheckpointSeq {
		n.log.Debug("my stable checkpoint %d is ahead of the latest stable checkpoint %d in new view primary", mylatestStableCheckpointSeq, latestStableCheckpoint.seq)
		// if maxSeq < mylatestStableCheckpointSeq {
		// 	n.log.Error("my stable checkpoint %d is ahead of the latest stable checkpoint %d and maxSeq %d is less than my stable checkpoint in new view primary", mylatestStableCheckpointSeq, latestStableCheckpoint.seq, maxSeq)
		// }
		n.assert(maxSeq >= mylatestStableCheckpointSeq, "maxseq %d is less than my stable checkpoint %d in new view primary", maxSeq, mylatestStableCheckpointSeq)
		// if maxseq eq lateststable checkpoint then no change needed to log
	}
	n.assert(n.consensusLog.low == n.GetLastStableCheckpointSeq()+1, "consensus log low %d is not equal to last stable checkpoint seq + 1 %d in new view primary", n.consensusLog.low, n.GetLastStableCheckpointSeq()+1)
	n.assert(maxSeq <= n.consensusLog.high, "maxseq %d is greater than consensus log high %d in new view primary", maxSeq, n.consensusLog.high)
	for _, preprepareMsg := range O {
		if preprepareMsg.PreprepareMsgMini.SeqNum < n.consensusLog.low {
			// n.log.Debug("preprepare seq %d is less than consensus log low %d, skipping", preprepareMsg.PreprepareMsgMini.SeqNum, n.consensusLog.low)
			continue
		}
		slot := n.consensusLog.ResetPerViewState(preprepareMsg.PreprepareMsgMini.SeqNum, view)
		n.slotPreprepare(slot, &preprepareMsg.PreprepareMsgMini, preprepareMsg.Signature, true)
		slot.view = view

		if n.cfg.CarryState {
			n.pool.AddBatch(preprepareMsg.ActualMsg, preprepareMsg.PreprepareMsgMini.DigestIndividualClientMsgs, preprepareMsg.PreprepareMsgMini.SeqNum, view)
		}

	}
	retained, committedAbove := n.consensusLog.RemoveLogEntriesAboveSeq(maxSeq, view)
	n.warnRetainedDurableSlots(retained, committedAbove, maxSeq, "primary", view)
	// max seq number in log is prepareseq number in all nodes
	n.sequenceNumber = maxSeq
	n.syncCommitPrefix() // the O-set reset the slots it re-proposes

	n.pilotTraceStart(maxSeq, view)
	maxRecentThroughput := n.newviewUpdatePerf(maxSeq, view)

	newViewMsg := core.NewViewMsg{
		NewViewNumber: view,
		Action:        n.GetCurrAction(),
		From:          n.GetNodeID(),
		PreprepareLog: O,
		// the same ViewChanges createO used, named by digest; kept for fetches
		ViewChangeRefs: n.recordNewViewSent(view, n.viewChangeMsgsLog[view]),
		Throughput:     maxRecentThroughput,
		ElectionCert:   n.rvElectionCert(view), // rv_rank only
	}
	payloadBytes, err := marshalDeterministic(transportpb.NewViewToPB(newViewMsg))
	if err != nil {
		n.log.Error("Failed to marshal NewView message for signing: %v", err)
	}
	signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
	// size from the bytes just signed; proto.Size would walk the message again
	n.log.Info("NEWVIEW sent view=(%d,%d) refs=%d o_set=%d size_bytes=%d size_mib=%.3f",
		view.Generation, view.Counter, len(newViewMsg.ViewChangeRefs), len(O), len(payloadBytes), float64(len(payloadBytes))/(1024*1024))
	n.asyncBroadCast(core.MsgNewViewMessage, newViewMsg, signature)
	n.pruneViewChangeState(view)
	duration := time.Since(timeStart)
	n.log.Info("Time taken to process new view is %d ms", duration.Milliseconds())

	n.replayBufferedMessagesForView(view)

	n.acceptNewViewTimersLeader()
	n.progressInstall(view, true)
	n.resetPendingForNewView(O)
	n.leaderSince = time.Now()
	go n.sendLeaderIdUpdate(n.GetNodeID(), view, n.GetCurrAction())
}

// buildPrepareMsgsForNewView pre-computes and signs the Prepare message for
// every entry in a NewView's PreprepareLog, in parallel, ahead of the
// serialized per-slot loop in HandleNewView
func (n *Node) buildPrepareMsgsForNewView(preprepareLog []core.PreprepareMsgSig, view core.ViewID) []core.PrepareMsgSig {
	if len(preprepareLog) == 0 {
		return nil
	}

	results := make([]core.PrepareMsgSig, len(preprepareLog))

	workers := runtime.NumCPU()
	if workers > len(preprepareLog) {
		workers = len(preprepareLog)
	}
	if workers < 1 {
		workers = 1
	}
	chunkSize := (len(preprepareLog) + workers - 1) / workers

	var wg sync.WaitGroup
	for start := 0; start < len(preprepareLog); start += chunkSize {
		end := start + chunkSize
		if end > len(preprepareLog) {
			end = len(preprepareLog)
		}
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				preprepareMsg := preprepareLog[i]
				msg := core.PrepareMsg{
					View:   view,
					SeqNum: preprepareMsg.PreprepareMsgMini.SeqNum,
					Digest: preprepareMsg.PreprepareMsgMini.DigestClientMsg,
					From:   n.GetNodeID(),
				}
				pbMsg := transportpb.PrepareToPB(msg)
				payloadBytes, err := marshalDeterministic(pbMsg)
				if err != nil {
					n.log.Error("Failed to marshal Prepare message for signing: %v", err)
					// to be decided
				}
				signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
				results[i] = core.PrepareMsgSig{
					PrepareMsg: msg,
					Signature:  signature,
				}
			}
		}(start, end)
	}
	wg.Wait()

	return results
}

func (n *Node) HandleNewView(newViewMsg core.NewViewMsg, _ []byte) {
	timestart := time.Now()
	view := n.GetViewID()
	forView := n.GetForViewID()
	if newViewMsg.NewViewNumber.LessThanOrEqual(view) {

		return
	}
	if newViewMsg.NewViewNumber.LessThan(forView) {

		n.log.Error("Received new view message for view (%d,%d) which is less than my for view (%d,%d), ignoring", newViewMsg.NewViewNumber.Generation, newViewMsg.NewViewNumber.Counter, forView.Generation, forView.Counter)
		return
	}
	// Park generations greater
	nvGen := newViewMsg.NewViewNumber.Generation
	switch {
	case nvGen > forView.Generation+1:

		return
	case nvGen == forView.Generation+1:

		n.parkNewView(newViewMsg)
		return
	case nvGen == forView.Generation:
		if newViewMsg.Action != n.GetCurrAction() {
			n.log.Error("NEWVIEW REJECTED reason=action view=(%d,%d) from=%d: action %s, this generation runs %s", nvGen, newViewMsg.NewViewNumber.Counter, newViewMsg.From,
				core.ActiontoString(newViewMsg.Action), core.ActiontoString(n.GetCurrAction()))
			return
		}
		// --------- Policy Interface - Verify ----------------
		if reason, err := n.newViewLeaderErr(newViewMsg); err != nil {
			n.log.Error("NEWVIEW REJECTED reason=%s view=(%d,%d) from=%d: %v", reason, nvGen, newViewMsg.NewViewNumber.Counter, newViewMsg.From, err)
			return
		}
	}

	// The NewView's signature was checked in Deliver.
	resolved, missing, err := n.resolveViewChangeRefs(newViewMsg)
	if err != nil {
		n.log.Error("NEWVIEW REJECTED reason=refs view=(%d,%d) from=%d: %v", newViewMsg.NewViewNumber.Generation, newViewMsg.NewViewNumber.Counter, newViewMsg.From, err)
		return
	}
	if len(missing) > 0 {
		n.setPendingNewView(newViewMsg, missing)
		return
	}
	n.notePendingNewViewResolved(newViewMsg.NewViewNumber)

	Oset, maxSeq, latestStableCheckpoint, checkpointProof := n.createOReplica(resolved, newViewMsg.NewViewNumber)

	verifiedOsets := verifyOSet(Oset, newViewMsg.PreprepareLog)
	if !verifiedOsets {
		n.log.Error("NEWVIEW REJECTED reason=oset view=(%d,%d) from=%d: O-set does not match the one recomputed from its ViewChanges", newViewMsg.NewViewNumber.Generation, newViewMsg.NewViewNumber.Counter, newViewMsg.From)
		return
	}

	n.log.Info("Received and accepted new view message for view %d and from node %d at replica", newViewMsg.NewViewNumber, newViewMsg.From)
	n.SetViewID(newViewMsg.NewViewNumber)
	n.SetForViewID(newViewMsg.NewViewNumber)
	view = n.GetViewID()
	n.leaderId = newViewMsg.From
	n.leaderIdForView[newViewMsg.NewViewNumber] = newViewMsg.From
	n.viewChangeRunning = false

	mylatestStableCheckpointSeq := n.GetLastStableCheckpointSeq()
	if latestStableCheckpoint.seq > mylatestStableCheckpointSeq {
		n.log.Debug("stable checkpoint %d ahead of my last stable checkpoint%d will be stabalising checkpoint at new view replica", latestStableCheckpoint.seq, mylatestStableCheckpointSeq)
		n.adoptCheckpoint(latestStableCheckpoint, checkpointProof, "replica")

	} else if latestStableCheckpoint.seq < mylatestStableCheckpointSeq {
		n.log.Debug("my stable checkpoint %d is ahead of the latest stable checkpoint %d in new view replica", mylatestStableCheckpointSeq, latestStableCheckpoint.seq)
		// if maxSeq < mylatestStableCheckpointSeq {
		// 	n.log.Error("my stable checkpoint %d is ahead of the latest stable checkpoint %d and maxSeq %d is less than my stable checkpoint in new view primary", mylatestStableCheckpointSeq, latestStableCheckpoint.seq, maxSeq)
		// }
		n.assert(maxSeq >= mylatestStableCheckpointSeq, "maxseq %d is less than my stable checkpoint %d in new view replica", maxSeq, mylatestStableCheckpointSeq)
		// if maxseq eq lateststable checkpoint then no change needed to log
		// impossible that my stable cp ahead and maxseq not cover it
	}
	// if fast path stabalize or not low should always be + 1 of last stable checkpoint
	n.assert(n.consensusLog.low == n.GetLastStableCheckpointSeq()+1, "consensus log low %d is not equal to last stable checkpoint seq + 1 %d in new view replica", n.consensusLog.low, n.GetLastStableCheckpointSeq()+1)
	n.assert(maxSeq <= n.consensusLog.high, "maxseq %d is greater than consensus log high %d in new view replica", maxSeq, n.consensusLog.high)

	prepareMsgs := n.buildPrepareMsgsForNewView(newViewMsg.PreprepareLog, view)
	for i, preprepareMsg := range newViewMsg.PreprepareLog {
		if preprepareMsg.PreprepareMsgMini.SeqNum < n.consensusLog.low {
			// we dont help in running consensus if our stable cp ahead in vc path and even in normal path
			// n.log.Debug("preprepare seq %d is less than consensus log low %d, skipping", preprepareMsg.PreprepareMsgMini.SeqNum, n.consensusLog.low)
			continue
		}
		// all in O range reset their per view state
		slot := n.consensusLog.ResetPerViewState(preprepareMsg.PreprepareMsgMini.SeqNum, view)
		n.slotPreprepare(slot, &preprepareMsg.PreprepareMsgMini, preprepareMsg.Signature, true)
		slot.view = view

		// signing already done in parallel above; just use the precomputed result
		msgForLog := prepareMsgs[i]
		msg := msgForLog.PrepareMsg
		signature := msgForLog.Signature
		slot.prepareSent = true

		slot.prepares[n.GetNodeID()] = msgForLog
		n.sendPrepare(msg, signature)

		if n.cfg.CarryState {
			n.pool.AddBatch(preprepareMsg.ActualMsg, preprepareMsg.PreprepareMsgMini.DigestIndividualClientMsgs, preprepareMsg.PreprepareMsgMini.SeqNum, view)
		}

	}
	// we not remove prepared entries , but i hope usually nothing to retain
	// committed above should always be empty
	retained, committedAbove := n.consensusLog.RemoveLogEntriesAboveSeq(maxSeq, view)
	n.warnRetainedDurableSlots(retained, committedAbove, maxSeq, "replica", view)
	n.sequenceNumber = maxSeq
	n.syncCommitPrefix() // the O-set reset the slots it re-proposes
	n.pruneViewChangeState(view)
	n.pilotTraceStart(maxSeq, view)
	n.handleNewViewUpdatePerf(maxSeq, view, newViewMsg.Throughput)
	n.resetPendingForNewView(nil)
	// here we may have buffer
	// buffer probably emptied to channel
	n.replayBufferedMessagesForView(view)
	go n.sendLeaderIdUpdate(n.leaderId, view, n.GetCurrAction())
	duration := time.Since(timestart)
	n.log.Info("New view (%d,%d) processing completed in %v", view.Generation, view.Counter, duration)
	n.acceptNewViewTimers()
	n.progressInstall(view, false)

}

func (n *Node) createO(vcMsgSigs []*core.ViewChangeMsgSig, view core.ViewID, oldView core.ViewID) ([]core.PreprepareMsgSig, int64, checkpoint, []core.CheckpointMsgSig) {
	O := make([]core.PreprepareMsgSig, 0)
	preprepareLog := make(map[int64]core.PreprepareMsgSig)
	// n.checkpointMu.Lock()
	// minS := n.lastStableCheckpoint.seq + 1
	minS := vcMsgSigs[0].ViewChangeMsg.CheckpointSeqNumber + 1
	// myStableCheckpoint := n.lastStableCheckpoint
	latestStableCheckpoint := checkpoint{
		seq:    vcMsgSigs[0].ViewChangeMsg.CheckpointSeqNumber,
		digest: vcMsgSigs[0].ViewChangeMsg.CheckpointDigest,
	}
	// will be nil if laststable is 0
	checkpointProof := vcMsgSigs[0].ViewChangeMsg.CheckpointProof
	// checkpointNeedsSync := false
	for _, vcMsgSig := range vcMsgSigs {
		if vcMsgSig.ViewChangeMsg.CheckpointSeqNumber > latestStableCheckpoint.seq {
			// n.log.Error("missing the latest stable checkpoint at o primary") // would need to pass digest and application state in vc message for sync
			// n.lastStableCheckpoint = checkpoint{
			// 	seq: vcMsgSig.ViewChangeMsg.CheckpointSeqNumber,
			// }
			latestStableCheckpoint = checkpoint{
				seq:    vcMsgSig.ViewChangeMsg.CheckpointSeqNumber,
				digest: vcMsgSig.ViewChangeMsg.CheckpointDigest,
			}
			checkpointProof = vcMsgSig.ViewChangeMsg.CheckpointProof
			minS = latestStableCheckpoint.seq + 1

		}
	}
	// n.fastPathStablizeCheckpointviaVC(latestStableCheckpoint, checkpointProof, "primary")

	// if latestStableCheckpoint.seq > n.lastExecuted {
	// 	// n.lastExecuted = latestStableCheckpoint.seq // unsafe checkpoint forwarding
	// 	// n.log.Error("updating last executed to stable checkpoint seq %d", n.lastExecuted)

	// } else if latestStableCheckpoint.seq < n.lastExecuted {
	// 	n.log.Debug("my stable checkpoint seq %d is less than my last executed %d, this should not happen", latestStableCheckpoint.seq, n.lastExecuted)
	// }

	maxS := minS - 1
	for _, viewChangeMsg := range vcMsgSigs {
		for seqNumber, pm := range viewChangeMsg.ViewChangeMsg.PreparedCerts {
			if pm == nil || seqNumber < minS {
				continue
			}
			candidate := pm.PreprepareMsg
			candidateView := candidate.PreprepareMsgMini.View

			if candidateView.GreaterThanOrEqual(view) {
				n.log.Error(
					"prepared cert seq %d has view (%d,%d) ahead of my new view (%d,%d) in createO at Primary",
					seqNumber, candidateView.Generation, candidateView.Counter, view.Generation, view.Counter,
				)
				continue
			}

			if seqNumber > maxS {
				maxS = seqNumber

			}
			existing, exists := preprepareLog[seqNumber]
			if !exists ||
				candidateView.GreaterThan(existing.PreprepareMsgMini.View) {
				preprepareLog[seqNumber] = candidate
			}
			// if pm.PreprepareMsg.PreprepareMsgMini.View < oldView {
			// 	n.log.Error("preprepare message has an older view number createO at Primary")
			// }
			// preprepareLog[seqNumber] = pm.PreprepareMsg

		}
	}

	if maxS < minS {
		n.log.Debug("no suffix at o primary")
		return O, minS - 1, latestStableCheckpoint, checkpointProof
	}
	if n.cfg.ParallelWorkers {
		O = n.buildOSetParallel(minS, maxS, view, preprepareLog)
	} else {
		O = n.buildOSet(minS, maxS, view, preprepareLog)
	}
	// O = n.buildOSet(minS, maxS, view, preprepareLog)
	return O, maxS, latestStableCheckpoint, checkpointProof

}

// buildOSet constructs the O-set for a NewView message:
func (n *Node) buildOSet(minS, maxS int64, view core.ViewID, preprepareLog map[int64]core.PreprepareMsgSig) []core.PreprepareMsgSig {
	O := make([]core.PreprepareMsgSig, 0, maxS-minS+1)
	for seq := minS; seq <= maxS; seq++ {
		if preprepare, exists := preprepareLog[seq]; exists {
			preprepare.PreprepareMsgMini.View = view
			// pbMsg := transportpb.PreprepareMiniToPB2(preprepare.PreprepareMsgMini)
			payloadBytes, err := marshalDeterministic(preprepareSignPayload(preprepare.PreprepareMsgMini.View, preprepare.PreprepareMsgMini.SeqNum, preprepare.PreprepareMsgMini.DigestClientMsg[:]))
			if err != nil {
				// handle error, maybe skip this preprepare
				continue
			}
			signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
			if n.cfg.CarryState {
				O = append(O, core.PreprepareMsgSig{
					PreprepareMsgMini: preprepare.PreprepareMsgMini,
					Signature:         signature,
					ActualMsg:         preprepare.ActualMsg,
				})
			} else {
				O = append(O, core.PreprepareMsgSig{
					PreprepareMsgMini: preprepare.PreprepareMsgMini,
					Signature:         signature,
				})
			}

		} else {
			n.log.Info("No prepared cert for seq %d in view change messages, creating dummy preprepare the min and max seq are %d and %d", seq, minS, maxS)
			dummyPreprepare := core.PreprepareMsgMini{
				View:            view,
				SeqNum:          seq,
				DigestClientMsg: [32]byte{},
			}
			// pbMsg := transportpb.PreprepareMiniToPB2(dummyPreprepare)
			payloadBytes, err := marshalDeterministic(preprepareSignPayload(dummyPreprepare.View, dummyPreprepare.SeqNum, dummyPreprepare.DigestClientMsg[:]))
			if err != nil {
				// handle error, maybe skip this preprepare
				continue
			}
			signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
			O = append(O, core.PreprepareMsgSig{
				PreprepareMsgMini: dummyPreprepare,
				Signature:         signature,
			})
		}
	}
	return O
}

// buildOSetParallel is the parallel counterpart to buildOSet,
func (n *Node) buildOSetParallel(minS int64, maxS int64, view core.ViewID, preprepareLog map[int64]core.PreprepareMsgSig) []core.PreprepareMsgSig {
	if maxS < minS {
		return make([]core.PreprepareMsgSig, 0)
	}
	total := maxS - minS + 1

	workers := int64(runtime.NumCPU())
	if workers > total {
		workers = total
	}
	if workers < 1 {
		workers = 1
	}
	chunkSize := (total + workers - 1) / workers
	// have indiviudal slice for each worker because we dont have input for each index some are skipped, either we could have fixed index for everything like in handlenewview parallelism then we could use one share slice
	chunkResults := make([][]core.PreprepareMsgSig, workers)
	var wg sync.WaitGroup

	for i := int64(0); i < workers; i++ {
		chunkStart := minS + i*chunkSize
		chunkEnd := chunkStart + chunkSize - 1
		if chunkEnd > maxS {
			chunkEnd = maxS
		}
		if chunkStart > chunkEnd {
			continue // fewer remaining items than workers
		}
		wg.Add(1)
		go func(idx, start, end int64) {
			defer wg.Done()
			chunk := make([]core.PreprepareMsgSig, 0, end-start+1)
			for seq := start; seq <= end; seq++ {
				if preprepare, exists := preprepareLog[seq]; exists {
					preprepare.PreprepareMsgMini.View = view
					payloadBytes, err := marshalDeterministic(preprepareSignPayload(preprepare.PreprepareMsgMini.View, preprepare.PreprepareMsgMini.SeqNum, preprepare.PreprepareMsgMini.DigestClientMsg[:]))
					if err != nil {
						// handle error, maybe skip this preprepare
						continue
					}
					signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
					if n.cfg.CarryState {
						chunk = append(chunk, core.PreprepareMsgSig{
							PreprepareMsgMini: preprepare.PreprepareMsgMini,
							Signature:         signature,
							ActualMsg:         preprepare.ActualMsg,
						})
					} else {
						chunk = append(chunk, core.PreprepareMsgSig{
							PreprepareMsgMini: preprepare.PreprepareMsgMini,
							Signature:         signature,
						})
					}

				} else {
					n.log.Info("No prepared cert for seq %d in view change messages, creating dummy preprepare the min and max seq are %d and %d", seq, minS, maxS)
					dummyPreprepare := core.PreprepareMsgMini{
						View:            view,
						SeqNum:          seq,
						DigestClientMsg: [32]byte{},
					}
					payloadBytes, err := marshalDeterministic(preprepareSignPayload(dummyPreprepare.View, dummyPreprepare.SeqNum, dummyPreprepare.DigestClientMsg[:]))
					if err != nil {
						// handle error, maybe skip this preprepare
						continue
					}
					signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
					chunk = append(chunk, core.PreprepareMsgSig{
						PreprepareMsgMini: dummyPreprepare,
						Signature:         signature,
					})
				}
			}
			chunkResults[idx] = chunk
		}(i, chunkStart, chunkEnd)
	}
	wg.Wait()

	O := make([]core.PreprepareMsgSig, 0, total)
	for _, chunk := range chunkResults {
		O = append(O, chunk...)
	}
	return O
}

func (n *Node) createOReplica(vcMsgSigs []*core.ViewChangeMsgSig, view core.ViewID) (map[int64]core.PreprepareMsgSig, int64, checkpoint, []core.CheckpointMsgSig) {

	preprepareLog := make(map[int64]core.PreprepareMsgSig)
	// n.checkpointMu.Lock()
	// minS := n.lastStableCheckpoint.seq + 1
	minS := vcMsgSigs[0].ViewChangeMsg.CheckpointSeqNumber + 1
	// myStableCheckpoint := n.lastStableCheckpoint
	latestStableCheckpoint := checkpoint{
		seq:    vcMsgSigs[0].ViewChangeMsg.CheckpointSeqNumber,
		digest: vcMsgSigs[0].ViewChangeMsg.CheckpointDigest,
	}
	// will be nil if laststable is 0
	checkpointProof := vcMsgSigs[0].ViewChangeMsg.CheckpointProof
	// checkpointNeedsSync := false
	for _, vcMsgSig := range vcMsgSigs {
		if vcMsgSig.ViewChangeMsg.CheckpointSeqNumber > latestStableCheckpoint.seq {
			// n.log.Error("missing the latest stable checkpoint at o primary") // would need to pass digest and application state in vc message for sync
			// n.lastStableCheckpoint = checkpoint{
			// 	seq: vcMsgSig.ViewChangeMsg.CheckpointSeqNumber,
			// }
			latestStableCheckpoint = checkpoint{
				seq:    vcMsgSig.ViewChangeMsg.CheckpointSeqNumber,
				digest: vcMsgSig.ViewChangeMsg.CheckpointDigest,
			}
			checkpointProof = vcMsgSig.ViewChangeMsg.CheckpointProof
			minS = latestStableCheckpoint.seq + 1

		}
	}
	// n.fastPathStablizeCheckpointviaVC(latestStableCheckpoint, checkpointProof, "primary")

	// if latestStableCheckpoint.seq > n.lastExecuted {
	// 	// n.lastExecuted = latestStableCheckpoint.seq // unsafe checkpoint forwarding
	// 	// n.log.Error("updating last executed to stable checkpoint seq %d", n.lastExecuted)

	// } else if latestStableCheckpoint.seq < n.lastExecuted {
	// 	n.log.Debug("my stable checkpoint seq %d is less than my last executed %d, this should not happen", latestStableCheckpoint.seq, n.lastExecuted)
	// }

	maxS := minS - 1
	for _, viewChangeMsg := range vcMsgSigs {
		for seqNumber, pm := range viewChangeMsg.ViewChangeMsg.PreparedCerts {
			if pm == nil || seqNumber < minS {
				continue
			}
			candidate := pm.PreprepareMsg
			candidateView := candidate.PreprepareMsgMini.View

			if candidateView.GreaterThanOrEqual(view) {
				n.log.Error(
					"prepared cert seq %d has view (%d,%d) ahead of my new view (%d,%d) in createO at Replica",
					seqNumber, candidateView.Generation, candidateView.Counter, view.Generation, view.Counter,
				)
				continue
			}

			if seqNumber > maxS {
				maxS = seqNumber

			}
			existing, exists := preprepareLog[seqNumber]
			if !exists ||
				candidateView.GreaterThan(existing.PreprepareMsgMini.View) {
				preprepareLog[seqNumber] = candidate
			}
			// if pm.PreprepareMsg.PreprepareMsgMini.View < oldView {
			// 	n.log.Error("preprepare message has an older view number createO at Primary")
			// }
			// preprepareLog[seqNumber] = pm.PreprepareMsg

		}
	}

	if maxS < minS {
		n.log.Debug("no suffix at o replica")
		return preprepareLog, minS - 1, latestStableCheckpoint, checkpointProof
	}
	for seq := minS; seq <= maxS; seq++ {
		if preprepare, exists := preprepareLog[seq]; exists {
			preprepare.PreprepareMsgMini.View = view
			// // pbMsg := transportpb.PreprepareMiniToPB2(preprepare.PreprepareMsgMini)
			// payloadBytes, err := marshalDeterministic(preprepareSignPayload(preprepare.PreprepareMsgMini.View, preprepare.PreprepareMsgMini.SeqNum, preprepare.PreprepareMsgMini.DigestClientMsg[:]))
			// if err != nil {
			// 	// handle error, maybe skip this preprepare
			// 	continue
			// }
			// signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
			preprepareLog[seq] = preprepare

		} else {

			dummyPreprepare := core.PreprepareMsgMini{
				View:            view,
				SeqNum:          seq,
				DigestClientMsg: [32]byte{},
			}
			// pbMsg := transportpb.PreprepareMiniToPB2(dummyPreprepare)
			// payloadBytes, err := marshalDeterministic(preprepareSignPayload(dummyPreprepare.View, dummyPreprepare.SeqNum, dummyPreprepare.DigestClientMsg[:]))
			// if err != nil {
			// 	// handle error, maybe skip this preprepare
			// 	continue
			// }
			// signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
			preprepareLog[seq] = core.PreprepareMsgSig{
				PreprepareMsgMini: dummyPreprepare,
				Signature:         nil,
			}
		}
	}
	return preprepareLog, maxS, latestStableCheckpoint, checkpointProof

}
