package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"time"

	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/transportpb"
	"github.com/michael112233/pbft/vr"
)

// vrf election
// RV-rank election (election.mode "rv_rank"). A node's VRF output on the view's seed is its
// ticket; the lowest ticket a node holds when its vote window closes gets its vote,
// and 2f+1 votes naming one node are that node's certificate to lead the view.

const electionSeedTag = "pbft-election-seed-v1"

// electionSeed is the VRF input for view: H(tag, beacon, generation, counter). Every
// node computes the same value, so a RequestVote's seed is never taken from the
// message.
func electionSeed(beacon string, view core.ViewID) []byte {
	h := sha256.New()
	h.Write([]byte(electionSeedTag))
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(beacon)))
	h.Write(lenBuf[:])
	h.Write([]byte(beacon))
	var v [16]byte
	binary.BigEndian.PutUint64(v[:8], view.Generation)
	binary.BigEndian.PutUint64(v[8:], view.Counter)
	h.Write(v[:])
	return h.Sum(nil)
}

// rankLess reports whether ticket (betaA, idA) ranks before (betaB, idB): the lower
// VRF output wins, ties (never expected with a 32-byte output) go to the lower id.
func rankLess(betaA []byte, idA int, betaB []byte, idB int) bool {
	if c := bytes.Compare(betaA, betaB); c != 0 {
		return c < 0
	}
	return idA < idB
}

// bestTicket returns the node holding the lowest ticket, or 0 for none.
func bestTicket(tickets map[int][]byte) int {
	best := 0
	for id, beta := range tickets {
		if best == 0 || rankLess(beta, id, tickets[best], best) {
			best = id
		}
	}
	return best
}

// rvTicket is a verified ticket and when this node got it.
type rvTicket struct {
	beta []byte
	at   time.Time
}

func durMs(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func (n *Node) rvBetas(view core.ViewID) map[int][]byte {
	out := make(map[int][]byte, len(n.electionManager.tickets[view]))
	for id, t := range n.electionManager.tickets[view] {
		out[id] = t.beta
	}
	return out
}

// rvSendTicket runs when this node enters view (VC()): it draws its ticket on the
// view's seed and broadcasts it in a RequestVote, next to its ViewChange.
func (n *Node) rvSendTicket(view core.ViewID) {
	seed := electionSeed(n.cfg.ElectionBeacon(), view)
	proof, beta, err := vr.CreateProofAndBeta(n.encryptionKeyStore.GetPrivateVRFKey(), seed)
	if err != nil {
		n.log.Error("ELECTION ticket for view (%d,%d) failed: %v", view.Generation, view.Counter, err)
		return
	}
	n.rvRecordTicket(view, n.GetNodeID(), beta)
	msg := core.RequestVoteMsg{
		From:       n.GetNodeID(),
		ViewNumber: view,
		Seed:       seed,
		VRFProof:   proof,
	}
	// Fault injection (proposal_delay_late_ticket_ms): a slow node keeps its chance
	// of election but makes every honest window wait for its ticket. The delayed
	// send only signs and sends, so it touches no loop-owned state.
	if late := n.cfg.ProposalDelayLateTicket(); late > 0 && n.proposalDelay {
		n.log.Info("ELECTION TICKET LATE view=(%d,%d) delay_ms=%d", view.Generation, view.Counter, late.Milliseconds())
		time.AfterFunc(late, func() { n.broadcastRequestVote(msg) })
		return
	}
	n.broadcastRequestVote(msg)
}

// rvHandleRequestVote verifies a ticket against the view's seed (recomputed here,
// never taken from the message) and records it. A ticket is never granted on
// arrival: votes are cast only when this node's window closes.
func (n *Node) rvHandleRequestVote(reqVote core.RequestVoteMsg) bool {
	view, forView := n.GetViewID(), n.GetForViewID()
	if reqVote.ViewNumber.LessThanOrEqual(view) || reqVote.ViewNumber.LessThan(forView) {
		return false
	}
	if _, dup := n.electionManager.tickets[reqVote.ViewNumber][reqVote.From]; dup {
		return false
	}
	pub, ok := n.encryptionKeyStore.GetPublicVRFKey(reqVote.From)
	if !ok {
		n.log.Error("ELECTION REJECT view=(%d,%d) from=%d reason=no_vrf_key", reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, reqVote.From)
		return false
	}
	beta, err := vr.VerifyProof(pub, electionSeed(n.cfg.ElectionBeacon(), reqVote.ViewNumber), reqVote.VRFProof)
	if err != nil {
		n.log.Error("ELECTION REJECT view=(%d,%d) from=%d reason=vrf: %v", reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, reqVote.From, err)
		return false
	}
	n.rvRecordTicket(reqVote.ViewNumber, reqVote.From, beta)
	return true
}

func (n *Node) rvRecordTicket(view core.ViewID, from int, beta []byte) {
	em := n.electionManager
	if em.tickets[view] == nil {
		em.tickets[view] = make(map[int]rvTicket)
	}
	now := time.Now()
	em.tickets[view][from] = rvTicket{beta: beta, at: now}
	opened, open := em.windowOpen[view]
	if open {
		n.log.Info("ELECTION TICKET view=(%d,%d) from=%d after_open_ms=%.1f", view.Generation, view.Counter, from, durMs(now.Sub(opened)))
	} else {
		n.log.Info("ELECTION TICKET view=(%d,%d) from=%d before_open", view.Generation, view.Counter, from)
	}
	if _, voted := em.votedFor[view]; voted {
		// arrived after this node voted: the window was too short for it
		n.log.Info("ELECTION LATE view=(%d,%d) from=%d after_open_ms=%.1f", view.Generation, view.Counter, from, durMs(now.Sub(opened)))
		return
	}
	if open && len(em.tickets[view]) >= n.NodeCount() {
		n.rvCloseWindow(view, "all")
	}
}

func (n *Node) rvWindow(view core.ViewID) (time.Duration, int) {
	k := fixedBackoffSteps(view, n.GetViewID())
	return fixedBackoffTimeout(n.cfg.ElectionWindow(), n.cfg.ElectionWindowStep(), n.cfg.ElectionWindowCap(), k), k
}

// rvOpenWindow runs at this node's 2f+1 ViewChanges for view. The window closes
// after rvWindow, or as soon as tickets from all n nodes are in.
func (n *Node) rvOpenWindow(view core.ViewID) {
	em := n.electionManager
	if _, open := em.windowOpen[view]; open {
		return
	}
	em.windowOpen[view] = time.Now()
	held := len(em.tickets[view])
	window, k := n.rvWindow(view)
	n.log.Info("ELECTION START view=(%d,%d) mode=rv_rank held=%d k=%d window_ms=%.0f", view.Generation, view.Counter, held, k, durMs(window))
	if held >= n.NodeCount() {
		n.rvCloseWindow(view, "all")
		return
	}
	n.electionWindowView = view
	n.electionWindowTimerCh = resetOneShotTimer(&n.electionWindowTimer, window)
}

func (n *Node) handleElectionWindowTimeout() {
	n.electionWindowTimerCh = nil
	n.rvCloseWindow(n.electionWindowView, "timer")
}

// rvCloseWindow casts this node's one vote for view: a signed grant to the lowest
// ticket it holds. The new-view timer starts here, when the node votes.
func (n *Node) rvCloseWindow(view core.ViewID, closedBy string) {
	em := n.electionManager
	if view.NotEqual(n.GetForViewID()) || !n.GetViewID().LessThan(view) {
		return // stale: this node has moved on
	}
	if _, voted := em.votedFor[view]; voted {
		return
	}
	opened, open := em.windowOpen[view]
	if !open {
		return
	}
	if closedBy != "timer" {
		n.stopElectionWindowTimer()
	}
	best := bestTicket(n.rvBetas(view))
	if best == 0 {
		n.log.Error("ELECTION WINDOW view=(%d,%d) closed with no ticket", view.Generation, view.Counter)
		return
	}
	em.votedFor[view] = best
	var last time.Time
	for _, t := range em.tickets[view] {
		if t.at.After(last) {
			last = t.at
		}
	}
	n.log.Info("ELECTION WINDOW view=(%d,%d) held=%d best=%d closed_by=%s after_ms=%.1f last_ticket_ms=%.1f",
		view.Generation, view.Counter, len(em.tickets[view]), best, closedBy, durMs(time.Since(opened)), durMs(last.Sub(opened)))
	n.log.Info("ELECTION GRANT view=(%d,%d) to=%d steps=0 path=window", view.Generation, view.Counter, best)
	n.startNewViewTimer()
	if best == n.GetNodeID() {
		grant, err := n.signGrant(view, best)
		if err != nil {
			n.log.Error("Failed to sign own grant for view (%d,%d): %v", view.Generation, view.Counter, err)
			return
		}
		n.rvAddGrant(grant)
		return
	}
	go n.asyncGrantVote(view, best)
}

// rvHandleGrant keeps a grant naming this node for the view it is trying to reach.
func (n *Node) rvHandleGrant(grant core.GrantVoteMsg, signature []byte) {
	forView := n.GetForViewID()
	if grant.ViewNumber.NotEqual(forView) || !n.GetViewID().LessThan(forView) {
		n.log.Debug("Ignoring GrantVote for view (%d,%d) from %d; pending view is (%d,%d)", grant.ViewNumber.Generation, grant.ViewNumber.Counter, grant.From, forView.Generation, forView.Counter)
		return
	}
	if grant.Candidate != n.GetNodeID() {
		n.log.Warn("ELECTION REJECT view=(%d,%d) from=%d reason=grant_for_%d", grant.ViewNumber.Generation, grant.ViewNumber.Counter, grant.From, grant.Candidate)
		return
	}
	n.rvAddGrant(core.GrantVoteMsgSig{GrantVoteMsg: grant, Signature: signature})
}

func (n *Node) rvAddGrant(grant core.GrantVoteMsgSig) {
	em := n.electionManager
	view := grant.GrantVoteMsg.ViewNumber
	if em.grantSigs[view] == nil {
		em.grantSigs[view] = make(map[int]core.GrantVoteMsgSig)
	}
	if _, dup := em.grantSigs[view][grant.GrantVoteMsg.From]; dup {
		return
	}
	em.grantSigs[view][grant.GrantVoteMsg.From] = grant
	n.rvMaybeWin(view)
}

// rvMaybeWin installs this node as the leader of view once it holds 2f+1 grants
// naming it and 2f+1 ViewChanges (newview builds the O-set from them). It runs
// again when the 2f+1st ViewChange arrives.
func (n *Node) rvMaybeWin(view core.ViewID) {
	if view.NotEqual(n.GetForViewID()) || !n.GetViewID().LessThan(view) {
		return
	}
	votes := len(n.electionManager.grantSigs[view])
	if votes < n.QuorumSize() || n.uniqueViewChangeCount(view) < n.QuorumSize() {
		return
	}
	n.log.Info("ELECTION WON view=(%d,%d) votes=%d", view.Generation, view.Counter, votes)
	n.newview()
}

// rvElectionCert is the certificate this node's NewView for view carries: the
// grants naming it, in sender order so the signed NewView bytes are deterministic.
func (n *Node) rvElectionCert(view core.ViewID) []core.GrantVoteMsgSig {
	if !n.cfg.ElectionRVRank() || n.GetCurrAction().Policy != core.PolicyElection {
		return nil
	}
	grants := n.electionManager.grantSigs[view]
	out := make([]core.GrantVoteMsgSig, 0, len(grants))
	for _, g := range grants {
		out = append(out, g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GrantVoteMsg.From < out[j].GrantVoteMsg.From })
	return out
}

// verifyElectionCert checks a NewView's certificate: at least quorum grants from
// distinct known nodes, each for this view, each naming the sender, each with a
// valid signature (verify).
func verifyElectionCert(nv core.NewViewMsg, quorum, nodeCount int, verify func(core.GrantVoteMsgSig) bool) error {
	seen := make(map[int]bool, len(nv.ElectionCert))
	for i, g := range nv.ElectionCert {
		m := g.GrantVoteMsg
		switch {
		case m.ViewNumber.NotEqual(nv.NewViewNumber):
			return fmt.Errorf("grant %d is for view (%d,%d)", i, m.ViewNumber.Generation, m.ViewNumber.Counter)
		case m.Candidate != nv.From:
			return fmt.Errorf("grant %d from node %d names node %d, not the sender %d", i, m.From, m.Candidate, nv.From)
		case m.From < 1 || m.From > nodeCount:
			return fmt.Errorf("grant %d from unknown node %d", i, m.From)
		case seen[m.From]:
			return fmt.Errorf("two grants from node %d", m.From)
		case !verify(g):
			return fmt.Errorf("grant %d from node %d has a bad signature", i, m.From)
		}
		seen[m.From] = true
	}
	if len(seen) < quorum {
		return fmt.Errorf("%d grants, need %d", len(seen), quorum)
	}
	return nil
}

func (n *Node) rvVerifyCert(nv core.NewViewMsg) error {
	return verifyElectionCert(nv, n.QuorumSize(), n.NodeCount(), func(g core.GrantVoteMsgSig) bool {
		return n.messageHub.verifySignature(g.GrantVoteMsg.From, g.Signature, transportpb.GrantVoteToPB(g.GrantVoteMsg))
	})
}
