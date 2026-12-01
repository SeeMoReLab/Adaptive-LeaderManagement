package node

import (
	"sort"

	"github.com/michael112233/pbft/core"
)

// The linear data plane (config/dataplane.go): replicas send their Prepare and Commit
// only to the view's leader, which relays the votes it counted in a certificate. The
// hub verifies each relayed vote as it would a direct one (verifyVoteCert), and the
// handlers below pass each on as if it had arrived by itself. The prepared and
// committed predicates, the prepared certificates for ViewChanges and future-view
// buffering are therefore those of the all-to-all mode.

// HandlePrepareCert hands each relayed Prepare to HandlePrepare.
func (n *Node) HandlePrepareCert(cert core.VoteCert) {
	for _, v := range cert.Votes {
		n.HandlePrepare(cert.Prepare(v.From), v.Signature)
	}
}

// HandleCommitCert hands each relayed Commit to HandleCommit.
func (n *Node) HandleCommitCert(cert core.VoteCert) {
	for _, v := range cert.Votes {
		n.HandleCommit(cert.Commit(v.From), v.Signature)
	}
}

// linearCollector reports whether this node collects votes: linear mode and the
// installed view's leader. The vote handlers only get here outside a view change.
func (n *Node) linearCollector() bool {
	return n.cfg.DataPlaneLinear() && n.IsLeader()
}

// sendPrepare sends this node's Prepare: to every peer in all_to_all, to the view's
// leader alone in linear. On the event loop, since it reads leaderId.
func (n *Node) sendPrepare(msg core.PrepareMsg, signature []byte) {
	if n.cfg.DataPlaneLinear() {
		n.sendToNode(n.leaderId, core.MsgPrepareMessage, msg, signature)
		return
	}
	n.asyncBroadCast(core.MsgPrepareMessage, msg, signature)
}

// linearPrepared is tryAdvancePrepare's step once the slot has prepared, in linear
// mode. A replica sends its Commit to the leader. The leader relays the 2f prepares it
// prepared on (cert's, sorted and capped by buildPreparedCert), signs its own Commit
// into the slot and sends the commit certificate if 2f+1 are already in.
func (n *Node) linearPrepared(slot *LogEntry, cert *core.PreparedCert) {
	seq, digest := slot.preprepare.SeqNum, slot.preprepare.DigestClientMsg
	if !n.IsLeader() {
		n.sendCommitTo(n.leaderId, slot.view, seq, digest)
		return
	}
	n.asyncBroadCast(core.MsgPrepareCertMessage, prepareVoteCert(cert), nil)
	// on the loop: the leader's signature has to be in the slot before its certificate
	signature, err := n.signCommit(core.CommitMsg{View: slot.view, SeqNum: seq, Digest: digest, From: n.GetNodeID()})
	if err != nil {
		n.log.Error("Failed to marshal Commit message for signing: %v", err)
		return
	}
	slot.recordCommitSig(n.GetNodeID(), signature)
	n.maybeSendCommitCert(slot)
}

// sendCommitTo is asyncBroadcastCommit for a linear replica: the Commit goes to node
// `to` (the view's leader) alone. The address is resolved here on the loop; signing
// and sending run on a goroutine, as in asyncBroadcastCommit.
func (n *Node) sendCommitTo(to int, view core.ViewID, seq int64, digest [32]byte) {
	target, ok := n.nodeAddr(to)
	if !ok {
		return
	}
	msg := core.CommitMsg{View: view, SeqNum: seq, Digest: digest, From: n.GetNodeID()}
	go func() {
		signature, err := n.signCommit(msg)
		if err != nil {
			n.log.Error("Failed to marshal Commit message for signing: %v", err)
			return
		}
		n.messageHub.Send(core.MsgCommitMessage, target, msg, signature)
	}()
}

// prepareVoteCert is a prepared certificate's prepares as a VoteCert.
func prepareVoteCert(cert *core.PreparedCert) core.VoteCert {
	mini := cert.PreprepareMsg.PreprepareMsgMini
	froms := make([]int, 0, len(cert.PrepareLog))
	for from := range cert.PrepareLog {
		froms = append(froms, from)
	}
	sort.Ints(froms)
	vc := core.VoteCert{View: mini.View, SeqNum: mini.SeqNum, Digest: mini.DigestClientMsg}
	for _, from := range froms {
		vc.Votes = append(vc.Votes, core.CertVote{From: from, Signature: cert.PrepareLog[from].Signature})
	}
	return vc
}

func (e *LogEntry) recordCommitSig(from int, signature []byte) {
	if e.commitSigs == nil {
		e.commitSigs = make(map[int][]byte)
	}
	e.commitSigs[from] = signature
}

// maybeSendCommitCert broadcasts the slot's commit certificate once the leader has
// prepared and holds 2f+1 signed Commits on its PrePrepare's digest, its own included;
// once per slot per view. It ignores executed: an O-set slot the leader executed in an
// earlier view still needs a certificate for the replicas that did not, and in
// all_to_all those get the Commits directly. tryExecute stops at executed slots, so
// this runs beside it, not inside.
func (n *Node) maybeSendCommitCert(slot *LogEntry) {
	if slot.commitCertSent || !slot.commitSent || slot.preprepare == nil {
		return
	}
	cert, ok := n.commitVoteCert(slot)
	if !ok {
		return
	}
	slot.commitCertSent = true
	n.asyncBroadCast(core.MsgCommitCertMessage, cert, nil)
}

// commitVoteCert is the slot's commit certificate: the 2f+1 lowest-numbered signed
// Commits on its PrePrepare's digest, or false while fewer are in.
func (n *Node) commitVoteCert(slot *LogEntry) (core.VoteCert, bool) {
	digest := slot.preprepare.DigestClientMsg
	froms := make([]int, 0, len(slot.commitSigs))
	for from := range slot.commitSigs {
		// a Commit stored before the PrePrepare may name another digest
		if slot.commits[from] == digest {
			froms = append(froms, from)
		}
	}
	if len(froms) < n.QuorumSize() {
		return core.VoteCert{}, false
	}
	sort.Ints(froms)
	cert := core.VoteCert{View: slot.view, SeqNum: slot.preprepare.SeqNum, Digest: digest}
	for _, from := range froms[:n.QuorumSize()] {
		cert.Votes = append(cert.Votes, core.CertVote{From: from, Signature: slot.commitSigs[from]})
	}
	return cert, true
}
