package node

import (
	"time"

	"github.com/michael112233/pbft/core"
)

// Latency reward (config latency_sample_every,
// On every k-th slot by sequence number the leader keeps the slot's signed Commits;
// once the slot commits it queues the 2f+1 of them as a commit certificate and
// attaches it to its next PrePrepare. Every node, the leader included, samples the
// time from the slot's PrePrepare to the PrePrepare carrying its certificate: the
// leader's commit time plus its wait until the next proposal. Both messages come from
// the leader, so the leader->node delay cancels and every honest node measures the
// same value. Only works with all-to-all for now

// latencyKeepCommitSig records a Commit's signature at the leader for a sampled slot.
func (n *Node) latencyKeepCommitSig(slot *LogEntry, seq int64, from int, signature []byte) {
	if n.IsLeader() && n.cfg.LatencySampled(seq) {
		slot.recordCommitSig(from, signature)
	}
}

// latencyKeepOwnCommit signs the leader's own Commit on the loop for a sampled slot.

func (n *Node) latencyKeepOwnCommit(slot *LogEntry, digest [32]byte) {
	if !n.IsLeader() || !n.cfg.LatencySampled(slot.preprepare.SeqNum) {
		return
	}
	msg := core.CommitMsg{View: slot.view, SeqNum: slot.preprepare.SeqNum, Digest: digest, From: n.GetNodeID()}
	signature, err := n.signCommit(msg)
	if err != nil {
		n.log.Error("LATENCY: signing own Commit for seq %d failed: %v", msg.SeqNum, err)
		return
	}
	slot.recordCommitSig(msg.From, signature)
}

// latencyQueueCert queues a committed sampled slot's certificate for this leader's

func (n *Node) latencyQueueCert(slot *LogEntry) {
	if !n.IsLeader() || slot.commitCertSent || slot.ppAt.IsZero() {
		return
	}
	cert, ok := n.commitVoteCert(slot)
	if !ok {
		return
	}
	slot.commitCertSent = true
	n.pendingLatencyCerts = append(n.pendingLatencyCerts, cert)
}

// latencyOnPropose attaches the queued certificates to the leader's fresh PrePrepare
// and takes the leader's own samples: from each certified slot's PrePrepare to now.

func (n *Node) latencyOnPropose(slot *LogEntry, msg *core.PreprepareMsg) {
	if n.cfg.LatencySampleEvery() == 0 {
		return
	}
	now := time.Now()
	msg.CommitCerts = n.pendingLatencyCerts
	n.pendingLatencyCerts = nil
	for _, cert := range msg.CommitCerts {
		if certified, ok := n.consensusLog.GetLogEntry(cert.SeqNum); ok && !certified.ppAt.IsZero() {
			n.epochStats.onLatency(now.Sub(certified.ppAt))
			certified.ppAt = time.Time{}
		}
	}
	if n.cfg.LatencySampled(msg.SeqNum) {
		slot.ppAt = now
	}
}

// latencyOnPrePrepare runs once a replica accepts a fresh PrePrepare the hub received
// at recvAt
func (n *Node) latencyOnPrePrepare(slot *LogEntry, msg core.PreprepareMsg, recvAt time.Time) {
	if recvAt.IsZero() {
		return
	}
	for _, cert := range msg.CommitCerts {
		if cert.View != msg.View {
			continue
		}
		certified, ok := n.consensusLog.GetLogEntry(cert.SeqNum)
		if !ok || certified.ppAt.IsZero() || certified.preprepare == nil || certified.preprepare.DigestClientMsg != cert.Digest {
			continue
		}
		n.epochStats.onLatency(recvAt.Sub(certified.ppAt))
		certified.ppAt = time.Time{}
	}
	if n.cfg.LatencySampled(msg.SeqNum) {
		slot.ppAt = recvAt
	}
}
