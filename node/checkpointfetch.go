package node

import (
	"sort"
	"time"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/transportpb"
)

func (n *Node) armCheckpointFetchWindow() {
	n.armCheckpointFetchTimer(n.cfg.CheckpointFetchDelay())
}

// armCheckpointFetchTimer starts the timer for d,
func (n *Node) armCheckpointFetchTimer(d time.Duration) {
	n.ckptFetchArmedExecuted = n.lastExecuted
	n.ckptFetchArmedView = n.GetViewID()
	n.ckptFetchTimerCh = resetOneShotTimer(&n.ckptFetchTimer, d)
}

func (n *Node) stopCheckpointFetchTimer() {
	stopOneShotTimer(n.ckptFetchTimer)
	n.ckptFetchTimerCh = nil
}

// maybeArmCheckpointFetch starts a stall window when this node holds a
// certificate above its last executed slot and no window is running.
func (n *Node) maybeArmCheckpointFetch() {
	if !n.cfg.CheckpointFetch.Enabled || n.ckptFetchTimerCh != nil || n.ckptPending.seq != 0 {
		return
	}
	if _, _, ok := n.checkpointManager.certifiedCheckpointAbove(n.lastExecuted); !ok {
		return
	}
	n.armCheckpointFetchWindow()
}

// handleCheckpointFetchTimeout ends a stall window: fetch if this node executed
// nothing during it, in one installed view, and still has a certificate above it.

func (n *Node) handleCheckpointFetchTimeout() {
	n.ckptFetchTimerCh = nil
	if n.ckptPending.seq != 0 {
		n.requestPendingState()
		return
	}
	target, voters, ok := n.checkpointManager.certifiedCheckpointAbove(n.lastExecuted)
	if !ok {
		n.ckptFetchAttempts = 0
		return
	}
	if n.lastExecuted != n.ckptFetchArmedExecuted || n.viewChangeRunning || !n.GetViewID().Equal(n.ckptFetchArmedView) {
		// Executed something (behind but catching up), or the window overlapped a
		// view change: watch a fresh window.
		n.armCheckpointFetchWindow()
		return
	}
	n.sendCheckpointFetch(target, voters)

	n.armCheckpointFetchTimer(n.cfg.CheckpointFetchRetry())
}

// requestPendingState fetches the state of the checkpoint this node adopted without
// it (adoptCheckpoint), from one of its voters, and arms the retry timer.
func (n *Node) requestPendingState() {
	target, voters, ok := n.checkpointManager.certifiedCheckpointAbove(n.lastExecuted)
	if !ok {
		n.log.Error("CKPT PENDING seq=%d: no certificate above last_executed=%d; should not happen, it was adopted on one",
			n.ckptPending.seq, n.lastExecuted)
		return
	}
	n.sendCheckpointFetch(target, voters)
	n.armCheckpointFetchTimer(n.cfg.CheckpointFetchRetry())
}

func (n *Node) sendCheckpointFetch(target checkpoint, voters []int) {
	peers := make([]int, 0, len(voters))
	for _, v := range voters {
		if v != n.GetNodeID() {
			peers = append(peers, v)
		}
	}
	if len(peers) == 0 {
		return
	}

	peer := peers[(n.GetNodeID()+n.ckptFetchAttempts)%len(peers)]
	n.ckptFetchAttempts++
	addr, ok := config.NodeAddr[peer]
	if !ok {
		n.log.Error("CKPT FETCH: no address for node %d", peer)
		return
	}
	msg := core.CheckpointFetchMsg{SeqNum: target.seq, Digest: target.digest, From: n.GetNodeID()}
	payload, err := marshalDeterministic(transportpb.CheckpointFetchToPB(msg))
	if err != nil {
		n.log.Error("CKPT FETCH: marshal failed: %v", err)
		return
	}
	signature := crypto.SignMessageEd25519(payload, n.encryptionKeyStore.GetPrivateKey())
	n.log.Info("CKPT FETCH sent seq=%d to=%d attempt=%d last_executed=%d stalled_for>=%v view=(%d,%d)",
		target.seq, peer, n.ckptFetchAttempts, n.lastExecuted, n.cfg.CheckpointFetchDelay(), n.GetViewID().Generation, n.GetViewID().Counter)
	go n.messageHub.Send(core.MsgCheckpointFetchMessage, addr, msg, signature)
}

// handleCheckpointFetch is the peer's side: send the asked-for checkpoint's state,
// or this node's newer stable checkpoint if it no longer holds that one.

func (n *Node) handleCheckpointFetch(req core.CheckpointFetchMsg) {
	addr, ok := config.NodeAddr[req.From]
	if !ok {
		return
	}
	key, state, ok := n.checkpointStateToServe(req)
	if !ok {
		n.log.Info("CKPT FETCH ignored from=%d seq=%d: no state for it, stable=%d", req.From, req.SeqNum, n.GetLastStableCheckpointSeq())
		return
	}
	msg := core.CheckpointStateMsg{SeqNum: key.seq, Digest: key.digest, From: n.GetNodeID(), State: state}
	payload, err := marshalDeterministic(transportpb.CheckpointStateToPB(msg))
	if err != nil {
		n.log.Error("CKPT FETCH: marshal state failed: %v", err)
		return
	}
	signature := crypto.SignMessageEd25519(payload, n.encryptionKeyStore.GetPrivateKey())
	n.log.Info("CKPT FETCH served to=%d asked=%d sent=%d bytes=%d", req.From, req.SeqNum, key.seq, len(state))

	go n.messageHub.Send(core.MsgCheckpointStateMessage, addr, msg, signature)
}

// checkpointStateToServe picks the state to answer req with:
func (n *Node) checkpointStateToServe(req core.CheckpointFetchMsg) (checkpoint, []byte, bool) {
	key := checkpoint{seq: req.SeqNum, digest: req.Digest}
	if state := n.checkpointManager.stateOf(key); state != nil {
		return key, state, true
	}
	stable, _, state := n.GetLastStableCheckpointwithProofandState()
	if stable.seq < req.SeqNum || state == nil {
		return checkpoint{}, nil, false
	}
	return stable, state, true
}

func (n *Node) handleCheckpointState(msg core.CheckpointStateMsg, stateDigest [32]byte) {
	if msg.SeqNum <= n.lastExecuted || msg.SeqNum < n.GetLastStableCheckpointSeq() {

		n.log.Info("CKPT FETCH stale from=%d seq=%d last_executed=%d stable=%d", msg.From, msg.SeqNum, n.lastExecuted, n.GetLastStableCheckpointSeq())
		return
	}
	key := checkpoint{seq: msg.SeqNum, digest: msg.Digest}
	proof := n.checkpointManager.certificate(key)
	if proof == nil {
		n.log.Warn("CKPT FETCH rejected from=%d seq=%d: no local certificate for it", msg.From, msg.SeqNum)
		return
	}
	if stateDigest != msg.Digest {
		n.log.Warn("CKPT FETCH rejected from=%d seq=%d: state does not hash to the checkpoint digest", msg.From, msg.SeqNum)
		return
	}
	if err := n.executionMachine.Fits(msg.State); err != nil {

		n.log.Error("CKPT FETCH rejected from=%d seq=%d: %v", msg.From, msg.SeqNum, err)
		return
	}
	before := n.lastExecuted
	pending := n.ckptPending.seq
	start := time.Now()
	n.installCheckpointState(key, proof, msg.State)
	n.log.Info("CKPT FETCH installed seq=%d from=%d last_executed %d->%d attempts=%d pending=%d view=(%d,%d) vc_running=%t took=%v",
		key.seq, msg.From, before, n.lastExecuted, n.ckptFetchAttempts, pending, n.GetViewID().Generation, n.GetViewID().Counter, n.viewChangeRunning, time.Since(start))
	n.stopCheckpointFetchTimer()
	n.ckptFetchAttempts = 0

	if !n.viewChangeRunning {
		n.exeLoop()
	}
	n.maybeArmCheckpointFetch()
}

// certifiedCheckpointAbove returns the highest checkpoint above seq that has 2f+1
// matching votes, with its voters in ascending id order.
func (cm *CheckpointManager) certifiedCheckpointAbove(seq int64) (checkpoint, []int, bool) {
	var best checkpoint
	var voters []int
	found := false
	for key, data := range cm.checkpoints {
		if key.seq <= seq || len(data.votes) < cm.node.QuorumSize() || (found && key.seq <= best.seq) {
			continue
		}
		best, found = key, true
		voters = voters[:0]
		for from := range data.votes {
			voters = append(voters, from)
		}
	}
	sort.Ints(voters)
	return best, voters, found
}

// certificate returns key's 2f+1 votes as a proof, or nil without a quorum.
func (cm *CheckpointManager) certificate(key checkpoint) []core.CheckpointMsgSig {
	data, ok := cm.checkpoints[key]
	if !ok || len(data.votes) < cm.node.QuorumSize() {
		return nil
	}
	proof := make([]core.CheckpointMsgSig, 0, len(data.votes))
	for _, vote := range data.votes {
		proof = append(proof, vote)
	}
	return proof
}

// stateOf returns key's state if this node executed it, else nil.
func (cm *CheckpointManager) stateOf(key checkpoint) []byte {
	return cm.checkpoints[key].state
}
