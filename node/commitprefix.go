package node

// windowBase is the slot the leader's in-flight window counts from.
func (n *Node) windowBase() int64 {
	if n.ckptPending.seq != 0 && n.commitPrefix > n.lastExecuted {
		return n.commitPrefix
	}
	return n.lastExecuted
}

// advanceCommitPrefix moves commitPrefix over newly committed slots while a state
// is pending, and counts a move as progress: it resets the replica's progress
// timer and wakes the leader, whose window just moved. Called on each commit.
func (n *Node) advanceCommitPrefix() {
	if !n.walkCommitPrefix() {
		return
	}
	n.ResetOnProgress(n.commitPrefix)
	n.tryPropose(true)
}

// walkCommitPrefix moves commitPrefix over the committed slots above it and
// reports whether it moved.
func (n *Node) walkCommitPrefix() bool {
	before := n.commitPrefix
	for {
		slot, ok := n.consensusLog.GetLogEntry(n.commitPrefix + 1)
		if !ok || !slot.committed {
			break
		}
		n.commitPrefix++
	}
	return n.commitPrefix > before
}

// syncCommitPrefix recomputes commitPrefix from the stable checkpoint while a
// state is pending. Called when a NewView is installed: it resets every slot it
// re-proposes, so slots counted before have to commit again.
func (n *Node) syncCommitPrefix() {
	if n.ckptPending.seq == 0 {
		return
	}
	n.commitPrefix = n.GetLastStableCheckpointSeq()
	n.walkCommitPrefix()
}
