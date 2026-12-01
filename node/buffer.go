package node

import "github.com/michael112233/pbft/core"

type bufferedConsensusMessage struct {
	kind              bufferedConsensusMessageKind
	view              core.ViewID
	preprepare        core.PreprepareMsg
	prepare           core.PrepareMsg
	commit            core.CommitMsg
	signature         []byte
	outsideViewChange bool
}
type bufferedConsensusMessageKind uint8

const (
	bufferedPrePrepare bufferedConsensusMessageKind = iota + 1
	bufferedPrepare
	bufferedCommit
)

func (n *Node) replayBufferedMessagesForView(view core.ViewID) {
	buffered := n.drainBufferedMessagesForView(view)
	if len(buffered) == 0 {
		n.log.Info("No buffered consensus messages to replay for view (%d,%d)", view.Generation, view.Counter)
		return
	}

	outside := 0
	for _, msg := range buffered {
		if msg.outsideViewChange {
			outside++
		}
	}

	for _, msg := range buffered {
		switch msg.kind {
		case bufferedPrePrepare: //maybe async them
			n.HandlePrePrepare(msg.preprepare, msg.signature)
		case bufferedPrepare:
			n.HandlePrepare(msg.prepare, msg.signature)
		case bufferedCommit:
			n.HandleCommit(msg.commit, msg.signature)
		}
	}
}

func (n *Node) drainBufferedMessagesForView(view core.ViewID) []bufferedConsensusMessage {

	if len(n.bufferedMsgs) == 0 {
		return nil
	}

	replay := make([]bufferedConsensusMessage, 0)
	remaining := n.bufferedMsgs[:0]
	for _, msg := range n.bufferedMsgs {
		if msg.view == view {
			replay = append(replay, msg)
			continue
		} else if msg.view.LessThan(view) {

		} else if msg.view.GreaterThan(view) {
			remaining = append(remaining, msg)
		}
	}

	n.bufferedMsgs = remaining
	return replay
}

// bufferFutureViewMessage keeps a PrePrepare, Prepare or Commit for a view above the
// installed one until that view is installed
func (n *Node) bufferFutureViewMessage(msg bufferedConsensusMessage) bool {
	forView := n.GetForViewID()
	if msg.view.LessThan(forView) {

		return false
	}
	msg.outsideViewChange = !n.viewChangeRunning
	n.bufferedMsgs = append(n.bufferedMsgs, msg)
	return true
}

// pruneBufferedBelow drops buffered messages for views below forView, which can no
// longer be installed.
func (n *Node) pruneBufferedBelow(forView core.ViewID) {
	kept := n.bufferedMsgs[:0]
	for _, msg := range n.bufferedMsgs {
		if !msg.view.LessThan(forView) {
			kept = append(kept, msg)
		}
	}
	dropped := len(n.bufferedMsgs) - len(kept)
	if dropped == 0 {
		return
	}

	clear(n.bufferedMsgs[len(kept):])
	n.bufferedMsgs = kept

}
