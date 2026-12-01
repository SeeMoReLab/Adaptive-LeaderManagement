package node

import (
	"time"

	"github.com/michael112233/pbft/core"
)

func resetOneShotTimer(timer **time.Timer, timeout time.Duration) <-chan time.Time {
	if *timer == nil {
		*timer = time.NewTimer(timeout)
		return (*timer).C
	}

	if !(*timer).Stop() {
		select {
		case <-(*timer).C:
		default:
		}
	}
	(*timer).Reset(timeout)
	return (*timer).C
}

func stopOneShotTimer(timer *time.Timer) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

// resetLeaderProgressTimer is called after every executed sequence number and
// when a new view is accepted. Its first call starts the timer.

func (n *Node) resetLeaderProgressTimer() {
	// if !n.cfg.Fixed {
	// 	return
	// }
	n.leaderProgressTimerCh = resetOneShotTimer(&n.leaderProgressTimer, n.GetProgressTimeout())
}

func (n *Node) stopLeaderProgressTimer() {
	stopOneShotTimer(n.leaderProgressTimer)
	n.leaderProgressTimerCh = nil
}

// startNewViewTimer starts the deadline for the primary of the pending view to
// produce a valid NewView message.
func (n *Node) startNewViewTimer() {
	// if !n.cfg.Fixed {
	// 	return
	// }
	n.newViewTimerCh = resetOneShotTimer(&n.newViewTimer, n.GetNewViewTimeout())
	n.progressNewViewTimerStarted()
}

func (n *Node) stopNewViewTimer() {
	stopOneShotTimer(n.newViewTimer)
	n.newViewTimerCh = nil
}

func (n *Node) stopElectionWindowTimer() {
	stopOneShotTimer(n.electionWindowTimer)
	n.electionWindowTimerCh = nil
}

func (n *Node) stopViewTimers() {
	n.stopLeaderProgressTimer()
	n.stopNewViewTimer()
	n.stopElectionWindowTimer()
}

func (n *Node) acceptNewViewTimers() {
	n.stopNewViewTimer()
	n.stopElectionWindowTimer()
	n.resetLeaderProgressTimer()
}

func (n *Node) acceptNewViewTimersLeader() {
	n.stopNewViewTimer()
	n.stopElectionWindowTimer()
	n.stopLeaderProgressTimer()
}

func (n *Node) handleLeaderProgressTimeout() {

	n.stopLeaderProgressTimer()
	n.log.Error("Leader progress timer expired; entering view change")
	if n.cfg.PeakTpsTest {
		n.log.Warn("Peak TPS test is enabled so ignoring leader progress timeout")
		return
	}
	forView := n.incrementCounter()
	n.enterViewChange(forView)
}

func (n *Node) handleNewViewTimeout() {
	n.stopNewViewTimer()
	n.log.Error("New view timer expired; entering the next view change")
	if n.GetCurrAction().Policy == core.PolicyElection {
		// No leader came out of this view's election: a split vote, or a winner
		// that never delivered its NewView (docs/election/election_race_summary.py).
		forView := n.GetForViewID()
		votedFor, voted := n.electionManager.votedFor[forView]
		if !voted {
			votedFor = 0
		}
		myVotes := 0
		if n.cfg.ElectionRVRank() {
			myVotes = len(n.electionManager.grantSigs[forView]) // grants naming this node
		} else if votedFor == n.GetNodeID() {
			myVotes = len(n.electionManager.collectVotes[forView])
		}
		n.log.Info("ELECTION TIMEOUT view=(%d,%d) voted_for=%d my_votes=%d", forView.Generation, forView.Counter, votedFor, myVotes)
	}
	if n.cfg.PeakTpsTest {
		n.log.Warn("Peak TPS test is enabled so ignoring new view timeout")
		return
	}
	forView := n.incrementCounter()
	n.enterViewChange(forView)
}
