package node

import (
	"time"

	"github.com/michael112233/pbft/core"
)

// Intake filter: keeps client retries of requests that are already queued,
// proposed or executed out of the pending queue, so duplicates do not take
// batch slots. Loop-owned, no locking.
//

type requestKey struct {
	client string
	id     int64
}

type idTracker struct {
	watermark int64
	above     map[int64]struct{}
}

func newIDTracker() *idTracker {
	return &idTracker{above: make(map[int64]struct{})}
}

func (t *idTracker) contains(id int64) bool {
	if id < t.watermark {
		return true
	}
	_, ok := t.above[id]
	return ok
}

// add records id as executed and reports whether it already was.
func (t *idTracker) add(id int64) bool {
	if t.contains(id) {
		return true
	}
	t.above[id] = struct{}{}
	for {
		if _, ok := t.above[t.watermark]; !ok {
			break
		}
		delete(t.above, t.watermark)
		t.watermark++
	}
	return false
}

type intakeFilter struct {
	trackExecuted bool
	executed      map[string]*idTracker

	queued map[requestKey]struct{}

	// counters since the last report
	droppedAtIntake   int64
	duplicateExecuted int64
}

func newIntakeFilter(trackExecuted bool) *intakeFilter {
	return &intakeFilter{
		trackExecuted: trackExecuted,
		executed:      make(map[string]*idTracker),
		queued:        make(map[requestKey]struct{}),
	}
}

func (f *intakeFilter) tracker(client string) *idTracker {
	t, ok := f.executed[client]
	if !ok {
		t = newIDTracker()
		f.executed[client] = t
	}
	return t
}

func (f *intakeFilter) admit(msg core.ClientMsg) bool {
	key := requestKey{client: msg.ClientName, id: msg.Id}
	if _, ok := f.queued[key]; ok || (f.trackExecuted && f.tracker(msg.ClientName).contains(msg.Id)) {
		f.droppedAtIntake++
		return false
	}
	f.queued[key] = struct{}{}
	return true
}

func (f *intakeFilter) markQueued(reqs []core.ClientMsgSignature) {
	for _, req := range reqs {
		f.queued[requestKey{client: req.Data.ClientName, id: req.Data.Id}] = struct{}{}
	}
}

func (f *intakeFilter) unqueue(msg core.ClientMsg) {
	delete(f.queued, requestKey{client: msg.ClientName, id: msg.Id})
}

func (f *intakeFilter) resetQueued() {
	clear(f.queued)
}

func (f *intakeFilter) markExecuted(msg core.ClientMsg) {
	delete(f.queued, requestKey{client: msg.ClientName, id: msg.Id})
	if !f.trackExecuted {
		return
	}
	if f.tracker(msg.ClientName).add(msg.Id) {
		f.duplicateExecuted++
	}
}

// takeCounters returns the counters since the last call and resets them.
func (f *intakeFilter) takeCounters() (dropped, duplicates int64) {
	dropped, duplicates = f.droppedAtIntake, f.duplicateExecuted
	f.droppedAtIntake, f.duplicateExecuted = 0, 0
	return dropped, duplicates
}

// resetPendingForNewView drops the pending queue and the per-view queued set on a
// new-view install.
func (n *Node) resetPendingForNewView(O []core.PreprepareMsgSig) {
	n.pendingRequests.Reset()
	n.intake.resetQueued()

	n.lastProposalAt = time.Time{}
	n.stopProposalGateTimer()
	for _, pp := range O {
		if len(pp.PreprepareMsgMini.DigestIndividualClientMsgs) == 0 {
			continue // no-op slot
		}
		if len(pp.ActualMsg) > 0 {
			n.intake.markQueued(pp.ActualMsg)
			continue
		}
		if reqs, ok := n.pool.GetBatch(pp.PreprepareMsgMini.DigestIndividualClientMsgs); ok {
			n.intake.markQueued(reqs)
		}
	}
}
