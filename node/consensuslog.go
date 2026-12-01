package node

import (
	"time"

	"github.com/michael112233/pbft/core"
)

type slotKey struct {
	seqNum int64
}
type LogEntry struct {
	// ---- durable consensus facts ----
	// These survive a view change and are cleared ONLY by GCLog once a stable
	// checkpoint passes this sequence number.
	preparedProof *core.PreparedCert // highest-view (pre-prepare + 2f prepares) cert ever assembled for this seq
	preparedView  core.ViewID        // view of preparedProof; 0 = never prepared
	executed      bool

	// ---- per-view working state ----
	// Reset on every new-view install (ResetPerViewState / RemoveLogEntriesAboveSeq).
	view                core.ViewID
	preprepare          *core.PreprepareMsgMini
	preprepareSignature []byte
	prepares            map[int]core.PrepareMsgSig
	commits             map[int][32]byte
	// commitSigs holds the signed Commits the leader counts toward a commit

	commitSigs map[int][]byte
	// ppAt is when this node sent (leader) or received (replica) a latency-sampled

	ppAt time.Time

	prepareSent    bool
	commitSent     bool
	committed      bool
	commitCertSent bool // leader: this view's commit certificate went out (linear) or was queued (latency reward)
}

func (e *LogEntry) hasDurableState() bool {
	return e.preparedProof != nil
}

// recordPreparedIfHigher records cert as the slot's prepared certificate when it was
// prepared in a strictly higher view than any cert already stored. .
func (e *LogEntry) recordPreparedIfHigher(view core.ViewID, cert *core.PreparedCert) {
	// if cert == nil || view <= e.preparedView {
	// 	return
	// }
	if cert == nil || view.LessThanOrEqual(e.preparedView) {
		return
	}
	e.preparedProof = cert
	e.preparedView = view
}

// resetPerViewState clears everything tied to a particular view
func (e *LogEntry) resetPerViewState(newView core.ViewID) {
	e.view = newView
	e.preprepare = nil
	e.preprepareSignature = nil
	e.prepares = make(map[int]core.PrepareMsgSig)
	e.commits = make(map[int][32]byte)
	e.commitSigs = nil
	e.ppAt = time.Time{}
	e.prepareSent = false
	e.commitSent = false
	e.committed = false
	e.commitCertSent = false
}

type Log struct {
	low       int64
	high      int64
	maxSeqNum int64
	log       map[slotKey]*LogEntry
}

func NewLog() *Log {
	return &Log{
		low:  1,
		high: 2 * CHECKPOINT_INTERVAL,
		log:  make(map[slotKey]*LogEntry),
	}
}

func (l *Log) GetorCreateEntry(seqNum int64) (*LogEntry, bool) {
	// doesnt set view
	slotkey := slotKey{seqNum: seqNum}
	if slot, exists := l.log[slotkey]; exists {
		return slot, true
	}
	slot := &LogEntry{
		prepares: make(map[int]core.PrepareMsgSig),
		commits:  make(map[int][32]byte),
	}
	if seqNum > l.maxSeqNum {
		l.maxSeqNum = seqNum
	}
	l.log[slotkey] = slot
	return slot, false

}

func (l *Log) CreateEntry(seqNum int64) *LogEntry {
	slotkey := slotKey{seqNum: seqNum}
	slot := &LogEntry{

		prepares: make(map[int]core.PrepareMsgSig),
		commits:  make(map[int][32]byte),
	}
	if seqNum > l.maxSeqNum {
		l.maxSeqNum = seqNum
	}
	l.log[slotkey] = slot
	return slot
}

// ResetPerViewState returns the slot for seqNum (creating it if absent) with only its
// per-view working state cleared and view set to newView.
func (l *Log) ResetPerViewState(seqNum int64, newView core.ViewID) *LogEntry {
	slotkey := slotKey{seqNum: seqNum}
	slot, exists := l.log[slotkey]
	if !exists {
		slot = &LogEntry{}
		l.log[slotkey] = slot
	}
	slot.resetPerViewState(newView)
	if seqNum > l.maxSeqNum {
		l.maxSeqNum = seqNum
	}
	return slot
}

func (n *Node) slotPreprepare(slot *LogEntry, preprepareMsgMini *core.PreprepareMsgMini, preprepareSignature []byte, prepareSent bool) {
	slot.preprepare = preprepareMsgMini
	slot.preprepareSignature = preprepareSignature
	slot.prepareSent = prepareSent

}

func (l *Log) GetLogEntry(seqNum int64) (*LogEntry, bool) {
	slotkey := slotKey{seqNum: seqNum}
	if slot, exists := l.log[slotkey]; exists {
		return slot, true
	}
	return nil, false
}

func (l *Log) GetLogLen() int {
	return len(l.log)
}

func (l *Log) GCLog(stableCheckpointSeq int64) {
	for seq := l.low; seq <= stableCheckpointSeq; seq++ {
		slotkey := slotKey{seqNum: seq}
		delete(l.log, slotkey)
	}
	l.low = stableCheckpointSeq + 1
	l.high = l.low + 2*CHECKPOINT_INTERVAL - 1
}

// RemoveLogEntriesAboveSeq drops the tail of the log above seqNum during a new-view
// install.
func (l *Log) RemoveLogEntriesAboveSeq(seqNum int64, newView core.ViewID) (retained []int64, committedAbove []int64) {
	newMax := seqNum
	for seq := seqNum + 1; seq <= l.maxSeqNum; seq++ {
		slotkey := slotKey{seqNum: seq}
		slot, exists := l.log[slotkey]
		if !exists {
			continue
		}
		if slot.hasDurableState() {

			if slot.committed {
				committedAbove = append(committedAbove, seq)
			}

			slot.resetPerViewState(newView)
			if seq > newMax {
				newMax = seq
			}
			retained = append(retained, seq)
			continue
		}
		delete(l.log, slotkey)
	}
	l.maxSeqNum = newMax
	return retained, committedAbove
}

func (n *Node) GCLog(stableCheckpointSeq int64) {
	n.consensusLog.GCLog(stableCheckpointSeq)

	_ = n.pool.GCUpTo(stableCheckpointSeq)

}
