package node

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/logger"
	"github.com/michael112233/pbft/transportpb"
)

// Coordination plane: one
// single-shot PBFT instance per generation agrees on the report set R_g. The leader
// proposes a set (C-PROPOSE), every node checks it and votes C-PREPARE on its
// digest, 2f+1 matching prepares make a node send C-COMMIT, and 2f+1 matching
// commits form the certificate Q_g. Only a committed set reaches the decider, so a
// leader that sends different sets to different nodes can't fork the agents: at
// most one set per (generation, view) gathers 2f+1 prepares.
//
// Two numbers identify a vote. The generation is global (the data plane's
// ViewID.Generation) and names the instance. The view is the CP's own, unrelated to
// the data plane's ViewID; it persists across generations and its leader stays until
// replaced.
//
// The view change (step 4). A node starts its CP timer once it holds f+1 reports
// for its generation; the timeout is T0 (timer.coord_timeout_ms), doubling with
// every timeout and back to T0 at each commit. When it fires, the node sends
// C-VIEW-CHANGE for the next view, carrying the highest set it prepared, and stops
// voting in the old view; f+1 C-VIEW-CHANGEs for a view pull a node into it. With
// 2f+1 of them the new view's leader proposes again, carrying them as proof
// (the NEW-VIEW): the highest prepared set among them, or its own set if none
// prepared. A node accepts a proposal for a view it isn't in only with that proof,
// then adopts the view, so the new leader also leads the next generations. A node
// that has committed answers a C-VIEW-CHANGE with C-CERT, its set and Q_g.

// CoordNode is the narrow interface the coordination plane needs onto the node.
type CoordNode interface {
	GetNodeID() int
	QuorumSize() int
	NodeCount() int
	GetForViewID() core.ViewID
	signCoordPropose(msg core.CoordProposeMsg) ([]byte, error)
	signCoordVote(msg core.CoordVoteMsg) ([]byte, error)
	signCoordViewChange(msg core.CoordViewChangeMsg) ([]byte, error)
	signCoordCert(msg core.CoordCertMsg) ([]byte, error)
	asyncBroadCast(msgType string, msg interface{}, signature []byte)
	sendCoordTo(to int, msgType string, msg interface{}, signature []byte)
	startCoordTimer(d time.Duration)
	stopCoordTimer()
	// coordReportSet is this node's own valid set for gen (its stored reports, by
	// sender), for a NEW-VIEW with nothing prepared.
	coordReportSet(gen uint64) []core.EpochDataMsgSig
	// onReportSetCommitted is called once per generation, with R_g and Q_g.
	onReportSetCommitted(gen uint64, reports []core.EpochDataMsgSig, cert core.CoordCert)
}

// coordLeader is the CP leader of view: node 4 (config.EpochAggregatorNodeID) at
// view 0, then the next node per view.
func coordLeader(view uint64, n int) int {
	return int((uint64(config.EpochAggregatorNodeID-1)+view)%uint64(n)) + 1
}

// rotatingCoordLeader is the CP leader of (gen, view) when the leader rotates
// (config.AwareCoordination): node 4 at generation 1, view 0, then the next node
// per generation and per view. Used only where AWARE can run like WAN experiments
func rotatingCoordLeader(gen, view uint64, n int) int {
	return int((uint64(config.EpochAggregatorNodeID-1)+gen-1+view)%uint64(n)) + 1
}

// reportSetDigest is H(R_g)
func reportSetDigest(gen uint64, reports []core.EpochDataMsgSig) ([]byte, error) {
	b, err := marshalDeterministic(transportpb.CoordReportSetToPB(gen, reports))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	return sum[:], nil
}

// validReportSet is the CP validity rule (step 2): at least 2f+1 reports, all for
// gen
func validReportSet(gen uint64, reports []core.EpochDataMsgSig, quorum int) error {
	if len(reports) < quorum {
		return fmt.Errorf("%d reports, need %d", len(reports), quorum)
	}
	last := 0
	for _, r := range reports {
		m := r.EpochDataMsg
		if m.EpochGeneration != gen {
			return fmt.Errorf("report from node %d is for generation %d", m.From, m.EpochGeneration)
		}
		if m.From <= last {
			return fmt.Errorf("report from node %d out of order or repeated", m.From)
		}
		last = m.From
		if _, _, _, ok := reportRates(m.Report); !ok {
			return fmt.Errorf("report from node %d has no window", m.From)
		}
	}
	return nil
}

// coordInstance is one generation's CP instance.
type coordInstance struct {
	proposals map[uint64]*core.CoordProposeMsg
	digests   map[uint64][]byte
	votes     map[core.CoordPhase]map[uint64]map[int]core.CoordVoteSig
	prepared  *core.CoordPreparedProof

	viewChanges map[uint64]map[int]core.CoordViewChangeSig
	newViewSent map[uint64]bool
	f1At        time.Time
	committed   bool
}

// coordPair is a committed (R_g, Q_g): broadcast at commit, sent to a node still
// trying to commit it, and kept for recovery
type coordPair struct {
	Reports []core.EpochDataMsgSig
	Cert    core.CoordCert
}

// CoordPlane is loop-owned: every handler runs on the node's event loop.
type CoordPlane struct {
	view   uint64
	target uint64

	timeouts uint

	timerGen  uint64
	t0        time.Duration
	instances map[uint64]*coordInstance

	committed map[uint64]coordPair

	rotate bool
	node   CoordNode
	log    *logger.Logger
}

func NewCoordPlane(log *logger.Logger, node CoordNode, t0 time.Duration, rotate bool) *CoordPlane {
	return &CoordPlane{
		t0:        t0,
		instances: make(map[uint64]*coordInstance),
		committed: make(map[uint64]coordPair),
		rotate:    rotate,
		node:      node,
		log:       log,
	}
}

// leaderFor is the CP leader of view for generation gen.
func (cp *CoordPlane) leaderFor(gen, view uint64) int {
	if cp.rotate {
		return rotatingCoordLeader(gen, view, cp.node.NodeCount())
	}
	return coordLeader(view, cp.node.NodeCount())
}

// isLeader reports whether this node leads the current CP view for gen.
func (cp *CoordPlane) isLeader(gen uint64) bool {
	return cp.leaderFor(gen, cp.view) == cp.node.GetNodeID() && !cp.inViewChange()
}

func (cp *CoordPlane) inViewChange() bool {
	return cp.target > cp.view
}

// top is the highest view this node is in or moving to.
func (cp *CoordPlane) top() uint64 {
	if cp.inViewChange() {
		return cp.target
	}
	return cp.view
}

func (cp *CoordPlane) fPlusOne() int {
	return (cp.node.NodeCount()-1)/3 + 1
}

// timeout is the CP timer's current length: T0 doubled per timeout since the last
// commit.
func (cp *CoordPlane) timeout() time.Duration {
	shift := cp.timeouts
	if shift > 16 {
		shift = 16
	}
	return cp.t0 << shift
}

func (cp *CoordPlane) inWindow(gen uint64) bool {
	cur := cp.node.GetForViewID().Generation
	return gen+1 >= cur && gen <= cur+1
}

func (cp *CoordPlane) instance(gen uint64) *coordInstance {
	inst, ok := cp.instances[gen]
	if !ok {
		inst = &coordInstance{
			proposals: make(map[uint64]*core.CoordProposeMsg),
			digests:   make(map[uint64][]byte),
			votes: map[core.CoordPhase]map[uint64]map[int]core.CoordVoteSig{
				core.CoordPrepare: {},
				core.CoordCommit:  {},
			},
			viewChanges: make(map[uint64]map[int]core.CoordViewChangeSig),
			newViewSent: make(map[uint64]bool),
		}
		cp.instances[gen] = inst
	}
	return inst
}

func (cp *CoordPlane) isCommitted(gen uint64) bool {
	_, ok := cp.committed[gen]
	return ok
}

// adoptView makes view the established CP view, ends any view change at or below
// it, and logs the leader that now leads.
func (cp *CoordPlane) adoptView(gen, view uint64, why string) {
	if view > cp.view {
		cp.view = view
		cp.log.Info("CP VIEW gen=%d view=%d leader=%d via=%s", gen, view, cp.leaderFor(gen, view), why)
	}
	if cp.target <= cp.view {
		cp.target = 0
	}
}

// OnReports is called by the epoch manager with how many valid reports this node
// holds for gen, its current generation. At f+1 the CP timer starts: at least one
// honest node's epoch timer has fired, so the CP should be running.
func (cp *CoordPlane) OnReports(gen uint64, count int) {
	if count < cp.fPlusOne() || cp.isCommitted(gen) || !cp.inWindow(gen) {
		return
	}
	inst := cp.instance(gen)
	if inst.f1At.IsZero() {
		inst.f1At = time.Now()
	}
	if cp.timerGen != gen {
		cp.timerGen = gen
		cp.node.startCoordTimer(cp.timeout())
	}
}

// HandleTimeout runs when the CP timer fires: the generation it was armed for has
// not committed in time, so the node moves to the next view.
func (cp *CoordPlane) HandleTimeout() {
	gen := cp.timerGen
	if gen == 0 || cp.isCommitted(gen) || cp.instances[gen] == nil {
		cp.timerGen = 0
		return
	}
	expired := cp.timeout()
	cp.timeouts++
	next := cp.top() + 1
	cp.log.Warn("CP TIMEOUT gen=%d view=%d target=%d timeout_ms=%d", gen, cp.view, next, expired.Milliseconds())
	cp.startViewChange(gen, next)
	cp.node.startCoordTimer(cp.timeout())
}

// startViewChange moves this node to target for gen: it stops voting in its view
// and sends C-VIEW-CHANGE with the highest set it prepared.
func (cp *CoordPlane) startViewChange(gen, target uint64) {
	if target <= cp.top() {
		return
	}
	cp.target = target
	inst := cp.instance(gen)
	vc := core.CoordViewChangeMsg{Generation: gen, View: target, From: cp.node.GetNodeID(), Prepared: inst.prepared}
	sig, err := cp.node.signCoordViewChange(vc)
	if err != nil {
		cp.log.Error("CP VIEW-CHANGE gen=%d: signing failed: %v", gen, err)
		return
	}
	prepared := "none"
	if p := inst.prepared; p != nil {
		prepared = fmt.Sprintf("%d/%x", p.View, inst.digests[p.View][:8])
	}
	cp.log.Info("CP VIEW-CHANGE gen=%d to_view=%d prepared=%s", gen, target, prepared)
	cp.node.asyncBroadCast(core.MsgCoordViewChangeMessage, vc, sig)
	cp.HandleViewChange(core.CoordViewChangeSig{ViewChange: vc, Signature: sig})
}

// HandleViewChange stores a C-VIEW-CHANGE (the hub checked its signature and its
// prepared proof).
func (cp *CoordPlane) HandleViewChange(vcs core.CoordViewChangeSig) {
	vc := vcs.ViewChange
	gen := vc.Generation
	if !cp.inWindow(gen) {
		return
	}
	if pair, ok := cp.committed[gen]; ok {
		if vc.From != cp.node.GetNodeID() {
			cp.sendCert(vc.From, pair)
		}
		return
	}

	if vc.View <= cp.view || vc.View > cp.top()+uint64(cp.node.NodeCount()) {
		return
	}
	inst := cp.instance(gen)
	if inst.viewChanges[vc.View] == nil {
		inst.viewChanges[vc.View] = make(map[int]core.CoordViewChangeSig)
	}
	if _, seen := inst.viewChanges[vc.View][vc.From]; seen {
		return
	}
	inst.viewChanges[vc.View][vc.From] = vcs

	// f+1 for views above this node's: join the lowest such view.
	for v := cp.top() + 1; v <= cp.top()+uint64(cp.node.NodeCount()); v++ {
		if len(inst.viewChanges[v]) >= cp.fPlusOne() {
			cp.log.Info("CP VIEW-CHANGE gen=%d: %d nodes moved to view %d, joining", gen, len(inst.viewChanges[v]), v)
			cp.startViewChange(gen, v)
			if cp.timerGen != gen {
				cp.timerGen = gen
				cp.node.startCoordTimer(cp.timeout())
			}
			break
		}
	}
	cp.maybeSendNewView(gen, vc.View)
}

// maybeSendNewView sends the NEW-VIEW for (gen, view) once, if this node leads view
// and holds 2f+1 C-VIEW-CHANGEs for it.
func (cp *CoordPlane) maybeSendNewView(gen, view uint64) {
	inst := cp.instance(gen)
	quorum := cp.node.QuorumSize()
	if cp.leaderFor(gen, view) != cp.node.GetNodeID() || view <= cp.view ||
		inst.newViewSent[view] || len(inst.viewChanges[view]) < quorum {
		return
	}
	vcs := make([]core.CoordViewChangeSig, 0, len(inst.viewChanges[view]))
	for _, vc := range inst.viewChanges[view] {
		vcs = append(vcs, vc)
	}
	sort.Slice(vcs, func(i, j int) bool { return vcs[i].ViewChange.From < vcs[j].ViewChange.From })
	vcs = vcs[:quorum]
	reports, how := highestPrepared(vcs)
	if reports == nil {
		reports = cp.node.coordReportSet(gen)
		how = "fresh"
		if err := validReportSet(gen, reports, quorum); err != nil {
			cp.log.Warn("CP NEW-VIEW gen=%d view=%d: nothing prepared and no valid set of my own (%v); waiting", gen, view, err)
			return
		}
	}
	inst.newViewSent[view] = true
	msg := core.CoordProposeMsg{Generation: gen, View: view, From: cp.node.GetNodeID(), Reports: reports, ViewChanges: vcs}
	sig, err := cp.node.signCoordPropose(msg)
	if err != nil {
		cp.log.Error("CP NEW-VIEW gen=%d: signing failed: %v", gen, err)
		return
	}
	cp.log.Info("CP NEW-VIEW gen=%d view=%d from=%d vcs=%s reproposed=%s", gen, view, msg.From, viewChangeSenders(vcs), how)
	cp.node.asyncBroadCast(core.MsgCoordProposeMessage, msg, sig)
	cp.HandlePropose(msg)
}

// highestPrepared returns the set of the highest-view prepared proof among vcs, and
// how it was chosen, or nil if none prepared.
func highestPrepared(vcs []core.CoordViewChangeSig) ([]core.EpochDataMsgSig, string) {
	var best *core.CoordPreparedProof
	for _, vc := range vcs {
		if p := vc.ViewChange.Prepared; p != nil && (best == nil || p.View > best.View) {
			best = p
		}
	}
	if best == nil {
		return nil, ""
	}
	return best.Reports, fmt.Sprintf("prepared@%d", best.View)
}

// checkNewView checks a NEW-VIEW's proof: 2f+1 C-VIEW-CHANGEs for (gen, view) from
// distinct nodes, and a set equal to the highest prepared among them if any is.
func (cp *CoordPlane) checkNewView(msg core.CoordProposeMsg) error {
	seen := make(map[int]bool, len(msg.ViewChanges))
	for _, vcs := range msg.ViewChanges {
		vc := vcs.ViewChange
		if vc.Generation != msg.Generation || vc.View != msg.View {
			return fmt.Errorf("view change from node %d is for (%d, %d)", vc.From, vc.Generation, vc.View)
		}
		if seen[vc.From] {
			return fmt.Errorf("two view changes from node %d", vc.From)
		}
		seen[vc.From] = true
	}
	if len(seen) < cp.node.QuorumSize() {
		return fmt.Errorf("%d view changes, need %d", len(seen), cp.node.QuorumSize())
	}
	if want, _ := highestPrepared(msg.ViewChanges); want != nil {
		a, errA := reportSetDigest(msg.Generation, want)
		b, errB := reportSetDigest(msg.Generation, msg.Reports)
		if errA != nil || errB != nil || !bytes.Equal(a, b) {
			return fmt.Errorf("set is not the highest prepared one")
		}
	}
	return nil
}

// Propose signs and broadcasts C-PROPOSE for gen at the current view
func (cp *CoordPlane) Propose(gen uint64, reports []core.EpochDataMsgSig) {
	if inst := cp.instances[gen]; inst != nil && inst.proposals[cp.view] != nil {
		return // already proposed in this view (e.g. by the NEW-VIEW)
	}
	msg := core.CoordProposeMsg{Generation: gen, View: cp.view, From: cp.node.GetNodeID(), Reports: reports}
	sig, err := cp.node.signCoordPropose(msg)
	if err != nil {
		cp.log.Error("CP PROPOSE gen=%d: signing failed: %v", gen, err)
		return
	}
	cp.node.asyncBroadCast(core.MsgCoordProposeMessage, msg, sig)
	cp.HandlePropose(msg)
}

// HandlePropose checks a C-PROPOSE and, if it is the first valid one for its
// (generation, view), votes C-PREPARE on its digest
func (cp *CoordPlane) HandlePropose(msg core.CoordProposeMsg) {
	gen := msg.Generation
	if !cp.inWindow(gen) {
		cp.log.Info("CP PROPOSE gen=%d from=%d outside the generation window, ignoring", gen, msg.From)
		return
	}
	if want := cp.leaderFor(gen, msg.View); msg.From != want {
		cp.log.Warn("CP PROPOSE REJECTED gen=%d view=%d from=%d reason=not the leader (%d)", gen, msg.View, msg.From, want)
		return
	}
	if msg.View < cp.view {
		cp.log.Info("CP PROPOSE gen=%d view=%d from=%d: below the current CP view %d, ignoring", gen, msg.View, msg.From, cp.view)
		return
	}
	newView := len(msg.ViewChanges) > 0
	if !newView && (msg.View != cp.view || cp.inViewChange()) {
		cp.log.Info("CP PROPOSE gen=%d view=%d from=%d: no view-change proof for a view this node isn't in (view %d, target %d), ignoring",
			gen, msg.View, msg.From, cp.view, cp.target)
		return
	}
	if newView {
		if err := cp.checkNewView(msg); err != nil {
			cp.log.Warn("CP PROPOSE REJECTED gen=%d view=%d from=%d reason=new view: %v", gen, msg.View, msg.From, err)
			return
		}
	}
	if err := validReportSet(gen, msg.Reports, cp.node.QuorumSize()); err != nil {
		cp.log.Warn("CP PROPOSE REJECTED gen=%d view=%d from=%d reason=%v", gen, msg.View, msg.From, err)
		return
	}
	digest, err := reportSetDigest(gen, msg.Reports)
	if err != nil {
		cp.log.Error("CP PROPOSE gen=%d: digest failed: %v", gen, err)
		return
	}
	if newView {
		cp.adoptView(gen, msg.View, "new-view")
		if cp.timerGen == gen {
			cp.node.startCoordTimer(cp.timeout()) // a full period for the new leader
		}
	}
	if pair, ok := cp.committed[gen]; ok {
		if !bytes.Equal(pair.Cert.Digest, digest) {
			cp.log.Error("CP SAFETY gen=%d view=%d: proposal %x differs from the committed set %x", gen, msg.View, digest[:8], pair.Cert.Digest[:8])
		}
		return
	}
	inst := cp.instance(gen)
	if prev := inst.proposals[msg.View]; prev != nil {
		if !bytes.Equal(inst.digests[msg.View], digest) {
			cp.log.Warn("CP PROPOSE EQUIVOCATION gen=%d view=%d from=%d: second set %x, keeping %x",
				gen, msg.View, msg.From, digest[:8], inst.digests[msg.View][:8])
		}
		return
	}
	inst.proposals[msg.View] = &msg
	inst.digests[msg.View] = digest
	cp.log.Info("CP PROPOSE gen=%d view=%d from=%d reports=%d nodes=%s digest=%x",
		gen, msg.View, msg.From, len(msg.Reports), senders(msg.Reports), digest[:8])
	cp.sendVote(gen, msg.View, core.CoordPrepare, digest)
	cp.advance(gen)
}

// HandleVote stores a C-PREPARE or C-COMMIT (the hub checked its signature and
// sender) and advances the instance.
func (cp *CoordPlane) HandleVote(vote core.CoordVoteMsg, signature []byte) {
	if !cp.inWindow(vote.Generation) || vote.View+1 < cp.view || vote.View > cp.top()+1 {
		return
	}
	inst := cp.instance(vote.Generation)
	byView := inst.votes[vote.Phase]
	if byView == nil {
		return
	}
	if byView[vote.View] == nil {
		byView[vote.View] = make(map[int]core.CoordVoteSig)
	}
	if _, seen := byView[vote.View][vote.From]; seen {
		return
	}
	byView[vote.View][vote.From] = core.CoordVoteSig{Vote: vote, Signature: append([]byte(nil), signature...)}
	cp.advance(vote.Generation)
}

// sendVote signs and broadcasts this node's vote, then counts it locally.
func (cp *CoordPlane) sendVote(gen, view uint64, phase core.CoordPhase, digest []byte) {
	vote := core.CoordVoteMsg{Generation: gen, View: view, Digest: digest, From: cp.node.GetNodeID(), Phase: phase}
	sig, err := cp.node.signCoordVote(vote)
	if err != nil {
		cp.log.Error("CP vote gen=%d phase=%d: signing failed: %v", gen, phase, err)
		return
	}
	msgType := core.MsgCoordPrepareMessage
	if phase == core.CoordCommit {
		msgType = core.MsgCoordCommitMessage
	}
	cp.node.asyncBroadCast(msgType, vote, sig)
	cp.HandleVote(vote, sig)
}

// matching returns the votes of phase at view on digest.
func (inst *coordInstance) matching(phase core.CoordPhase, view uint64, digest []byte) []core.CoordVoteSig {
	var out []core.CoordVoteSig
	for _, v := range inst.votes[phase][view] {
		if bytes.Equal(v.Vote.Digest, digest) {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Vote.From < out[j].Vote.From })
	return out
}

// advance applies PBFT's two thresholds to gen's instance.
func (cp *CoordPlane) advance(gen uint64) {
	inst := cp.instances[gen]
	if inst == nil || cp.isCommitted(gen) {
		return
	}
	quorum := cp.node.QuorumSize()
	if p := inst.proposals[cp.view]; p != nil && !cp.inViewChange() &&
		(inst.prepared == nil || inst.prepared.View < cp.view) {
		if prepares := inst.matching(core.CoordPrepare, cp.view, inst.digests[cp.view]); len(prepares) >= quorum {
			inst.prepared = &core.CoordPreparedProof{View: cp.view, Reports: p.Reports, Prepares: prepares[:quorum]}
			cp.log.Info("CP PREPARED gen=%d view=%d digest=%x", gen, cp.view, inst.digests[cp.view][:8])
			cp.sendVote(gen, cp.view, core.CoordCommit, inst.digests[cp.view])
			return // sendVote counted this node's commit and re-ran advance
		}
	}
	for view, p := range inst.proposals {
		commits := inst.matching(core.CoordCommit, view, inst.digests[view])
		if len(commits) >= quorum {
			cp.commit(gen, p.Reports, core.CoordCert{Generation: gen, View: view, Digest: inst.digests[view], Commits: commits[:quorum]})
			return
		}
	}
}

// commit records gen's decision, stops its timer
func (cp *CoordPlane) commit(gen uint64, reports []core.EpochDataMsgSig, cert core.CoordCert) {
	if cp.isCommitted(gen) {
		return
	}
	cp.committed[gen] = coordPair{Reports: reports, Cert: cert}
	afterF1 := "-"
	if inst := cp.instances[gen]; inst != nil {
		inst.committed = true
		if !inst.f1At.IsZero() {
			afterF1 = fmt.Sprintf("%.1f", float64(time.Since(inst.f1At).Microseconds())/1000)
		}
	}
	if cp.timerGen == gen {
		cp.node.stopCoordTimer()
		cp.timerGen = 0
	}
	cp.timeouts = 0
	cp.adoptView(gen, cert.View, "commit")
	cp.target = 0
	cp.log.Info("CP COMMIT gen=%d view=%d digest=%x reports=%d nodes=%s commits=%s after_f1_ms=%s",
		gen, cert.View, cert.Digest[:8], len(reports), senders(reports), commitSigners(cert), afterF1)
	cp.broadcastCert(cp.committed[gen])
	cp.node.onReportSetCommitted(gen, reports, cert)
}

// certMsg is this node's signed C-CERT for a committed pair.
func (cp *CoordPlane) certMsg(pair coordPair) (core.CoordCertMsg, []byte, bool) {
	msg := core.CoordCertMsg{From: cp.node.GetNodeID(), Reports: pair.Reports, Cert: pair.Cert}
	sig, err := cp.node.signCoordCert(msg)
	if err != nil {
		cp.log.Error("CP CERT gen=%d: signing failed: %v", pair.Cert.Generation, err)
		return msg, nil, false
	}
	return msg, sig, true
}

// broadcastCert sends this node's committed pair to every node, once per
// generation, whether it committed by its own votes or from a certificate. A node
// the CP leader left out (it holds the C-COMMITs but not the set, so it can't
// commit) then commits one message delay after the first honest commit, instead of
// at its CP timeout.
func (cp *CoordPlane) broadcastCert(pair coordPair) {
	msg, sig, ok := cp.certMsg(pair)
	if !ok {
		return
	}
	cp.log.Info("CP CERT broadcast gen=%d view=%d", pair.Cert.Generation, pair.Cert.View)
	cp.node.asyncBroadCast(core.MsgCoordCertMessage, msg, sig)
}

// sendCert answers a node still trying to commit gen with this node's set and Q_g:

func (cp *CoordPlane) sendCert(to int, pair coordPair) {
	msg, sig, ok := cp.certMsg(pair)
	if !ok {
		return
	}
	cp.log.Info("CP CERT sent gen=%d view=%d to=%d", pair.Cert.Generation, pair.Cert.View, to)
	cp.node.sendCoordTo(to, core.MsgCoordCertMessage, msg, sig)
}

// HandleCert commits from a C-CERT: 2f+1 matching commits on the set's digest from
// distinct nodes (the hub checked the signatures) and a valid set.
func (cp *CoordPlane) HandleCert(msg core.CoordCertMsg) {
	cert := msg.Cert
	gen := cert.Generation
	if !cp.inWindow(gen) || cp.isCommitted(gen) {
		return
	}
	if err := validReportSet(gen, msg.Reports, cp.node.QuorumSize()); err != nil {
		cp.log.Warn("CP CERT REJECTED gen=%d from=%d reason=%v", gen, msg.From, err)
		return
	}
	digest, err := reportSetDigest(gen, msg.Reports)
	if err != nil || !bytes.Equal(digest, cert.Digest) {
		cp.log.Warn("CP CERT REJECTED gen=%d from=%d reason=digest does not match the set", gen, msg.From)
		return
	}
	seen := make(map[int]bool, len(cert.Commits))
	for _, c := range cert.Commits {
		v := c.Vote
		if v.Generation != gen || v.View != cert.View || v.Phase != core.CoordCommit || !bytes.Equal(v.Digest, digest) || seen[v.From] {
			cp.log.Warn("CP CERT REJECTED gen=%d from=%d reason=bad commit from node %d", gen, msg.From, v.From)
			return
		}
		seen[v.From] = true
	}
	if len(seen) < cp.node.QuorumSize() {
		cp.log.Warn("CP CERT REJECTED gen=%d from=%d reason=%d commits", gen, msg.From, len(seen))
		return
	}
	cp.log.Info("CP CERT received gen=%d view=%d from=%d", gen, cert.View, msg.From)
	cp.commit(gen, msg.Reports, cert)
}

// EnterGeneration drops the open instances below gen-1, and the timer and view
// change of a dropped one.
func (cp *CoordPlane) EnterGeneration(gen uint64) {
	for g := range cp.instances {
		if g+1 < gen {
			delete(cp.instances, g)
		}
	}
	if cp.timerGen != 0 && cp.timerGen+1 < gen {
		cp.node.stopCoordTimer()
		cp.timerGen = 0
		cp.target = 0
	}
	if cp.rotate {
		cp.log.Info("CP LEADER gen=%d view=%d leader=%d", gen, cp.view, cp.leaderFor(gen, cp.view))
	}
}

// commitSigners lists Q_g's signers in the style of senders
func commitSigners(cert core.CoordCert) string {
	ids := make([]string, len(cert.Commits))
	for i, c := range cert.Commits {
		ids[i] = fmt.Sprint(c.Vote.From)
	}
	return "[" + strings.Join(ids, ",") + "]"
}

func viewChangeSenders(vcs []core.CoordViewChangeSig) string {
	ids := make([]string, len(vcs))
	for i, vc := range vcs {
		ids[i] = fmt.Sprint(vc.ViewChange.From)
	}
	return "[" + strings.Join(ids, ",") + "]"
}

func (n *Node) signCoordPropose(msg core.CoordProposeMsg) ([]byte, error) {
	b, err := marshalDeterministic(transportpb.CoordProposeMsgToPB(msg))
	if err != nil {
		return nil, err
	}
	return crypto.SignMessageEd25519(b, n.encryptionKeyStore.GetPrivateKey()), nil
}

func (n *Node) signCoordVote(msg core.CoordVoteMsg) ([]byte, error) {
	b, err := marshalDeterministic(transportpb.CoordVoteMsgToPB(msg))
	if err != nil {
		return nil, err
	}
	return crypto.SignMessageEd25519(b, n.encryptionKeyStore.GetPrivateKey()), nil
}

func (n *Node) signCoordViewChange(msg core.CoordViewChangeMsg) ([]byte, error) {
	b, err := marshalDeterministic(transportpb.CoordViewChangeMsgToPB(msg))
	if err != nil {
		return nil, err
	}
	return crypto.SignMessageEd25519(b, n.encryptionKeyStore.GetPrivateKey()), nil
}

func (n *Node) signCoordCert(msg core.CoordCertMsg) ([]byte, error) {
	b, err := marshalDeterministic(transportpb.CoordCertMsgToPB(msg))
	if err != nil {
		return nil, err
	}
	return crypto.SignMessageEd25519(b, n.encryptionKeyStore.GetPrivateKey()), nil
}

func (n *Node) sendCoordTo(to int, msgType string, msg interface{}, signature []byte) {
	n.sendToNode(to, msgType, msg, signature)
}

func (n *Node) startCoordTimer(d time.Duration) {
	n.coordTimerCh = resetOneShotTimer(&n.coordTimer, d)
}

func (n *Node) stopCoordTimer() {
	stopOneShotTimer(n.coordTimer)
	n.coordTimerCh = nil
}

func (n *Node) coordReportSet(gen uint64) []core.EpochDataMsgSig {
	return n.epochManager.reportSet(gen)
}

func (n *Node) isCoordLeader(gen uint64) bool {
	return n.coordPlane.isLeader(gen)
}

func (n *Node) proposalGrace() bool {
	return n.cfg.AwareCoordination()
}

func (n *Node) coordPropose(gen uint64, reports []core.EpochDataMsgSig) {
	n.coordPlane.Propose(gen, reports)
}

func (n *Node) onReportSetCommitted(gen uint64, reports []core.EpochDataMsgSig, _ core.CoordCert) {
	n.epochManager.deliverCommitted(gen, reports)
}
