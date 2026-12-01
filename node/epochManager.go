package node

import (
	"sort"

	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/logger"
)

type EpochNode interface {
	GetNodeID() int
	QuorumSize() int
	NodeCount() int
	GetForViewID() core.ViewID
	sendEpochToDecider(gen uint64, action core.Action, d core.EpochData)
	GetCurrAction() core.Action
	// skipEpochReport stops this node's report for gen: gen's set is committed.
	skipEpochReport(gen uint64)
	startAggregateGraceTimer()
	stopAggregateGraceTimer()
	storeAwareAggregate(gen uint64, sigs []core.EpochDataMsgSig)
	scenarioNameForGeneration(gen uint64) string
	// isCoordLeader reports whether this node leads the coordination plane for gen
	// now.
	isCoordLeader(gen uint64) bool
	// proposalGrace reports whether the leader waits aware_grace_ms past 2f+1 reports
	// for all n (only when an Aware action can run, config.AwareCoordination).
	proposalGrace() bool

	coordPropose(gen uint64, reports []core.EpochDataMsgSig)

	reportsHeld(gen uint64, count int)
}

// EpochManager holds the signed epoch reports. Every node broadcasts its report to
// all nodes and every node stores them; the coordination-plane leader proposes a
// set of them
type EpochManager struct {
	epochMsgSig map[uint64]map[int]core.EpochDataMsgSig

	proposed map[uint64]bool

	graceGen uint64
	node     EpochNode
	log      *logger.Logger

	aggregation string

	latencyOn bool
	// poisoner, set only on a lying CP leader (node/poison.go), replaces the report
	// set before it is proposed. nil otherwise.
	poisoner *poisoner
}

func NewEpochManager(log *logger.Logger, node EpochNode) *EpochManager {
	return &EpochManager{
		epochMsgSig: make(map[uint64]map[int]core.EpochDataMsgSig),
		proposed:    make(map[uint64]bool),
		node:        node,
		log:         log,
	}
}

func (em *EpochManager) CreateEpochMsg(generation uint64) *core.EpochDataMsg {
	epochMsg := &core.EpochDataMsg{
		EpochGeneration: generation,
		From:            em.node.GetNodeID(),
	}
	return epochMsg
}

// HandleEpochDataMsg stores a report for the node's generation or the next ones
// On the CP leader, 2f+1 reports for the current
// generation start the grace timer, and the set is proposed when all n arrived or
// the timer fires, whichever is first.
func (em *EpochManager) HandleEpochDataMsg(msg core.EpochDataMsg, signature []byte) {
	forView := em.node.GetForViewID()
	gen := msg.EpochGeneration
	if gen < forView.Generation || gen > forView.Generation+1 {
		em.log.Info("Received epoch data message for generation %d from node %d outside generations %d-%d, ignoring",
			gen, msg.From, forView.Generation, forView.Generation+1)
		return
	}
	if em.proposed[gen] {
		return
	}
	if _, _, _, ok := reportRates(msg.Report); !ok {
		em.log.Warn("EPOCH REPORT rejected: node %d sent generation %d with no window", msg.From, gen)
		return
	}

	if _, exists := em.epochMsgSig[gen]; !exists {
		em.epochMsgSig[gen] = make(map[int]core.EpochDataMsgSig)
	}
	if _, exists := em.epochMsgSig[gen][msg.From]; exists {
		return
	}
	em.epochMsgSig[gen][msg.From] = core.EpochDataMsgSig{
		EpochDataMsg: msg,
		Signature:    append([]byte(nil), signature...),
	}
	if gen == forView.Generation {
		em.node.reportsHeld(gen, len(em.epochMsgSig[gen]))
	}
	em.checkReports(gen, forView.Generation)
}

// checkReports runs the leader's collection rule for gen while the node is in
// generation current. Called on every new report and when the node enters gen
// (EnterGeneration)
func (em *EpochManager) checkReports(gen, current uint64) {
	if !em.node.isCoordLeader(gen) || gen != current || em.proposed[gen] {
		return
	}
	count := len(em.epochMsgSig[gen])
	grace := em.node.proposalGrace() || em.poisoner != nil
	switch {
	case count >= em.node.NodeCount():
		em.proposeReportSet(gen)
	case count >= em.node.QuorumSize() && !grace:
		em.proposeReportSet(gen)
	case count >= em.node.QuorumSize() && em.graceGen != gen:
		em.log.Info("Epoch data quorum reached for generation %d; starting proposal grace timer", gen)
		em.graceGen = gen
		em.node.startAggregateGraceTimer()
	}
}

// onGraceTimeout proposes the set for the generation the grace timer was started
// for, if the node is still in it.
func (em *EpochManager) onGraceTimeout() {
	gen := em.graceGen
	if gen != em.node.GetForViewID().Generation {
		em.log.Info("Proposal grace timer fired for generation %d but node moved on; dropping", gen)
		return
	}
	em.log.Info("Proposal grace timer fired for generation %d with %d/%d epoch data messages", gen, len(em.epochMsgSig[gen]), em.node.NodeCount())
	em.proposeReportSet(gen)
}

// proposeReportSet hands gen's report set, ordered by sender, to the coordination
// plane once.

func (em *EpochManager) proposeReportSet(gen uint64) {
	if em.proposed[gen] || len(em.epochMsgSig[gen]) < em.node.QuorumSize() {
		return
	}
	em.proposed[gen] = true
	em.node.stopAggregateGraceTimer()

	reports := em.reportSet(gen)
	if em.poisoner != nil {
		reports = em.poisoner.reportSet(gen, reports, em.node.scenarioNameForGeneration(gen),
			em.node.GetCurrAction(), em.node.QuorumSize())
	}
	em.node.coordPropose(gen, reports)
}

// reportSet is every report this node holds for gen, ordered by sender: the set a
// leader proposes (before poisoning), and a new CP leader's own set in a NEW-VIEW.
func (em *EpochManager) reportSet(gen uint64) []core.EpochDataMsgSig {
	reports := make([]core.EpochDataMsgSig, 0, len(em.epochMsgSig[gen]))
	for _, r := range em.epochMsgSig[gen] {
		reports = append(reports, r)
	}
	sort.Slice(reports, func(i, j int) bool {
		return reports[i].EpochDataMsg.From < reports[j].EpochDataMsg.From
	})
	return reports
}

// deliverCommitted hands a committed report set R_g to the decider
func (em *EpochManager) deliverCommitted(gen uint64, reports []core.EpochDataMsgSig) {
	forView := em.node.GetForViewID()
	switch {
	case gen < forView.Generation:

		em.log.Info("CP COMMIT late gen=%d: already in generation %d, not fed", gen, forView.Generation)
		return
	case gen > forView.Generation:
		em.log.Error("CP COMMIT gen=%d ahead of generation %d, not fed", gen, forView.Generation)
		return
	}
	currAction := em.node.GetCurrAction()
	agg, ok := aggregateEpochReportsMode(epochReportMsgs(reports), em.aggregation)
	if !ok || int(agg.data.Reports) < em.node.QuorumSize() {
		em.log.Error("CP COMMIT gen=%d carries %d valid reports, need %d; not fed", gen, agg.data.Reports, em.node.QuorumSize())
		return
	}
	if !em.latencyOn {
		agg.data.LatencyMs = 0
	}
	em.log.Info("%s", formatEpochStats(gen, em.node.scenarioNameForGeneration(gen), core.ActiontoString(currAction), agg))

	em.node.skipEpochReport(gen)
	em.node.storeAwareAggregate(gen, reports)
	em.node.sendEpochToDecider(gen, currAction, agg.data)
}

// EnterGeneration drops the reports of every generation < gen, hands the count
// already held for gen to reportsHeld (a node that enters gen holding f+1 reports
// for it reports at once), and re-runs the leader's collection rule for gen.
// Called from startEpoch, before forView moves to gen, so gen is passed as the
// current generation.
func (em *EpochManager) EnterGeneration(gen uint64) {
	for g := range em.epochMsgSig {
		if g < gen {
			delete(em.epochMsgSig, g)
		}
	}
	for g := range em.proposed {
		if g < gen {
			delete(em.proposed, g)
		}
	}
	em.node.reportsHeld(gen, len(em.epochMsgSig[gen]))
	em.checkReports(gen, gen)
}

func (n *Node) CreateEpochMsg(generation uint64) *core.EpochDataMsg {
	return n.epochManager.CreateEpochMsg(generation)
}

func (n *Node) HandleEpochDataMsg(msg core.EpochDataMsg, signature []byte) {
	n.epochManager.HandleEpochDataMsg(msg, signature)
}
