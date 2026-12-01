package node

import (
	"crypto/sha256"
	"fmt"
	"runtime"
	"sort"
	"strconv"

	"sync"
	"sync/atomic"
	"time"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/execution"
	"github.com/michael112233/pbft/logger"
	"github.com/michael112233/pbft/transportpb"
	"github.com/michael112233/pbft/utils"
	"google.golang.org/protobuf/proto"
)

const (
	defaultPendingQueueCapacity        = 10_000
	defaultPBFTRequestTimeout          = 5 * time.Second
	defaultPBFTRequestTimeoutJitterMax = 500 * time.Millisecond
	CHECKPOINT_INTERVAL                = 250
	ALPHA                              = 1 / float64(10) // for exponential moving average calculation of throughput
	D                                  = 3
)

type Node struct {
	NodeID int

	cfg           *config.Config
	log           *logger.Logger
	messageHub    *NodeMessageHub
	learningAgent *LearningAgentHub

	eventLoopStopCh                chan struct{}
	eventLoopDoneCh                chan struct{}
	receiveVerifiedClientRequestCh chan core.ClientMsgSignature
	consensusMsgChan               chan ConsensusMsg
	viewChangeMsgChan              chan ViewChangeMsg
	checkpointMsgChan              chan CheckpointMsg
	newViewMsgChan                 chan NewViewMsg
	electionMsgChan                chan ElectionMsg
	epochMsgChan                   chan EpochProtocolMsg
	clientEventMsgChan             chan core.EventMsg
	learningAgentDecisionCh        chan core.LearningAgentDecision

	electionVDFResultCh chan electionVDFResult

	localCheckpointCh chan localCheckpoint
	eventLoopStarted  atomic.Bool
	eventLoopStopOnce sync.Once

	pendingRequests RequestQueue
	intake          *intakeFilter

	queueFullSince time.Time
	leaderSince    time.Time

	droppedRequests int
	firstDroppedAt  time.Time
	lastDroppedAt   time.Time

	batchLogic            Batcher
	leaderProgressTimer   *time.Timer
	leaderProgressTimerCh <-chan time.Time
	newViewTimer          *time.Timer
	newViewTimerCh        <-chan time.Time
	vcFetchTimer          *time.Timer // pending NewView: fetch its missing ViewChanges
	vcFetchTimerCh        <-chan time.Time
	// rv_rank vote window (node/rvrank.go): armed at this node's 2f+1 for
	// electionWindowView, closes the window when it fires.
	electionWindowTimer   *time.Timer
	electionWindowTimerCh <-chan time.Time
	electionWindowView    core.ViewID
	perfTimer             *time.Timer
	perfTimerCh           <-chan time.Time
	epochTimer            *time.Timer
	epochTimerCh          <-chan time.Time

	epochAnchor    time.Time
	epochAnchorGen uint64
	// epochReportGen is the latest generation whose report this node has sent, or
	// skipped because its set committed first (node/epochtimer.go).
	epochReportGen uint64

	deciderSentGen uint64
	// epochStats counts this node's observations for the current generation's
	// learning data (node/epochstats.go). Loop-owned.
	epochStats            epochStats
	proposalGateTimer     *time.Timer
	proposalGateTimerCh   <-chan time.Time
	aggregateGraceTimer   *time.Timer
	aggregateGraceTimerCh <-chan time.Time
	// coordTimer is the coordination plane's timer (node/coordplane.go).
	coordTimer        *time.Timer
	coordTimerCh      <-chan time.Time
	pool              *Pool
	consensusLog      *Log
	checkpointManager *CheckpointManager
	bufferedMsgs      []bufferedConsensusMessage
	electionManager   *ElectionManager
	triggerManager    *TriggerManager
	epochManager      *EpochManager
	coordPlane        *CoordPlane

	////

	encryptionKeyStore *KeyStore

	// view              int64
	leaderId        int
	leaderIdForView map[core.ViewID]int
	// forView           int64
	viewID            core.ViewID
	forViewID         core.ViewID
	lastProgressView  core.ViewID // installed view at the latest executed slot (timer.fixed_backoff)
	currAction        core.Action
	votedFor          int
	viewChangeRunning bool
	viewChangeMsgsLog map[core.ViewID][]*core.ViewChangeMsgSig // first ViewChange per sender
	// quorumHandled marks the views whose 2f+1 selection has run
	// (maybeHandleViewChangeQuorum), so it runs once per view however the count got
	// there. Pruned with viewChangeMsgsLog.
	quorumHandled map[core.ViewID]bool
	// parkedNewViews holds NewViews of the next generation, one per sender, until
	// this node's own decision moves it there (node/parkednewview.go).
	parkedNewViews map[int]core.NewViewMsg
	// viewChangeAlt holds a verified ViewChange whose sender already has a different
	// one in viewChangeMsgsLog, kept only because a pending NewView references it.

	viewChangeAlt  map[core.ViewID]map[[32]byte]*core.ViewChangeMsgSig
	pendingNewView *pendingNewView   // NewView waiting for ViewChanges it references
	newViewSent    *newViewSentState // this node's latest NewView, to answer fetches
	sequenceNumber int64
	lastExecuted   int64

	ckptFetchTimer         *time.Timer
	ckptFetchTimerCh       <-chan time.Time
	ckptFetchArmedExecuted int64
	ckptFetchArmedView     core.ViewID
	ckptFetchAttempts      int

	ckptPending checkpoint

	commitPrefix int64

	fNodes int

	executionMachine execution.StateMachine

	clientReceivedTxs             atomic.Int64
	clientReceiveRateStop         chan struct{}
	clientReceiveRateDone         chan struct{}
	clientReceiveRateStarted      atomic.Bool
	clientReceiveRateStopOnce     sync.Once
	leaderPrepreparesProcessed    atomic.Int64
	leaderPreprepareRateStop      chan struct{}
	leaderPreprepareRateDone      chan struct{}
	leaderPreprepareRateStarted   atomic.Bool
	leaderPreprepareRateStopOnce  sync.Once
	memoryLoggerStop              chan struct{}
	memoryLoggerDone              chan struct{}
	memoryLoggerStarted           atomic.Bool
	memoryLoggerStopOnce          sync.Once
	shareLoggerStop               chan struct{}
	shareLoggerDone               chan struct{}
	shareLoggerStarted            atomic.Bool
	shareLoggerStopOnce           sync.Once
	throughputMeasurementsChan    chan throughputMeasurement
	throughputMeasurementsStop    chan struct{}
	throughputMeasurementsDone    chan struct{}
	throughputMeasurementsStarted atomic.Bool
	throughputMeasurementsOnce    sync.Once

	throughputPerf ThroughputPerf
	pilotTrace     execTrace     // pilot_exec_trace, node/pilottrace.go
	progress       progressStats // PROGRESS lines, node/progressstats.go
	lm             *LatencyMonitor

	// Aware policy: loop-owned matrix/candidates and local RTT vector, fed by the
	// latency prober goroutine through rttSampleCh.
	aware          *awareState
	rttVec         *rttVector
	rttSampleCh    chan rttSample
	proberStop     chan struct{}
	proberDone     chan struct{}
	proberStarted  atomic.Bool
	proberStopOnce sync.Once

	// dead is read by the hub's gRPC goroutines; scenario mode toggles it at runtime.
	dead atomic.Bool

	peakTpsTest   bool
	proposalDelay bool

	// proposal spacing (node/proposalgate.go), shared by the ProposalDelay
	// scenario (proposalDelay, proposalDelayInterval) and the Throttle gate
	// (proposalGateOn, proposalMinInterval); loop-owned. throttleGateCh is
	// written by the hub's gRPC goroutines and drained by the loop.
	proposalDelayInterval time.Duration
	proposalGateOn        bool
	proposalMinInterval   time.Duration
	lastProposalAt        time.Time
	throttleGateCh        chan throttleGateCmd
	// pendingLatencyCerts are the commit certificates of latency-sampled slots this
	// leader committed, waiting for its next PrePrepare (node/latencyreward.go);
	// loop-owned.
	pendingLatencyCerts []core.VoteCert

	// scenario mode (node/scenario.go); loop-owned except the netem worker channel
	scenarioMode    bool
	currScenario    core.Scenario
	scenarioApplied bool
	netemScriptPath string
	netemPeerIPs    []string // remote mode: the IPs netem_egress.sh delays; nil on lo
	netemCmdCh      chan netemCmd
	netemWorkerDone chan struct{}
	netemStopOnce   sync.Once
	gc              bool
	latencyLog      bool
}

func NewNode(nodeID int, cfg *config.Config) (*Node, error) {

	log := logger.NewLogger(nodeID, "node")
	n := &Node{
		NodeID: nodeID,

		cfg:        cfg,
		log:        log,
		messageHub: NewNodeMessageHub(),

		encryptionKeyStore: NewKeyStore(nodeID, cfg.NodeNum),
		pool:               NewPool(log),
		consensusLog:       NewLog(),
		executionMachine:   execution.NewAccountStateMachine(cfg.AccountCount(), cfg.AccountSchemaName() == config.AccountSchemaCheckingSavings),
		bufferedMsgs:       make([]bufferedConsensusMessage, 0),
		electionManager:    NewElectionManager(),

		// checkpointManager:  NewCheckpointManager(log),

		eventLoopStopCh:                make(chan struct{}),
		eventLoopDoneCh:                make(chan struct{}),
		receiveVerifiedClientRequestCh: make(chan core.ClientMsgSignature),
		consensusMsgChan:               make(chan ConsensusMsg, cfg.ConsensusChanSize),
		viewChangeMsgChan:              make(chan ViewChangeMsg, 100),
		checkpointMsgChan:              make(chan CheckpointMsg, 100),
		newViewMsgChan:                 make(chan NewViewMsg, 20),
		electionMsgChan:                make(chan ElectionMsg, 100),
		epochMsgChan:                   make(chan EpochProtocolMsg, 20),
		clientEventMsgChan:             make(chan core.EventMsg, 2),
		throttleGateCh:                 make(chan throttleGateCmd, 4),
		learningAgentDecisionCh:        make(chan core.LearningAgentDecision, 1),
		electionVDFResultCh:            make(chan electionVDFResult, 1),
		localCheckpointCh:              make(chan localCheckpoint, 4),

		pendingRequests:            NewRequestQueue(cfg.PendingQueueCapacity),
		intake:                     newIntakeFilter(cfg.ClientRetry || cfg.CompleteSuite), // executed ids only matter if the client resends
		clientReceiveRateStop:      make(chan struct{}),
		clientReceiveRateDone:      make(chan struct{}),
		leaderPreprepareRateStop:   make(chan struct{}),
		leaderPreprepareRateDone:   make(chan struct{}),
		memoryLoggerStop:           make(chan struct{}),
		memoryLoggerDone:           make(chan struct{}),
		shareLoggerStop:            make(chan struct{}),
		shareLoggerDone:            make(chan struct{}),
		throughputMeasurementsChan: make(chan throughputMeasurement, throughputMeasurementBufferSize),
		throughputMeasurementsStop: make(chan struct{}),
		throughputMeasurementsDone: make(chan struct{}),

		batchLogic: Batcher{
			maxBatchSize: cfg.MaxBatchSize,
			batch:        make([]core.ClientMsgSignature, 0, cfg.MaxBatchSize),
		},

		// view:            1,
		// forView:         1,
		leaderId:        1,
		leaderIdForView: map[core.ViewID]int{core.ViewID{Generation: 1, Counter: 1}: 1},
		viewID:          core.ViewID{Generation: 1, Counter: 1},
		forViewID:       core.ViewID{Generation: 1, Counter: 1},

		viewChangeMsgsLog: make(map[core.ViewID][]*core.ViewChangeMsgSig),
		quorumHandled:     make(map[core.ViewID]bool),
		viewChangeAlt:     make(map[core.ViewID]map[[32]byte]*core.ViewChangeMsgSig),
		viewChangeRunning: false,
		currAction:        cfg.InitialAction(),

		fNodes: (int(cfg.NodeNum) - 1) / 3,

		throughputPerf: ThroughputPerf{
			viewThroughputs:        make(map[core.ViewID]float64),
			maxCounterByGeneration: make(map[uint64]uint64),
			timedTargetThroughput:  cfg.PerfDefaultBar(),
			timedIntervalStartSeq:  cfg.PerfWindowDelaySlots(),
			record:                 viewRecord{view: core.ViewID{Generation: 1, Counter: 1}},
		},
		lm: NewLatencyMonitor(),

		aware:       newAwareState(),
		rttVec:      newRTTVector(cfg.AwareRTTWindow()),
		rttSampleCh: make(chan rttSample, rttSampleChanSize),
		proberStop:  make(chan struct{}),
		proberDone:  make(chan struct{}),

		proposalDelay:         !cfg.ScenarioMode && cfg.ProposalDelayNodes[nodeID], // scenario mode owns it otherwise
		proposalDelayInterval: cfg.ProposalDelayInterval(),
		proposalMinInterval:   cfg.ProposalMinInterval(),
		proposalGateOn:        cfg.ProposalGateAtStart, // calibration runs with no controller
		scenarioMode:          cfg.ScenarioMode,
		peakTpsTest:           cfg.PeakTpsTest,

		latencyLog: cfg.LatencyLog,
		gc:         cfg.GC,
	}

	n.dead.Store(!cfg.ScenarioMode && cfg.NodesDead[nodeID]) // scenario mode owns it otherwise
	n.epochStats.reset(n.GetForViewID().Generation, time.Now())
	checkpointManager := NewCheckpointManager(log, n)
	triggerManager := NewTriggerManager(log, n.currAction.TriggerMode, n, cfg.PeriodicTriggerTimeout(),
		cfg.FixedProgressTimeout(), cfg.FixedNewViewTimeout())
	n.triggerManager = triggerManager
	epochManager := NewEpochManager(log, n)
	epochManager.aggregation = cfg.EpochAggregation()
	epochManager.latencyOn = cfg.LatencySampleEvery() > 0
	poison, err := newPoisoner(cfg, nodeID, log)
	if err != nil {
		return nil, err
	}
	if poison != nil {
		log.Warn("POISON: this node is the lying CP leader: strategy=%s liars=%v aggregation=%s",
			cfg.PoisonStrategy(), cfg.PoisonLiars(), cfg.EpochAggregation())
		epochManager.poisoner = poison
	}
	n.epochManager = epochManager
	n.coordPlane = NewCoordPlane(log, n, cfg.CoordTimeout(), cfg.AwareCoordination())
	n.checkpointManager = checkpointManager
	if address := config.LearningAgentAddr[nodeID]; address != "" {
		learningAgent, err := NewLearningAgent(n, address)
		if err != nil {
			log.Error("failed to create learning-agent client: %v", err)
			return nil, fmt.Errorf("failed to create learning-agent client: %w", err)
		} else {
			n.learningAgent = learningAgent
		}
	}
	return n, nil
}

func pendingQueueCapacity(cfg *config.Config) int {
	if cfg.PendingQueueCapacity > 0 {
		return cfg.PendingQueueCapacity
	}
	return defaultPendingQueueCapacity
}

func (n *Node) Start() error {

	if n.learningAgent != nil {
		err := n.learningAgent.Start()
		if err != nil {
			n.log.Error("failed to start learning-agent client: %v", err)
			return err
		}
		// ctx, cancel := context.WithTimeout(context.Background(), learningAgentStartupTimeout)
		// err = n.learningAgentHandshake(ctx, learningAgentRPCTimeout, learningAgentRetryInterval)
		// cancel()
		// if err != nil {
		// 	return err
		// }
		n.log.Info("learning-agent startup handshake succeeded")
	}
	n.throughputMeasurementStart()
	if err := n.startScenario(); err != nil {
		n.log.Error("failed to start scenario mode: %v", err)
		return err
	}

	if n.cfg.EpochMode && !n.cfg.Timer.EpochGrid {
		n.log.Info("Epoch timer set")
		n.startEpoch(n.GetForViewID().Generation)
	}
	n.startEventLoop()
	if err := n.messageHub.Start(n, &sync.WaitGroup{}); err != nil {
		return err
	}
	go n.dialPeersAtStart()
	n.startLatencyProber()

	if n.cfg.Logging {
		if n.memoryLoggerStarted.CompareAndSwap(false, true) {
			component := "node_" + strconv.Itoa(n.NodeID)
			go utils.StartMemoryLogger("logs/"+component+"_mem.log", component, 30*time.Second, n.memoryLoggerStop, n.memoryLoggerDone)
		}
		// if n.clientReceiveRateStarted.CompareAndSwap(false, true) {
		// 	go n.clientReceiveRateLogger()
		// }
		// if n.leaderPreprepareRateStarted.CompareAndSwap(false, true) {
		// 	go n.leaderPreprepareRateLogger()
		// }
	}
	// if n.cfg.LogShares {
	// 	if n.shareLoggerStarted.CompareAndSwap(false, true) {
	// 		go n.shareLogger()
	// 	}

	// }
	// if n.commitSerializedRoutineStarted.CompareAndSwap(false, true) {
	// 	go n.commitSerializedRoutine()
	// }
	// if n.checkpointSerializedRoutineStarted.CompareAndSwap(false, true) {
	// 	go n.checkpointSerializedRoutine()
	// }
	// go n.ClientSignatureVerifier()
	// go n.VerifiedClientMessageHandler()
	// if n.pbftTimerManager.pbftTimerStarted.CompareAndSwap(false, true) {
	// 	go n.pbftTimerManager.pbftTimerWorker(n)
	// }
	// if n.periodicTimerManager != nil {
	// 	n.periodicTimerManager.Start()
	// }
	n.log.Info("DATA PLANE: mode=%s", n.cfg.DataPlaneModeName())
	awareCoord := "off"
	if n.cfg.AwareCoordination() {
		awareCoord = "on"
	}
	n.log.Info("AWARE COORD: %s (proposal grace, CP leader rotation)", awareCoord)
	n.log.Info("node started")
	return nil
}

func (n *Node) Stop() {
	if n.learningAgent != nil {
		if err := n.learningAgent.Close(); err != nil {
			n.log.Error("failed to close learning-agent connection: %v", err)
		}
	}
	// Stop all expire timers to prevent resource leaks
	// n.StopAllExpireTimers()
	// The prober uses hub connections, so it stops before the hub closes.
	n.stopLatencyProber()
	// Close network resources to stop listeners and connections
	if n.messageHub != nil && n.messageHub.node_ref != nil {
		n.messageHub.Close()
	}
	n.stopEventLoop()
	n.stopScenario()
	n.throughputMeasurementStop()

	n.clientReceiveRateStopOnce.Do(func() {
		close(n.clientReceiveRateStop)
	})
	if n.clientReceiveRateStarted.Load() {
		<-n.clientReceiveRateDone
	}
	n.leaderPreprepareRateStopOnce.Do(func() {
		close(n.leaderPreprepareRateStop)
	})
	if n.leaderPreprepareRateStarted.Load() {
		<-n.leaderPreprepareRateDone
	}
	n.memoryLoggerStopOnce.Do(func() {
		close(n.memoryLoggerStop)
	})
	if n.memoryLoggerStarted.Load() {
		<-n.memoryLoggerDone
	}
	n.shareLoggerStopOnce.Do(func() {
		close(n.shareLoggerStop)
	})
	if n.shareLoggerStarted.Load() {
		<-n.shareLoggerDone
	}

	n.log.Info("node stopped")
}

func (n *Node) GetAddr() string {
	return config.NodeAddr[int(n.NodeID)]
}

func (n *Node) GetNodeID() int {
	return n.NodeID
}

func (n *Node) Dead() {
	n.dead.Store(true)
}

func (n *Node) SetDead(dead bool) {
	n.dead.Store(dead)
}

func (n *Node) tryPropose(fullBatch bool) {
	if n.GetNodeID() != n.GetLeaderId() || n.viewChangeRunning {
		return
	}
	if n.pendingRequests.Len() < n.GetBatchSize() {
		// n.log.Debug("Not enough pending requests to propose a batch: %d < %d", n.pendingRequests.Len(), n.GetBatchSize())
		return
	}
	inflight := n.CurrentSequenceNumber() - n.windowBase()
	if inflight >= n.AllowedMaxInFlight() {
		// n.log.Debug("Cannot propose: inflight %d >= allowed max inflight %d", inflight, n.AllowedMaxInFlight())
		return
	}
	if n.CurrentSequenceNumber()+1 > n.consensusLog.high {
		n.log.Debug("Cannot propose: next sequence number %d would exceed the high watermark %d", n.CurrentSequenceNumber()+1, n.consensusLog.high)
		return
	}
	// if n.CurrentSequenceNumber() == 100 {
	// 	n.log.Debug("Leader stall aplied")
	// 	time.Sleep(120 * time.Millisecond)
	// }
	// leaderStall := n.GetStall()
	// if leaderStall {
	// 	time.Sleep(200 * time.Millisecond)
	// 	n.log.Debug("Applied leader stall")
	// 	n.SetStall(false)
	// 	return
	// }
	// Last gate before the destructive Dequeue: if the proposal spacing (the
	// ProposalDelay scenario or the Throttle gate) forbids this proposal it arms a
	// retry timer and we leave the queue untouched.
	if n.proposalGateBlocks() {
		return
	}

	reqs := n.pendingRequests.Dequeue(n.GetBatchSize())
	proposedAt := time.Now()
	if n.proposalGateOn {
		sinceLast := time.Duration(-1) // first proposal of this tenure
		if !n.lastProposalAt.IsZero() {
			sinceLast = proposedAt.Sub(n.lastProposalAt)
		}
		n.log.Info("GATE_PROPOSE seq=%d since_last=%v interval=%v",
			n.CurrentSequenceNumber()+1, sinceLast, n.proposalMinInterval)
	}
	n.lastProposalAt = proposedAt
	digestBatch, requestDigests, err := ComputeBatchDigest(reqs)
	if err != nil {
		n.log.Error("Failed to compute batch digest: %v", err)
		return
	}
	// view := n.GetView()
	seqNum := n.GetNextSeqNum()
	view := n.GetViewID()
	preprepareMsg := core.PreprepareMsg{
		// View:                       view,
		SeqNum:                     seqNum,
		DigestClientMsg:            digestBatch,
		ClientMsg:                  reqs,
		DigestIndividualClientMsgs: requestDigests,
		View:                       view,
	}
	preprepareMsgMini := core.PreprepareMsgMini{
		// View:                       view,
		SeqNum:                     seqNum,
		DigestClientMsg:            digestBatch,
		DigestIndividualClientMsgs: requestDigests,
		View:                       view,
	}

	payloadBytes, err := marshalDeterministic(preprepareSignPayload(view, seqNum, digestBatch[:]))
	if err != nil {
		n.log.Error("Failed to marshal PrePrepare message for signing: %v", err)

		return
	}

	n.pool.AddBatch(reqs, requestDigests, seqNum, view)

	signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
	slot, _ := n.consensusLog.GetorCreateEntry(seqNum)
	n.slotPreprepare(slot, &preprepareMsgMini, signature, true)
	// slot.view = view
	slot.view = view
	n.RecordStartTime(seqNum, digestBatch, time.Now())
	n.latencyOnPropose(slot, &preprepareMsg)

	n.asyncBroadCast(core.MsgPreprepareMessage, preprepareMsg, signature)
	n.epochStats.onProposal()
}

// HandlePrePrepare handles a PrePrepare with no receive time (a buffered one being
// replayed, or a test): it is not latency-sampled.
func (n *Node) HandlePrePrepare(preprepareMsg core.PreprepareMsg, signature []byte) {
	n.handlePrePrepare(preprepareMsg, signature, time.Time{})
}

// handlePrePrepare handles a PrePrepare the hub received at recvAt
func (n *Node) handlePrePrepare(preprepareMsg core.PreprepareMsg, signature []byte, recvAt time.Time) {

	view := n.GetViewID()
	forView := n.GetForViewID()

	if !n.cfg.CarryState && preprepareMsg.SeqNum >= n.consensusLog.low {
		n.pool.AddBatchIfNewer(preprepareMsg.ClientMsg, preprepareMsg.DigestIndividualClientMsgs, preprepareMsg.SeqNum, preprepareMsg.View)
	}
	// a future view's message waits for its NewView, in a view change or not (bufferFutureViewMessage)
	if preprepareMsg.View.GreaterThan(view) {
		if n.bufferFutureViewMessage(bufferedConsensusMessage{
			kind:       bufferedPrePrepare,
			view:       preprepareMsg.View,
			preprepare: preprepareMsg,
			signature:  append([]byte(nil), signature...),
		}) {

		}
		return
	}
	if n.viewChangeRunning {
		if preprepareMsg.View.LessThan(view) {
			n.log.Info("Received PrePrepare for past view (%d,%d) seq %d while current view is (%d,%d), ignoring and for view is (%d,%d)", preprepareMsg.View.Generation, preprepareMsg.View.Counter, preprepareMsg.SeqNum, view.Generation, view.Counter, forView.Generation, forView.Counter)
		} else if preprepareMsg.SeqNum%10 == 0 {
			n.log.Info("Received PrePrepare for current view (%d,%d) seq %d but currently in view change, ignoring and for view is (%d,%d)", preprepareMsg.View.Generation, preprepareMsg.View.Counter, preprepareMsg.SeqNum, forView.Generation, forView.Counter)
		}

		return

	}

	if preprepareMsg.View.NotEqual(view) {
		return
	}

	if preprepareMsg.SeqNum < n.consensusLog.low {
		// n.log.Info("Received PrePrepare for seq %d which is below low watermark %d, ignoring", preprepareMsg.SeqNum, n.consensusLog.low)
		return
	}
	if preprepareMsg.SeqNum > n.consensusLog.high {
		// n.log.Info("Received PrePrepare for seq %d which is above high watermark %d, ignoring", preprepareMsg.SeqNum, n.consensusLog.high)
		return
	}

	// can skip or optimise it later
	if !n.verifyPreprepareClientMessages(preprepareMsg.ClientMsg) {
		return
	}
	// digest check turned off , can turn them on or parallelise them
	// // can use optimization and dont use same func as indv digest already there in preprepare
	// digestBatch, _, err := ComputeBatchDigest(preprepareMsg.ClientMsg)
	// if err != nil {
	// 	n.log.Error("Failed to compute batch digest: %v", err)
	// 	return
	// }

	// if digestBatch != preprepareMsg.DigestClientMsg {
	// 	n.log.Error("Batch digest mismatch")
	// 	return
	// }
	slot, exists := n.consensusLog.GetorCreateEntry(preprepareMsg.SeqNum)
	// slots above masSeq of O only survive if prepared and even for those view aligned at new view, so can raise error if view greater or less
	if exists {
		if slot.view.NotEqual(preprepareMsg.View) {
			if slot.view.LessThan(preprepareMsg.View) {
				// n.log.Error("Received PrePrepare message for a lower view than existing log entry")
				return
			} else {
				// n.log.Error("Received PrePrepare message for a higher view than existing log entry")
				return
			}
		} else {
			// same view might have received prepare or commit ahead
			// if same seq same view alrady set equivocation
			if slot.preprepare != nil {
				// n.log.Error("Received duplicate PrePrepare message for the same view and sequence number")
				return
			}
		}
	}
	prepareMsgMini := core.PreprepareMsgMini{
		View:                       preprepareMsg.View,
		SeqNum:                     preprepareMsg.SeqNum,
		DigestClientMsg:            preprepareMsg.DigestClientMsg,
		DigestIndividualClientMsgs: preprepareMsg.DigestIndividualClientMsgs,
	}
	n.slotPreprepare(slot, &prepareMsgMini, signature, false)
	slot.view = preprepareMsg.View
	n.epochStats.onProposal()
	n.latencyOnPrePrepare(slot, preprepareMsg, recvAt)
	if n.cfg.CarryState {
		n.pool.AddBatch(preprepareMsg.ClientMsg, preprepareMsg.DigestIndividualClientMsgs, preprepareMsg.SeqNum, preprepareMsg.View)
	}
	msg := core.PrepareMsg{
		View:   preprepareMsg.View,
		SeqNum: preprepareMsg.SeqNum,
		Digest: preprepareMsg.DigestClientMsg,
		From:   n.GetNodeID(),
	}
	pbmsg := transportpb.PrepareToPB(msg)
	payloadBytes, err := marshalDeterministic(pbmsg)
	if err != nil {
		// n.log.Error("Failed to marshal Prepare message for signing: %v", err)
		return
	}
	signaturePrepare := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
	msgForLog := core.PrepareMsgSig{
		PrepareMsg: msg,
		Signature:  signaturePrepare,
	}
	// prepare sent already marked true above
	slot.prepares[n.GetNodeID()] = msgForLog

	n.RecordStartTime(preprepareMsg.SeqNum, preprepareMsg.DigestClientMsg, time.Now())

	n.sendPrepare(msg, signaturePrepare)
	n.tryAdvancePrepare(slot)

}

// verifyPreprepareClientMessages verifies every client message signature in a
// preprepare's batch across a worker pool.
func (n *Node) verifyPreprepareClientMessages(clientMsgs []core.ClientMsgSignature) bool {
	if len(clientMsgs) == 0 {
		return true
	}

	workers := runtime.NumCPU()
	if workers > len(clientMsgs) {
		workers = len(clientMsgs)
	}
	if workers < 1 {
		workers = 1
	}
	chunkSize := (len(clientMsgs) + workers - 1) / workers

	var wg sync.WaitGroup
	var failed atomic.Bool
	var reportOnce sync.Once

	for start := 0; start < len(clientMsgs); start += chunkSize {
		end := start + chunkSize
		if end > len(clientMsgs) {
			end = len(clientMsgs)
		}
		wg.Add(1)
		go func(chunk []core.ClientMsgSignature) {
			defer wg.Done()
			for _, clientmsg := range chunk {
				if failed.Load() {
					return
				}
				clientMsgBytes, err := marshalDeterministic(transportpb.ClientMsgToPB(clientmsg.Data))
				if err != nil {
					failed.Store(true)
					reportOnce.Do(func() {
						// n.log.Error("Failed to marshal client message for verification: %v", err)
					})
					return
				}
				if !crypto.VerifySignatureEd25519(clientMsgBytes, clientmsg.Signature, n.encryptionKeyStore.clientKey) {
					failed.Store(true)
					reportOnce.Do(func() {
						// n.log.Error("Failed to verify client message signature")
					})
					return
				}
			}
		}(clientMsgs[start:end])
	}
	wg.Wait()

	return !failed.Load()
}

func (n *Node) HandlePrepare(prepareMsg core.PrepareMsg, signature []byte) {
	view := n.GetViewID()
	forView := n.GetForViewID()
	// a future view's message waits for its NewView, in a view change or not (bufferFutureViewMessage)
	if prepareMsg.View.GreaterThan(view) {
		n.bufferFutureViewMessage(bufferedConsensusMessage{
			kind:      bufferedPrepare,
			view:      prepareMsg.View,
			prepare:   prepareMsg,
			signature: append([]byte(nil), signature...),
		})
		// n.log.Info("Buffered Prepare for future view %d seq %d while current view is %d", prepareMsg.View, prepareMsg.SeqNum, view)
		return
	}
	if n.viewChangeRunning {
		if prepareMsg.View.LessThan(view) {
			n.log.Info("Received Prepare for past view (%d,%d) seq %d while current view is (%d,%d), ignoring and for view is (%d,%d)", prepareMsg.View.Generation, prepareMsg.View.Counter, prepareMsg.SeqNum, view.Generation, view.Counter, forView.Generation, forView.Counter)
		} else if prepareMsg.SeqNum%10 == 0 {
			n.log.Info("Received Prepare for current view (%d,%d) seq %d but currently in view change, ignoring and for view is (%d,%d)", prepareMsg.View.Generation, prepareMsg.View.Counter, prepareMsg.SeqNum, forView.Generation, forView.Counter)
		}
		// n.viewMu.RUnlock()

		return
	}

	if prepareMsg.View.NotEqual(view) {
		return
	}

	if prepareMsg.From == n.leaderId {
		// n.log.Warn("PREPARE FROM LEADER dropped view=(%d,%d) seq=%d from=%d", prepareMsg.View.Generation, prepareMsg.View.Counter, prepareMsg.SeqNum, prepareMsg.From)
		return
	}

	if prepareMsg.SeqNum < n.consensusLog.low {
		// n.log.Info("Received Prepare for seq %d which is below low watermark %d, ignoring", prepareMsg.SeqNum, n.consensusLog.low)
		return
	}
	if prepareMsg.SeqNum > n.consensusLog.high {
		n.log.Info("Received Prepare for seq %d which is above high watermark %d, ignoring", prepareMsg.SeqNum, n.consensusLog.high)
		return
	}

	slot, exists := n.consensusLog.GetorCreateEntry(prepareMsg.SeqNum)
	// slots above masSeq of O only survive if prepared and even for those view aligned at new view, so can raise error if view greater or less
	if exists {
		if slot.view.NotEqual(prepareMsg.View) {
			if slot.view.LessThan(prepareMsg.View) {
				n.log.Error("Received Prepare message for a lower view than existing log entry")
				return
			} else {
				n.log.Error("Received Prepare message for a higher view than existing log entry")
				return
			}

		} else {
			// may have diff preprepare or may already have prepare from same node
			if slot.preprepare != nil && slot.preprepare.DigestClientMsg != prepareMsg.Digest {
				// same cond as olde code leader preprepare not match with prepare
				// n.log.Error("equivcation at prepare")
				return
			}
		}
	}
	msgForLog := core.PrepareMsgSig{
		PrepareMsg: prepareMsg,
		Signature:  signature,
	}
	// we may already have it from same node
	// or may receive prepare before preprepare
	slot.prepares[prepareMsg.From] = msgForLog
	slot.view = prepareMsg.View // if already exist then view is already set but if not then set it
	n.tryAdvancePrepare(slot)

}

func (n *Node) tryAdvancePrepare(slot *LogEntry) {
	if slot.commitSent {
		return
	}
	if slot.preprepare == nil {
		return
	}
	if len(slot.prepares) < n.QuorumSize()-1 || matchingVotes(slot.prepares, slot.preprepare.DigestClientMsg) < n.QuorumSize()-1 {

		return
	}

	cert := n.buildPreparedCert(slot)
	slot.recordPreparedIfHigher(slot.view, cert)
	slot.commitSent = true
	commitDigest := slot.preprepare.DigestClientMsg
	slot.commits[n.GetNodeID()] = commitDigest
	if n.cfg.DataPlaneLinear() {
		n.linearPrepared(slot, cert)
	} else {
		n.latencyKeepOwnCommit(slot, commitDigest)
		go n.asyncBroadcastCommit(slot.view, slot.preprepare.SeqNum, commitDigest)
	}
	n.tryExecute(slot)

}

func (n *Node) buildPreparedCert(slot *LogEntry) *core.PreparedCert {
	if slot.preprepare == nil {
		return nil
	}
	preprepareV := core.PreprepareMsgSig{
		PreprepareMsgMini: core.PreprepareMsgMini{
			View:                       slot.preprepare.View,
			SeqNum:                     slot.preprepare.SeqNum,
			DigestClientMsg:            slot.preprepare.DigestClientMsg,
			DigestIndividualClientMsgs: slot.preprepare.DigestIndividualClientMsgs,
		},
		Signature: append([]byte(nil), slot.preprepareSignature...),
	}

	if n.cfg.CarryState {
		if actualReqs, ok := n.pool.GetBatch(slot.preprepare.DigestIndividualClientMsgs); ok {
			preprepareV.ActualMsg = actualReqs
		} else {
			// n.log.Error("buildPreparedCert: actual requests for seq %d not in pool", slot.preprepare.SeqNum)
		}
	}

	matching := make([]int, 0, len(slot.prepares))
	for from, prepare := range slot.prepares {
		if prepare.PrepareMsg.View.NotEqual(slot.preprepare.View) ||
			prepare.PrepareMsg.SeqNum != slot.preprepare.SeqNum ||
			prepare.PrepareMsg.Digest != slot.preprepare.DigestClientMsg ||
			prepare.PrepareMsg.From != from {
			continue
		}
		matching = append(matching, from)
	}
	sort.Ints(matching)
	if required := n.QuorumSize() - 1; len(matching) > required {
		matching = matching[:required]
	}
	prepareLog := make(map[int]core.PrepareMsgSig, len(matching))
	for _, from := range matching {
		prepare := slot.prepares[from]
		prepareLog[from] = core.PrepareMsgSig{
			PrepareMsg: core.PrepareMsg{
				View:   prepare.PrepareMsg.View,
				SeqNum: prepare.PrepareMsg.SeqNum,
				Digest: prepare.PrepareMsg.Digest,
				From:   prepare.PrepareMsg.From,
			},
			Signature: append([]byte(nil), prepare.Signature...),
		}
	}
	return &core.PreparedCert{PreprepareMsg: preprepareV, PrepareLog: prepareLog}
}

func (n *Node) HandleCommit(commitMsg core.CommitMsg, signature []byte) {
	view := n.GetViewID()
	forView := n.GetForViewID()
	// a future view's message waits for its NewView, in a view change or not (bufferFutureViewMessage)
	if commitMsg.View.GreaterThan(view) {
		n.bufferFutureViewMessage(bufferedConsensusMessage{
			kind:      bufferedCommit,
			view:      commitMsg.View,
			commit:    commitMsg,
			signature: append([]byte(nil), signature...),
		})
		// n.log.Info("Buffered Commit for future view %d seq %d while current view is %d", commitMsg.View, commitMsg.SeqNum, view)
		return
	}
	if n.viewChangeRunning {
		if commitMsg.View.LessThan(view) {
			n.log.Info("Received Commit for past view (%d,%d) seq %d while current view is (%d,%d), ignoring", commitMsg.View.Generation, commitMsg.View.Counter, commitMsg.SeqNum, view.Generation, view.Counter)
		} else if commitMsg.SeqNum%10 == 0 {
			n.log.Info("Received Commit for current view (%d,%d) (equal views) seq %d but currently in view change, ignoring and for view is (%d,%d)", commitMsg.View.Generation, commitMsg.View.Counter, commitMsg.SeqNum, forView.Generation, forView.Counter)
		}
		// n.viewMu.RUnlock()

		return
	}

	if commitMsg.View.NotEqual(view) {
		return
	}

	if commitMsg.SeqNum < n.consensusLog.low {
		// n.log.Info("Received Commit for seq %d which is below low watermark %d, ignoring", commitMsg.SeqNum, n.consensusLog.low)
		return
	}
	if commitMsg.SeqNum > n.consensusLog.high {
		n.log.Info("Received Commit for seq %d which is above high watermark %d, ignoring", commitMsg.SeqNum, n.consensusLog.high)
		return
	}

	slot, exists := n.consensusLog.GetorCreateEntry(commitMsg.SeqNum)
	if exists {
		if slot.view.NotEqual(commitMsg.View) {
			if slot.view.LessThan(commitMsg.View) {
				n.log.Error("Received Commit message for a lower view than existing log entry")
				return
			} else {
				n.log.Error("Received Commit message for a higher view than existing log entry")
				return
			}
		} else {
			if slot.preprepare != nil && slot.preprepare.DigestClientMsg != commitMsg.Digest {
				n.log.Error("equivcation at commit")
				return
			}
		}
	}
	slot.commits[commitMsg.From] = commitMsg.Digest
	slot.view = commitMsg.View // if already exist then view is already set but if not then set
	if n.linearCollector() {
		slot.recordCommitSig(commitMsg.From, signature)
		n.maybeSendCommitCert(slot)
	} else {
		n.latencyKeepCommitSig(slot, commitMsg.SeqNum, commitMsg.From, signature)
	}
	n.tryExecute(slot)
}

func (n *Node) tryExecute(slot *LogEntry) {

	if slot.committed {
		return
	}
	if slot.preprepare == nil {
		return
	}
	if slot.commitSent == false {
		return
	}
	// every view change this will hit as executed survive across view and Oset reproposes all thing above last stable
	if slot.executed {
		// n.log.Debug("should not be executed")
		return
	}
	if len(slot.commits) < n.QuorumSize() || matchingVotesC(slot.commits, slot.preprepare.DigestClientMsg) < n.QuorumSize() {

		return
	}
	slot.committed = true
	n.latencyQueueCert(slot)
	if n.ckptPending.seq != 0 {
		// Nothing executes until the checkpoint's state is installed; committing is
		// this node's progress meanwhile (node/commitprefix.go).
		n.advanceCommitPrefix()
		return
	}
	n.exeLoop()
}

func (n *Node) sendCommitTps(clientMsg core.ClientMsg) {
	commitTpsMsg := core.CommitTps{
		From: n.GetAddr(),
		To:   config.ClientAddr,
		ClientMsg: core.ClientMsgReply{
			Id:         clientMsg.Id,
			Timestamp:  clientMsg.Timestamp,
			Txn:        clientMsg.Txn,
			ClientName: clientMsg.ClientName,
		},
	}
	n.messageHub.Send(core.MsgCommitTpsMessage, config.ClientAddr, commitTpsMsg, nil)
}

func ComputeBatchDigest(batch []core.ClientMsgSignature) ([32]byte, [][32]byte, error) {
	if len(batch) == 0 {
		return [32]byte{}, nil, fmt.Errorf("cannot digest empty client-message batch")
	}

	payload := &transportpb.ClientBatchDigestPayload{
		ClientMsgs: make([]*transportpb.ClientMsg, 0, len(batch)),
	}
	requestDigests := make([][32]byte, 0, len(batch))
	marshalOptions := proto.MarshalOptions{Deterministic: true}
	for i, clientMsg := range batch {
		clientMsgPB := transportpb.ClientMsgToPB(clientMsg.Data)
		payload.ClientMsgs = append(payload.ClientMsgs, clientMsgPB)

		clientMsgData, err := marshalOptions.Marshal(clientMsgPB)
		if err != nil {
			return [32]byte{}, nil, fmt.Errorf("marshal client message at index %d: %w", i, err)
		}
		requestDigests = append(requestDigests, sha256.Sum256(clientMsgData))
	}

	data, err := marshalOptions.Marshal(payload)
	if err != nil {
		return [32]byte{}, nil, fmt.Errorf("marshal client-message batch: %w", err)
	}
	return sha256.Sum256(data), requestDigests, nil
}

func matchingVotes(votes map[int]core.PrepareMsgSig, target [32]byte) int {
	count := 0
	for _, d := range votes {
		if d.PrepareMsg.Digest == target {
			count++
		}
	}
	return count
}

func matchingVotesC(votes map[int][32]byte, target [32]byte) int {
	count := 0
	for _, d := range votes {
		if d == target {
			count++
		}
	}
	return count
}

// func (n *Node) GetView() int64 {
// 	return n.view
// }

func (n *Node) GetViewID() core.ViewID {
	return n.viewID
}

func (n *Node) GetForViewID() core.ViewID {
	return n.forViewID
}

func (n *Node) SetViewID(view core.ViewID) {
	n.viewID = view
}

// SetForViewID is the only place the generation moves (all three generation
// switch paths end here), so it also drives the scenario switch. It is also the
// only place forViewID moves, so it prunes the per-view state below it.
func (n *Node) SetForViewID(view core.ViewID) {
	n.forViewID = view
	n.pruneBelowForView(view)
	n.maybeSwitchScenario(view.Generation)
}
func (n *Node) SetCurrAction(action core.Action) {
	n.currAction = action
}

func (n *Node) GetCurrAction() core.Action {
	return n.currAction
}
func (n *Node) GetLeaderId() int {
	return n.leaderId
}

func (n *Node) IsLeader() bool {
	return n.GetNodeID() == n.GetLeaderId()
}

func (n *Node) CurrentSequenceNumber() int64 {
	return n.sequenceNumber
}

func (n *Node) GetNextSeqNum() int64 {
	n.sequenceNumber++
	return n.sequenceNumber
}

func (n *Node) AllowedMaxInFlight() int64 {
	return n.cfg.MaxInflightSeq
}

func (n *Node) GetLastExecuted() int64 {
	return n.lastExecuted
}

func (n *Node) MinVDFDelay() int {
	return n.cfg.ElectionMinVDFDelay()
}

func (n *Node) MaxVDFDelay() int {
	return n.cfg.ElectionMaxVDFDelay()
}

func (n *Node) asyncBroadCast(msgType string, msg interface{}, signature []byte) {
	for _, othersIp := range config.NodeAddr {
		if othersIp == n.GetAddr() {
			continue
		}
		// preprepareMsg.To = othersIp
		go n.messageHub.Send(msgType, othersIp, msg, signature)
	}
}

// sendToNode is asyncBroadCast to a single node, by id.
func (n *Node) sendToNode(to int, msgType string, msg interface{}, signature []byte) {
	target, ok := n.nodeAddr(to)
	if !ok {
		return
	}
	go n.messageHub.Send(msgType, target, msg, signature)
}

// nodeAddr is node to's address, logging when it is not configured.
func (n *Node) nodeAddr(to int) (string, bool) {
	target, ok := config.NodeAddr[to]
	if !ok || target == "" {
		n.log.Error("node %d address is not configured", to)
		return "", false
	}
	return target, true
}

// sendLeaderIdUpdate runs off the event loop, so the caller passes the action of
// view's generation in rather than it being read here.
func (n *Node) sendLeaderIdUpdate(newLeaderID int, view core.ViewID, action core.Action) {
	leaderUpdateMsg := core.LeaderIdUpdate{
		From:        n.GetAddr(),
		To:          config.ClientAddr,
		NewLeaderId: newLeaderID,
		View:        view,
		Action:      action,
	}
	// time.Sleep(1000 * time.Millisecond) // add delay to ensure client receives view change messages before leader update, can remove when client can handle out of order messages
	n.messageHub.Send(core.MsgLeaderIdUpdateMessage, config.ClientAddr, leaderUpdateMsg, nil)
}

func (n *Node) asyncBroadcastCommit(view core.ViewID, seq int64, digest [32]byte) {
	msg := core.CommitMsg{
		View:   view,
		SeqNum: seq,
		Digest: digest,
		From:   n.GetNodeID(),
	}
	signature, err := n.signCommit(msg)
	if err != nil {
		n.log.Error("Failed to marshal Commit message for signing: %v", err)
		return
	}

	for _, othersIp := range config.NodeAddr {
		if othersIp == n.GetAddr() {
			continue
		}
		// msg.To = othersIp
		go n.messageHub.Send(core.MsgCommitMessage, othersIp, msg, signature)
	}
}

// signCommit signs this node's Commit over its phase-tagged encoding (CommitToPB).
// Touches no loop state, so it runs on or off the event loop.
func (n *Node) signCommit(msg core.CommitMsg) ([]byte, error) {
	payloadBytes, err := marshalDeterministic(transportpb.CommitToPB(msg))
	if err != nil {
		return nil, err
	}
	return crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey()), nil
}

func (n *Node) QuorumSize() int {
	return 2*n.fNodes + 1
}

func (n *Node) NodeCount() int {
	return int(n.cfg.NodeNum)
}

func (n *Node) ProposalDelayEnabled() bool {
	return n.proposalDelay
}

func (n *Node) SetProposalDelay(enabled bool) {
	n.proposalDelay = enabled
}

// func (n *Node) SetStall(stall bool) {
// 	n.stallState = StallState{stall: stall, view: n.GetView()}
// }

// // GetStall reports whether a stall was requested in the current view. A stall
// // requested in an earlier view is ignored so it cannot leak into a later view
// // where this replica becomes primary again.
// func (n *Node) GetStall() bool {
// 	return n.stallState.stall && n.stallState.view == n.GetView()
// }

func (n *Node) assert(condition bool, format string, args ...interface{}) {
	message := fmt.Sprintf(format, args...)
	if !condition {
		n.log.Error("Assertion failed: %s", message)
	}
}
