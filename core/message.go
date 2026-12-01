package core

import (
	"fmt"
	"strings"
	"time"
)

type ViewID struct {
	Generation uint64
	Counter    uint64
}

func (v ViewID) Equal(other ViewID) bool {
	return v.Generation == other.Generation && v.Counter == other.Counter
}

func (v ViewID) NotEqual(other ViewID) bool {
	return !v.Equal(other)
}

func (v ViewID) GreaterThan(other ViewID) bool {
	if v.Generation != other.Generation {
		return v.Generation > other.Generation
	}
	return v.Counter > other.Counter
}

func (v ViewID) GreaterThanOrEqual(other ViewID) bool {
	return !v.LessThan(other)
}

func (v ViewID) LessThan(other ViewID) bool {
	if v.Generation != other.Generation {
		return v.Generation < other.Generation
	}
	return v.Counter < other.Counter
}

func (v ViewID) LessThanOrEqual(other ViewID) bool {
	return !v.GreaterThan(other)
}

type Message struct {
	MsgType   string
	Data      []byte
	Signature []byte
	From      int
}

type RequestMessage struct {
	MsgType string
	Txs     []ClientMsgSignature
}
type VCRunningStatus struct {
	Txs       []ClientMsgSignature
	VCRunning bool
}

type ClientMsg struct {
	Id         int64
	Timestamp  time.Time
	Txn        Transaction
	ClientName string
	Padding    string
}

type EventMsg struct {
	EventType string
}

// the client sends it over the unary Deliver RPC, so it never queues
// behind request batches.
const (
	// EventTypeLeaderStall makes the leader sleep briefly (node/eventloop.go).
	EventTypeLeaderStall = "LeaderStall"
	// EventTypeThrottleGateOn and Off enable and disable the recipient's
	// proposal-rate gate
	EventTypeThrottleGateOn  = "ThrottleGateOn"
	EventTypeThrottleGateOff = "ThrottleGateOff"
)

type ClientMsgReply struct {
	Id         int64
	Timestamp  time.Time
	Txn        Transaction
	ClientName string
}

type ClientMsgSignature struct {
	Data      ClientMsg
	Signature []byte
}

type ReplyMessage struct {
	To   string
	From string

	ClientMsg ClientMsg
	Result    ExecutionResult
}

type CommitTps struct {
	To        string
	From      string
	ClientMsg ClientMsgReply
}

type LeaderIdUpdate struct {
	To          string
	From        string
	NewLeaderId int
	View        ViewID
	// Action is the action of View's generation; the client's throttle manager
	// takes its strategy from Action.Policy.
	Action Action
}

type CloseMessage struct {
	Timestamp int64
	From      string
	To        string
}

type PreprepareMsg struct {
	// View                       int64
	SeqNum                     int64
	DigestClientMsg            [32]byte
	ClientMsg                  []ClientMsgSignature
	DigestIndividualClientMsgs [][32]byte
	View                       ViewID
	// CommitCerts are the commit certificates of earlier sampled slots the leader
	// piggybacks for the latency reward (config latency_sample_every).
	CommitCerts []VoteCert
}

type PreprepareMsgMini struct {
	// View                       int64
	SeqNum                     int64
	DigestClientMsg            [32]byte
	DigestIndividualClientMsgs [][32]byte
	View                       ViewID
}
type PreprepareMsgSig struct { // used in VC
	PreprepareMsgMini PreprepareMsgMini
	Signature         []byte
	ActualMsg         []ClientMsgSignature
}

type PrepareMsg struct {
	View   ViewID
	SeqNum int64
	Digest [32]byte
	From   int
	// To     string
}
type PrepareMsgSig struct {
	PrepareMsg PrepareMsg
	Signature  []byte
}
type CommitMsg struct {
	View   ViewID
	SeqNum int64
	Digest [32]byte
	From   int
}

type CheckpointMsg struct {
	SeqNum int64
	Digest [32]byte
	From   int
}

type CheckpointMsgSig struct {
	CheckpointMsg CheckpointMsg
	Signature     []byte
}

type PreparedCert struct {
	PreprepareMsg PreprepareMsgSig
	PrepareLog    map[int]PrepareMsgSig
}

// VoteCert is the linear data plane's certificate (config/dataplane.go): the 2f
// Prepares or 2f+1 Commits the leader counted for one slot. Each vote is its sender's
// signature over the vote rebuilt from (View, SeqNum, Digest) and its From.
type VoteCert struct {
	View   ViewID
	SeqNum int64
	Digest [32]byte
	Votes  []CertVote // ascending by From
}

type CertVote struct {
	From      int
	Signature []byte
}

// Prepare and Commit rebuild the vote a CertVote from `from` signs.
func (c VoteCert) Prepare(from int) PrepareMsg {
	return PrepareMsg{View: c.View, SeqNum: c.SeqNum, Digest: c.Digest, From: from}
}

func (c VoteCert) Commit(from int) CommitMsg {
	return CommitMsg{View: c.View, SeqNum: c.SeqNum, Digest: c.Digest, From: from}
}

type VCType int

const (
	VCTypeElection VCType = iota + 1
	VCTypeRoundRobin
	VCTypeWRR
)

type ElectionVCData struct {
	ReqVote   bool
	GrantVote bool
	GrantTo   int
}
type RoundRobinVCData struct {
	GrantVote bool
}
type WRRVCData struct {
	Throughput float64
}

type ViewChangeMsg struct {
	ViewNumber          ViewID
	CheckpointSeqNumber int64
	CheckpointDigest    [32]byte

	CheckpointProof []CheckpointMsgSig
	From            int
	PreparedCerts   map[int64]*PreparedCert
	Action          Action
}

type ViewChangeMsgSig struct {
	ViewChangeMsg ViewChangeMsg
	Signature     []byte

	Digest [32]byte
}

type ViewChangeRef struct {
	From   int
	Digest [32]byte
}

type ViewChangeFetchMsg struct {
	ViewNumber ViewID
	From       int
	Wanted     []int
}

type CheckpointFetchMsg struct {
	SeqNum int64
	Digest [32]byte
	From   int
}

type CheckpointStateMsg struct {
	SeqNum int64
	Digest [32]byte
	From   int
	State  []byte
}

type NewViewMsg struct {
	PreprepareLog  []PreprepareMsgSig
	ViewChangeRefs []ViewChangeRef
	NewViewNumber  ViewID
	Action         Action
	Throughput     float64
	From           int
	// ElectionCert (election.mode rv_rank): the 2f+1 signed grants naming From as
	// this view's candidate; empty otherwise.
	ElectionCert []GrantVoteMsgSig
}

type NewViewMsgSig struct {
	NewViewMsg NewViewMsg
	Signature  []byte
}

type RequestVoteMsg struct {
	From       int
	ViewNumber ViewID
	Seed       []byte
	DelaySteps uint64
	Y          []byte
	VDFProof   []byte
	VRFProof   []byte
}

type RequestVoteMsgSig struct {
	RequestVoteMsg RequestVoteMsg
	Signature      []byte
}

type GrantVoteMsg struct {
	From       int
	ViewNumber ViewID
	Candidate  int // the node the vote is for; signed with the vote
}

type GrantVoteMsgSig struct {
	GrantVoteMsg GrantVoteMsg
	Signature    []byte
}

// EpochData is a generation's robust learning data:
type EpochData struct {
	Throughput       float64 // executed client requests per second
	ProposalInterval float64
	VCRate           float64
	InactiveNodes    uint8 // not measured, always 0
	ProposalRate     float64
	Reports          uint32
	LatencyMs        float64
}

// EpochReport is what one node observed in its window of a generation: from
// entering the generation to its epoch timer firing.
type EpochReport struct {
	WindowUs         uint64
	ExecutedRequests uint64 // client requests executed
	Proposals        uint64 // fresh PrePrepares proposed (leader) or accepted (replica)
	VCStarts         uint64 // view changes entered, the switch into the generation included
	LatencySumUs     uint64 // sum of latency-reward samples, µs (latency_sample_every)
	LatencySamples   uint64 // number of latency-reward samples
}

type EpochDataMsg struct {
	EpochGeneration uint64
	From            int
	RTTms           []float64 // RTTms[j] = RTT to node j+1 in milliseconds, 0 = unknown
	Report          EpochReport
}

// AwareRow is one node's RTT vector in the Aware matrix
type AwareRow struct {
	Node  int
	Gen   uint64
	RTTms []float64
}

type EpochDataMsgSig struct {
	EpochDataMsg EpochDataMsg
	Signature    []byte
}

// CoordProposeMsg is C-PROPOSE: the coordination-plane leader's report set R_g
// for one generation
type CoordProposeMsg struct {
	Generation uint64
	View       uint64
	From       int
	Reports    []EpochDataMsgSig

	ViewChanges []CoordViewChangeSig
}

// CoordPhase tells a C-PREPARE from a C-COMMIT; it is part of the signed vote.
type CoordPhase uint32

const (
	CoordPrepare CoordPhase = 1
	CoordCommit  CoordPhase = 2
)

// CoordVoteMsg is a C-PREPARE or C-COMMIT on the digest H(R_g) of a proposed set
// (step 3). Generation is global and View is the CP's own; see CoordProposeMsg.
type CoordVoteMsg struct {
	Generation uint64
	View       uint64
	Digest     []byte
	From       int
	Phase      CoordPhase
}

type CoordVoteSig struct {
	Vote      CoordVoteMsg
	Signature []byte
}

// CoordCert is Q_g: 2f+1 signed C-COMMITs from distinct nodes on one report set.
type CoordCert struct {
	Generation uint64
	View       uint64
	Digest     []byte
	Commits    []CoordVoteSig
}

// CoordPreparedProof is a set a node prepared at View: the set and 2f+1 signed
// C-PREPAREs from distinct nodes on its digest.
type CoordPreparedProof struct {
	View     uint64
	Reports  []EpochDataMsgSig
	Prepares []CoordVoteSig
}

type CoordViewChangeMsg struct {
	Generation uint64
	View       uint64
	From       int
	Prepared   *CoordPreparedProof
}

type CoordViewChangeSig struct {
	ViewChange CoordViewChangeMsg
	Signature  []byte
}

// CoordCertMsg is C-CERT: a committed set and its certificate Q_g
type CoordCertMsg struct {
	From    int
	Reports []EpochDataMsgSig
	Cert    CoordCert
}
type TriggerMode int

const (
	PeriodicTrigger TriggerMode = iota
	PerfTrigger
	FixedTrigger
	NullTrigger
)

type Policy int

const (
	PolicyRoundRobin Policy = iota
	PolicyElection
	PolicyAware // values must match the proto Policy enum; ActionToPB casts
)

type Action struct {
	TriggerMode TriggerMode
	Policy      Policy
}

var (
	FixedRoundRobin       Action = Action{TriggerMode: FixedTrigger, Policy: PolicyRoundRobin}
	PeriodicRoundRobin    Action = Action{TriggerMode: PeriodicTrigger, Policy: PolicyRoundRobin}
	PeriodicElection      Action = Action{TriggerMode: PeriodicTrigger, Policy: PolicyElection}
	PerformanceElection   Action = Action{TriggerMode: PerfTrigger, Policy: PolicyElection}
	PerformanceRoundRobin Action = Action{TriggerMode: PerfTrigger, Policy: PolicyRoundRobin}
	FixedAware            Action = Action{TriggerMode: FixedTrigger, Policy: PolicyAware}
	FixedElection         Action = Action{TriggerMode: FixedTrigger, Policy: PolicyElection}
)

func ActiontoString(action Action) string {
	switch action {
	case FixedRoundRobin:
		return "FixedRoundRobin"
	case PeriodicRoundRobin:
		return "PeriodicRoundRobin"
	case PeriodicElection:
		return "PeriodicElection"
	case PerformanceElection:
		return "PerformanceElection"
	case PerformanceRoundRobin:
		return "PerformanceRoundRobin"
	case FixedAware:
		return "FixedAware"
	case FixedElection:
		return "FixedElection"
	default:
		return "UnknownAction"
	}
}

// ActionNames lists every action ActiontoString can name, in declaration order.
var ActionNames = []string{
	"FixedRoundRobin", "PeriodicRoundRobin", "PeriodicElection",
	"PerformanceElection", "PerformanceRoundRobin", "FixedAware", "FixedElection",
}

func ParseAction(actionStr string) (Action, error) {
	for _, name := range ActionNames {
		if name == actionStr {
			return StringtoAction(name), nil
		}
	}
	return Action{}, fmt.Errorf("unknown action %q (known: %s)", actionStr, strings.Join(ActionNames, ", "))
}

func StringtoAction(actionStr string) Action {
	switch actionStr {
	case "FixedRoundRobin":
		return FixedRoundRobin
	case "PeriodicRoundRobin":
		return PeriodicRoundRobin
	case "PeriodicElection":
		return PeriodicElection
	case "PerformanceElection":
		return PerformanceElection
	case "PerformanceRoundRobin":
		return PerformanceRoundRobin
	case "FixedAware":
		return FixedAware
	case "FixedElection":
		return FixedElection
	default:
		return FixedRoundRobin // default action
	}
}

type LearningAgentDecision struct {
	NextProtocol Action
	Generation   uint64
}
