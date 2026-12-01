package transportpb

import (
	"fmt"
	"math/big"
	"sort"
	"time"

	"github.com/michael112233/pbft/core"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func ViewIDToPB(view core.ViewID) *ViewID {
	return &ViewID{
		Generation: view.Generation,
		Counter:    view.Counter,
	}
}

func ViewIDFromPB(view *ViewID) (core.ViewID, error) {
	if view == nil {
		return core.ViewID{}, fmt.Errorf("missing view ID")
	}
	return core.ViewID{
		Generation: view.Generation,
		Counter:    view.Counter,
	}, nil
}

func ActionToPB(action core.Action) *Action {
	return &Action{
		TriggerMode: TriggerMode(action.TriggerMode),
		Policy:      Policy(action.Policy),
	}
}

func ActionFromPB(action *Action) (core.Action, error) {
	if action == nil {
		return core.Action{}, fmt.Errorf("missing action")
	}

	var triggerMode core.TriggerMode
	switch action.TriggerMode {
	case TriggerMode_TRIGGER_MODE_PERIODIC:
		triggerMode = core.PeriodicTrigger
	case TriggerMode_TRIGGER_MODE_PERFORMANCE:
		triggerMode = core.PerfTrigger
	case TriggerMode_TRIGGER_MODE_FIXED:
		triggerMode = core.FixedTrigger
	case TriggerMode_TRIGGER_MODE_NULL:
		triggerMode = core.NullTrigger
	default:
		return core.Action{}, fmt.Errorf("invalid trigger mode %d", action.TriggerMode)
	}

	var policy core.Policy
	switch action.Policy {
	case Policy_POLICY_ROUND_ROBIN:
		policy = core.PolicyRoundRobin
	case Policy_POLICY_ELECTION:
		policy = core.PolicyElection
	case Policy_POLICY_AWARE:
		policy = core.PolicyAware
	default:
		return core.Action{}, fmt.Errorf("invalid policy %d", action.Policy)
	}

	return core.Action{TriggerMode: triggerMode, Policy: policy}, nil
}

func TransactionToPB(tx core.Transaction) *Transaction {
	if tx.Sender == "" && tx.Receiver == "" && tx.Amount == nil {
		return nil
	}

	amount := ""
	if tx.Amount != nil {
		amount = tx.Amount.String()
	}
	return &Transaction{
		Sender:   tx.Sender,
		Receiver: tx.Receiver,
		Amount:   amount,
	}
}

func TransactionFromPB(tx *Transaction) (core.Transaction, error) {
	if tx == nil {
		return core.Transaction{}, nil
	}
	var amt *big.Int
	if tx.Amount != "" {
		var ok bool
		amt, ok = new(big.Int).SetString(tx.Amount, 10)
		if !ok {
			return core.Transaction{}, fmt.Errorf("invalid amount %q", tx.Amount)
		}
	}
	return core.Transaction{
		Sender:   tx.Sender,
		Receiver: tx.Receiver,
		Amount:   amt,
	}, nil
}

func timeToPB(timestamp time.Time) *timestamppb.Timestamp {
	return timestamppb.New(timestamp)
}

func timeFromPB(timestamp *timestamppb.Timestamp) (time.Time, error) {
	if timestamp == nil {
		return time.Time{}, nil
	}
	if err := timestamp.CheckValid(); err != nil {
		return time.Time{}, fmt.Errorf("invalid timestamp: %w", err)
	}
	return timestamp.AsTime(), nil
}

func ClientMsgToPB(msg core.ClientMsg) *ClientMsg {
	return &ClientMsg{
		Id:         msg.Id,
		Timestamp:  timeToPB(msg.Timestamp),
		Txn:        TransactionToPB(msg.Txn),
		ClientName: msg.ClientName,
		Padding:    msg.Padding,
	}
}

func ClientMsgFromPB(msg *ClientMsg) (core.ClientMsg, error) {
	if msg == nil {
		return core.ClientMsg{}, nil
	}
	timestamp, err := timeFromPB(msg.Timestamp)
	if err != nil {
		return core.ClientMsg{}, err
	}
	txn, err := TransactionFromPB(msg.Txn)
	if err != nil {
		return core.ClientMsg{}, err
	}
	return core.ClientMsg{
		Id:         msg.Id,
		Timestamp:  timestamp,
		Txn:        txn,
		ClientName: msg.ClientName,
		Padding:    msg.Padding,
	}, nil
}

func ClientMsgReplyToPB(msg core.ClientMsgReply) *ClientMsgReply {
	return &ClientMsgReply{
		Id:         msg.Id,
		Timestamp:  timeToPB(msg.Timestamp),
		Txn:        TransactionToPB(msg.Txn),
		ClientName: msg.ClientName,
	}
}

func ClientMsgReplyFromPB(msg *ClientMsgReply) (core.ClientMsgReply, error) {
	if msg == nil {
		return core.ClientMsgReply{}, nil
	}
	timestamp, err := timeFromPB(msg.Timestamp)
	if err != nil {
		return core.ClientMsgReply{}, err
	}
	txn, err := TransactionFromPB(msg.Txn)
	if err != nil {
		return core.ClientMsgReply{}, err
	}
	return core.ClientMsgReply{
		Id:         msg.Id,
		Timestamp:  timestamp,
		Txn:        txn,
		ClientName: msg.ClientName,
	}, nil
}

func ClientMsgSigToPB(msg core.ClientMsgSignature) *ClientMsgSignature {
	return &ClientMsgSignature{
		Data:      ClientMsgToPB(msg.Data),
		Signature: msg.Signature,
	}
}

func ClientMsgSigFromPB(msg *ClientMsgSignature) (core.ClientMsgSignature, error) {
	if msg == nil {
		return core.ClientMsgSignature{}, nil
	}
	data, err := ClientMsgFromPB(msg.Data)
	if err != nil {
		return core.ClientMsgSignature{}, err
	}
	return core.ClientMsgSignature{
		Data:      data,
		Signature: msg.Signature,
	}, nil
}

func EventToPB(msg core.EventMsg) *EventMsg {
	return &EventMsg{EventType: msg.EventType}
}

func EventFromPB(msg *EventMsg) (core.EventMsg, error) {
	if msg == nil {
		return core.EventMsg{}, nil
	}
	return core.EventMsg{EventType: msg.EventType}, nil
}

func EpochDataMsgToPB(msg core.EpochDataMsg) *EpochDataMsg {
	return &EpochDataMsg{
		EpochGeneration: msg.EpochGeneration,
		From:            int32(msg.From),
		RttMs:           append([]float64(nil), msg.RTTms...),
		Report:          EpochReportToPB(msg.Report),
	}
}

func EpochDataMsgFromPB(msg *EpochDataMsg) (core.EpochDataMsg, error) {
	if msg == nil {
		return core.EpochDataMsg{}, nil
	}
	return core.EpochDataMsg{
		EpochGeneration: msg.EpochGeneration,
		From:            int(msg.From),
		RTTms:           append([]float64(nil), msg.RttMs...),
		Report:          EpochReportFromPB(msg.Report),
	}, nil
}

// EpochReportToPB always returns a message, so a zero report marshals the same way
// at the sender (which signs it) and at the aggregator (which re-embeds it).
func EpochReportToPB(r core.EpochReport) *EpochReport {
	return &EpochReport{
		WindowUs:         r.WindowUs,
		ExecutedRequests: r.ExecutedRequests,
		Proposals:        r.Proposals,
		VcStarts:         r.VCStarts,
		LatencySumUs:     r.LatencySumUs,
		LatencySamples:   r.LatencySamples,
	}
}

func EpochReportFromPB(r *EpochReport) core.EpochReport {
	if r == nil {
		return core.EpochReport{}
	}
	return core.EpochReport{
		WindowUs:         r.WindowUs,
		ExecutedRequests: r.ExecutedRequests,
		Proposals:        r.Proposals,
		VCStarts:         r.VcStarts,
		LatencySumUs:     r.LatencySumUs,
		LatencySamples:   r.LatencySamples,
	}
}

func EpochDataMsgSigToPB(msg core.EpochDataMsgSig) *EpochDataMsgSig {
	return &EpochDataMsgSig{
		EpochDataMsg: EpochDataMsgToPB(msg.EpochDataMsg),
		Signature:    append([]byte(nil), msg.Signature...),
	}
}

func EpochDataMsgSigFromPB(msg *EpochDataMsgSig) (core.EpochDataMsgSig, error) {
	if msg == nil {
		return core.EpochDataMsgSig{}, nil
	}
	epochDataMsg, err := EpochDataMsgFromPB(msg.EpochDataMsg)
	if err != nil {
		return core.EpochDataMsgSig{}, err
	}
	return core.EpochDataMsgSig{
		EpochDataMsg: epochDataMsg,
		Signature:    append([]byte(nil), msg.Signature...),
	}, nil
}

func reportsToPB(reports []core.EpochDataMsgSig) []*EpochDataMsgSig {
	out := make([]*EpochDataMsgSig, 0, len(reports))
	for _, r := range reports {
		out = append(out, EpochDataMsgSigToPB(r))
	}
	return out
}

func reportsFromPB(reports []*EpochDataMsgSig) ([]core.EpochDataMsgSig, error) {
	out := make([]core.EpochDataMsgSig, 0, len(reports))
	for _, r := range reports {
		data, err := EpochDataMsgSigFromPB(r)
		if err != nil {
			return nil, err
		}
		out = append(out, data)
	}
	return out, nil
}

func CoordProposeMsgToPB(msg core.CoordProposeMsg) *CoordProposeMsg {
	var vcs []*CoordViewChangeSig
	for _, vc := range msg.ViewChanges {
		vcs = append(vcs, CoordViewChangeSigToPB(vc))
	}
	return &CoordProposeMsg{
		Generation:  msg.Generation,
		View:        msg.View,
		From:        int32(msg.From),
		Reports:     reportsToPB(msg.Reports),
		ViewChanges: vcs,
	}
}

func CoordProposeMsgFromPB(msg *CoordProposeMsg) (core.CoordProposeMsg, error) {
	if msg == nil {
		return core.CoordProposeMsg{}, nil
	}
	reports, err := reportsFromPB(msg.Reports)
	if err != nil {
		return core.CoordProposeMsg{}, err
	}
	var vcs []core.CoordViewChangeSig
	for _, vc := range msg.ViewChanges {
		v, err := CoordViewChangeSigFromPB(vc)
		if err != nil {
			return core.CoordProposeMsg{}, err
		}
		vcs = append(vcs, v)
	}
	return core.CoordProposeMsg{
		Generation:  msg.Generation,
		View:        msg.View,
		From:        int(msg.From),
		Reports:     reports,
		ViewChanges: vcs,
	}, nil
}

// CoordReportSetToPB is the message the report-set digest H(R_g) is taken over.
func CoordReportSetToPB(gen uint64, reports []core.EpochDataMsgSig) *CoordReportSet {
	return &CoordReportSet{Generation: gen, Reports: reportsToPB(reports)}
}

func CoordVoteMsgToPB(msg core.CoordVoteMsg) *CoordVoteMsg {
	return &CoordVoteMsg{
		Generation: msg.Generation,
		View:       msg.View,
		Digest:     append([]byte(nil), msg.Digest...),
		From:       int32(msg.From),
		Phase:      uint32(msg.Phase),
	}
}

func CoordVoteMsgFromPB(msg *CoordVoteMsg) (core.CoordVoteMsg, error) {
	if msg == nil {
		return core.CoordVoteMsg{}, nil
	}
	phase := core.CoordPhase(msg.Phase)
	if phase != core.CoordPrepare && phase != core.CoordCommit {
		return core.CoordVoteMsg{}, fmt.Errorf("unknown coordination vote phase %d", msg.Phase)
	}
	return core.CoordVoteMsg{
		Generation: msg.Generation,
		View:       msg.View,
		Digest:     append([]byte(nil), msg.Digest...),
		From:       int(msg.From),
		Phase:      phase,
	}, nil
}

func CoordVoteSigToPB(v core.CoordVoteSig) *CoordVoteSig {
	return &CoordVoteSig{Vote: CoordVoteMsgToPB(v.Vote), Signature: append([]byte(nil), v.Signature...)}
}

func CoordVoteSigFromPB(v *CoordVoteSig) (core.CoordVoteSig, error) {
	if v == nil {
		return core.CoordVoteSig{}, fmt.Errorf("missing coordination vote")
	}
	vote, err := CoordVoteMsgFromPB(v.Vote)
	if err != nil {
		return core.CoordVoteSig{}, err
	}
	return core.CoordVoteSig{Vote: vote, Signature: append([]byte(nil), v.Signature...)}, nil
}

func votesToPB(votes []core.CoordVoteSig) []*CoordVoteSig {
	out := make([]*CoordVoteSig, 0, len(votes))
	for _, v := range votes {
		out = append(out, CoordVoteSigToPB(v))
	}
	return out
}

func votesFromPB(votes []*CoordVoteSig) ([]core.CoordVoteSig, error) {
	out := make([]core.CoordVoteSig, 0, len(votes))
	for _, v := range votes {
		vote, err := CoordVoteSigFromPB(v)
		if err != nil {
			return nil, err
		}
		out = append(out, vote)
	}
	return out, nil
}

func CoordViewChangeMsgToPB(msg core.CoordViewChangeMsg) *CoordViewChangeMsg {
	out := &CoordViewChangeMsg{Generation: msg.Generation, View: msg.View, From: int32(msg.From)}
	if p := msg.Prepared; p != nil {
		out.Prepared = &CoordPreparedProof{View: p.View, Reports: reportsToPB(p.Reports), Prepares: votesToPB(p.Prepares)}
	}
	return out
}

func CoordViewChangeMsgFromPB(msg *CoordViewChangeMsg) (core.CoordViewChangeMsg, error) {
	if msg == nil {
		return core.CoordViewChangeMsg{}, nil
	}
	out := core.CoordViewChangeMsg{Generation: msg.Generation, View: msg.View, From: int(msg.From)}
	if p := msg.Prepared; p != nil {
		reports, err := reportsFromPB(p.Reports)
		if err != nil {
			return core.CoordViewChangeMsg{}, err
		}
		prepares, err := votesFromPB(p.Prepares)
		if err != nil {
			return core.CoordViewChangeMsg{}, err
		}
		out.Prepared = &core.CoordPreparedProof{View: p.View, Reports: reports, Prepares: prepares}
	}
	return out, nil
}

func CoordViewChangeSigToPB(vc core.CoordViewChangeSig) *CoordViewChangeSig {
	return &CoordViewChangeSig{ViewChange: CoordViewChangeMsgToPB(vc.ViewChange), Signature: append([]byte(nil), vc.Signature...)}
}

func CoordViewChangeSigFromPB(vc *CoordViewChangeSig) (core.CoordViewChangeSig, error) {
	if vc == nil || vc.ViewChange == nil {
		return core.CoordViewChangeSig{}, fmt.Errorf("missing coordination view change")
	}
	msg, err := CoordViewChangeMsgFromPB(vc.ViewChange)
	if err != nil {
		return core.CoordViewChangeSig{}, err
	}
	return core.CoordViewChangeSig{ViewChange: msg, Signature: append([]byte(nil), vc.Signature...)}, nil
}

func CoordCertMsgToPB(msg core.CoordCertMsg) *CoordCertMsg {
	return &CoordCertMsg{
		Generation: msg.Cert.Generation,
		From:       int32(msg.From),
		Reports:    reportsToPB(msg.Reports),
		View:       msg.Cert.View,
		Digest:     append([]byte(nil), msg.Cert.Digest...),
		Commits:    votesToPB(msg.Cert.Commits),
	}
}

func CoordCertMsgFromPB(msg *CoordCertMsg) (core.CoordCertMsg, error) {
	if msg == nil {
		return core.CoordCertMsg{}, nil
	}
	reports, err := reportsFromPB(msg.Reports)
	if err != nil {
		return core.CoordCertMsg{}, err
	}
	commits, err := votesFromPB(msg.Commits)
	if err != nil {
		return core.CoordCertMsg{}, err
	}
	return core.CoordCertMsg{
		From:    int(msg.From),
		Reports: reports,
		Cert: core.CoordCert{
			Generation: msg.Generation,
			View:       msg.View,
			Digest:     append([]byte(nil), msg.Digest...),
			Commits:    commits,
		},
	}, nil
}

func RequestToPB(msg core.RequestMessage) *RequestMessage {
	out := &RequestMessage{
		Txs:     make([]*ClientMsgSignature, 0, len(msg.Txs)),
		MsgType: msg.MsgType,
	}
	for _, tx := range msg.Txs {
		out.Txs = append(out.Txs, ClientMsgSigToPB(tx))
	}
	return out
}

func RequestFromPB(msg *RequestMessage) (core.RequestMessage, error) {
	if msg == nil {
		return core.RequestMessage{}, nil
	}
	out := core.RequestMessage{
		Txs:     make([]core.ClientMsgSignature, 0, len(msg.Txs)),
		MsgType: msg.MsgType,
	}
	for _, tx := range msg.Txs {
		coreTx, err := ClientMsgSigFromPB(tx)
		if err != nil {
			return core.RequestMessage{}, err
		}
		out.Txs = append(out.Txs, coreTx)
	}
	return out, nil
}

func VCRunningStatusToPB(msg core.VCRunningStatus) *VCRunningStatus {
	out := &VCRunningStatus{
		Txs:       make([]*ClientMsgSignature, 0, len(msg.Txs)),
		VcRunning: msg.VCRunning,
	}
	for _, tx := range msg.Txs {
		out.Txs = append(out.Txs, ClientMsgSigToPB(tx))
	}
	return out
}

func VCRunningStatusFromPB(msg *VCRunningStatus) (core.VCRunningStatus, error) {
	if msg == nil {
		return core.VCRunningStatus{}, nil
	}
	out := core.VCRunningStatus{
		Txs:       make([]core.ClientMsgSignature, 0, len(msg.Txs)),
		VCRunning: msg.VcRunning,
	}
	for _, tx := range msg.Txs {
		coreTx, err := ClientMsgSigFromPB(tx)
		if err != nil {
			return core.VCRunningStatus{}, err
		}
		out.Txs = append(out.Txs, coreTx)
	}
	return out, nil
}

func PreprepareToPB(msg core.PreprepareMsg) *PreprepareMsg {
	clientMsgs := make([]*ClientMsgSignature, 0, len(msg.ClientMsg))
	for _, clientMsg := range msg.ClientMsg {
		clientMsgs = append(clientMsgs, ClientMsgSigToPB(clientMsg))
	}

	var commitCerts []*VoteCert
	for _, cert := range msg.CommitCerts {
		commitCerts = append(commitCerts, VoteCertToPB(cert))
	}

	return &PreprepareMsg{
		View:                       ViewIDToPB(msg.View),
		SeqNum:                     msg.SeqNum,
		ClientMsg:                  clientMsgs,
		DigestClientMsg:            digestToPB(msg.DigestClientMsg),
		DigestIndividualClientMsgs: digestsToPB(msg.DigestIndividualClientMsgs),
		CommitCerts:                commitCerts,
	}
}

func PreprepareMiniToPB2(msg core.PreprepareMsgMini) *PreprepareMsg {
	return &PreprepareMsg{
		View:                       ViewIDToPB(msg.View),
		SeqNum:                     msg.SeqNum,
		DigestClientMsg:            digestToPB(msg.DigestClientMsg),
		DigestIndividualClientMsgs: digestsToPB(msg.DigestIndividualClientMsgs),
	}
}

func PreprepareFromPB(msg *PreprepareMsg) (core.PreprepareMsg, error) {
	if msg == nil {
		return core.PreprepareMsg{}, nil
	}
	view, err := ViewIDFromPB(msg.View)
	if err != nil {
		return core.PreprepareMsg{}, err
	}
	clientMsgs := make([]core.ClientMsgSignature, 0, len(msg.ClientMsg))
	for _, clientMsg := range msg.ClientMsg {
		coreClientMsg, err := ClientMsgSigFromPB(clientMsg)
		if err != nil {
			return core.PreprepareMsg{}, err
		}
		clientMsgs = append(clientMsgs, coreClientMsg)
	}
	digest, err := digestFromPB(msg.DigestClientMsg)
	if err != nil {
		return core.PreprepareMsg{}, err
	}
	individualDigests, err := digestsFromPB(msg.DigestIndividualClientMsgs)
	if err != nil {
		return core.PreprepareMsg{}, fmt.Errorf("individual client-message digests: %w", err)
	}
	var commitCerts []core.VoteCert
	for _, pbCert := range msg.CommitCerts {
		cert, err := VoteCertFromPB(pbCert)
		if err != nil {
			return core.PreprepareMsg{}, fmt.Errorf("piggybacked commit certificate: %w", err)
		}
		commitCerts = append(commitCerts, cert)
	}
	return core.PreprepareMsg{
		View:                       view,
		SeqNum:                     msg.SeqNum,
		ClientMsg:                  clientMsgs,
		DigestClientMsg:            digest,
		DigestIndividualClientMsgs: individualDigests,
		CommitCerts:                commitCerts,
	}, nil
}

func digestToPB(digest [32]byte) []byte {
	buf := make([]byte, 32)
	copy(buf, digest[:])
	return buf
}

func digestFromPB(digest []byte) ([32]byte, error) {
	var out [32]byte
	if len(digest) != len(out) {
		return out, fmt.Errorf("digest length mismatch: got=%d want=%d", len(digest), len(out))
	}
	copy(out[:], digest)
	return out, nil
}

func digestsToPB(digests [][32]byte) [][]byte {
	out := make([][]byte, 0, len(digests))
	for _, digest := range digests {
		out = append(out, digestToPB(digest))
	}
	return out
}

func digestsFromPB(digests [][]byte) ([][32]byte, error) {
	out := make([][32]byte, 0, len(digests))
	for i, digest := range digests {
		converted, err := digestFromPB(digest)
		if err != nil {
			return nil, fmt.Errorf("digest at index %d: %w", i, err)
		}
		out = append(out, converted)
	}
	return out, nil
}

func PrepareToPB(msg core.PrepareMsg) *PrepareMsg {
	return &PrepareMsg{
		View:   ViewIDToPB(msg.View),
		SeqNum: msg.SeqNum,
		Digest: digestToPB(msg.Digest),
		From:   int32(msg.From),
		Phase:  VotePhase_VOTE_PHASE_PREPARE,
		// To:     msg.To,
	}
}

func PrepareFromPB(msg *PrepareMsg) (core.PrepareMsg, error) {
	if msg == nil {
		return core.PrepareMsg{}, nil
	}
	if msg.Phase != VotePhase_VOTE_PHASE_PREPARE {
		return core.PrepareMsg{}, fmt.Errorf("prepare with phase %v", msg.Phase)
	}
	view, err := ViewIDFromPB(msg.View)
	if err != nil {
		return core.PrepareMsg{}, err
	}
	digest, err := digestFromPB(msg.Digest)
	if err != nil {
		return core.PrepareMsg{}, err
	}
	return core.PrepareMsg{
		View:   view,
		SeqNum: msg.SeqNum,
		Digest: digest,
		From:   int(msg.From),
		// To:     msg.To,
	}, nil
}

func CommitToPB(msg core.CommitMsg) *CommitMsg {
	return &CommitMsg{
		View:   ViewIDToPB(msg.View),
		SeqNum: msg.SeqNum,
		Digest: digestToPB(msg.Digest),
		From:   int32(msg.From),
		Phase:  VotePhase_VOTE_PHASE_COMMIT,
		// To:     msg.To,
	}
}

func CommitFromPB(msg *CommitMsg) (core.CommitMsg, error) {
	if msg == nil {
		return core.CommitMsg{}, nil
	}
	if msg.Phase != VotePhase_VOTE_PHASE_COMMIT {
		return core.CommitMsg{}, fmt.Errorf("commit with phase %v", msg.Phase)
	}
	view, err := ViewIDFromPB(msg.View)
	if err != nil {
		return core.CommitMsg{}, err
	}
	digest, err := digestFromPB(msg.Digest)
	if err != nil {
		return core.CommitMsg{}, err
	}
	return core.CommitMsg{
		View:   view,
		SeqNum: msg.SeqNum,
		Digest: digest,
		From:   int(msg.From),
		// To:     msg.To,
	}, nil
}

func ReplyToPB(msg core.ReplyMessage) *ReplyMessage {
	return &ReplyMessage{
		To:             msg.To,
		From:           msg.From,
		ClientMsg:      ClientMsgToPB(msg.ClientMsg),
		Success:        msg.Result.Success,
		Error:          msg.Result.Error,
		ExecutedSeqNum: msg.Result.ExecutedSeqNum,
	}
}

func ReplyFromPB(msg *ReplyMessage) (core.ReplyMessage, error) {
	if msg == nil {
		return core.ReplyMessage{}, nil
	}
	clientMsg, err := ClientMsgFromPB(msg.ClientMsg)
	if err != nil {
		return core.ReplyMessage{}, err
	}
	return core.ReplyMessage{
		To:        msg.To,
		From:      msg.From,
		ClientMsg: clientMsg,
		Result: core.ExecutionResult{
			Success:        msg.Success,
			Error:          msg.Error,
			ExecutedSeqNum: msg.ExecutedSeqNum,
		},
	}, nil
}

func CommitTpsToPB(msg core.CommitTps) *CommitTps {
	return &CommitTps{
		To:        msg.To,
		From:      msg.From,
		ClientMsg: ClientMsgReplyToPB(msg.ClientMsg),
	}
}

func CommitTpsFromPB(msg *CommitTps) (core.CommitTps, error) {
	if msg == nil {
		return core.CommitTps{}, nil
	}
	clientMsg, err := ClientMsgReplyFromPB(msg.ClientMsg)
	if err != nil {
		return core.CommitTps{}, err
	}
	return core.CommitTps{
		To:        msg.To,
		From:      msg.From,
		ClientMsg: clientMsg,
	}, nil
}

func LeaderIdUpdateToPB(msg core.LeaderIdUpdate) *LeaderIdUpdate {
	return &LeaderIdUpdate{
		To:          msg.To,
		From:        msg.From,
		NewLeaderId: int32(msg.NewLeaderId),
		View:        ViewIDToPB(msg.View),
		Action:      ActionToPB(msg.Action),
	}
}

func LeaderIdUpdateFromPB(msg *LeaderIdUpdate) (core.LeaderIdUpdate, error) {
	if msg == nil {
		return core.LeaderIdUpdate{}, nil
	}
	view, err := ViewIDFromPB(msg.View)
	if err != nil {
		return core.LeaderIdUpdate{}, err
	}
	action, err := ActionFromPB(msg.Action)
	if err != nil {
		return core.LeaderIdUpdate{}, err
	}
	return core.LeaderIdUpdate{
		To:          msg.To,
		From:        msg.From,
		NewLeaderId: int(msg.NewLeaderId),
		View:        view,
		Action:      action,
	}, nil
}

func CloseToPB(msg core.CloseMessage) *CloseMessage {
	return &CloseMessage{
		Timestamp: msg.Timestamp,
		From:      msg.From,
		To:        msg.To,
	}
}

func CloseFromPB(msg *CloseMessage) core.CloseMessage {
	if msg == nil {
		return core.CloseMessage{}
	}
	return core.CloseMessage{
		Timestamp: msg.Timestamp,
		From:      msg.From,
		To:        msg.To,
	}
}

func PreprepareMiniToPB(msg core.PreprepareMsgMini) *PreprepareMsgMini {
	return &PreprepareMsgMini{
		View:                       ViewIDToPB(msg.View),
		SeqNum:                     msg.SeqNum,
		DigestClientMsg:            digestToPB(msg.DigestClientMsg),
		DigestIndividualClientMsgs: digestsToPB(msg.DigestIndividualClientMsgs),
	}
}

func PreprepareMiniFromPB(msg *PreprepareMsgMini) (core.PreprepareMsgMini, error) {
	if msg == nil {
		return core.PreprepareMsgMini{}, nil
	}
	view, err := ViewIDFromPB(msg.View)
	if err != nil {
		return core.PreprepareMsgMini{}, err
	}
	digest, err := digestFromPB(msg.DigestClientMsg)
	if err != nil {
		return core.PreprepareMsgMini{}, err
	}
	individualDigests, err := digestsFromPB(msg.DigestIndividualClientMsgs)
	if err != nil {
		return core.PreprepareMsgMini{}, fmt.Errorf("individual client-message digests: %w", err)
	}
	return core.PreprepareMsgMini{
		View:                       view,
		SeqNum:                     msg.SeqNum,
		DigestClientMsg:            digest,
		DigestIndividualClientMsgs: individualDigests,
	}, nil
}

func PreprepareMsgSigToPB(msg core.PreprepareMsgSig) *PreprepareMsgSig {
	actualMsgs := make([]*ClientMsgSignature, 0, len(msg.ActualMsg))
	for _, actualMsg := range msg.ActualMsg {
		actualMsgs = append(actualMsgs, ClientMsgSigToPB(actualMsg))
	}
	return &PreprepareMsgSig{
		PreprepareMsgMini: PreprepareMiniToPB(msg.PreprepareMsgMini),
		Signature:         append([]byte(nil), msg.Signature...),
		ActualMsg:         actualMsgs,
	}
}

func PreprepareMsgSigFromPB(msg *PreprepareMsgSig) (core.PreprepareMsgSig, error) {
	if msg == nil {
		return core.PreprepareMsgSig{}, nil
	}
	mini, err := PreprepareMiniFromPB(msg.PreprepareMsgMini)
	if err != nil {
		return core.PreprepareMsgSig{}, err
	}
	actualMsgs := make([]core.ClientMsgSignature, 0, len(msg.ActualMsg))
	for _, actualMsg := range msg.ActualMsg {
		converted, err := ClientMsgSigFromPB(actualMsg)
		if err != nil {
			return core.PreprepareMsgSig{}, err
		}
		actualMsgs = append(actualMsgs, converted)
	}
	return core.PreprepareMsgSig{
		PreprepareMsgMini: mini,
		Signature:         append([]byte(nil), msg.Signature...),
		ActualMsg:         actualMsgs,
	}, nil
}

func PrepareMsgSigToPB(msg *core.PrepareMsgSig) *PrepareMsgSig {
	if msg == nil {
		return nil
	}
	return &PrepareMsgSig{
		PrepareMsg: PrepareToPB(msg.PrepareMsg),
		Signature:  append([]byte(nil), msg.Signature...),
	}
}

func PrepareMsgSigFromPB(msg *PrepareMsgSig) (*core.PrepareMsgSig, error) {
	if msg == nil {
		return nil, nil
	}
	prepareMsg, err := PrepareFromPB(msg.PrepareMsg)
	if err != nil {
		return nil, err
	}
	return &core.PrepareMsgSig{
		PrepareMsg: prepareMsg,
		Signature:  append([]byte(nil), msg.Signature...),
	}, nil
}

func CheckpointToPB(msg core.CheckpointMsg) *CheckpointMsg {
	return &CheckpointMsg{
		SeqNum: msg.SeqNum,
		Digest: digestToPB(msg.Digest),
		From:   int32(msg.From),
	}
}

func CheckpointFromPB(msg *CheckpointMsg) (core.CheckpointMsg, error) {
	if msg == nil {
		return core.CheckpointMsg{}, nil
	}
	digest, err := digestFromPB(msg.Digest)
	if err != nil {
		return core.CheckpointMsg{}, err
	}
	return core.CheckpointMsg{
		SeqNum: msg.SeqNum,
		Digest: digest,
		From:   int(msg.From),
	}, nil
}

func CheckpointMsgSigToPB(msg core.CheckpointMsgSig) *CheckpointMsgSig {
	return &CheckpointMsgSig{
		CheckpointMsg: CheckpointToPB(msg.CheckpointMsg),
		Signature:     append([]byte(nil), msg.Signature...),
	}
}

func CheckpointMsgSigFromPB(msg *CheckpointMsgSig) (core.CheckpointMsgSig, error) {
	if msg == nil {
		return core.CheckpointMsgSig{}, nil
	}
	checkpointMsg, err := CheckpointFromPB(msg.CheckpointMsg)
	if err != nil {
		return core.CheckpointMsgSig{}, err
	}
	return core.CheckpointMsgSig{
		CheckpointMsg: checkpointMsg,
		Signature:     append([]byte(nil), msg.Signature...),
	}, nil
}

func PreparedCertToPB(cert *core.PreparedCert) *PreparedCert {
	if cert == nil {
		return nil
	}
	// Only (from, signature) is sent; PreparedCertFromPB rebuilds view, seq and digest
	// from the pre-prepare. Sorted because the VC signature is over the marshaled
	// bytes and this runs again per peer in buildEnvelope, so map order would make
	// the sent bytes differ from the signed ones.
	froms := make([]int, 0, len(cert.PrepareLog))
	for from := range cert.PrepareLog {
		froms = append(froms, from)
	}
	sort.Ints(froms)
	prepares := make([]*CertPrepare, 0, len(froms))
	for _, from := range froms {
		prepares = append(prepares, &CertPrepare{
			From:      int32(from),
			Signature: append([]byte(nil), cert.PrepareLog[from].Signature...),
		})
	}
	return &PreparedCert{
		PreprepareMsg: PreprepareMsgSigToPB(cert.PreprepareMsg),
		Prepares:      prepares,
	}
}

func PreparedCertFromPB(cert *PreparedCert) (*core.PreparedCert, error) {
	if cert == nil {
		return nil, nil
	}
	preprepareMsg, err := PreprepareMsgSigFromPB(cert.PreprepareMsg)
	if err != nil {
		return nil, fmt.Errorf("preprepare message: %w", err)
	}
	mini := preprepareMsg.PreprepareMsgMini
	prepareLog := make(map[int]core.PrepareMsgSig, len(cert.Prepares))
	for _, prepare := range cert.Prepares {
		if prepare == nil {
			return nil, fmt.Errorf("nil prepare")
		}
		from := int(prepare.From)
		if _, dup := prepareLog[from]; dup {
			return nil, fmt.Errorf("duplicate prepare from node %d", from)
		}
		prepareLog[from] = core.PrepareMsgSig{
			PrepareMsg: core.PrepareMsg{
				View:   mini.View,
				SeqNum: mini.SeqNum,
				Digest: mini.DigestClientMsg,
				From:   from,
			},
			Signature: append([]byte(nil), prepare.Signature...),
		}
	}
	return &core.PreparedCert{
		PreprepareMsg: preprepareMsg,
		PrepareLog:    prepareLog,
	}, nil
}

func VoteCertToPB(cert core.VoteCert) *VoteCert {
	votes := make([]*CertPrepare, 0, len(cert.Votes))
	for _, v := range cert.Votes {
		votes = append(votes, &CertPrepare{From: int32(v.From), Signature: append([]byte(nil), v.Signature...)})
	}
	return &VoteCert{
		View:   ViewIDToPB(cert.View),
		SeqNum: cert.SeqNum,
		Digest: digestToPB(cert.Digest),
		Votes:  votes,
	}
}

func VoteCertFromPB(cert *VoteCert) (core.VoteCert, error) {
	if cert == nil {
		return core.VoteCert{}, fmt.Errorf("nil vote certificate")
	}
	view, err := ViewIDFromPB(cert.View)
	if err != nil {
		return core.VoteCert{}, err
	}
	digest, err := digestFromPB(cert.Digest)
	if err != nil {
		return core.VoteCert{}, err
	}
	seen := make(map[int]bool, len(cert.Votes))
	votes := make([]core.CertVote, 0, len(cert.Votes))
	for _, v := range cert.Votes {
		if v == nil {
			return core.VoteCert{}, fmt.Errorf("nil vote")
		}
		from := int(v.From)
		if seen[from] {
			return core.VoteCert{}, fmt.Errorf("two votes from node %d", from)
		}
		seen[from] = true
		votes = append(votes, core.CertVote{From: from, Signature: append([]byte(nil), v.Signature...)})
	}
	return core.VoteCert{View: view, SeqNum: cert.SeqNum, Digest: digest, Votes: votes}, nil
}

func ViewChangeToPB(msg core.ViewChangeMsg) *ViewChangeMsg {
	preparedCerts := make(map[int64]*PreparedCert, len(msg.PreparedCerts))
	for seqNum, cert := range msg.PreparedCerts {
		preparedCerts[seqNum] = PreparedCertToPB(cert)
	}
	checkpointProof := make([]*CheckpointMsgSig, 0, len(msg.CheckpointProof))
	for _, checkpoint := range msg.CheckpointProof {
		checkpointProof = append(checkpointProof, CheckpointMsgSigToPB(checkpoint))
	}

	return &ViewChangeMsg{
		ViewNumber:          ViewIDToPB(msg.ViewNumber),
		CheckpointSeqNumber: msg.CheckpointSeqNumber,
		From:                int32(msg.From),
		PreparedCerts:       preparedCerts,
		Action:              ActionToPB(msg.Action),
		CheckpointDigest:    digestToPB(msg.CheckpointDigest),
		CheckpointProof:     checkpointProof,
	}
}

func ViewChangeFromPB(msg *ViewChangeMsg) (core.ViewChangeMsg, error) {
	if msg == nil {
		return core.ViewChangeMsg{}, nil
	}
	view, err := ViewIDFromPB(msg.ViewNumber)
	if err != nil {
		return core.ViewChangeMsg{}, err
	}
	action, err := ActionFromPB(msg.Action)
	if err != nil {
		return core.ViewChangeMsg{}, err
	}
	checkpointDigest, err := digestFromPB(msg.CheckpointDigest)
	if err != nil {
		return core.ViewChangeMsg{}, fmt.Errorf("checkpoint digest: %w", err)
	}
	checkpointProof := make([]core.CheckpointMsgSig, 0, len(msg.CheckpointProof))
	for i, checkpoint := range msg.CheckpointProof {
		converted, err := CheckpointMsgSigFromPB(checkpoint)
		if err != nil {
			return core.ViewChangeMsg{}, fmt.Errorf("checkpoint proof at index %d: %w", i, err)
		}
		checkpointProof = append(checkpointProof, converted)
	}
	preparedCerts := make(map[int64]*core.PreparedCert, len(msg.PreparedCerts))
	for seqNum, cert := range msg.PreparedCerts {
		converted, err := PreparedCertFromPB(cert)
		if err != nil {
			return core.ViewChangeMsg{}, fmt.Errorf("prepared certificate at sequence %d: %w", seqNum, err)
		}
		preparedCerts[seqNum] = converted
	}

	return core.ViewChangeMsg{
		ViewNumber:          view,
		CheckpointSeqNumber: msg.CheckpointSeqNumber,
		CheckpointDigest:    checkpointDigest,
		CheckpointProof:     checkpointProof,
		From:                int(msg.From),
		PreparedCerts:       preparedCerts,
		Action:              action,
	}, nil
}

func ViewChangeMsgSigToPB(msg core.ViewChangeMsgSig) *ViewChangeMsgSig {
	return &ViewChangeMsgSig{
		ViewChangeMsg: ViewChangeToPB(msg.ViewChangeMsg),
		Signature:     append([]byte(nil), msg.Signature...),
	}
}

func ViewChangeMsgSigFromPB(msg *ViewChangeMsgSig) (core.ViewChangeMsgSig, error) {
	if msg == nil {
		return core.ViewChangeMsgSig{}, nil
	}
	viewChangeMsg, err := ViewChangeFromPB(msg.ViewChangeMsg)
	if err != nil {
		return core.ViewChangeMsgSig{}, err
	}
	return core.ViewChangeMsgSig{
		ViewChangeMsg: viewChangeMsg,
		Signature:     append([]byte(nil), msg.Signature...),
	}, nil
}

func NewViewToPB(msg core.NewViewMsg) *NewViewMsg {
	var preprepareLog []*PreprepareMsgSig
	if msg.PreprepareLog != nil {
		preprepareLog = make([]*PreprepareMsgSig, 0, len(msg.PreprepareLog))
		for _, preprepare := range msg.PreprepareLog {
			preprepareLog = append(preprepareLog, PreprepareMsgSigToPB(preprepare))
		}
	}

	var viewChangeRefs []*ViewChangeRef
	if msg.ViewChangeRefs != nil {
		viewChangeRefs = make([]*ViewChangeRef, 0, len(msg.ViewChangeRefs))
		for _, ref := range msg.ViewChangeRefs {
			viewChangeRefs = append(viewChangeRefs, &ViewChangeRef{From: int32(ref.From), Digest: digestToPB(ref.Digest)})
		}
	}

	return &NewViewMsg{
		PreprepareLog:  preprepareLog,
		ViewChangeRefs: viewChangeRefs,
		NewViewNumber:  ViewIDToPB(msg.NewViewNumber),
		Action:         ActionToPB(msg.Action),
		From:           int32(msg.From),
		Throughput:     msg.Throughput,
		ElectionCert:   electionCertToPB(msg.ElectionCert),
	}
}

func electionCertToPB(cert []core.GrantVoteMsgSig) []*GrantVoteMsgSig {
	if cert == nil {
		return nil
	}
	out := make([]*GrantVoteMsgSig, 0, len(cert))
	for _, g := range cert {
		out = append(out, GrantVoteMsgSigToPB(g))
	}
	return out
}

func electionCertFromPB(cert []*GrantVoteMsgSig) ([]core.GrantVoteMsgSig, error) {
	if cert == nil {
		return nil, nil
	}
	out := make([]core.GrantVoteMsgSig, 0, len(cert))
	for i, g := range cert {
		if g == nil {
			return nil, fmt.Errorf("election cert grant at index %d is nil", i)
		}
		converted, err := GrantVoteMsgSigFromPB(g)
		if err != nil {
			return nil, fmt.Errorf("election cert grant at index %d: %w", i, err)
		}
		out = append(out, converted)
	}
	return out, nil
}

func NewViewFromPB(msg *NewViewMsg) (core.NewViewMsg, error) {
	if msg == nil {
		return core.NewViewMsg{}, nil
	}
	view, err := ViewIDFromPB(msg.NewViewNumber)
	if err != nil {
		return core.NewViewMsg{}, err
	}
	action, err := ActionFromPB(msg.Action)
	if err != nil {
		return core.NewViewMsg{}, fmt.Errorf("action: %w", err)
	}

	var preprepareLog []core.PreprepareMsgSig
	if msg.PreprepareLog != nil {
		preprepareLog = make([]core.PreprepareMsgSig, 0, len(msg.PreprepareLog))
		for i, preprepare := range msg.PreprepareLog {
			converted, err := PreprepareMsgSigFromPB(preprepare)
			if err != nil {
				return core.NewViewMsg{}, fmt.Errorf("preprepare log at index %d: %w", i, err)
			}
			preprepareLog = append(preprepareLog, converted)
		}
	}

	var viewChangeRefs []core.ViewChangeRef
	if msg.ViewChangeRefs != nil {
		viewChangeRefs = make([]core.ViewChangeRef, 0, len(msg.ViewChangeRefs))
		for i, ref := range msg.ViewChangeRefs {
			if ref == nil {
				return core.NewViewMsg{}, fmt.Errorf("view-change ref at index %d is nil", i)
			}
			digest, err := digestFromPB(ref.Digest)
			if err != nil {
				return core.NewViewMsg{}, fmt.Errorf("view-change ref at index %d: %w", i, err)
			}
			viewChangeRefs = append(viewChangeRefs, core.ViewChangeRef{From: int(ref.From), Digest: digest})
		}
	}

	cert, err := electionCertFromPB(msg.ElectionCert)
	if err != nil {
		return core.NewViewMsg{}, err
	}

	return core.NewViewMsg{
		PreprepareLog:  preprepareLog,
		ViewChangeRefs: viewChangeRefs,
		NewViewNumber:  view,
		Action:         action,
		Throughput:     msg.Throughput,
		From:           int(msg.From),
		ElectionCert:   cert,
	}, nil
}

func NewViewMsgSigToPB(msg core.NewViewMsgSig) *NewViewMsgSig {
	return &NewViewMsgSig{
		NewViewMsg: NewViewToPB(msg.NewViewMsg),
		Signature:  append([]byte(nil), msg.Signature...),
	}
}

func NewViewMsgSigFromPB(msg *NewViewMsgSig) (core.NewViewMsgSig, error) {
	if msg == nil {
		return core.NewViewMsgSig{}, nil
	}
	newViewMsg, err := NewViewFromPB(msg.NewViewMsg)
	if err != nil {
		return core.NewViewMsgSig{}, err
	}
	return core.NewViewMsgSig{
		NewViewMsg: newViewMsg,
		Signature:  append([]byte(nil), msg.Signature...),
	}, nil
}

func RequestVoteToPB(msg core.RequestVoteMsg) *RequestVoteMsg {
	return &RequestVoteMsg{
		From:       int32(msg.From),
		ViewNumber: ViewIDToPB(msg.ViewNumber),
		Seed:       append([]byte(nil), msg.Seed...),
		DelaySteps: msg.DelaySteps,
		Y:          append([]byte(nil), msg.Y...),
		VdfProof:   append([]byte(nil), msg.VDFProof...),
		VrfProof:   append([]byte(nil), msg.VRFProof...),
	}
}

func RequestVoteFromPB(msg *RequestVoteMsg) (core.RequestVoteMsg, error) {
	if msg == nil {
		return core.RequestVoteMsg{}, nil
	}
	view, err := ViewIDFromPB(msg.ViewNumber)
	if err != nil {
		return core.RequestVoteMsg{}, err
	}

	return core.RequestVoteMsg{
		From:       int(msg.From),
		ViewNumber: view,
		Seed:       append([]byte(nil), msg.Seed...),
		DelaySteps: msg.DelaySteps,
		Y:          append([]byte(nil), msg.Y...),
		VDFProof:   append([]byte(nil), msg.VdfProof...),
		VRFProof:   append([]byte(nil), msg.VrfProof...),
	}, nil
}

func RequestVoteMsgSigToPB(msg core.RequestVoteMsgSig) *RequestVoteMsgSig {
	return &RequestVoteMsgSig{
		RequestVoteMsg: RequestVoteToPB(msg.RequestVoteMsg),
		Signature:      append([]byte(nil), msg.Signature...),
	}
}

func RequestVoteMsgSigFromPB(msg *RequestVoteMsgSig) (core.RequestVoteMsgSig, error) {
	if msg == nil {
		return core.RequestVoteMsgSig{}, nil
	}

	requestVoteMsg, err := RequestVoteFromPB(msg.RequestVoteMsg)
	if err != nil {
		return core.RequestVoteMsgSig{}, err
	}

	return core.RequestVoteMsgSig{
		RequestVoteMsg: requestVoteMsg,
		Signature:      append([]byte(nil), msg.Signature...),
	}, nil
}

func GrantVoteToPB(msg core.GrantVoteMsg) *GrantVoteMsg {
	return &GrantVoteMsg{
		From:       int32(msg.From),
		ViewNumber: ViewIDToPB(msg.ViewNumber),
		Candidate:  int32(msg.Candidate),
	}
}

func GrantVoteFromPB(msg *GrantVoteMsg) (core.GrantVoteMsg, error) {
	if msg == nil {
		return core.GrantVoteMsg{}, nil
	}
	view, err := ViewIDFromPB(msg.ViewNumber)
	if err != nil {
		return core.GrantVoteMsg{}, err
	}

	return core.GrantVoteMsg{
		From:       int(msg.From),
		ViewNumber: view,
		Candidate:  int(msg.Candidate),
	}, nil
}

func GrantVoteMsgSigToPB(msg core.GrantVoteMsgSig) *GrantVoteMsgSig {
	return &GrantVoteMsgSig{
		GrantVoteMsg: GrantVoteToPB(msg.GrantVoteMsg),
		Signature:    append([]byte(nil), msg.Signature...),
	}
}

func GrantVoteMsgSigFromPB(msg *GrantVoteMsgSig) (core.GrantVoteMsgSig, error) {
	if msg == nil {
		return core.GrantVoteMsgSig{}, nil
	}

	grantVoteMsg, err := GrantVoteFromPB(msg.GrantVoteMsg)
	if err != nil {
		return core.GrantVoteMsgSig{}, err
	}

	return core.GrantVoteMsgSig{
		GrantVoteMsg: grantVoteMsg,
		Signature:    append([]byte(nil), msg.Signature...),
	}, nil
}

func ViewChangeFetchToPB(msg core.ViewChangeFetchMsg) *ViewChangeFetchMsg {
	wanted := make([]int32, 0, len(msg.Wanted))
	for _, from := range msg.Wanted {
		wanted = append(wanted, int32(from))
	}
	return &ViewChangeFetchMsg{
		ViewNumber: ViewIDToPB(msg.ViewNumber),
		From:       int32(msg.From),
		Wanted:     wanted,
	}
}

func ViewChangeFetchFromPB(msg *ViewChangeFetchMsg) (core.ViewChangeFetchMsg, error) {
	if msg == nil {
		return core.ViewChangeFetchMsg{}, fmt.Errorf("missing view-change fetch")
	}
	view, err := ViewIDFromPB(msg.ViewNumber)
	if err != nil {
		return core.ViewChangeFetchMsg{}, err
	}
	wanted := make([]int, 0, len(msg.Wanted))
	for _, from := range msg.Wanted {
		wanted = append(wanted, int(from))
	}
	return core.ViewChangeFetchMsg{ViewNumber: view, From: int(msg.From), Wanted: wanted}, nil
}

func CheckpointFetchToPB(msg core.CheckpointFetchMsg) *CheckpointFetchMsg {
	return &CheckpointFetchMsg{
		SeqNum: msg.SeqNum,
		Digest: digestToPB(msg.Digest),
		From:   int32(msg.From),
	}
}

func CheckpointFetchFromPB(msg *CheckpointFetchMsg) (core.CheckpointFetchMsg, error) {
	if msg == nil {
		return core.CheckpointFetchMsg{}, fmt.Errorf("missing checkpoint fetch")
	}
	digest, err := digestFromPB(msg.Digest)
	if err != nil {
		return core.CheckpointFetchMsg{}, err
	}
	return core.CheckpointFetchMsg{SeqNum: msg.SeqNum, Digest: digest, From: int(msg.From)}, nil
}

func CheckpointStateToPB(msg core.CheckpointStateMsg) *CheckpointStateMsg {
	return &CheckpointStateMsg{
		SeqNum: msg.SeqNum,
		Digest: digestToPB(msg.Digest),
		From:   int32(msg.From),
		State:  msg.State,
	}
}

func CheckpointStateFromPB(msg *CheckpointStateMsg) (core.CheckpointStateMsg, error) {
	if msg == nil {
		return core.CheckpointStateMsg{}, fmt.Errorf("missing checkpoint state")
	}
	digest, err := digestFromPB(msg.Digest)
	if err != nil {
		return core.CheckpointStateMsg{}, err
	}
	return core.CheckpointStateMsg{SeqNum: msg.SeqNum, Digest: digest, From: int(msg.From), State: msg.State}, nil
}
