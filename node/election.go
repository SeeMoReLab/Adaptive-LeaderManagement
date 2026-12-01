package node

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/transportpb"
	"github.com/michael112233/pbft/vr"
)

// VDF Not used anymore.
type electionVDFResult struct {
	view       core.ViewID
	seed       []byte
	delaySteps uint64
	vrfProof   []byte
	beta       []byte
	y          []byte
	vdfProof   []byte
	elapsed    time.Duration // VDF evaluation time, proof included
	err        error
}

type ElectionManager struct {
	votedFor           map[core.ViewID]int
	reqVoteBuffer      map[core.ViewID][]core.RequestVoteMsg
	electionVDFWorkers sync.WaitGroup
	collectVotes       map[core.ViewID]map[int]struct{}

	tickets    map[core.ViewID]map[int]rvTicket             // verified tickets by sender
	windowOpen map[core.ViewID]time.Time                    // this node's 2f+1 for the view
	grantSigs  map[core.ViewID]map[int]core.GrantVoteMsgSig // signed grants naming this node
}

func NewElectionManager() *ElectionManager {
	return &ElectionManager{
		votedFor:      make(map[core.ViewID]int),
		reqVoteBuffer: make(map[core.ViewID][]core.RequestVoteMsg),
		collectVotes:  make(map[core.ViewID]map[int]struct{}),
		tickets:       make(map[core.ViewID]map[int]rvTicket),
		windowOpen:    make(map[core.ViewID]time.Time),
		grantSigs:     make(map[core.ViewID]map[int]core.GrantVoteMsgSig),
	}
}

func (em *ElectionManager) pruneBelow(forView core.ViewID) {
	for view := range em.votedFor {
		if view.LessThan(forView) {
			delete(em.votedFor, view)
		}
	}
	for view := range em.collectVotes {
		if view.LessThan(forView) {
			delete(em.collectVotes, view)
		}
	}
	for view := range em.reqVoteBuffer {
		if view.LessThan(forView) {
			delete(em.reqVoteBuffer, view)
		}
	}
	for view := range em.tickets {
		if view.LessThan(forView) {
			delete(em.tickets, view)
		}
	}
	for view := range em.windowOpen {
		if view.LessThan(forView) {
			delete(em.windowOpen, view)
		}
	}
	for view := range em.grantSigs {
		if view.LessThan(forView) {
			delete(em.grantSigs, view)
		}
	}
}

// vdf election not used anymmore, rv_rank is used instead(ALGORAND style)
func (n *Node) ElectionLogic(forView, view core.ViewID, currAction core.Action, path string) {
	n.log.Info("In select round robin from path %s for view (%d,%d)", path, forView.Generation, forView.Counter)
	if votedFor, alreadyVoted := n.electionManager.votedFor[forView]; alreadyVoted {

		n.log.Warn("Its fine that already voted for but reordering happend before 2f+1 threshold we voted for view (%d,%d)", forView.Generation, forView.Counter)
		n.log.Info("ELECTION START view=(%d,%d) skipped=already_voted voted_for=%d", forView.Generation, forView.Counter, votedFor)
		return
	}

	if n.electionManager.reqVoteBuffer[forView] != nil {
		n.log.Info("Processing buffered request vote messages for view (%d,%d)", forView.Generation, forView.Counter)
		reqVote := n.electionManager.reqVoteBuffer[forView][0]
		n.electionManager.reqVoteBuffer[forView] = n.electionManager.reqVoteBuffer[forView][1:]
		success := n.HandleRequestVoteMsg(reqVote, nil, "local buffered")
		if !success {
			n.log.Error("Failed to process buffered request vote message for view (%d,%d)", forView.Generation, forView.Counter)
		} else {
			return
		}

	}

	seed := []byte(fmt.Sprintf("view-%d-%d", forView.Generation, forView.Counter))

	privateVRFKey := n.encryptionKeyStore.GetPrivateVRFKey()
	vrfProof, beta, err := vr.CreateProofAndBeta(privateVRFKey, seed)
	if err != nil {
		n.log.Error("Error creating proof and beta for view (%d,%d): %v", forView.Generation, forView.Counter, err)
		return
	}

	randNumber, err := vr.NumberFromBeta(beta, n.MinVDFDelay(), n.MaxVDFDelay())
	if err != nil {
		n.log.Error("Failed to generate VDF delay for view (%d,%d): %v", forView.Generation, forView.Counter, err)
		return
	}

	delaySteps := uint64(randNumber)
	modulus := n.encryptionKeyStore.GetVDFModulus()

	n.log.Info("ELECTION START view=(%d,%d) steps=%d", forView.Generation, forView.Counter, delaySteps)

	n.electionManager.electionVDFWorkers.Add(1)

	go n.evalElectionVDF(forView, seed, delaySteps, modulus, vrfProof, beta)
}

// NOT USED ANYMORE
func (n *Node) evalElectionVDF(
	view core.ViewID,
	seed []byte,
	delaySteps uint64,
	modulus *big.Int,
	vrfProof []byte,
	beta []byte,
) {
	defer n.electionManager.electionVDFWorkers.Done()
	timeStart := time.Now()
	y, vdfProof, err := vr.EvalVDF(seed, modulus, delaySteps)
	timeElapsed := time.Since(timeStart)
	n.log.Debug("VDF evaluation for view (%d,%d) completed in %s", view.Generation, view.Counter, timeElapsed)
	result := electionVDFResult{
		view:       view,
		seed:       append([]byte(nil), seed...),
		delaySteps: delaySteps,
		vrfProof:   append([]byte(nil), vrfProof...),
		beta:       append([]byte(nil), beta...),
		y:          y,
		vdfProof:   vdfProof,
		elapsed:    timeElapsed,
		err:        err,
	}

	select {
	case n.electionVDFResultCh <- result:
	case <-n.eventLoopStopCh:
	}
}

// Not used anymore
func electionCandidateForView(view core.ViewID, nodeNum int, excluded map[int]bool) int {
	sum := sha256.Sum256([]byte(fmt.Sprintf("view-%d-%d", view.Generation, view.Counter)))
	h := binary.BigEndian.Uint64(sum[:8])

	candidates := make([]int, 0, nodeNum)
	for id := 1; id <= nodeNum; id++ {
		if !excluded[id] {
			candidates = append(candidates, id)
		}
	}
	if len(candidates) == 0 { // every node excluded: fall back to the full range
		return int(h%uint64(nodeNum)) + 1
	}
	return candidates[h%uint64(len(candidates))]
}

// Not used anymore
func electionExcludedForGeneration(cfg *config.Config, gen uint64) map[int]bool {
	if !cfg.ScenarioMode {
		return cfg.NodesDead
	}
	if scenarioForGeneration(gen, cfg.ScenariosEnum, cfg.ScenarioGenerations) == core.ScenarioNetworkDelayFCrash {
		return cfg.NodesDead
	}
	return nil
}

// not used anymore
func standsAsCandidate(cfg *config.Config, view core.ViewID, nodeID int) bool {
	if !cfg.ElectionSingleCandidateEnabled() {
		return true
	}
	excluded := electionExcludedForGeneration(cfg, view.Generation)
	return electionCandidateForView(view, int(cfg.NodeNum), excluded) == nodeID
}

// not used anymore
func (n *Node) logElectionVDF(result electionVDFResult, outcome string) {
	n.log.Info("ELECTION VDF view=(%d,%d) steps=%d vdf_ms=%.1f outcome=%s",
		result.view.Generation, result.view.Counter, result.delaySteps,
		float64(result.elapsed.Microseconds())/1000, outcome)
}

// not used anymore
func (n *Node) handleElectionVDFResult(result electionVDFResult) {
	if result.err != nil {
		n.log.Error("VDF evaluation failed for view (%d,%d): %v", result.view.Generation, result.view.Counter, result.err)
		n.logElectionVDF(result, "error")
		return
	}
	view := n.GetViewID()
	forView := n.GetForViewID()
	if result.view.LessThanOrEqual(view) {
		n.log.Debug("Already in view (%d,%d), ignoring completed VDF for election", result.view.Generation, result.view.Counter)
		n.logElectionVDF(result, "stale")
		return
		// defensive check because if moved to new view would have already voted
		// or received new view
	}
	if forView.NotEqual(result.view) {
		n.assert(result.view.LessThan(forView), "VDF result view (%d,%d) should be less than current forView (%d,%d)", result.view.Generation, result.view.Counter, forView.Generation, forView.Counter)
		n.log.Debug("Ignoring completed VDF for stale view (%d,%d); current pending view is (%d,%d)", result.view.Generation, result.view.Counter, forView.Generation, forView.Counter)
		n.logElectionVDF(result, "stale")
		return
	}

	if _, alreadyVoted := n.electionManager.votedFor[result.view]; alreadyVoted {
		n.log.Debug("Already voted for view %d, ignoring completed VDF", result.view)
		n.logElectionVDF(result, "already_voted")
		return
	}
	if !standsAsCandidate(n.cfg, result.view, n.GetNodeID()) { // avoiding split vote
		n.logElectionVDF(result, "not_candidate")
		return
	}
	n.logElectionVDF(result, "selfvote")
	n.electionManager.votedFor[result.view] = n.GetNodeID()
	n.electionManager.collectVotes[result.view] = make(map[int]struct{})
	n.electionManager.collectVotes[result.view][n.GetNodeID()] = struct{}{}
	n.startNewViewTimer()

	n.asyncBroadcastRequestVote(result)
}

func (n *Node) HandleRequestVoteMsg(reqVote core.RequestVoteMsg, signature []byte, path string) bool {
	if n.cfg.ElectionRVRank() {
		return n.rvHandleRequestVote(reqVote)
	}
	view := n.GetViewID()
	forView := n.GetForViewID()
	if reqVote.ViewNumber.LessThanOrEqual(view) || reqVote.ViewNumber.LessThan(forView) {
		return false
	}

	if reqVote.ViewNumber.GreaterThan(forView) {
		// either i didnt collected f+1 vc so far or my timer hasnt expired
		n.log.Error("Received request vote for view (%d,%d) which is higher than my for view (%d,%d), buffering and path is %s", reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, forView.Generation, forView.Counter, path)
		n.electionManager.reqVoteBuffer[reqVote.ViewNumber] = append(n.electionManager.reqVoteBuffer[reqVote.ViewNumber], reqVote)
		return false
	}

	if votedFor, voted := n.electionManager.votedFor[reqVote.ViewNumber]; voted {
		n.log.Debug("Already voted for view (%d,%d), ignoring request vote from node %d and path is %s", reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, reqVote.From, path)
		n.log.Info("ELECTION REJECT view=(%d,%d) from=%d reason=already_voted voted_for=%d", reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, reqVote.From, votedFor)
		return false
	}
	// can buffer hereif 2f+1 vc not complete and replay buffer from 2f+1 part but req vote is self contain so can grant before too
	verified := n.VerifyVRFVDF(reqVote)
	if !verified {
		n.log.Error("Failed to verify request vote message from node %d for view (%d,%d) and path is %s", reqVote.From, reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, path)
		return false
	}
	// grant vote
	n.log.Info("ELECTION GRANT view=(%d,%d) to=%d steps=%d path=%s", reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, reqVote.From, reqVote.DelaySteps, path)
	n.electionManager.votedFor[reqVote.ViewNumber] = reqVote.From

	go n.asyncGrantVote(reqVote.ViewNumber, reqVote.From)
	n.startNewViewTimer() // start timer once grant vote or candidate
	return true

}

func (n *Node) VerifyVRFVDF(reqVote core.RequestVoteMsg) bool {

	publicVRFKey, exists := n.encryptionKeyStore.GetPublicVRFKey(reqVote.From)
	if !exists {
		n.log.Error("Public VRF key for node %d not found", reqVote.From)
		return false
	}

	verifiedBeta, err := vr.VerifyProof(publicVRFKey, reqVote.Seed, reqVote.VRFProof)
	if err != nil {
		n.log.Error("Error verifying VRF proof from node %d: %v", reqVote.From, err)
		return false
	}

	randNumber, err := vr.NumberFromBeta(verifiedBeta, n.MinVDFDelay(), n.MaxVDFDelay())
	if err != nil {
		n.log.Error("Failed to generate VDF delay from beta for node %d: %v", reqVote.From, err)
		return false
	}
	delaySteps := uint64(randNumber)
	if delaySteps != reqVote.DelaySteps {
		n.log.Error("Delay steps mismatch for node %d: expected %d, got %d", reqVote.From, delaySteps, reqVote.DelaySteps)
		return false
	}

	modulus := n.encryptionKeyStore.GetVDFModulus()
	valid, err := vr.ValidateVDF(reqVote.Seed, reqVote.Y, reqVote.VDFProof, modulus, reqVote.DelaySteps)
	if err != nil {
		n.log.Error("Error validating VDF proof from node %d: %v", reqVote.From, err)
		return false
	}
	if !valid {
		n.log.Error("Invalid VDF proof from node %d", reqVote.From)
		return false
	}

	return true
}

// signGrant signs this node's vote for candidate in view.
func (n *Node) signGrant(view core.ViewID, candidate int) (core.GrantVoteMsgSig, error) {
	msg := core.GrantVoteMsg{
		ViewNumber: view,
		From:       n.GetNodeID(),
		Candidate:  candidate,
	}
	payloadBytes, err := marshalDeterministic(transportpb.GrantVoteToPB(msg))
	if err != nil {
		return core.GrantVoteMsgSig{}, err
	}
	return core.GrantVoteMsgSig{
		GrantVoteMsg: msg,
		Signature:    crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey()),
	}, nil
}

func (n *Node) asyncGrantVote(view core.ViewID, toNode int) {
	grant, err := n.signGrant(view, toNode)
	if err != nil {
		n.log.Error("Failed to marshal GrantVote message for view (%d,%d): %v", view.Generation, view.Counter, err)
		return
	}

	toIP, exists := config.NodeAddr[toNode]
	if !exists || toIP == "" {
		n.log.Error("Address for GrantVote target node %d not found", toNode)
		return
	}

	n.messageHub.Send(core.MsgGrantVoteMessage, toIP, grant.GrantVoteMsg, grant.Signature)
}

func (n *Node) asyncBroadcastRequestVote(vdfResult electionVDFResult) {
	n.broadcastRequestVote(core.RequestVoteMsg{
		From:       n.GetNodeID(),
		ViewNumber: vdfResult.view,
		Seed:       append([]byte(nil), vdfResult.seed...),
		DelaySteps: vdfResult.delaySteps,
		Y:          append([]byte(nil), vdfResult.y...),
		VDFProof:   append([]byte(nil), vdfResult.vdfProof...),
		VRFProof:   append([]byte(nil), vdfResult.vrfProof...),
	})
}

// broadcastRequestVote signs reqVote and sends it to every other node.
func (n *Node) broadcastRequestVote(reqVote core.RequestVoteMsg) {
	pbMsg := transportpb.RequestVoteToPB(reqVote)
	payloadBytes, err := marshalDeterministic(pbMsg)
	if err != nil {
		n.log.Error("Failed to marshal RequestVote message for view (%d,%d): %v", reqVote.ViewNumber.Generation, reqVote.ViewNumber.Counter, err)
		return
	}

	signature := crypto.SignMessageEd25519(
		payloadBytes,
		n.encryptionKeyStore.GetPrivateKey(),
	)

	for nodeID, nodeIP := range config.NodeAddr {
		if nodeID == n.GetNodeID() {
			continue
		}
		if nodeIP == "" {
			n.log.Error("Address for RequestVote target node %d not found", nodeID)
			continue
		}

		go n.messageHub.Send(core.MsgRequestVoteMessage, nodeIP, reqVote, signature)
	}
}

func (n *Node) HandleGrantVoteMsg(grantVote core.GrantVoteMsg, signature []byte) {
	if n.cfg.ElectionRVRank() {
		n.rvHandleGrant(grantVote, signature)
		return
	}
	forView := n.GetForViewID()
	view := n.GetViewID()
	if grantVote.ViewNumber.NotEqual(forView) {
		n.log.Debug("Ignoring GrantVote for view (%d,%d); current pending view is (%d,%d)", grantVote.ViewNumber.Generation, grantVote.ViewNumber.Counter, forView.Generation, forView.Counter)
		return
	}
	if n.electionManager.votedFor[grantVote.ViewNumber] != n.GetNodeID() {
		n.log.Debug("Ignoring GrantVote for view (%d,%d); this node did not vote for itself", grantVote.ViewNumber.Generation, grantVote.ViewNumber.Counter)
		return
	}

	if _, exists := n.electionManager.collectVotes[grantVote.ViewNumber]; !exists {
		n.electionManager.collectVotes[grantVote.ViewNumber] = make(map[int]struct{})
	}
	n.electionManager.collectVotes[grantVote.ViewNumber][grantVote.From] = struct{}{}

	if len(n.electionManager.collectVotes[grantVote.ViewNumber]) == n.QuorumSize() {
		n.assert(view.LessThan(forView), "View should be less than forView when entering new view")
		n.log.Info("ELECTION WON view=(%d,%d) votes=%d", grantVote.ViewNumber.Generation, grantVote.ViewNumber.Counter, n.QuorumSize())
		n.newview()
	}
}
