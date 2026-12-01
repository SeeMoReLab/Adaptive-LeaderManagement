package node

import (
	"context"
	"fmt"
	"time"

	"github.com/michael112233/pbft/core"
)

// ReceiveLearningAgentDecision queues a learning-agent decision for serialized
// processing by the node event loop. The oracle's
// decisions come from oracle_actions instead and use queueDecision directly.
func (n *Node) ReceiveLearningAgentDecision(ctx context.Context, decision core.LearningAgentDecision) error {
	if n.cfg != nil && !n.cfg.LearningAgentActionAllowed(decision.NextProtocol) {
		n.log.Warn("Learning-agent decision for generation %d picks %s, not in learning_agent_actions %v; dropped",
			decision.Generation, core.ActiontoString(decision.NextProtocol), n.cfg.LearningAgentActionNames())
		return fmt.Errorf("action %s is not in learning_agent_actions", core.ActiontoString(decision.NextProtocol))
	}
	return n.queueDecision(ctx, decision)
}

// queueDecision hands a decision (agent or oracle) to the event loop.
func (n *Node) queueDecision(ctx context.Context, decision core.LearningAgentDecision) error {
	select {
	case n.learningAgentDecisionCh <- decision:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.eventLoopStopCh:
		return errEventLoopStopped
	}
}

func (n *Node) ReceiveVerifiedClientRequestCh(req core.ClientMsgSignature) {
	select {
	case n.receiveVerifiedClientRequestCh <- req:
	case <-n.eventLoopStopCh:
	}
}

// startEventLoop starts the node's event loop once.
func (n *Node) startEventLoop() {
	if !n.eventLoopStarted.CompareAndSwap(false, true) {
		return
	}

	go n.run()
}

// run serializes the node's event sources until the node is stopped.
func (n *Node) run() {
	defer close(n.eventLoopDoneCh)
	defer n.stopViewTimers()
	defer n.stopViewChangeFetchTimer()
	defer n.stopCheckpointFetchTimer()
	defer n.stopPerfTimer()
	defer n.stopEpochTimer()
	defer n.stopAggregateGraceTimer()
	defer n.stopCoordTimer()
	defer n.stopProposalGateTimer()

	for {
		clientRequestCh := n.receiveVerifiedClientRequestCh
		if n.pendingRequests.Full() {

			clientRequestCh = nil
			if n.queueFullSince.IsZero() { // llogging
				n.queueFullSince = time.Now()

			}
		} else if !n.queueFullSince.IsZero() { // logging

			n.queueFullSince = time.Time{}
		}
		if n.droppedRequests > 0 && time.Since(n.lastDroppedAt) > 100*time.Millisecond {

			n.droppedRequests = 0
		}

		select {
		case req := <-clientRequestCh:
			if n.viewChangeRunning || n.leaderId != n.GetNodeID() {
				// n.log.Info("Node %d is not the leader or view change is running, ignoring client request", n.GetNodeID())
				now := time.Now()
				if n.droppedRequests == 0 {
					n.firstDroppedAt = now

				}
				n.droppedRequests++
				n.lastDroppedAt = now
				continue
			}
			if !n.leaderSince.IsZero() {
				view := n.GetViewID()
				n.log.Info("STALL: first client request as leader of view (%d,%d) reached the event loop %v after becoming leader", view.Generation, view.Counter, time.Since(n.leaderSince))
				n.leaderSince = time.Time{}
			}
			// retry of a request already queued, proposed or executed
			if !n.intake.admit(req.Data) {
				continue
			}
			// cheap check to ignore client req
			if !n.pendingRequests.Enqueue(req) {

				n.intake.unqueue(req.Data) // lost here, so its retry must be admitted
			}
			// cheap check to see leader befor propose
			if n.pendingRequests.Len() >= n.batchLogic.maxBatchSize {

				n.tryPropose(true)
			}
		case consensusMsg := <-n.consensusMsgChan:

			switch consensusMsg.MsgType {
			case core.MsgPreprepareMessage:
				n.handlePrePrepare(consensusMsg.Msg.(core.PreprepareMsg), consensusMsg.Signature, consensusMsg.RecvAt)
			case core.MsgPrepareMessage:
				n.HandlePrepare(consensusMsg.Msg.(core.PrepareMsg), consensusMsg.Signature)
			case core.MsgCommitMessage:
				n.HandleCommit(consensusMsg.Msg.(core.CommitMsg), consensusMsg.Signature)
			case core.MsgPrepareCertMessage:
				n.HandlePrepareCert(consensusMsg.Msg.(core.VoteCert))
			case core.MsgCommitCertMessage:
				n.HandleCommitCert(consensusMsg.Msg.(core.VoteCert))
			default:
				n.log.Error("Unknown consensus message type: %v", consensusMsg.MsgType)
			}
		case viewChangeMsg := <-n.viewChangeMsgChan:
			switch viewChangeMsg.MsgType {
			case core.MsgViewChangeFetchMessage:
				n.handleViewChangeFetch(viewChangeMsg.Msg.(core.ViewChangeFetchMsg))
			default:
				n.HandleViewChangeRoundRobin(viewChangeMsg.Msg.(core.ViewChangeMsg), viewChangeMsg.Signature, viewChangeMsg.Digest)
			}
		case checkpointMsg := <-n.checkpointMsgChan:
			switch checkpointMsg.MsgType {
			case core.MsgCheckpointFetchMessage:
				n.handleCheckpointFetch(checkpointMsg.Msg.(core.CheckpointFetchMsg))
			case core.MsgCheckpointStateMessage:
				n.handleCheckpointState(checkpointMsg.Msg.(core.CheckpointStateMsg), checkpointMsg.StateDigest)
			default:
				n.HandleCheckpoint(checkpointMsg.Msg.(core.CheckpointMsg), checkpointMsg.Signature)
			}
		case lc := <-n.localCheckpointCh:
			n.HandleLocalCheckpoint(lc.seq, lc.state, lc.digest)
		case newViewMsg := <-n.newViewMsgChan:
			n.HandleNewView(newViewMsg.Msg.(core.NewViewMsg), newViewMsg.Signature)
		case result := <-n.electionVDFResultCh:
			n.handleElectionVDFResult(result)
		case <-n.leaderProgressTimerCh:
			n.handleLeaderProgressTimeout()
		case <-n.newViewTimerCh:
			n.handleNewViewTimeout()
		case <-n.vcFetchTimerCh:
			n.handleViewChangeFetchTimeout()
		case <-n.electionWindowTimerCh:
			n.handleElectionWindowTimeout()
		case <-n.ckptFetchTimerCh:
			n.handleCheckpointFetchTimeout()
		case <-n.perfTimerCh:
			n.handlePerfTimerTimeout()
		case <-n.epochTimerCh:
			n.handleEpochTimerTimeout()
		case <-n.aggregateGraceTimerCh:
			n.handleAggregateGraceTimeout()
		case <-n.coordTimerCh:
			n.coordTimerCh = nil
			n.coordPlane.HandleTimeout()
		case <-n.proposalGateTimerCh:
			n.handleProposalGateTimeout()
		case cmd := <-n.throttleGateCh:
			n.handleThrottleGateCmd(cmd)
		case s := <-n.rttSampleCh:
			n.rttVec.add(s)
		case electionMsg := <-n.electionMsgChan:
			switch electionMsg.MsgType {
			case core.MsgRequestVoteMessage:
				msg := electionMsg.Msg.(core.RequestVoteMsg)
				n.HandleRequestVoteMsg(msg, electionMsg.Signature, "event-loop")
			case core.MsgGrantVoteMessage:
				msg := electionMsg.Msg.(core.GrantVoteMsg)
				n.HandleGrantVoteMsg(msg, electionMsg.Signature)
			default:
				n.log.Error("Unknown election message type: %v", electionMsg.MsgType)
			}
		case epochMsg := <-n.epochMsgChan:
			switch epochMsg.MsgType {
			case core.MsgEpochDataMessage:
				n.HandleEpochDataMsg(epochMsg.Msg.(core.EpochDataMsg), epochMsg.Signature)
			case core.MsgCoordProposeMessage:
				n.coordPlane.HandlePropose(epochMsg.Msg.(core.CoordProposeMsg))
			case core.MsgCoordPrepareMessage, core.MsgCoordCommitMessage:
				n.coordPlane.HandleVote(epochMsg.Msg.(core.CoordVoteMsg), epochMsg.Signature)
			case core.MsgCoordViewChangeMessage:
				n.coordPlane.HandleViewChange(core.CoordViewChangeSig{ViewChange: epochMsg.Msg.(core.CoordViewChangeMsg), Signature: epochMsg.Signature})
			case core.MsgCoordCertMessage:
				n.coordPlane.HandleCert(epochMsg.Msg.(core.CoordCertMsg))
			default:
				n.log.Error("Unknown epoch message type: %v", epochMsg.MsgType)
			}
		case decision := <-n.learningAgentDecisionCh:
			n.handleLearningAgentDecision(decision)
		case <-n.clientEventMsgChan:
			if n.GetNodeID() == n.GetLeaderId() && !n.viewChangeRunning {
				// n.log.Debug("Activated leader stall for view %d", n.GetView())
				time.Sleep(120 * time.Millisecond)
				// n.SetStall(true)
			}

		case <-n.eventLoopStopCh:
			return
		}
	}
}

func (n *Node) stopEventLoop() {
	if !n.eventLoopStarted.Load() {
		return
	}

	n.eventLoopStopOnce.Do(func() {
		close(n.eventLoopStopCh)
	})

	<-n.eventLoopDoneCh
	if n.electionManager != nil {
		n.electionManager.electionVDFWorkers.Wait()
	}
}
