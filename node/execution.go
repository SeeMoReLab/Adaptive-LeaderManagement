package node

import (
	"time"

	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/execution"
)

type executionPostAction struct {
	msg    core.ClientMsg
	result execution.Result
	noOp   bool
	seq    int64
}

func (n *Node) exeLoop() {
	postActions := make([]executionPostAction, 0)
	previousExecuted := n.GetLastExecuted()
	for {
		slot, exists := n.consensusLog.GetLogEntry(n.lastExecuted + 1)
		if !exists || !slot.committed {
			break
		}
		if slot.executed {

			break
		}

		batchreqs, exists := n.pool.GetBatch(slot.preprepare.DigestIndividualClientMsgs)
		if !exists {

			break
		}
		n.epochStats.onExecuted(len(batchreqs))
		results := make([]execution.Result, len(batchreqs))
		for i, req := range batchreqs {
			result := n.executionMachine.Apply(req.Data)
			results[i] = result
			n.intake.markExecuted(req.Data)
			if !result.Success {
				n.log.Error("Execution failed for seq %d with error: %s", n.lastExecuted+1, result.Error)
			}
			postActions = append(postActions, executionPostAction{
				msg:    req.Data,
				result: result,
				seq:    n.lastExecuted + 1,
				noOp:   false,
			})
		}

		err := n.pool.MarkExecuted(slot.preprepare.DigestIndividualClientMsgs)
		if err != nil {

			break
		}

		slot.executed = true
		n.lastExecuted++
		if n.lastExecuted == 1 && n.cfg.EpochMode && n.cfg.Timer.EpochGrid { //grid is only experimental
			n.log.Info("Epoch timer set")
			n.startEpochGrid()
		}
		// if n.lastExecuted == 1 {
		// 	n.resetLeaderProgressTimer()
		// }
		// if n.leaderId != n.GetNodeID() {
		// 	n.resetLeaderProgressTimer()
		// }
		n.ResetOnProgress(n.lastExecuted)
		if n.cfg.Performance.Enabled {
			now := time.Now()
			n.observeExecutedSlotForTimedThroughput(n.lastExecuted, now)
			n.observeExecutedSlotForViewThroughput(n.lastExecuted, now)
		}
		execAt := time.Now()
		n.pilotTraceExec(n.lastExecuted, execAt)
		n.progressExec(execAt)
		if n.lastExecuted%CHECKPOINT_INTERVAL == 0 {
			if dropped, duplicates := n.intake.takeCounters(); dropped > 0 || duplicates > 0 {
				n.log.Info("INTAKE: seq=%d retries dropped at intake=%d duplicate executions=%d since last checkpoint", n.lastExecuted, dropped, duplicates)
			}
			n.takeLocalCheckpoint(n.lastExecuted)
		}

		// of full batch
		n.RecordEndTime(slot.preprepare.DigestClientMsg, time.Now())
	}

	// exe thread only runs when view chnage is not running so
	go n.postActions(postActions)

	if n.GetLastExecuted() > previousExecuted {
		n.tryPropose(true)
	}

}

func (n *Node) postActions(actions []executionPostAction) {

	for _, action := range actions {
		n.log.Test("Executed request for seq %d success=%t", action.seq, action.result.Success)
		if !action.noOp {
			n.sendCommitTps(action.msg)

		}
	}
}

// localCheckpoint is a checkpoint snapshot and its digest.
type localCheckpoint struct {
	seq    int64
	state  []byte
	digest [32]byte
}

// takeLocalCheckpoint copies the state at seq on the event loop
func (n *Node) takeLocalCheckpoint(seq int64) {
	state := n.executionMachine.Snapshot()
	go func() {
		lc := localCheckpoint{seq: seq, state: state, digest: execution.Digest(state)}
		select {
		case n.localCheckpointCh <- lc:
		case <-n.eventLoopStopCh:
		}
	}()
}

// PushExecutionMachine installs a checkpoint's state and moves execution to it.
// The caller checked that the state fits (StateMachine.Fits).
func (n *Node) PushExecutionMachine(state []byte, seq int64) {
	if err := n.executionMachine.Restore(state); err != nil {
		n.log.Error("checkpoint state at seq %d not installed: %v", seq, err)
		return
	}
	n.lastExecuted = seq
}
