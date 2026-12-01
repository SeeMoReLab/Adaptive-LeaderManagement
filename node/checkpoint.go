package node

import (
	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/logger"
	"github.com/michael112233/pbft/transportpb"
)

type checkpoint struct {
	seq    int64
	digest [32]byte
}

type CheckpointData struct {
	votes map[int]core.CheckpointMsgSig

	state []byte
}

type CheckpointManager struct {
	laststableCheckpoint checkpoint
	checkpoints          map[checkpoint]CheckpointData
	log                  *logger.Logger
	node                 CheckpointManagerNode
}

type CheckpointManagerNode interface {
	QuorumSize() int
	asyncBroadCast(msgType string, msg interface{}, signature []byte)
	GCLog(seq int64)
}

func NewCheckpointManager(log *logger.Logger, node CheckpointManagerNode) *CheckpointManager {
	return &CheckpointManager{
		laststableCheckpoint: checkpoint{seq: 0, digest: [32]byte{}},
		checkpoints:          make(map[checkpoint]CheckpointData),
		log:                  log,
		node:                 node,
	}
}

func (cm *CheckpointManager) HandleCheckpoint(checkpointMsg core.CheckpointMsg, signature []byte) {
	if checkpointMsg.SeqNum == 0 || checkpointMsg.SeqNum%CHECKPOINT_INTERVAL != 0 {
		return
	}

	key := checkpoint{
		seq:    checkpointMsg.SeqNum,
		digest: checkpointMsg.Digest,
	}

	checkpointData, exists := cm.checkpoints[key]
	if !exists {
		checkpointData = CheckpointData{
			votes: make(map[int]core.CheckpointMsgSig),
		}
		cm.checkpoints[key] = checkpointData
	}
	checkpointData.votes[checkpointMsg.From] = core.CheckpointMsgSig{
		CheckpointMsg: checkpointMsg,
		Signature:     signature,
	}
	cm.checkpoints[key] = checkpointData

	if len(checkpointData.votes) == cm.node.QuorumSize() {
		if key.seq > cm.laststableCheckpoint.seq && checkpointData.state != nil {
			cm.laststableCheckpoint = key
			cm.node.GCLog(key.seq)
			cm.gcCheckpoints(key)

		}
	}

}

func (cm *CheckpointManager) HandleLocalCheckpoint(checkpointMsg core.CheckpointMsg, signature []byte, state []byte) {
	key := checkpoint{
		seq:    checkpointMsg.SeqNum,
		digest: checkpointMsg.Digest,
	}

	checkpointData, exists := cm.checkpoints[key]
	if !exists {
		checkpointData = CheckpointData{
			votes: make(map[int]core.CheckpointMsgSig),
		}
		cm.checkpoints[key] = checkpointData
	}
	cm.node.asyncBroadCast(core.MsgCheckpointMessage, checkpointMsg, signature)

	checkpointData.votes[checkpointMsg.From] = core.CheckpointMsgSig{
		CheckpointMsg: checkpointMsg,
		Signature:     signature,
	}
	checkpointData.state = state
	cm.checkpoints[key] = checkpointData

	if len(checkpointData.votes) >= cm.node.QuorumSize() {
		if key.seq > cm.laststableCheckpoint.seq {
			cm.laststableCheckpoint = key
			cm.node.GCLog(key.seq)
			cm.gcCheckpoints(key)

		}
	}

}

func (cm *CheckpointManager) gcCheckpoints(key checkpoint) {
	// if n.gc == false {
	// 	return
	// }
	keepFromSeq := key.seq - 10*CHECKPOINT_INTERVAL

	removedCheckpoints := 0
	for cpKey, data := range cm.checkpoints {
		if cpKey.seq < keepFromSeq {
			delete(cm.checkpoints, cpKey)
			removedCheckpoints++
		} else if cpKey.seq < key.seq && data.state != nil {

			data.state = nil
			cm.checkpoints[cpKey] = data
		}
	}

}

func (cm *CheckpointManager) GetLastStableCheckpointwithProofandState() (checkpoint, []core.CheckpointMsgSig, []byte) {
	checkpointSeq := cm.laststableCheckpoint.seq
	checkpointDigest := cm.laststableCheckpoint.digest

	key := checkpoint{
		seq:    checkpointSeq,
		digest: checkpointDigest,
	}
	if checkpointSeq == 0 {
		return key, nil, nil
	}
	checkpointData, exists := cm.checkpoints[key]
	if !exists {
		cm.log.Error("No checkpoint data found for stable checkpoint seq %d and digest %x", checkpointSeq, checkpointDigest)
	}
	checkpointProof := make([]core.CheckpointMsgSig, 0, len(checkpointData.votes))
	for _, msg := range checkpointData.votes {
		checkpointProof = append(checkpointProof, msg)
	}
	return key, checkpointProof, checkpointData.state
}

func (cm *CheckpointManager) GetLastStableCheckpointSeq() int64 {
	return cm.laststableCheckpoint.seq
}

func (cm *CheckpointManager) adoptCheckpoint(key checkpoint, proof []core.CheckpointMsgSig, path string) bool {
	data, exists := cm.checkpoints[key]
	if !exists {
		data = CheckpointData{votes: make(map[int]core.CheckpointMsgSig)}
	}
	for _, vote := range proof {
		data.votes[vote.CheckpointMsg.From] = vote
	}
	if len(data.votes) < cm.node.QuorumSize() {
		cm.log.Error("checkpoint %d adopted at %s with %d votes; should not happen, proofs are verified", key.seq, path, len(data.votes))
	}
	cm.checkpoints[key] = data
	cm.laststableCheckpoint = key
	cm.node.GCLog(key.seq)
	cm.gcCheckpoints(key)
	return data.state != nil
}

// setState records key's state, fetched from a peer.
func (cm *CheckpointManager) setState(key checkpoint, state []byte) {
	data := cm.checkpoints[key]
	data.state = state
	cm.checkpoints[key] = data
}

// adoptCheckpoint moves this node to the stable checkpoint a NewView names, when it
// is ahead of the node's own (path "primary" or "replica").
func (n *Node) adoptCheckpoint(key checkpoint, proof []core.CheckpointMsgSig, path string) {
	if key.seq <= n.GetLastStableCheckpointSeq() {
		return
	}
	hasState := n.checkpointManager.adoptCheckpoint(key, proof, path)

	if hasState || key.seq <= n.lastExecuted {
		return
	}
	n.ckptPending = key
	n.syncCommitPrefix()

	n.requestPendingState()
}

// installCheckpointState installs a fetched state for key,
func (n *Node) installCheckpointState(key checkpoint, proof []core.CheckpointMsgSig, state []byte) {
	if key.seq > n.GetLastStableCheckpointSeq() {
		n.checkpointManager.adoptCheckpoint(key, proof, "fetch")
	}
	n.checkpointManager.setState(key, state)
	n.PushExecutionMachine(state, key.seq)
	if n.ckptPending.seq != 0 && n.ckptPending.seq <= key.seq {
		n.ckptPending = checkpoint{}
	}
}

func (n *Node) GetLastStableCheckpointSeq() int64 {
	return n.checkpointManager.GetLastStableCheckpointSeq()
}

func (n *Node) GetLastStableCheckpointwithProofandState() (checkpoint, []core.CheckpointMsgSig, []byte) {
	return n.checkpointManager.GetLastStableCheckpointwithProofandState()
}

func (n *Node) HandleCheckpoint(checkpointMsg core.CheckpointMsg, signature []byte) {
	n.checkpointManager.HandleCheckpoint(checkpointMsg, signature)

	n.maybeArmCheckpointFetch()
}

// HandleLocalCheckpoint signs and broadcasts this node's vote for the checkpoint
// at seq and records it with its state.
func (n *Node) HandleLocalCheckpoint(seq int64, state []byte, digest [32]byte) {
	cpMsg := core.CheckpointMsg{
		SeqNum: seq,
		Digest: digest,
		From:   n.GetNodeID(),
	}
	pbMsg := transportpb.CheckpointToPB(cpMsg)
	payloadBytes, err := marshalDeterministic(pbMsg)
	if err != nil {
		n.log.Error("Failed to marshal Checkpoint message for signing: %v", err)
		return
	}
	signature := crypto.SignMessageEd25519(payloadBytes, n.encryptionKeyStore.GetPrivateKey())
	n.checkpointManager.HandleLocalCheckpoint(cpMsg, signature, state)
}
