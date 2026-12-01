package node

import (
	"github.com/michael112233/pbft/core"
)

// Batcher holds the leader's batch size. A batch is proposed only once
// pendingRequests holds maxBatchSize requests
type Batcher struct {
	batch        []core.ClientMsgSignature
	maxBatchSize int
}

func (n *Node) GetBatchSize() int {
	return n.batchLogic.maxBatchSize
}
