package node

import "github.com/michael112233/pbft/core"

func (n *Node) sendEpochToDecider(gen uint64, action core.Action, d core.EpochData) {
	n.deciderSentGen = gen
	go n.SendLearningDataToAgent(gen, action, d)
}
