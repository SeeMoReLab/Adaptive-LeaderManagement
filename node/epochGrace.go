package node

// Proposal grace timer (coordination-plane leader only). Only runs with AWARE action (like in WAN)

func (n *Node) startAggregateGraceTimer() {
	n.aggregateGraceTimerCh = resetOneShotTimer(&n.aggregateGraceTimer, n.cfg.AwareGrace())
}

func (n *Node) stopAggregateGraceTimer() {
	stopOneShotTimer(n.aggregateGraceTimer)
	n.aggregateGraceTimerCh = nil
}

func (n *Node) handleAggregateGraceTimeout() {
	n.stopAggregateGraceTimer()
	n.epochManager.onGraceTimeout()
}
