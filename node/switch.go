package node

import "github.com/michael112233/pbft/core"

// handleLearningAgentDecision is the event-loop-owned decision handler: the
// node's own agent has derived the next generation's action from the committed
// set, and the node switches to it.
func (n *Node) handleLearningAgentDecision(decision core.LearningAgentDecision) {
	forView := n.GetForViewID()
	if decision.Generation != forView.Generation {
		n.assert(decision.Generation <= forView.Generation, "Received learning-agent decision for generation %d which is greater than my for view generation %d", decision.Generation, forView.Generation)
		if decision.Generation < forView.Generation {

			n.log.Error("Received learning-agent decision for generation %d but this node is in generation %d; ignoring", decision.Generation, forView.Generation)
		}
		return
	}

	n.log.Info(
		"received learning-agent decision for generation %d: %s",
		decision.Generation,
		core.ActiontoString(decision.NextProtocol),
	)
	forView = n.incrementGeneration(decision.NextProtocol)

	n.enterViewChange(forView)
	// A NewView of the new generation that arrived early is checked now.
	n.retryParkedNewViews()
}
