package node

import (
	"context"
	"math/rand"
	"time"

	"github.com/michael112233/pbft/core"
)

// runOracleDecision stands in for the learning-agent RPC when oracle mode is
// enabled:
func (n *Node) runOracleDecision(epoch uint64) {
	time.Sleep(n.cfg.OracleDecisionDelay())

	decision := core.LearningAgentDecision{
		NextProtocol: n.oracleAction(epoch),
		Generation:   epoch,
	}

	ctx, cancel := context.WithTimeout(context.Background(), learningAgentRPCTimeout)
	defer cancel()
	if err := n.queueDecision(ctx, decision); err != nil {
		n.log.Error("Failed to queue oracle learning decision: %v", err)
	}
}

// oracleAction picks the next action for the given epoch out of the
// configured oracle_actions.
func (n *Node) oracleAction(epoch uint64) core.Action {
	actions := n.cfg.OracleActionsEnum
	if len(actions) == 0 {
		return core.FixedRoundRobin
	}

	if n.cfg.OracleRandom {
		r := rand.New(rand.NewSource(n.cfg.OracleSeed + int64(epoch)))
		return actions[r.Intn(len(actions))]
	}

	return actions[epoch%uint64(len(actions))]
}
