package node

import (
	"sort"

	"github.com/michael112233/pbft/core"
)

// A node enters a generation only on its own agent's decision, so a NewView of the
// next generation can arrive while it is still in the current one. The node can't
// check it yet: the next generation's action, and so its leaders, are known only
// once its own agent has decided. It holds the NewView until then.

// parkNewView holds a NewView of the next generation.
func (n *Node) parkNewView(nv core.NewViewMsg) {
	if n.parkedNewViews == nil {
		n.parkedNewViews = make(map[int]core.NewViewMsg)
	}
	if cur, ok := n.parkedNewViews[nv.From]; ok && !cur.NewViewNumber.LessThan(nv.NewViewNumber) {
		return
	}
	n.parkedNewViews[nv.From] = nv
	forView := n.GetForViewID()
	n.log.Info("NEWVIEW PARKED view=(%d,%d) from=%d action=%s for_view=(%d,%d)", nv.NewViewNumber.Generation,
		nv.NewViewNumber.Counter, nv.From, core.ActiontoString(nv.Action), forView.Generation, forView.Counter)
}

// takeParkedNewViews returns the held NewViews of generation gen, highest view
// first (ties by sender), and empties the store: any other generation's are stale.
func (n *Node) takeParkedNewViews(gen uint64) []core.NewViewMsg {
	out := make([]core.NewViewMsg, 0, len(n.parkedNewViews))
	for _, nv := range n.parkedNewViews {
		if nv.NewViewNumber.Generation == gen {
			out = append(out, nv)
		}
	}
	n.parkedNewViews = nil
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].NewViewNumber, out[j].NewViewNumber
		if a.NotEqual(b) {
			return b.LessThan(a)
		}
		return out[i].From < out[j].From
	})
	return out
}

// retryParkedNewViews runs once the node has entered a generation on its own
// decision: each held NewView of that generation goes through HandleNewView's
// same-generation checks (action, leader, refs, O-set), highest view first.
func (n *Node) retryParkedNewViews() {
	for _, nv := range n.takeParkedNewViews(n.GetForViewID().Generation) {
		if !n.GetViewID().LessThan(nv.NewViewNumber) {
			continue
		}
		n.log.Info("NEWVIEW UNPARKED view=(%d,%d) from=%d", nv.NewViewNumber.Generation, nv.NewViewNumber.Counter, nv.From)
		n.HandleNewView(nv, nil)
	}
}
