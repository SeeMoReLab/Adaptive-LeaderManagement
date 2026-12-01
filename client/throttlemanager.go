package client

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/logger"
)

// Throttle manager: the client-side side of the targeted proposal throttling
// experiment. It simulates a
// network throttle applied to whichever replica is leading
//
// The controller runs in the client, so its first notice of a new leader is the
// client's own accepted-leader quorum in HandleLeaderUpdate — never earlier.
// That bound is the point of the experiment: RoundRobin's schedule is public, so
// the next leader can be throttled before it takes over, while Election's cannot
// and each rotation pays a fresh preparation delay.
//
// It holds k = f throttle slots. A slot assigned to a node enables that node's
// proposal-rate gate once a prep delay has elapsed,
// and keeps it enabled until the slot is retargeted or released. Retargeting
// costs a fresh prep
//
// RoundRobin may compute successors from the public schedule and prepare them
// before takeover. Election is reactive only: it never predicts a leader
//and acts solely on
// notices it has already received.
//

// leaderNotice is one accepted-leader observation handed to the manager.
type leaderNotice struct {
	view       core.ViewID
	leaderID   int
	action     core.Action // the action of view's generation
	observedAt time.Time
}

// slot is one throttle slot. Its phase is derived from these fields rather
// than stored, which keeps the reconcile logic in one place:
//
//	free      = targetNode == 0 && !enabled && !cmdOutstanding
//	preparing = targetNode != 0 && !enabled && now < readyAt
//	enabling  = targetNode != 0 && !enabled && now >= readyAt (command in flight)
//	active    = enabled && enabledNode == targetNode
//	disabling = enabled && enabledNode != targetNode (command in flight)
//

type slot struct {
	targetNode     int       // node this slot wants to throttle; 0 = none
	observedAt     time.Time // when targetNode was observed as leader (stale ranking)
	readyAt        time.Time // prep completion for targetNode
	enabled        bool
	enabledNode    int
	cmdOutstanding bool
	nextActionAt   time.Time

	rrRetargetAt time.Time
	rrSuccessor  int
}

func (s *slot) occupied() bool {
	return s.enabled || s.targetNode != 0 || s.cmdOutstanding
}

func (s *slot) holds(node int) bool {
	if node == 0 {
		return false
	}
	return s.targetNode == node || (s.enabled && s.enabledNode == node)
}

type gateCmd struct {
	slot   int
	node   int
	enable bool
}

type gateAck struct {
	cmd gateCmd
	err error
	rtt time.Duration
}

type throttleManager struct {
	cfg      *config.Config
	hub      *ClientMessageHub
	log      *logger.Logger
	nodeNum  int
	k        int
	strategy string
	prep     time.Duration
	tenure   time.Duration

	// Scenario mode: active only in Throttle generations (see followScenario).
	scenarioMode bool
	scenarios    []core.Scenario
	scenarioSpan uint64
	active       bool

	slots     []slot
	slotCmdCh []chan gateCmd
	ackCh     chan gateAck
	noticeCh  chan leaderNotice
	stop      chan struct{}
	done      chan struct{}

	out *jsonlWriter
}

const (
	throttleRetryBackoff  = 200 * time.Millisecond
	throttleReconcileTick = 50 * time.Millisecond
	throttleNoticeBuffer  = 64
)

func newThrottleManager(c *Client) *throttleManager {
	k := c.config.ThrottleSlots()
	m := &throttleManager{
		cfg:      c.config,
		hub:      c.messageHub,
		log:      c.log,
		nodeNum:  int(c.config.NodeNum),
		k:        k,
		strategy: c.config.Throttle.Strategy,
		prep:     c.config.ThrottlePrep(),
		tenure:   c.config.ThrottleTenure(),

		scenarioMode: c.config.ThrottleScenarioMode(),
		scenarios:    c.config.ScenariosEnum,
		scenarioSpan: c.config.ScenarioGenerations,
		slots:        make([]slot, k),
		slotCmdCh:    make([]chan gateCmd, k),
		ackCh:        make(chan gateAck, 2*k),
		noticeCh:     make(chan leaderNotice, throttleNoticeBuffer),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
		out:          newJSONLWriter(c.outPath("throttle_manager.jsonl"), c.log),
	}
	for i := 0; i < k; i++ {
		m.slotCmdCh[i] = make(chan gateCmd, 4)
	}
	if m.scenarioMode {
		m.strategy = "" // set from each Throttle generation's leader policy
	} else {
		m.active = true
	}
	return m
}

func (m *throttleManager) start() {
	for i := 0; i < m.k; i++ {
		go m.slotWorker(m.slotCmdCh[i])
	}
	go m.run()
}

func (m *throttleManager) stopAndWait() {
	close(m.stop)
	<-m.done
	m.out.close()
}

func (m *throttleManager) notify(n leaderNotice) {
	select {
	case m.noticeCh <- n:
	default:
		m.log.Info("THROTTLE: notice channel full, dropped leader %d view (%d,%d)", n.leaderID, n.view.Generation, n.view.Counter)
	}
}

// 50ms reconcile funnel everything
func (m *throttleManager) run() {
	defer close(m.done)
	m.log.Info("THROTTLE: manager started scenario_mode=%t strategy=%q slots=%d prep=%v tenure=%v", m.scenarioMode, m.strategy, m.k, m.prep, m.tenure)

	ticker := time.NewTicker(throttleReconcileTick)
	defer ticker.Stop()

	for {
		select {
		case <-m.stop:
			for i := range m.slotCmdCh {
				close(m.slotCmdCh[i])
			}
			return
		case n := <-m.noticeCh:
			m.onNotice(n)
			m.reconcile(time.Now())
		case ack := <-m.ackCh:
			m.onAck(ack)
			m.reconcile(time.Now())
		case <-ticker.C:
			m.reconcile(time.Now())
		}
	}
}

func (m *throttleManager) onNotice(n leaderNotice) {
	if m.scenarioMode {
		m.followScenario(n)
	}
	lag := time.Since(n.observedAt)

	alreadyTargeted := false
	for i := range m.slots {
		if m.slots[i].holds(n.leaderID) {
			alreadyTargeted = true
			break
		}
	}
	m.out.write(map[string]any{
		"t":                time.Now().UnixNano(),
		"kind":             "notice",
		"gen":              n.view.Generation,
		"counter":          n.view.Counter,
		"leader":           n.leaderID,
		"observed_at":      n.observedAt.UnixNano(),
		"lag_ms":           lag.Milliseconds(),
		"already_targeted": alreadyTargeted,
		"action":           core.ActiontoString(n.action),
		"active":           m.active,
	})
	if !m.active {
		return
	}

	switch m.strategy {
	case config.ThrottleStrategyRoundRobin:
		m.onNoticeRoundRobin(n)
	case config.ThrottleStrategyElection:
		m.onNoticeElection(n)
	}
}

// followScenario turns the manager on or off for the notice's generation and
// picks the strategy from its leader policy. Scenario mode only.
func (m *throttleManager) followScenario(n leaderNotice) {
	scenario := core.ScenarioForGeneration(n.view.Generation, m.scenarios, m.scenarioSpan)
	if scenario != core.ScenarioThrottle {
		if m.active {
			m.drain(n, scenario)
		}
		return
	}
	strategy := strategyForPolicy(n.action.Policy)
	switch {
	case !m.active:
		m.active = true
		m.strategy = strategy
		m.log.Info("THROTTLE: active from gen %d, strategy %s (%s)", n.view.Generation, strategy, core.ActiontoString(n.action))
		m.out.write(map[string]any{"t": time.Now().UnixNano(), "kind": "activate", "gen": n.view.Generation, "strategy": strategy, "action": core.ActiontoString(n.action)})
	case strategy != m.strategy:

		m.clearRRSchedule()
		m.log.Info("THROTTLE: gen %d strategy %s -> %s (%s)", n.view.Generation, m.strategy, strategy, core.ActiontoString(n.action))
		m.out.write(map[string]any{"t": time.Now().UnixNano(), "kind": "strategy", "gen": n.view.Generation, "from": m.strategy, "to": strategy})
		m.strategy = strategy
	}
}

func (m *throttleManager) drain(n leaderNotice, scenario core.Scenario) {
	for i := range m.slots {
		m.slots[i].targetNode = 0
		m.slots[i].readyAt = time.Time{}
	}
	m.clearRRSchedule()
	m.active = false
	m.strategy = ""
	m.log.Info("THROTTLE: inactive from gen %d (%s), draining slots", n.view.Generation, core.ScenarioToString(scenario))
	m.out.write(map[string]any{"t": time.Now().UnixNano(), "kind": "deactivate", "gen": n.view.Generation, "scenario": core.ScenarioToString(scenario)})
}

func (m *throttleManager) clearRRSchedule() {
	for i := range m.slots {
		m.slots[i].rrRetargetAt = time.Time{}
		m.slots[i].rrSuccessor = 0
	}
}

func strategyForPolicy(p core.Policy) string {
	if p == core.PolicyRoundRobin {
		return config.ThrottleStrategyRoundRobin
	}
	return config.ThrottleStrategyElection
}

func (m *throttleManager) onNoticeRoundRobin(n leaderNotice) {
	now := time.Now()
	if m.k == 1 {
		s := &m.slots[0]
		if s.targetNode != n.leaderID {
			m.retarget(0, n.leaderID, n.observedAt, now)
		}

		m.slots[0].rrSuccessor = primaryForView(n.view.Counter+1, m.nodeNum)
		m.slots[0].rrRetargetAt = n.observedAt.Add(m.tenure - m.prep)
		return
	}

	desired := make([]int, 0, m.k)
	for i := 0; i < m.k; i++ {
		desired = append(desired, primaryForView(n.view.Counter+uint64(i), m.nodeNum))
	}

	m.assignToDesired(desired, n.observedAt, now)
}

// onNoticeElection is the reactive rule: if a slot already holds this leader,
// keep camping on it; otherwise take a free slot if there is one, and evict the
// stalest if there is not.
func (m *throttleManager) onNoticeElection(n leaderNotice) {
	now := time.Now()
	for i := range m.slots {
		if m.slots[i].holds(n.leaderID) {

			m.slots[i].targetNode = n.leaderID
			m.slots[i].observedAt = n.observedAt
			return
		}
	}
	victim := m.pickEvictable()
	m.retarget(victim, n.leaderID, n.observedAt, now)
}

// assignToDesired keeps slots that already hold a wanted node and retargets the
// rest to the desired nodes not yet covered. Used by the k>=2 RoundRobin window.
//

func (m *throttleManager) assignToDesired(desired []int, observedAt, now time.Time) {
	wanted := make(map[int]bool, len(desired))
	for _, node := range desired {
		wanted[node] = true
	}
	covered := make(map[int]bool, len(desired))
	free := make([]int, 0, m.k)
	for i := range m.slots {
		if held := m.heldWanted(i, wanted); held != 0 {
			m.slots[i].targetNode = held
			covered[held] = true
		} else {
			free = append(free, i)
		}
	}
	fi := 0
	for _, node := range desired {
		if covered[node] {
			continue
		}
		if fi >= len(free) {
			break
		}
		m.retarget(free[fi], node, observedAt, now)
		fi++
	}
}

func (m *throttleManager) heldWanted(i int, wanted map[int]bool) int {
	s := &m.slots[i]
	if s.targetNode != 0 && wanted[s.targetNode] {
		return s.targetNode
	}
	if s.enabled && wanted[s.enabledNode] {
		return s.enabledNode
	}
	return 0
}

func (m *throttleManager) pickEvictable() int {
	for i := range m.slots {
		if !m.slots[i].occupied() {
			return i
		}
	} // only run at start then only slots free every other time slot occupied
	stalest := 0
	for i := range m.slots {
		if m.slots[i].observedAt.Before(m.slots[stalest].observedAt) {
			stalest = i
		}
	}
	return stalest
}

func (m *throttleManager) retarget(i, node int, observedAt, now time.Time) {
	s := &m.slots[i]
	from := s.targetNode
	s.targetNode = node
	s.observedAt = observedAt
	s.readyAt = now.Add(m.prep)
	s.rrRetargetAt = time.Time{} // for k=1 rr
	s.rrSuccessor = 0
	m.out.write(map[string]any{
		"t":    time.Now().UnixNano(),
		"kind": "retarget",
		"slot": i,
		"from": from,
		"to":   node,
	})
}

func (m *throttleManager) reconcile(now time.Time) {
	for i := range m.slots {
		s := &m.slots[i]

		// RoundRobin k=1 scheduled release: hand the slot to the successor near
		// the end of the current tenure.
		if !s.rrRetargetAt.IsZero() && now.After(s.rrRetargetAt) {
			succ := s.rrSuccessor
			s.rrRetargetAt = time.Time{}
			s.rrSuccessor = 0
			m.retarget(i, succ, now, now)
		}

		if s.cmdOutstanding || now.Before(s.nextActionAt) {
			continue
		}
		// Disable a stale node this slot is no longer targeting.
		if s.enabled && s.enabledNode != s.targetNode {
			m.issue(i, s.enabledNode, false)
			continue
		}
		// Enable the target once prep has elapsed.
		if s.targetNode != 0 && !s.enabled && !now.Before(s.readyAt) {
			m.issue(i, s.targetNode, true)
			continue
		}
	}
}

func (m *throttleManager) issue(i, node int, enable bool) {
	m.slots[i].cmdOutstanding = true
	select {
	case m.slotCmdCh[i] <- gateCmd{slot: i, node: node, enable: enable}:
	case <-m.stop:
		m.slots[i].cmdOutstanding = false
	}
}

func (m *throttleManager) onAck(ack gateAck) {
	s := &m.slots[ack.cmd.slot]
	s.cmdOutstanding = false

	ok := ack.err == nil
	m.out.write(map[string]any{
		"t":      time.Now().UnixNano(),
		"kind":   "command",
		"slot":   ack.cmd.slot,
		"node":   ack.cmd.node,
		"enable": ack.cmd.enable,
		"ok":     ok,
		"rtt_ms": ack.rtt.Milliseconds(),
	})
	if !ok {

		s.nextActionAt = time.Now().Add(throttleRetryBackoff)
		m.log.Info("THROTTLE: gate %v on node %d failed, will retry: %v", ack.cmd.enable, ack.cmd.node, ack.err)
		return
	}

	if ack.cmd.enable {
		s.enabled = true
		s.enabledNode = ack.cmd.node
	} else {
		s.enabled = false
		s.enabledNode = 0
	}
}

func (m *throttleManager) slotWorker(ch <-chan gateCmd) {
	for cmd := range ch {
		event := core.EventMsg{EventType: core.EventTypeThrottleGateOff}
		if cmd.enable {
			event.EventType = core.EventTypeThrottleGateOn
		}
		addr := config.NodeAddr[cmd.node]
		start := time.Now()
		err := m.hub.SendEventWithAck(addr, event)
		ack := gateAck{cmd: cmd, err: err, rtt: time.Since(start)}
		select {
		case m.ackCh <- ack:
		case <-m.stop:
			return
		}
	}
}

// primaryForView mirrors node/roundrobin.go:
func primaryForView(counter uint64, nodeNum int) int {
	if counter == 0 {
		return 1
	}
	return int((counter-1)%uint64(nodeNum)) + 1
}

type jsonlWriter struct {
	f   *os.File
	log *logger.Logger
}

func newJSONLWriter(path string, log *logger.Logger) *jsonlWriter {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		log.Error("THROTTLE: cannot open %s: %v", path, err)
		return &jsonlWriter{log: log}
	}
	return &jsonlWriter{f: f, log: log}
}

func (w *jsonlWriter) write(rec map[string]any) {
	if w == nil || w.f == nil {
		return
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return
	}
	if _, err := fmt.Fprintln(w.f, string(b)); err != nil {
		w.log.Error("THROTTLE: write failed: %v", err)
	}
}

func (w *jsonlWriter) close() {
	if w != nil && w.f != nil {
		_ = w.f.Close()
	}
}
