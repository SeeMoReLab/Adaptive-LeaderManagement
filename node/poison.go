package node

import (
	"crypto/ed25519"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
	"github.com/michael112233/pbft/crypto"
	"github.com/michael112233/pbft/logger"
	"github.com/michael112233/pbft/transportpb"
)

// Report poisoning on the lying coordination-plane leader: an experiment harness, not
// protocol .

// poisoner is loop-owned: proposeReportSet calls it on the event loop.
type poisoner struct {
	strategy string
	liars    []int
	keys     map[int]ed25519.PrivateKey
	rng      *rand.Rand
	factor   float64 // random: lies uniform in [0, factor × honest max]
	high     float64 // targeted_worst: req/s reported for a promoted arm
	promoted func(scenario string, action core.Action) bool
	log      *logger.Logger
}

// newPoisoner returns nil unless this node is the CP leader and a liar under an
// active strategy (ValidatePoisoning makes the CP leader a liar whenever a strategy
// is set). It reads every liar's private key from keys/, which every host holds.
func newPoisoner(cfg *config.Config, self int, log *logger.Logger) (*poisoner, error) {
	liars := cfg.PoisonLiars()
	if self != config.EpochAggregatorNodeID || len(liars) == 0 {
		return nil, nil
	}
	keys := make(map[int]ed25519.PrivateKey, len(liars))
	for _, id := range liars {
		key, err := crypto.ReadEd25519PrivateKey(fmt.Sprintf("keys/node%d_priv.pem", id))
		if err != nil {
			return nil, fmt.Errorf("poisoning: liar node %d: %w", id, err)
		}
		keys[id] = key
	}
	return &poisoner{
		strategy: cfg.PoisonStrategy(),
		liars:    liars,
		keys:     keys,
		rng:      rand.New(rand.NewSource(cfg.Poisoning.Seed)),
		factor:   cfg.PoisonRandomFactor(),
		high:     cfg.PoisonTargetedHighRate(),
		promoted: cfg.PoisonPromoted,
		log:      log,
	}, nil
}

func (p *poisoner) isLiar(id int) bool {
	for _, l := range p.liars {
		if l == id {
			return true
		}
	}
	return false
}

// reportSet replaces the received reports of generation gen (sorted by sender) with
// quorum reports: quorum - len(liars) honest ones and one forged report per liar. With
// fewer honest reports than that it sends what it has unchanged, which receivers then
// judge as usual.
func (p *poisoner) reportSet(gen uint64, received []core.EpochDataMsgSig, scenario string, action core.Action, quorum int) []core.EpochDataMsgSig {
	var honest []core.EpochDataMsgSig
	own := make(map[int]core.EpochDataMsg) // the liars' real reports, as received
	for _, s := range received {
		if p.isLiar(s.EpochDataMsg.From) {
			own[s.EpochDataMsg.From] = s.EpochDataMsg
		} else {
			honest = append(honest, s)
		}
	}
	keep := quorum - len(p.liars)
	if len(honest) < keep {
		p.log.Warn("POISON gen=%d: only %d honest reports, need %d; sending the received set unchanged", gen, len(honest), keep)
		return received
	}
	chosen := p.pickHonest(honest, keep)
	var lies []core.EpochDataMsgSig
	for _, id := range p.liars {
		msg := p.lie(gen, id, own, honest, scenario, action)
		sig, err := p.sign(id, msg)
		if err != nil {
			p.log.Error("POISON gen=%d: signing node %d's report failed: %v; sending the received set unchanged", gen, id, err)
			return received
		}
		lies = append(lies, sig)
	}
	set := append(append([]core.EpochDataMsgSig(nil), chosen...), lies...)
	sort.Slice(set, func(i, j int) bool { return set[i].EpochDataMsg.From < set[j].EpochDataMsg.From })
	p.log.Info("POISON gen=%d strategy=%s scenario=%s action=%s set=%s dropped_honest=%s", gen, p.strategy, scenario,
		core.ActiontoString(action), senders(set), senders(dropped(honest, chosen)))
	return set
}

// pickHonest picks keep honest reports: at random (random), or the widest by
// throughput (targeted_worst): the lowest and the highest, then the middle of the rest.
func (p *poisoner) pickHonest(honest []core.EpochDataMsgSig, keep int) []core.EpochDataMsgSig {
	if len(honest) <= keep {
		return honest
	}
	var chosen []core.EpochDataMsgSig
	if p.strategy == config.PoisonRandom {
		for _, i := range p.rng.Perm(len(honest))[:keep] {
			chosen = append(chosen, honest[i])
		}
	} else {
		byTput := append([]core.EpochDataMsgSig(nil), honest...)
		sort.SliceStable(byTput, func(i, j int) bool { return tputOf(byTput[i]) < tputOf(byTput[j]) })
		chosen = append(chosen, byTput[0], byTput[len(byTput)-1])
		rest := byTput[1 : len(byTput)-1]
		for len(chosen) < keep && len(rest) > 0 {
			mid := len(rest) / 2
			chosen = append(chosen, rest[mid])
			rest = append(append([]core.EpochDataMsgSig(nil), rest[:mid]...), rest[mid+1:]...)
		}
	}
	sort.Slice(chosen, func(i, j int) bool { return chosen[i].EpochDataMsg.From < chosen[j].EpochDataMsg.From })
	return chosen
}

// lie builds liar id's report for gen. It starts from the liar's real report (its
// window, counts and rtt vector), or another liar's when its own did not arrive.
// honest holds every honest report that arrived, not only the ones in the set: random
// lies scale with the generation's highest honest value.
func (p *poisoner) lie(gen uint64, id int, own map[int]core.EpochDataMsg, honest []core.EpochDataMsgSig, scenario string, action core.Action) core.EpochDataMsg {
	base, ok := own[id]
	if !ok {
		for _, other := range p.liars {
			if b, found := own[other]; found {
				base, ok = b, true
				base.RTTms = nil // another node's vector
				p.log.Warn("POISON MISSING gen=%d node=%d: its real report did not arrive before the aggregate; built from node %d's", gen, id, other)
				break
			}
		}
	}
	if !ok { // no liar reported yet: an honest window with zero counts
		base = core.EpochDataMsg{Report: core.EpochReport{WindowUs: honest[0].EpochDataMsg.Report.WindowUs}}
		p.log.Warn("POISON MISSING gen=%d node=%d: no liar's real report arrived before the aggregate; built from node %d's window with zero counts",
			gen, id, honest[0].EpochDataMsg.From)
	}
	report := base.Report
	window := float64(report.WindowUs) / 1e6
	count := func(rate float64) uint64 { return uint64(math.Round(rate * window)) }
	switch p.strategy {
	case config.PoisonRandom:
		var maxT, maxP, maxV float64
		for _, s := range honest {
			t, pr, v, _ := reportRates(s.EpochDataMsg.Report)
			maxT, maxP, maxV = math.Max(maxT, t), math.Max(maxP, pr), math.Max(maxV, v)
		}
		report.ExecutedRequests = count(p.rng.Float64() * p.factor * maxT)
		report.Proposals = count(p.rng.Float64() * p.factor * maxP)
		report.VCStarts = count(p.rng.Float64() * p.factor * maxV)
	case config.PoisonTargetedWorst:
		if p.promoted(scenario, action) {
			report.ExecutedRequests = count(p.high)
		} else {
			report.ExecutedRequests = 0
		}
	}
	msg := core.EpochDataMsg{EpochGeneration: gen, From: id, RTTms: base.RTTms, Report: report}
	trueT, trueP, trueV, _ := reportRates(base.Report)
	sentT, sentP, sentV, _ := reportRates(report)
	p.log.Info("POISON LIE gen=%d node=%d true tput=%.2f prop_rate=%.3f vc_rate=%.4f sent tput=%.2f prop_rate=%.3f vc_rate=%.4f",
		gen, id, trueT, trueP, trueV, sentT, sentP, sentV)
	return msg
}

// sign signs msg with liar id's key, as handleEpochTimerTimeout signs a node's own report.
func (p *poisoner) sign(id int, msg core.EpochDataMsg) (core.EpochDataMsgSig, error) {
	payload, err := marshalDeterministic(transportpb.EpochDataMsgToPB(msg))
	if err != nil {
		return core.EpochDataMsgSig{}, err
	}
	return core.EpochDataMsgSig{EpochDataMsg: msg, Signature: crypto.SignMessageEd25519(payload, p.keys[id])}, nil
}

func tputOf(s core.EpochDataMsgSig) float64 {
	t, _, _, _ := reportRates(s.EpochDataMsg.Report)
	return t
}

func dropped(all, chosen []core.EpochDataMsgSig) []core.EpochDataMsgSig {
	in := make(map[int]bool, len(chosen))
	for _, s := range chosen {
		in[s.EpochDataMsg.From] = true
	}
	var out []core.EpochDataMsgSig
	for _, s := range all {
		if !in[s.EpochDataMsg.From] {
			out = append(out, s)
		}
	}
	return out
}

func senders(set []core.EpochDataMsgSig) string {
	ids := make([]string, len(set))
	for i, s := range set {
		ids[i] = fmt.Sprint(s.EpochDataMsg.From)
	}
	return "[" + strings.Join(ids, ",") + "]"
}
