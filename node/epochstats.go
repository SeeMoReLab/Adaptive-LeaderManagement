package node

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/michael112233/pbft/config"
	"github.com/michael112233/pbft/core"
)

// Per-generation learning data. Every node counts what
// it observes in its window of a generation and sends the counts in its signed
// EpochDataMsg. Every node then takes, per rate, the lower median over the reports
// in the aggregate.

const maxProposalIntervalMs = 1000.0

// epochStats counts what this node observed in the current generation, from
// entering it
type epochStats struct {
	gen       uint64
	start     time.Time
	executed  uint64
	proposals uint64
	vcStarts  uint64

	latencySumUs   uint64
	latencySamples uint64
}

func (s *epochStats) reset(gen uint64, now time.Time) {
	*s = epochStats{gen: gen, start: now}
}

// onExecuted adds the client requests of one executed slot
func (s *epochStats) onExecuted(requests int) {
	s.executed += uint64(requests)
}

// onProposal counts a fresh PrePrepare: proposed by this node as leader, or
// accepted from the leader as a replica.
func (s *epochStats) onProposal() {
	s.proposals++
}

// onViewChange counts a view change entered for this generation
// onLatency adds one latency-reward sample: a sampled slot's PrePrepare to the
// PrePrepare carrying its commit certificate.
func (s *epochStats) onLatency(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.latencySumUs += uint64(d.Microseconds())
	s.latencySamples++
}

func (s *epochStats) onViewChange(forView core.ViewID) {
	if forView.Generation == s.gen {
		s.vcStarts++
	}
}

func (s *epochStats) report(now time.Time) core.EpochReport {
	windowUs := now.Sub(s.start).Microseconds()
	if windowUs < 1 {
		windowUs = 1 // an honest report always has a window
	}
	return core.EpochReport{
		WindowUs:         uint64(windowUs),
		ExecutedRequests: s.executed,
		Proposals:        s.proposals,
		VCStarts:         s.vcStarts,
		LatencySumUs:     s.latencySumUs,
		LatencySamples:   s.latencySamples,
	}
}

const cascadeLatencyMs = 10000.0

// reportLatencyMs is a report's mean latency-reward sample in ms
func reportLatencyMs(r core.EpochReport) float64 {
	if r.LatencySamples == 0 {
		return cascadeLatencyMs
	}
	return float64(r.LatencySumUs) / float64(r.LatencySamples) / 1000
}

// reportRates returns a report's per-second rates. ok is false for a report with
// no window, which no honest node sends.
func reportRates(r core.EpochReport) (tput, propRate, vcRate float64, ok bool) {
	if r.WindowUs == 0 {
		return 0, 0, 0, false
	}
	s := float64(r.WindowUs) / 1e6
	return float64(r.ExecutedRequests) / s, float64(r.Proposals) / s, float64(r.VCStarts) / s, true
}

func proposalIntervalMs(rate float64) float64 {
	if rate <= 0 {
		return maxProposalIntervalMs
	}
	if ms := 1000.0 / rate; ms < maxProposalIntervalMs {
		return ms
	}
	return maxProposalIntervalMs
}

// rateSummary is one rate over the reports of an aggregate.
type rateSummary struct {
	median, min, max float64
}

// summarize returns the lower median (the ceil(k/2)-th smallest) and the range of
// xs. For k >= 2f+1 values
func summarize(xs []float64) rateSummary {
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	return rateSummary{median: s[(len(s)-1)/2], min: s[0], max: s[len(s)-1]}
}

// epochAggregate is the robust learning data of one generation and what went into it.
type epochAggregate struct {
	data           core.EpochData
	tput, prop, vc rateSummary
	lat            rateSummary
	nodes          []int
	mode           string // config.AggregationMedian or config.AggregationMean
}

// aggregateEpochReports takes the per-field lower median over the valid reports in
// msgs.
func aggregateEpochReports(msgs []core.EpochDataMsg) (epochAggregate, bool) {
	return aggregateEpochReportsMode(msgs, config.AggregationMedian)
}

// aggregateEpochReportsMode is aggregateEpochReports with the per-field rule picked by
// mode: the lower median, or (the poisoning experiments' non-robust foil,
// config/poisoning.go) the plain mean. "" means the median.
func aggregateEpochReportsMode(msgs []core.EpochDataMsg, mode string) (epochAggregate, bool) {
	var tputs, props, vcs, lats []float64
	var nodes []int
	for _, m := range msgs {
		tput, prop, vc, ok := reportRates(m.Report)
		if !ok {
			continue
		}
		tputs = append(tputs, tput)
		props = append(props, prop)
		vcs = append(vcs, vc)
		lats = append(lats, reportLatencyMs(m.Report))
		nodes = append(nodes, m.From)
	}
	if len(nodes) == 0 {
		return epochAggregate{}, false
	}
	sort.Ints(nodes)
	agg := epochAggregate{tput: summarize(tputs), prop: summarize(props), vc: summarize(vcs), lat: summarize(lats),
		nodes: nodes, mode: config.AggregationMedian}
	tput, prop, vc, lat := agg.tput.median, agg.prop.median, agg.vc.median, agg.lat.median
	if mode == config.AggregationMean {
		agg.mode = config.AggregationMean
		tput, prop, vc, lat = mean(tputs), mean(props), mean(vcs), mean(lats)
	}
	agg.data = core.EpochData{
		Throughput:       tput,
		ProposalInterval: proposalIntervalMs(prop),
		VCRate:           vc,
		ProposalRate:     prop,
		Reports:          uint32(len(nodes)),
		LatencyMs:        lat,
	}
	return agg, true
}

func mean(xs []float64) float64 {
	sum := 0.0
	for _, x := range xs {
		sum += x
	}
	return sum / float64(len(xs))
}

func epochReportMsgs(sigs []core.EpochDataMsgSig) []core.EpochDataMsg {
	msgs := make([]core.EpochDataMsg, 0, len(sigs))
	for _, s := range sigs {
		msgs = append(msgs, s.EpochDataMsg)
	}
	return msgs
}

func formatEpochReport(gen uint64, scenario, action string, r core.EpochReport) string {
	tput, prop, vc, _ := reportRates(r)
	return fmt.Sprintf("EPOCH REPORT gen=%d scenario=%s action=%s window_ms=%.1f executed=%d proposals=%d vc_starts=%d tput=%.2f prop_rate=%.3f vc_rate=%.4f latency_ms=%.3f lat_samples=%d",
		gen, scenario, action, float64(r.WindowUs)/1000, r.ExecutedRequests, r.Proposals, r.VCStarts, tput, prop, vc,
		reportLatencyMs(r), r.LatencySamples)
}

func formatEpochStats(gen uint64, scenario, action string, agg epochAggregate) string {
	ids := make([]string, len(agg.nodes))
	for i, id := range agg.nodes {
		ids[i] = fmt.Sprint(id)
	}
	mode := agg.mode
	if mode == "" {
		mode = config.AggregationMedian
	}
	return fmt.Sprintf("EPOCH STATS gen=%d scenario=%s action=%s reports=%d nodes=%s agg=%s tput=%.2f prop_rate=%.3f interval_ms=%.3f vc_rate=%.4f spread tput=%.2f..%.2f prop=%.3f..%.3f vc=%.4f..%.4f latency_ms=%.3f lat=%.3f..%.3f",
		gen, scenario, action, agg.data.Reports, strings.Join(ids, ","), mode, agg.data.Throughput, agg.data.ProposalRate,
		agg.data.ProposalInterval, agg.data.VCRate, agg.tput.min, agg.tput.max, agg.prop.min, agg.prop.max, agg.vc.min, agg.vc.max,
		agg.data.LatencyMs, agg.lat.min, agg.lat.max)
}
