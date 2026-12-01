package node

import (
	"math"
	"sort"
)

// kthSmallest returns the k-th smallest value (1-based)
func kthSmallest(xs []float64, k int) float64 {
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	return s[k-1]
}

// predictAwareLatency predicts the time in ms from leader p (0-based) sending a
// PrePrepare until p commits, given one-way delays D in ms (D[i][i] == 0,
// +Inf for unreachable links).
func predictAwareLatency(D [][]float64, f, p int) float64 {
	n := len(D)
	pp := make([]float64, n)
	for i := 0; i < n; i++ {
		pp[i] = D[p][i]
	}
	prep := make([]float64, n)
	arrivals := make([]float64, 0, n)
	for i := 0; i < n; i++ {
		arrivals = arrivals[:0]
		for j := 0; j < n; j++ {
			if j == p {
				continue
			}
			arrivals = append(arrivals, pp[j]+D[j][i])
		}
		prep[i] = kthSmallest(arrivals, 2*f)
		if i != p {
			prep[i] = math.Max(prep[i], pp[i])
		}
	}
	commits := make([]float64, n)
	for j := 0; j < n; j++ {
		commits[j] = prep[j] + D[j][p]
	}
	return kthSmallest(commits, 2*f+1)
}

func selectAwareCandidates(scores []float64, f int, alpha, eps float64) []int {
	n := len(scores)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}

	sort.SliceStable(order, func(a, b int) bool { return scores[order[a]] < scores[order[b]] })
	best := scores[order[0]] // indexing node with the lowest score
	threshold := best + math.Max(best*alpha, eps)

	floor := 2*f + 1
	if floor > n {
		floor = n
	}
	out := make([]int, 0, n)
	for i, idx := range order {
		if scores[idx] <= threshold || i < floor {

			out = append(out, idx+1)
		}
	}
	return out
}

// orderAwareAllByScore returns every node id (1-based) ordered by (score, id),
// unreachable (+Inf) nodes last.
func orderAwareAllByScore(scores []float64) []int {
	out := make([]int, len(scores))
	for i := range out {
		out[i] = i + 1
	}
	sort.SliceStable(out, func(a, b int) bool { return scores[out[a]-1] < scores[out[b]-1] })
	return out
}

func selectAwareMembersThresholdOrAll(scores []float64, f int, alpha, eps float64) []int {
	n := len(scores)
	best := math.Inf(1)
	for _, s := range scores {
		if s < best {
			best = s
		}
	}
	threshold := best + math.Max(best*alpha, eps)
	floor := 2*f + 1
	if floor > n {
		floor = n
	}
	members := make([]int, 0, n)
	for i, s := range scores {
		if s <= threshold {
			members = append(members, i+1)
		}
	}
	if len(members) >= floor {
		return members
	}
	all := make([]int, n)
	for i := range all {
		all[i] = i + 1
	}
	return all
}

func orderAwareMembersByID(members []int) []int {
	out := append([]int(nil), members...)
	sort.Ints(out)
	return out
}
