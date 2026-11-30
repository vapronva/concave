package election

import (
	"slices"
	"time"
)

type demoteTarget struct {
	pod     string
	url     string
	leaseTS *uint64
}

type decision struct {
	leaderPod            string
	leaderURL            string
	liveLeaderCount      int
	incumbentUnreachable bool
	keepIncumbent        bool
	hasTransitioning     bool
	promoteTarget        *observation
	demotes              []demoteTarget
	failbackTarget       *observation
	failbackState        failbackState
}

type failbackState struct {
	candidate     string
	restarts      int32
	eligibleSince time.Time
}

func isLiveLeaderClaim(o observation, grace time.Duration) bool {
	if !o.reach || !o.status.IsLeader {
		return false
	}
	if o.status.LeaseUnverifiedSecs == nil {
		return true
	}
	return *o.status.LeaseUnverifiedSecs <= uint64(grace/time.Second) //nolint:gosec // grace is never negative
}

func creditedLeader(obs []observation, grace time.Duration) (observation, int) {
	var leader observation
	claims := 0
	for _, o := range obs {
		if !isLiveLeaderClaim(o, grace) {
			continue
		}
		if claims == 0 || betterLeader(o, leader) {
			leader = o
		}
		claims++
	}
	return leader, claims
}

func isTransitioning(o observation) bool {
	if !o.reach {
		return o.wasTransitioning
	}
	return o.status.Role == "promoting"
}

func anyTransitioning(obs []observation) bool {
	return slices.ContainsFunc(obs, isTransitioning)
}

func isPromotable(o observation) bool {
	return o.reach && !o.status.IsLeader && !isTransitioning(o) && o.status.TailerHealthy
}

func mayBeIncumbent(o observation, incumbent string, published bool) bool {
	return o.be.Pod == incumbent || incumbent == "" && !published
}

func incumbentDiscoveredUnreachable(obs []observation, incumbent string, published bool) bool {
	return slices.ContainsFunc(obs, func(o observation) bool {
		return !o.reach && !o.refused && mayBeIncumbent(o, incumbent, published)
	})
}

func betterLeader(a, b observation) bool {
	at, aok := leaseOf(a)
	bt, bok := leaseOf(b)
	switch {
	case aok && bok && at != bt:
		return at > bt
	case aok != bok:
		return aok
	default:
		return a.be.Pod < b.be.Pod
	}
}

func isSupersededBy(o, leader observation) bool {
	lease, ok := leaseOf(o)
	leaderLease, leaderOK := leaseOf(leader)
	return o.reach && o.status.IsLeader && ok && leaderOK && lease < leaderLease
}

func leaseOf(o observation) (uint64, bool) {
	if o.status.LeaseTS == nil {
		return 0, false
	}
	return *o.status.LeaseTS, true
}

func bestCandidate(obs []observation, attempted map[string]time.Time) (observation, bool) {
	var best observation
	var found bool
	for _, o := range obs {
		if !isPromotable(o) {
			continue
		}
		if !found || lessRecentlyAttempted(o, best, attempted) {
			best, found = o, true
		}
	}
	return best, found
}

func lessRecentlyAttempted(a, b observation, attempted map[string]time.Time) bool {
	at, bt := attempted[a.be.Pod], attempted[b.be.Pod]
	if !at.Equal(bt) {
		return at.Before(bt)
	}
	return morePreferredCandidate(a, b)
}

func morePreferredCandidate(a, b observation) bool {
	switch {
	case a.be.Priority != b.be.Priority:
		return a.be.Priority > b.be.Priority
	case a.status.LatestTS != b.status.LatestTS:
		return a.status.LatestTS > b.status.LatestTS
	default:
		return a.be.Pod < b.be.Pod
	}
}

type failbackParams struct {
	enabled         bool
	stabilityWindow time.Duration
	warmthLagNs     uint64
	now             time.Time
	prior           failbackState
}

type decideParams struct {
	incumbent            string
	published            bool
	leaseUnverifiedGrace time.Duration
	attempted            map[string]time.Time
	failback             failbackParams
}

func decide(obs []observation, p decideParams) decision {
	leader, claims := creditedLeader(obs, p.leaseUnverifiedGrace)
	d := decision{
		liveLeaderCount:  claims,
		hasTransitioning: anyTransitioning(obs),
	}
	if claims == 0 {
		d.failbackState = retainedFailback(obs, p.failback.prior)
		d.incumbentUnreachable = incumbentDiscoveredUnreachable(obs, p.incumbent, p.published)
		d.keepIncumbent = d.incumbentUnreachable || slices.ContainsFunc(obs, func(o observation) bool {
			return mayBeIncumbent(o, p.incumbent, p.published) && o.reach && o.status.IsLeader
		})
		if d.hasTransitioning {
			return d
		}
		if cand, ok := bestCandidate(obs, p.attempted); ok {
			d.promoteTarget = &cand
		}
		return d
	}
	d.leaderPod, d.leaderURL = leader.be.Pod, leader.be.URL
	for _, o := range obs {
		if o.be.Pod == leader.be.Pod {
			continue
		}
		if isLiveLeaderClaim(o, p.leaseUnverifiedGrace) || isSupersededBy(o, leader) {
			d.demotes = append(d.demotes, demoteTarget{pod: o.be.Pod, url: o.be.URL, leaseTS: o.status.LeaseTS})
		}
	}
	fb, st := evaluateFailback(obs, leader, p.failback)
	d.failbackState = st
	if fb != nil && claims == 1 && !d.hasTransitioning {
		d.failbackTarget = fb
		d.failbackState.eligibleSince = p.failback.now
	}
	return d
}

func (s failbackState) tracks(o observation) bool {
	return o.be.Pod == s.candidate && o.be.Restarts == s.restarts
}

func retainedFailback(obs []observation, prior failbackState) failbackState {
	if slices.ContainsFunc(obs, func(o observation) bool { return prior.tracks(o) && isPromotable(o) }) {
		return prior
	}
	return failbackState{}
}

func evaluateFailback(
	obs []observation,
	leader observation,
	p failbackParams,
) (*observation, failbackState) {
	if !p.enabled {
		return nil, failbackState{}
	}
	cand, ok := bestFailbackCandidate(obs, leader, p.warmthLagNs)
	if !ok {
		return nil, failbackState{}
	}
	since := p.now
	if p.prior.tracks(cand) && !p.prior.eligibleSince.IsZero() {
		since = p.prior.eligibleSince
	}
	st := failbackState{candidate: cand.be.Pod, restarts: cand.be.Restarts, eligibleSince: since}
	if p.now.Sub(since) >= p.stabilityWindow {
		return &cand, st
	}
	return nil, st
}

func bestFailbackCandidate(
	obs []observation,
	leader observation,
	warmthLagNs uint64,
) (observation, bool) {
	var best observation
	var found bool
	for _, o := range obs {
		if !isPromotable(o) {
			continue
		}
		if o.be.Priority <= leader.be.Priority {
			continue
		}
		if !warmEnough(o.status.LatestTS, leader.status.LatestTS, warmthLagNs) {
			continue
		}
		if !found || morePreferredCandidate(o, best) {
			best, found = o, true
		}
	}
	return best, found
}

func warmEnough(candTS, leaderTS, lagNs uint64) bool {
	if candTS >= leaderTS {
		return true
	}
	return leaderTS-candTS <= lagNs
}
