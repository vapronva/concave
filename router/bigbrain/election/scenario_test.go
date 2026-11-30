package election

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"git.horse/vapronva/concave/router/bigbrain/backend"
	"git.horse/vapronva/concave/router/bigbrain/k8sclient"
	"git.horse/vapronva/concave/router/bigbrain/registry"
)

type fleet struct {
	mu    sync.Mutex
	calls []string
	stall map[string]bool
	urls  map[string]string
}

func newFleet(t *testing.T, pods ...string) *fleet {
	t.Helper()
	f := &fleet{stall: map[string]bool{}, urls: map[string]string{}}
	for _, pod := range pods {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			f.mu.Lock()
			f.calls = append(f.calls, pod+r.URL.Path)
			stall := f.stall[pod+r.URL.Path]
			f.mu.Unlock()
			if stall {
				<-r.Context().Done()
				return
			}
			w.WriteHeader(http.StatusAccepted)
		}))
		t.Cleanup(srv.Close)
		f.urls[pod] = srv.URL
	}
	return f
}

func (f *fleet) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.calls
	f.calls = nil
	return out
}

func (f *fleet) at(o observation) observation {
	o.be = k8sclient.Backend{Pod: o.be.Pod, URL: f.urls[o.be.Pod], Priority: o.be.Priority, Restarts: o.be.Restarts}
	return o
}

func TestScenario_ActuationAcrossTicks(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "primary", "standby", "stuck", "zombie")
	f.stall["stuck/instance/demote"] = true
	reg := registry.New()
	reg.EnsureDeployment("dev", "convex-dev")
	c := New(
		withConfig(func(c *Config) { c.ActuationTimeout = 300 * time.Millisecond }),
		nil,
		backend.New(nil),
		reg,
		quietLogger(),
	)
	st := &deploymentState{}
	t0 := time.Unix(1000, 0)
	tick := func(at time.Duration, in ...observation) {
		for i := range in {
			in[i] = f.at(in[i])
		}
		c.step(context.Background(), "dev", "convex-dev", st, in, t0.Add(at))
	}
	expect := func(step string, want ...string) {
		t.Helper()
		got := f.take()
		if len(got) != len(want) {
			t.Fatalf("%s: calls %v, want %v", step, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: calls %v, want %v", step, got, want)
			}
		}
	}
	leader := withPriority(obs("standby", true, 100, 10), 0)
	primary := withPriority(obs("primary", false, 100, -1), 100)
	tick(0, leader, primary, obs("stuck", true, 100, 8), obs("zombie", true, 100, 9))
	if ev, ok := reg.Leader("dev"); !ok || ev.LeaderPod != "standby" {
		t.Fatalf("the credited leader must be published, got %+v", ev)
	}
	expect("split brain, a stalled demote does not starve the next", "stuck/instance/demote", "zombie/instance/demote")
	tick(16*time.Second, leader, primary)
	expect("failback past the window", "primary/instance/promote")
	tick(18*time.Second, leader, primary)
	expect("an admitted failback promote restarts the clock")
	st.setDiscoveryDown(true)
	tick(32*time.Second, leader, primary)
	expect("a discovery failure restarts the failback clock")
	a := withPriority(obs("primary", false, 100, -1), 100)
	b := withPriority(obs("standby", false, 100, -1), 0)
	gone := unreachable("standby")
	gone.refused = true
	for i := range 3 {
		tick(time.Duration(40+2*i)*time.Second, a, gone)
	}
	expect("leaderless debounce then promote the preferred pod", "primary/instance/promote")
	tick(46*time.Second, unreachable("primary"), b)
	expect("an accepted promote seeds the transition memory through a blip")
	tick(48*time.Second, a, b)
	expect("a failed promotion rotates to the next candidate", "standby/instance/promote")
	f.mu.Lock()
	f.stall["standby/instance/promote"] = true
	f.mu.Unlock()
	tick(50*time.Second, a, b)
	expect("rotation returns to the least recently attempted", "primary/instance/promote")
	tick(52*time.Second, a, b)
	expect("standby promote stalls", "standby/instance/promote")
	tick(54*time.Second, a, unreachable("standby"))
	expect("a sent promote with an unknown outcome seeds the memory")
	tick(56*time.Second, withPriority(obs("primary", true, 100, 20), 100), b)
	for i := range 3 {
		tick(time.Duration(58+2*i)*time.Second, unreachable("primary"), b)
	}
	expect("an unreachable incumbent is held through its grace")
}

func TestScenario_LeaderlessPublication(t *testing.T) {
	t.Parallel()
	type outcome int
	const (
		noCandidate outcome = iota
		promoteAccepted
		promoteAborted
	)
	uncredited := withUnverified(obs("P", true, 100, 5), 90)
	follower := withTailer(obs("P", false, 100, -1), false)
	cases := []struct {
		name      string
		incumbent observation
		fresh     bool
		candidate outcome
		want      []string
	}{
		{"uncredited leader, no candidate", uncredited, false, noCandidate, []string{"P"}},
		{"uncredited leader, promote accepted", uncredited, false, promoteAccepted, []string{"P", "S"}},
		{"timed out past the hold, promote aborted", unreachable("P"), false, promoteAborted, []string{"P"}},
		{"reports follower, promote accepted", follower, false, promoteAccepted, []string{"P", "503", "S"}},
		{"fresh bigbrain, uncredited leader, no candidate", uncredited, true, noCandidate, []string{"425"}},
		{"fresh bigbrain, timed out, promote aborted", unreachable("P"), true, promoteAborted, []string{"425"}},
		{"fresh bigbrain, timed out, promote accepted", unreachable("P"), true, promoteAccepted, []string{"425", "S"}},
	}
	t0 := time.Unix(1000, 0)
	for _, tc := range cases {
		f := newFleet(t, "P", "S")
		reg := registry.New()
		reg.EnsureDeployment("dev", "convex-dev")
		c := New(DefaultConfig(), nil, backend.New(nil), reg, quietLogger())
		st := &deploymentState{}
		promoted := false
		var got []string
		tick := func(i int, incumbent observation) {
			in := []observation{f.at(withPriority(incumbent, 100))}
			if tc.candidate != noCandidate {
				in = append(in, f.at(obs("S", promoted, 100, 9)))
			}
			c.step(context.Background(), "dev", "convex-dev", st, in, t0.Add(time.Duration(i)*DefaultInterval))
			calls := f.take()
			promoted = promoted || tc.candidate == promoteAccepted && slices.Contains(calls, "S/instance/promote")
			pub := "425"
			if ev, ok := reg.Leader("dev"); ok {
				pub = ev.LeaderPod
			} else if reg.Published("dev") {
				pub = "503"
			}
			if len(got) == 0 || got[len(got)-1] != pub {
				got = append(got, pub)
			}
		}
		if !tc.fresh {
			tick(0, obs("P", true, 100, 5))
		}
		for i := 1; i <= 40; i++ {
			tick(i, tc.incumbent)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: published %v, want %v", tc.name, got, tc.want)
		}
	}
}
