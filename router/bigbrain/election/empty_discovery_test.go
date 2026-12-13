package election

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"git.horse/vapronva/concave/router/bigbrain/k8sclient"
	"git.horse/vapronva/concave/router/bigbrain/registry"
)

func emptyDiscoveryController(t *testing.T, debounce int) (*Controller, *registry.Registry, *deploymentState) {
	t.Helper()
	k8s := k8sclient.NewFromInterface(fake.NewClientset())
	reg := registry.New()
	reg.EnsureDeployment("dev", "convex-dev")
	c := New(withConfig(func(c *Config) { c.EmptyDiscoveryDebounce = debounce }), k8s, nil, reg, quietLogger())
	return c, reg, &deploymentState{}
}

func TestReconcile_EmptyDiscoveryDebounceClearsRetainedLeader(t *testing.T) {
	t.Parallel()
	const debounce = 3
	c, reg, st := emptyDiscoveryController(t, debounce)
	ctx := context.Background()
	c.setLeader("dev", st, "backend-0", "http://10.0.0.1:3210")
	for i := 1; i < debounce; i++ {
		c.reconcile(ctx, "dev", st)
		if pod, ok := leaderOf(t, reg); !ok || pod != "backend-0" {
			t.Fatalf("tick %d < debounce %d: last-known leader must be retained, got %q ok=%v",
				i, debounce, pod, ok)
		}
	}
	c.reconcile(ctx, "dev", st)
	if pod, ok := leaderOf(t, reg); ok {
		t.Fatalf("stale leader %q must be cleared after the empty-discovery debounce", pod)
	}
	if !reg.Published("dev") {
		t.Fatal("the leaderless publish must keep the deployment published")
	}
	if incumbent, streak := st.incumbentPod, st.leaderlessStreak; incumbent != "" || streak != 0 {
		t.Fatalf("retained leader state must be cleared, got incumbent=%q leaderlessStreak=%d", incumbent, streak)
	}
	c.commitState(st, decision{liveLeaderCount: 1}, false, time.Now())
	if st.emptyStreak != 0 {
		t.Fatalf("non-empty discovery must reset the empty streak, got %d", st.emptyStreak)
	}
}

func TestReconcile_DiscoveryErrorsNeverTriggerEmptyDebounce(t *testing.T) {
	t.Parallel()
	const debounce = 2
	cs := fake.NewClientset()
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver down")
	})
	k8s := k8sclient.NewFromInterface(cs)
	reg := registry.New()
	reg.EnsureDeployment("dev", "convex-dev")
	c := New(withConfig(func(c *Config) { c.EmptyDiscoveryDebounce = debounce }), k8s, nil, reg, quietLogger())
	st := &deploymentState{emptyStreak: debounce - 1}
	ctx := context.Background()
	c.setLeader("dev", st, "backend-0", "http://10.0.0.1:3210")
	for range debounce * 3 {
		c.reconcile(ctx, "dev", st)
	}
	if pod, ok := leaderOf(t, reg); !ok || pod != "backend-0" {
		t.Fatalf("discovery errors must keep the last-known leader, got %q ok=%v", pod, ok)
	}
	if st.emptyStreak != 0 {
		t.Fatalf("a discovery error must break the empty streak, got %d", st.emptyStreak)
	}
}
