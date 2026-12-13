package apiserver

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func funrunPod(ns, name string, port int) *corev1.Pod {
	return &corev1.Pod{
		Name:      name,
		Namespace: ns,
		Labels:    map[string]string{"convex/component": "funrun"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Ports: []corev1.ContainerPort{{Name: healthPortName, ContainerPort: int32(port)}},
			}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "127.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func metricsServerPort(t *testing.T, body string) int {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().(*net.TCPAddr).Port
}

func cachedPods(prov *FunrunProvider, names ...types.NamespacedName) map[types.NamespacedName]bool {
	out := make(map[types.NamespacedName]bool, len(names))
	for _, name := range names {
		_, err := prov.GetMetricByName(context.Background(), name, funrunMetric(), labels.Everything())
		out[name] = err == nil
	}
	return out
}

func TestScrapeAll_MergesAcrossNamespaces(t *testing.T) {
	t.Parallel()
	port := metricsServerPort(t, "convex_funrun_isolate_busy_threads 12\nconvex_funrun_isolate_total_threads 24\n")
	cs := fake.NewClientset(funrunPod("ns1", "funrun-a", port), funrunPod("ns2", "funrun-b", port))
	prov := NewProvider()
	s := NewScraper(cs, []string{"ns1", "ns2"}, prov, time.Hour, slog.New(slog.DiscardHandler))
	s.scrapeAll(context.Background())
	a := types.NamespacedName{Namespace: "ns1", Name: "funrun-a"}
	b := types.NamespacedName{Namespace: "ns2", Name: "funrun-b"}
	if got := cachedPods(prov, a, b); !got[a] || !got[b] {
		t.Fatalf("both namespaces must be merged into the cache, got %v", got)
	}
	v, err := prov.GetMetricByName(context.Background(), a, funrunMetric(), labels.Everything())
	if err != nil {
		t.Fatalf("GetMetricByName: %v", err)
	}
	if v.Value.MilliValue() != 50_000 {
		t.Fatalf("want 50%% utilization (50000m), got %s", v.Value.String())
	}
	broken := metricsServerPort(t, "")
	s.cs = fake.NewClientset(funrunPod("ns1", "funrun-a", broken), funrunPod("ns2", "funrun-b", broken))
	s.scrapeAll(context.Background())
	if got := cachedPods(prov, a, b); got[a] || got[b] {
		t.Fatalf("a cycle whose every scrape fails must clear the cache, not freeze it, got %v", got)
	}
	list, err := prov.GetMetricBySelector(
		context.Background(),
		"ns1",
		labels.Everything(),
		funrunMetric(),
		labels.Everything(),
	)
	if err != nil || list.Items == nil || len(list.Items) != 0 {
		t.Fatalf("a cleared cache must serve a non-nil empty list, got %+v err=%v", list, err)
	}
}

func TestScrapeAll_ZeroTotalThreadsDropsPodFromCache(t *testing.T) {
	t.Parallel()
	port := metricsServerPort(t, "convex_funrun_isolate_busy_threads 0\nconvex_funrun_isolate_total_threads 0\n")
	cs := fake.NewClientset(funrunPod("ns1", "funrun-cold", port))
	prov := NewProvider()
	s := NewScraper(cs, []string{"ns1"}, prov, time.Hour, slog.New(slog.DiscardHandler))
	s.scrapeAll(context.Background())
	cold := types.NamespacedName{Namespace: "ns1", Name: "funrun-cold"}
	if got := cachedPods(prov, cold); got[cold] {
		t.Fatal("a pod reporting total_threads=0 must be dropped from the cache (div-by-zero guard), not published")
	}
}
