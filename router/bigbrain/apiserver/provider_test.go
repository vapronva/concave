package apiserver

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/custom-metrics-apiserver/pkg/provider"
)

func TestProviderReplaceWithEmptyClearsCache(t *testing.T) {
	t.Parallel()
	p := NewProvider()
	pod := types.NamespacedName{Namespace: "ns", Name: "funrun-0"}
	p.replace(map[types.NamespacedName]podSample{
		pod: {labels: labels.Set{}, value: milliPercent(42), ts: time.Now()},
	})
	if _, err := p.GetMetricByName(context.Background(), pod, funrunMetric(), labels.Everything()); err != nil {
		t.Fatalf("fresh sample must be served: %v", err)
	}
	p.replace(map[types.NamespacedName]podSample{})
	if _, err := p.GetMetricByName(context.Background(), pod, funrunMetric(), labels.Everything()); err == nil {
		t.Fatal("a fully failed scrape cycle must clear the cache, not freeze it")
	}
	list, err := p.GetMetricBySelector(
		context.Background(),
		"ns",
		labels.Everything(),
		funrunMetric(),
		labels.Everything(),
	)
	if err != nil {
		t.Fatalf("selector query: %v", err)
	}
	if len(list.Items) != 0 {
		t.Fatalf("cleared cache must serve no items, got %d", len(list.Items))
	}
}

func TestProviderRejectsNonPodResource(t *testing.T) {
	t.Parallel()
	p := NewProvider()
	pod := types.NamespacedName{Namespace: "ns", Name: "funrun-0"}
	p.replace(map[types.NamespacedName]podSample{
		pod: {labels: labels.Set{}, value: milliPercent(42), ts: time.Now()},
	})
	info := provider.CustomMetricInfo{
		GroupResource: schema.GroupResource{Resource: "services"},
		Namespaced:    true,
		Metric:        MetricName,
	}
	if _, err := p.GetMetricByName(context.Background(), pod, info, labels.Everything()); err == nil {
		t.Fatal("GetMetricByName must reject non-pod resources")
	}
	if _, err := p.GetMetricBySelector(
		context.Background(),
		"ns",
		labels.Everything(),
		info,
		labels.Everything(),
	); err == nil {
		t.Fatal("GetMetricBySelector must reject non-pod resources")
	}
}

func TestParsePromGauges(t *testing.T) {
	t.Parallel()
	body := `# HELP convex_funrun_isolate_busy_threads busy
convex_funrun_isolate_busy_threads{instance_name="eu 2 west"} 12
convex_funrun_isolate_total_threads 256
`
	busy, total, err := parsePromGauges(strings.NewReader(body))
	if err != nil || busy != 12 || total != 256 {
		t.Fatalf("want 12/256, got %v/%v (%v)", busy, total, err)
	}
	if _, _, err = parsePromGauges(strings.NewReader("unrelated 1\n")); err == nil {
		t.Fatal("missing gauges must error")
	}
}
