package apiserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"git.horse/vapronva/concave/router/bigbrain/k8sclient"
)

const (
	funrunHealthPort    = 8091
	healthPortName      = "health"
	isolateGaugePrefix  = "convex_funrun_isolate_"
	busyGauge           = isolateGaugePrefix + "busy_threads"
	totalGauge          = isolateGaugePrefix + "total_threads"
	scrapeTimeout       = 2 * time.Second
	listTimeout         = 5 * time.Second
	scrapeBufferInitial = 64 * 1024
	scrapeBufferMax     = 1 << 20
	metricLineMinFields = 2
)

type Scraper struct {
	cs         kubernetes.Interface
	namespaces []string
	prov       *FunrunProvider
	interval   time.Duration
	httpc      *http.Client
	log        *slog.Logger
	failing    map[types.NamespacedName]struct{}
	listDown   map[string]error
}

func NewScraper(
	cs kubernetes.Interface,
	namespaces []string,
	prov *FunrunProvider,
	interval time.Duration,
	log *slog.Logger,
) *Scraper {
	return &Scraper{
		cs:         cs,
		namespaces: namespaces,
		prov:       prov,
		interval:   interval,
		httpc:      &http.Client{Timeout: scrapeTimeout},
		log:        log,
	}
}

func (s *Scraper) Run(ctx context.Context) {
	t := time.NewTicker(s.interval)
	defer t.Stop()
	s.scrapeAll(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.scrapeAll(ctx)
		}
	}
}

func (s *Scraper) scrapeAll(ctx context.Context) {
	fresh := make(map[types.NamespacedName]podSample)
	failed := make(map[types.NamespacedName]error)
	listFailed := make(map[string]error)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, ns := range s.namespaces {
		wg.Go(func() {
			samples, errs, err := s.scrapeNamespace(ctx, ns)
			mu.Lock()
			maps.Copy(fresh, samples)
			maps.Copy(failed, errs)
			if err != nil {
				listFailed[ns] = err
			}
			mu.Unlock()
		})
	}
	wg.Wait()
	s.prov.replace(fresh)
	if ctx.Err() == nil {
		s.logListTransitions(ctx, listFailed)
		s.logTransitions(ctx, fresh, failed)
	}
}

func (s *Scraper) logListTransitions(ctx context.Context, listFailed map[string]error) {
	for ns, err := range listFailed {
		if _, known := s.listDown[ns]; !known {
			s.log.WarnContext(ctx, "scraper: list funrun pods failed", "namespace", ns, "err", err)
		}
	}
	for ns := range s.listDown {
		if _, still := listFailed[ns]; !still {
			s.log.InfoContext(ctx, "scraper: list funrun pods recovered", "namespace", ns)
		}
	}
	s.listDown = listFailed
}

func (s *Scraper) logTransitions(
	ctx context.Context,
	fresh map[types.NamespacedName]podSample,
	failed map[types.NamespacedName]error,
) {
	for pod, err := range failed {
		if _, known := s.failing[pod]; !known {
			s.log.WarnContext(ctx, "scraper: pod scrape failed; pod left out of the HPA average",
				"namespace", pod.Namespace, "pod", pod.Name, "err", err)
		}
	}
	for pod := range s.failing {
		if _, ok := fresh[pod]; ok {
			s.log.InfoContext(ctx, "scraper: pod scrape recovered", "namespace", pod.Namespace, "pod", pod.Name)
		}
	}
	failing := make(map[types.NamespacedName]struct{}, len(failed))
	for pod := range failed {
		failing[pod] = struct{}{}
	}
	for pod := range s.failing {
		if _, down := s.listDown[pod.Namespace]; down {
			failing[pod] = struct{}{}
		}
	}
	s.failing = failing
}

func (s *Scraper) scrapeNamespace(
	ctx context.Context,
	ns string,
) (map[types.NamespacedName]podSample, map[types.NamespacedName]error, error) {
	sel := fmt.Sprintf("%s=funrun", k8sclient.LabelComponent)
	lctx, cancel := context.WithTimeout(ctx, listTimeout)
	pods, err := s.cs.CoreV1().Pods(ns).List(lctx, metav1.ListOptions{LabelSelector: sel, ResourceVersion: "0"})
	cancel()
	if err != nil {
		return nil, nil, err
	}
	out := make(map[types.NamespacedName]podSample, len(pods.Items))
	failed := make(map[types.NamespacedName]error)
	var mu sync.Mutex
	var wg sync.WaitGroup
	now := time.Now()
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp != nil || p.Status.PodIP == "" || !k8sclient.PodReady(p) {
			continue
		}
		wg.Go(func() {
			name := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
			busy, total, perr := s.scrapePod(ctx, p.Status.PodIP, healthPort(p))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case perr != nil:
				failed[name] = perr
			case total > 0:
				out[name] = podSample{labels: labels.Set(p.Labels), value: milliPercent(100 * busy / total), ts: now}
			}
		})
	}
	wg.Wait()
	return out, failed, nil
}

func healthPort(p *corev1.Pod) int {
	for i := range p.Spec.Containers {
		for _, port := range p.Spec.Containers[i].Ports {
			if port.Name == healthPortName {
				return int(port.ContainerPort)
			}
		}
	}
	return funrunHealthPort
}

func (s *Scraper) scrapePod(ctx context.Context, podIP string, port int) (float64, float64, error) {
	addr := net.JoinHostPort(podIP, strconv.Itoa(port))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		return 0, 0, err
	}
	resp, err := s.httpc.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, fmt.Errorf("status %d", resp.StatusCode)
	}
	return parsePromGauges(resp.Body)
}

func parsePromGauges(r io.Reader) (float64, float64, error) {
	var busy, total float64
	var haveBusy, haveTotal bool
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, scrapeBufferInitial), scrapeBufferMax)
	for sc.Scan() {
		line := sc.Bytes()
		if !bytes.HasPrefix(line, []byte(isolateGaugePrefix)) {
			continue
		}
		name, valStr, ok := cutMetricLine(string(line))
		if !ok {
			continue
		}
		switch name {
		case busyGauge:
			if v, err := strconv.ParseFloat(valStr, 64); err == nil {
				busy, haveBusy = v, true
			}
		case totalGauge:
			if v, err := strconv.ParseFloat(valStr, 64); err == nil {
				total, haveTotal = v, true
			}
		}
	}
	if err := sc.Err(); err != nil {
		return 0, 0, err
	}
	if !haveBusy || !haveTotal {
		return 0, 0, errors.New("funrun isolate gauges missing from /metrics")
	}
	return busy, total, nil
}

func cutMetricLine(line string) (string, string, bool) {
	fields := strings.Fields(line)
	if len(fields) < metricLineMinFields {
		return "", "", false
	}
	name := fields[0]
	if i := strings.IndexByte(name, '{'); i >= 0 {
		name = name[:i]
	}
	return name, fields[1], true
}
