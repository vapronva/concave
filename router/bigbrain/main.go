package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"

	"git.horse/vapronva/concave/router/bigbrain/apiserver"
	"git.horse/vapronva/concave/router/bigbrain/backend"
	"git.horse/vapronva/concave/router/bigbrain/election"
	"git.horse/vapronva/concave/router/bigbrain/insights"
	"git.horse/vapronva/concave/router/bigbrain/k8sclient"
	"git.horse/vapronva/concave/router/bigbrain/registry"
	"git.horse/vapronva/concave/router/bigbrain/server"
)

const (
	defaultAddr            = ":8081"
	defaultInsightsRingCap = 50_000
	readHeaderTimeout      = 10 * time.Second
	readTimeout            = 15 * time.Second
	idleTimeout            = 60 * time.Second
	maxHeaderBytes         = 64 * 1024
	shutdownTimeout        = 10 * time.Second
	actuationDrainSlack    = 5 * time.Second

	defaultMetricsAPIServerPort = 6443
	metricsScrapeInterval       = 5 * time.Second
)

func main() {
	os.Exit(run())
}

func run() int {
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)
	klog.SetSlogLogger(log)
	addr := env("BIGBRAIN_ADDR", defaultAddr)
	reg, controlPlaneTokens, usageTokens, err := buildRegistry(env("BIGBRAIN_DEPLOYMENTS", ""), log)
	if err != nil {
		return 1
	}
	k8s, err := k8sclient.New()
	if err != nil {
		log.Error("bigbrain: kubernetes client unavailable", "err", err)
		return 1
	}
	cfg := electionConfigFromEnv()
	insightsRingCap := envInt("BIGBRAIN_INSIGHTS_RING_CAP", defaultInsightsRingCap)
	if err = validateRuntimeConfig(insightsRingCap, log); err != nil {
		return 1
	}
	ctrl := election.New(cfg, k8s, backend.New(controlPlaneTokens), reg, log)
	ins := insights.New(insightsRingCap)
	srv := server.New(reg, ins, usageTokens, log)
	if len(usageTokens) == 0 {
		log.Warn("bigbrain: insights disabled because no deployment usage tokens are configured")
	} else {
		log.Info("bigbrain: insights enabled", "deployments", len(usageTokens), "ringCap", insightsRingCap)
	}
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	metricsDone := startMetricsAPIServer(ctx, k8s, reg, log)
	ctrlDone := runController(ctx, ctrl)
	serveErr := make(chan error, 1)
	go func() {
		log.Info("bigbrain: listening", "addr", addr)
		serr := httpSrv.ListenAndServe()
		if serr != nil && !errors.Is(serr, http.ErrServerClosed) {
			log.Error("bigbrain: http server failed", "err", serr)
			serveErr <- serr
			stop()
			return
		}
		serveErr <- nil
	}()
	<-ctx.Done()
	shutdown(httpSrv, srv, ctrlDone, metricsDone, cfg.ActuationTimeout+actuationDrainSlack, log)
	if <-serveErr != nil {
		return 1
	}
	return 0
}

func electionConfigFromEnv() election.Config {
	cfg := election.DefaultConfig()
	cfg.FailbackEnabled = envBool("BIGBRAIN_FAILBACK_ENABLED", cfg.FailbackEnabled)
	return cfg
}

func buildRegistry(
	bootstrap string,
	log *slog.Logger,
) (*registry.Registry, map[string]string, map[string]string, error) {
	deployments, err := parseDeployments(bootstrap)
	if err != nil {
		log.Error("bigbrain: invalid BIGBRAIN_DEPLOYMENTS", "err", err)
		return nil, nil, nil, err
	}
	if len(deployments) == 0 {
		log.Error("bigbrain: refusing to start without registered deployments")
		return nil, nil, nil, errors.New("no registered deployments")
	}
	reg := registry.New()
	for _, d := range deployments {
		reg.EnsureDeployment(d.name, d.namespace)
		log.Info("bigbrain: registered bootstrap deployment", "name", d.name, "namespace", d.namespace)
	}
	controlPlaneTokens, usageTokens, err := loadDeploymentTokens(deployments, log)
	if err != nil {
		log.Error("bigbrain: invalid deployment tokens", "err", err)
		return nil, nil, nil, err
	}
	return reg, controlPlaneTokens, usageTokens, nil
}

func validateRuntimeConfig(insightsRingCap int, log *slog.Logger) error {
	if insightsRingCap <= 0 {
		err := fmt.Errorf("insights ring cap must be > 0, got %d", insightsRingCap)
		log.Error("bigbrain: invalid BIGBRAIN_INSIGHTS_RING_CAP", "err", err)
		return err
	}
	return nil
}

func shutdown(
	httpSrv *http.Server,
	srv *server.Server,
	ctrlDone, metricsDone <-chan struct{},
	actuationDrain time.Duration,
	log *slog.Logger,
) {
	log.Info("bigbrain: shutting down")
	srv.Shutdown()
	shutCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if serr := httpSrv.Shutdown(shutCtx); serr != nil {
		log.Error("bigbrain: http shutdown failed", "err", serr)
	}
	drainCtx, drainCancel := context.WithTimeout(context.Background(), actuationDrain)
	defer drainCancel()
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-ctrlDone:
		case <-drainCtx.Done():
			log.Error("bigbrain: election shutdown timed out", "err", drainCtx.Err())
		}
	})
	if metricsDone != nil {
		wg.Go(func() {
			select {
			case <-metricsDone:
			case <-drainCtx.Done():
			}
		})
	}
	wg.Wait()
}

func startMetricsAPIServer(
	ctx context.Context,
	k8s *k8sclient.Client,
	reg *registry.Registry,
	log *slog.Logger,
) <-chan struct{} {
	if !envBool("BIGBRAIN_METRICS_APISERVER_ENABLED", false) {
		return nil
	}
	prov := apiserver.NewProvider()
	seen := make(map[string]struct{}, len(reg.Names()))
	namespaces := make([]string, 0, len(reg.Names()))
	for _, name := range reg.Names() {
		ns, ok := reg.Namespace(name)
		if !ok {
			continue
		}
		if _, dup := seen[ns]; dup {
			continue
		}
		seen[ns] = struct{}{}
		namespaces = append(namespaces, ns)
	}
	securePort := envInt("BIGBRAIN_METRICS_APISERVER_PORT", defaultMetricsAPIServerPort)
	if securePort < 1 || securePort > 65535 {
		badEnv("BIGBRAIN_METRICS_APISERVER_PORT", strconv.Itoa(securePort), errors.New("must be in 1..65535"))
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		apiserver.NewScraper(k8s.Clientset(), namespaces, prov, metricsScrapeInterval, log).Run(ctx)
	})
	wg.Go(func() {
		apiserver.Run(ctx, securePort, prov, log)
	})
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	log.InfoContext(ctx, "bigbrain: custom-metrics apiserver enabled", "port", securePort)
	return done
}

func runController(ctx context.Context, ctrl *election.Controller) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctrl.Run(ctx)
	}()
	return done
}

func loadDeploymentTokens(
	deployments []deploymentRef,
	log *slog.Logger,
) (map[string]string, map[string]string, error) {
	controlPlaneTokens := make(map[string]string, len(deployments))
	controlPlaneOwner := make(map[string]string, len(deployments))
	usageTokens := make(map[string]string, len(deployments))
	for i, d := range deployments {
		name := fmt.Sprintf("BIGBRAIN_CONTROL_PLANE_TOKEN_%d", i)
		token := env(name, "")
		if token == "" {
			return nil, nil, fmt.Errorf("deployment %s (index %d) has no %s", d.name, i, name)
		}
		if !headerSafe(token) {
			return nil, nil, fmt.Errorf("%s contains whitespace or control characters", name)
		}
		controlPlaneTokens[d.name] = token
		controlPlaneOwner[token] = d.name
		name = fmt.Sprintf("BIGBRAIN_USAGE_TOKEN_%d", i)
		if usage := env(name, ""); usage != "" {
			if !headerSafe(usage) {
				return nil, nil, fmt.Errorf("%s contains whitespace or control characters", name)
			}
			usageTokens[d.name] = usage
		}
	}
	if shared := sharedTokens(deployments, controlPlaneTokens); len(shared) > 0 {
		return nil, nil, fmt.Errorf("deployments %v share a control-plane token", shared)
	}
	for _, d := range deployments {
		if owner, ok := controlPlaneOwner[usageTokens[d.name]]; ok && owner != d.name {
			return nil, nil, fmt.Errorf("usage token of %s is the control-plane token of %s", d.name, owner)
		}
	}
	for _, names := range sharedTokens(deployments, usageTokens) {
		log.Error("bigbrain: deployments share a usage token; their usage endpoints stay closed", "deployments", names)
		for _, name := range names {
			delete(usageTokens, name)
		}
	}
	return controlPlaneTokens, usageTokens, nil
}

func sharedTokens(deployments []deploymentRef, tokens map[string]string) [][]string {
	byToken := make(map[string][]string, len(tokens))
	for _, d := range deployments {
		if token, ok := tokens[d.name]; ok {
			byToken[token] = append(byToken[token], d.name)
		}
	}
	var shared [][]string
	for _, d := range deployments {
		if names := byToken[tokens[d.name]]; len(names) > 1 && names[0] == d.name {
			shared = append(shared, names)
		}
	}
	return shared
}

func headerSafe(token string) bool {
	return !strings.ContainsFunc(token, func(r rune) bool { return r <= ' ' || r == 0x7f })
}

type deploymentRef struct{ name, namespace string }

func parseDeployments(s string) ([]deploymentRef, error) {
	var out []deploymentRef
	seen := make(map[string]struct{})
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, ns, ok := strings.Cut(part, "=")
		name = strings.TrimSpace(name)
		if name == "" {
			return nil, fmt.Errorf("deployment entry %q has an empty name", part)
		}
		if errs := validation.IsValidLabelValue(name); len(errs) > 0 {
			return nil, fmt.Errorf(
				"deployment name %q must be a Kubernetes label value: %s",
				name,
				strings.Join(errs, "; "),
			)
		}
		ns = strings.TrimSpace(ns)
		if !ok || ns == "" {
			ns = name
		}
		if errs := validation.IsDNS1123Label(ns); len(errs) > 0 {
			return nil, fmt.Errorf(
				"deployment %q namespace %q must be a DNS label: %s",
				name,
				ns,
				strings.Join(errs, "; "),
			)
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("duplicate deployment name %q", name)
		}
		seen[name] = struct{}{}
		out = append(out, deploymentRef{name: name, namespace: ns})
	}
	return out, nil
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func envInt(k string, d int) int {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		badEnv(k, v, err)
	}
	return n
}

func envBool(k string, d bool) bool {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		badEnv(k, v, err)
	}
	return b
}

func badEnv(k, v string, err error) {
	fmt.Fprintf(os.Stderr, "bigbrain: invalid %s=%q: %v\n", k, v, err)
	os.Exit(1)
}
