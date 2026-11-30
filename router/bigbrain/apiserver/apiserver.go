package apiserver

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/spf13/pflag"
	"sigs.k8s.io/custom-metrics-apiserver/pkg/cmd"
)

const (
	adapterName  = "bigbrain-custom-metrics"
	retryInitial = time.Second
	retryCap     = time.Minute
)

func Run(ctx context.Context, securePort int, prov *FunrunProvider, log *slog.Logger) {
	args := []string{fmt.Sprintf("--secure-port=%d", securePort), "--cert-dir="}
	log.InfoContext(ctx, "bigbrain: custom-metrics apiserver starting",
		"securePort", securePort, "metric", MetricName)
	for backoff := retryInitial; ; backoff = min(backoff+backoff, retryCap) {
		err := serve(ctx, args, prov)
		if ctx.Err() != nil {
			return
		}
		log.ErrorContext(ctx, "bigbrain: custom-metrics apiserver failed; retrying",
			"err", err, "retryIn", backoff.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

func serve(ctx context.Context, args []string, prov *FunrunProvider) error {
	base := &cmd.AdapterBase{Name: adapterName, FlagSet: pflag.NewFlagSet(adapterName, pflag.ContinueOnError)}
	base.WithCustomMetrics(prov)
	if err := base.Flags().Parse(args); err != nil {
		return fmt.Errorf("custom-metrics apiserver flags: %w", err)
	}
	defer func() {
		if ln := base.SecureServing.Listener; ln != nil {
			_ = ln.Close()
		}
	}()
	return base.Run(ctx)
}
