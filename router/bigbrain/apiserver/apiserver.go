package apiserver

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/spf13/pflag"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/custom-metrics-apiserver/pkg/cmd"
)

const (
	adapterName       = "bigbrain-custom-metrics"
	authConfigMap     = "extension-apiserver-authentication"
	authConfigTimeout = 10 * time.Second
	retryInitial      = time.Second
	retryCap          = time.Minute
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
	if err := readAuthConfig(ctx, base); err != nil {
		return fmt.Errorf("custom-metrics apiserver authentication config: %w", err)
	}
	defer func() {
		if ln := base.SecureServing.Listener; ln != nil {
			_ = ln.Close()
		}
	}()
	return base.Run(ctx)
}

func readAuthConfig(ctx context.Context, base *cmd.AdapterBase) error {
	rc, err := base.ClientConfig()
	if err != nil {
		return err
	}
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, authConfigTimeout)
	defer cancel()
	_, err = cs.CoreV1().ConfigMaps(metav1.NamespaceSystem).Get(ctx, authConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
