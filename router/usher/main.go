package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	bodyReadLimit           = 4096
	defaultMaxBodyBytes     = 200_000_000
	followerGateHeader      = "X-Concave-Follower-Gate"
	upstreamDialTimeout     = 5 * time.Second
	upstreamKeepAlive       = 15 * time.Second
	upstreamKeepAliveProbes = 3
	upstreamHalfCloseMillis = int(upstreamKeepAlive * (1 + upstreamKeepAliveProbes) / time.Millisecond)
	sockoptTCPUserTimeout   = 0x12
	resolveTimeout          = 3 * time.Second
	resolveInterval         = 60 * time.Second
	nudgeCoalesceInterval   = 1 * time.Second
	fastResolveInterval     = 5 * time.Second
	readHeaderTimeout       = 10 * time.Second
	idleTimeout             = 150 * time.Second
	shutdownTimeout         = 10 * time.Second
	streamBackoffInitial    = 1 * time.Second
	streamBackoffCap        = 15 * time.Second
	streamHealthyAfter      = 30 * time.Second
	streamIdleTimeout       = 75 * time.Second
	maxClientVersionBytes   = 128
	healthzPath             = "/usher/healthz"
	readyzPath              = "/usher/readyz"
	maxHeaderBytes          = 64 * 1024
	proxyBufferSize         = 32 * 1024
	bodyReadGrace           = 30 * time.Second
	bodyMinRate             = 4096
)

var (
	errFollowerGate = errors.New("follower gate")
	labelValueRe    = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9._-]{0,61}[A-Za-z0-9])?$`)
	hostnameRe      = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$`)
)

type deploymentCfg struct {
	Host     string `json:"host"`
	SiteHost string `json:"siteHost"`
	Name     string `json:"name"`
}

type config struct {
	Deployments []deploymentCfg `json:"deployments"`
}

type leaderResponse struct {
	LeaderURL string `json:"leaderUrl"`
	Seq       uint64 `json:"seq"`
	Epoch     uint64 `json:"epoch"`
}

type route struct {
	tracker *tracker
	site    bool
}

type tracker struct {
	host           string
	siteHost       string
	name           string
	bigbrainURL    string
	maxBodyBytes   int64
	streamIdle     time.Duration
	bodyGrace      time.Duration
	bodyRate       int64
	client         *http.Client
	proxyTransport *http.Transport
	resolveCh      chan struct{}
	resolveMu      sync.Mutex
	nextResolve    time.Time
	pollGate       stateGate
	streamGate     stateGate
	upstreamErrLog logThrottle
	noLeaderLog    logThrottle
	proxyBuffers   bufferPool
	resolved       atomic.Bool
	applyMu        sync.Mutex
	mu             sync.RWMutex
	lastAppliedSeq uint64
	lastEpoch      uint64
	leaderURL      string
	proxy          *httputil.ReverseProxy
	siteProxy      *httputil.ReverseProxy
}

type stateGate struct {
	down atomic.Bool
}

func (g *stateGate) fail() bool {
	return g.down.CompareAndSwap(false, true)
}

func (g *stateGate) ok() bool {
	return g.down.CompareAndSwap(true, false)
}

func newProxyTransport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone() //nolint:errcheck // usher never replaces http.DefaultTransport
	tr.Proxy = nil
	tr.DisableCompression = true
	tr.MaxIdleConns = 1024
	tr.MaxIdleConnsPerHost = 512
	d := &net.Dialer{
		Timeout: upstreamDialTimeout,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     upstreamKeepAlive,
			Interval: upstreamKeepAlive,
			Count:    upstreamKeepAliveProbes,
		},
	}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := d.DialContext(ctx, network, addr)
		if tc, ok := c.(*net.TCPConn); ok {
			return upstreamConn{tc}, nil
		}
		return c, err
	}
	return tr
}

type upstreamConn struct{ *net.TCPConn }

func (c upstreamConn) CloseWrite() error {
	if raw, err := c.SyscallConn(); err == nil {
		_ = raw.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, sockoptTCPUserTimeout, upstreamHalfCloseMillis)
		})
	}
	return c.TCPConn.CloseWrite()
}

type bufferPool struct{ pool sync.Pool }

func (p *bufferPool) Get() []byte {
	if b, ok := p.pool.Get().(*[]byte); ok {
		return *b
	}
	return make([]byte, proxyBufferSize)
}

func (p *bufferPool) Put(b []byte) { p.pool.Put(&b) }

type logThrottle struct {
	mu   sync.Mutex
	last time.Time
}

func (l *logThrottle) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Since(l.last) < time.Second {
		return false
	}
	l.last = time.Now()
	return true
}

func (t *tracker) newReverseProxy(u *url.URL) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(u)
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			pr.Out.Header["X-Forwarded-For"] = pr.In.Header["X-Forwarded-For"]
			pr.SetXForwarded()
			if proto := pr.In.Header.Get("X-Forwarded-Proto"); proto != "" {
				pr.Out.Header.Set("X-Forwarded-Proto", proto)
			}
			pr.Out.Host = pr.In.Host
		},
		Transport:     t.proxyTransport,
		BufferPool:    &t.proxyBuffers,
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				panic(http.ErrAbortHandler)
			}
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				http.Error(w, "request entity too large", http.StatusRequestEntityTooLarge)
				return
			}
			if pb, ok := r.Body.(*pacedBody); ok && pb.clientErr(err) {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			if !errors.Is(err, errFollowerGate) && t.upstreamErrLog.allow() {
				log.Printf("usher: %s upstream error: %v", t.host, err)
			}
			t.nudgeResolve()
			w.Header().Set("Retry-After", "1")
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		},
		ModifyResponse: func(resp *http.Response) error {
			gated := resp.Header.Get(followerGateHeader) != ""
			resp.Header.Del(followerGateHeader)
			if resp.StatusCode == http.StatusMisdirectedRequest && gated {
				return errFollowerGate
			}
			return nil
		},
	}
}

func (t *tracker) applyLeader(lr leaderResponse, fromPoll bool) bool {
	t.applyMu.Lock()
	defer t.applyMu.Unlock()
	var u *url.URL
	if lr.LeaderURL != "" {
		var err error
		u, err = url.ParseRequestURI(lr.LeaderURL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			log.Printf("usher: %s bad leader url %q: %v", t.host, lr.LeaderURL, err)
			return false
		}
	}
	change, ok := t.swapLeader(lr, u, fromPoll)
	if ok {
		log.Printf("usher: %s %s", t.host, change)
	}
	return ok
}

func (t *tracker) swapLeader(lr leaderResponse, u *url.URL, fromPoll bool) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if lr.Epoch != t.lastEpoch {
		if !fromPoll {
			t.wakeResolve()
			return "", false
		}
		t.lastEpoch = lr.Epoch
		t.lastAppliedSeq = 0
	}
	if lr.Seq <= t.lastAppliedSeq {
		return "", false
	}
	t.lastAppliedSeq = lr.Seq
	if lr.LeaderURL == t.leaderURL {
		return "", false
	}
	t.proxyTransport.CloseIdleConnections()
	if u == nil {
		t.leaderURL, t.proxy, t.siteProxy = "", nil, nil
		return "leader cleared (none available)", true
	}
	t.leaderURL, t.proxy = lr.LeaderURL, t.newReverseProxy(u)
	if t.siteHost == "" {
		return "leader -> " + lr.LeaderURL, true
	}
	su := *u
	su.Path = "/http"
	t.siteProxy = t.newReverseProxy(&su)
	return fmt.Sprintf("leader -> %s (site %s -> %s)", lr.LeaderURL, t.siteHost, su.String()), true
}

func (t *tracker) currentLeader(site bool) *httputil.ReverseProxy {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if site {
		return t.siteProxy
	}
	return t.proxy
}

func (t *tracker) resolveOnce(ctx context.Context) {
	lr, err := t.queryBigbrain(ctx)
	if err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) && t.pollGate.fail() {
			log.Printf("usher: %s leader poll failed: %v", t.host, err)
		}
		return
	}
	if t.pollGate.ok() {
		log.Printf("usher: %s leader poll recovered", t.host)
	}
	t.applyLeader(lr, true)
	t.resolved.Store(true)
}

func (t *tracker) queryBigbrain(ctx context.Context) (leaderResponse, error) {
	u := strings.TrimRight(t.bigbrainURL, "/") + "/registry/deployments/" + t.name + "/leader"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return leaderResponse{}, err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return leaderResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusServiceUnavailable {
		return leaderResponse{}, fmt.Errorf("bigbrain leader query: unexpected status %d", resp.StatusCode)
	}
	var lr leaderResponse
	if err = json.NewDecoder(io.LimitReader(resp.Body, bodyReadLimit)).Decode(&lr); err != nil {
		return leaderResponse{}, err
	}
	if resp.StatusCode == http.StatusServiceUnavailable && lr.Epoch == 0 {
		return leaderResponse{}, errors.New("bigbrain leader query: 503 without epoch is not authoritative")
	}
	return lr, nil
}

func (t *tracker) streamBigbrain(ctx context.Context) {
	u := strings.TrimRight(t.bigbrainURL, "/") + "/registry/deployments/" + t.name + "/leader-stream"
	backoff := streamBackoffInitial
	for {
		if t.consumeStream(ctx, u) {
			backoff = streamBackoffInitial
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		backoff = min(backoff, streamBackoffCap)
	}
}

func (t *tracker) consumeStream(ctx context.Context, u string) bool {
	idle := t.streamIdle
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	resp, err := t.openStream(sctx, u)
	if err != nil {
		if ctx.Err() == nil && t.streamGate.fail() {
			log.Printf("usher: %s leader-stream connect failed: %v", t.host, err)
			t.wakeResolve()
		}
		return false
	}
	started := time.Now()
	defer func() { _ = resp.Body.Close() }()
	if t.streamGate.ok() {
		log.Printf("usher: %s leader-stream connected", t.host)
	}
	watchdog := time.AfterFunc(idle, cancel)
	defer watchdog.Stop()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		watchdog.Reset(idle)
		t.handleStreamLine(sc.Text())
	}
	if ctx.Err() != nil {
		return false
	}
	t.streamGate.fail()
	switch {
	case sctx.Err() != nil:
		log.Printf("usher: %s leader-stream idle for %s, reconnecting", t.host, idle)
	case sc.Err() != nil:
		log.Printf("usher: %s leader-stream read error: %v", t.host, sc.Err())
	default:
		log.Printf("usher: %s leader-stream ended, reconnecting", t.host)
	}
	t.wakeResolve()
	return time.Since(started) >= streamHealthyAfter
}

func (t *tracker) openStream(ctx context.Context, u string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return resp, nil
}

func (t *tracker) handleStreamLine(line string) {
	data, ok := strings.CutPrefix(line, "data: ")
	if !ok {
		return
	}
	var ev leaderResponse
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		log.Printf("usher: %s leader-stream bad event: %v", t.host, err)
		return
	}
	t.applyLeader(ev, false)
}

func isBlockedAPIPath(p string) bool {
	for _, candidate := range []string{p, path.Clean("/" + p)} {
		c := strings.ToLower(candidate)
		if c == "/instance" || strings.HasPrefix(c, "/instance/") || c == "/http" ||
			strings.HasPrefix(c, "/http/") || c == "/metrics" || strings.HasPrefix(c, "/metrics/") ||
			c == "/readyz" {
			return true
		}
	}
	return false
}

func (t *tracker) serveHTTP(w http.ResponseWriter, r *http.Request, site bool) {
	if !site && isBlockedAPIPath(r.URL.Path) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if !allowedMethod(r.Method) {
		w.Header().Set("Allow", "GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if strings.ContainsFunc(r.Header.Get("Upgrade"), func(c rune) bool { return c < ' ' || c > '~' }) {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	for _, v := range r.Header.Values("Convex-Client") {
		if len(v) > maxClientVersionBytes {
			http.Error(w, "convex-client header too long", http.StatusBadRequest)
			return
		}
	}
	hasBody := r.Body != http.NoBody
	if t.maxBodyBytes > 0 {
		if r.ContentLength > t.maxBodyBytes {
			http.Error(w, "request entity too large", http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, t.maxBodyBytes)
	}
	if t.bodyRate > 0 && hasBody {
		r.Body = &pacedBody{
			ReadCloser: r.Body,
			rc:         http.NewResponseController(w),
			start:      time.Now(),
			grace:      t.bodyGrace,
			perByte:    time.Second / time.Duration(t.bodyRate),
		}
	}
	p := t.currentLeader(site)
	if p == nil {
		if t.noLeaderLog.allow() {
			log.Printf("usher: %s no leader available", t.host)
		}
		w.Header().Set("Retry-After", "1")
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	_ = http.NewResponseController(w).EnableFullDuplex()
	p.ServeHTTP(w, r)
}

type pacedBody struct {
	io.ReadCloser

	rc      *http.ResponseController
	start   time.Time
	grace   time.Duration
	perByte time.Duration
	n       int64
	mu      sync.Mutex
	settled bool
	err     error
}

func (b *pacedBody) Read(p []byte) (int, error) {
	b.setDeadline(b.start.Add(b.grace+time.Duration(b.n)*b.perByte), false)
	n, err := b.ReadCloser.Read(p)
	b.n += int64(n)
	switch {
	case errors.Is(err, io.EOF):
		b.setDeadline(time.Time{}, true)
	case err != nil:
		b.mu.Lock()
		b.err = err
		b.mu.Unlock()
	}
	return n, err
}

func (b *pacedBody) setDeadline(t time.Time, final bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.settled {
		return
	}
	_ = b.rc.SetReadDeadline(t)
	b.settled = final
}

func (b *pacedBody) clientErr(err error) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.err != nil && errors.Is(err, b.err)
}

func (b *pacedBody) Close() error {
	b.mu.Lock()
	b.settled = true
	b.mu.Unlock()
	return b.ReadCloser.Close()
}

func allowedMethod(method string) bool {
	switch method {
	case http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions:
		return true
	default:
		return false
	}
}

func startTracker(
	ctx context.Context,
	client *http.Client,
	bigbrainURL string,
	maxBodyBytes int64,
	d deploymentCfg,
) *tracker {
	t := &tracker{
		host:           d.Host,
		siteHost:       d.SiteHost,
		name:           d.Name,
		bigbrainURL:    bigbrainURL,
		maxBodyBytes:   maxBodyBytes,
		streamIdle:     streamIdleTimeout,
		bodyGrace:      bodyReadGrace,
		bodyRate:       bodyMinRate,
		client:         client,
		proxyTransport: newProxyTransport(),
		resolveCh:      make(chan struct{}, 1),
	}
	go t.resolveLoop(ctx)
	go t.streamBigbrain(ctx)
	log.Printf("usher: configured host=%s siteHost=%q name=%s", d.Host, d.SiteHost, d.Name)
	return t
}

func (t *tracker) resolveLoop(ctx context.Context) {
	t.resolveWithTimeout(ctx)
	tick := time.NewTicker(t.pollInterval())
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.resolveCh:
			t.resolveWithTimeout(ctx)
		case <-tick.C:
			t.resolveWithTimeout(ctx)
		}
		tick.Reset(t.pollInterval())
	}
}

func (t *tracker) pollInterval() time.Duration {
	if t.streamGate.down.Load() || t.pollGate.down.Load() {
		return fastResolveInterval
	}
	return resolveInterval
}

func (t *tracker) resolveWithTimeout(ctx context.Context) {
	rctx, cancel := context.WithTimeout(ctx, resolveTimeout)
	defer cancel()
	t.resolveOnce(rctx)
}

func (t *tracker) nudgeResolve() {
	t.resolveMu.Lock()
	if time.Now().Before(t.nextResolve) {
		t.resolveMu.Unlock()
		return
	}
	t.nextResolve = time.Now().Add(nudgeCoalesceInterval)
	t.resolveMu.Unlock()
	t.wakeResolve()
}

func (t *tracker) wakeResolve() {
	select {
	case t.resolveCh <- struct{}{}:
	default:
	}
}

func newControlPlaneTransport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone() //nolint:errcheck // usher never replaces http.DefaultTransport
	tr.Proxy = nil
	tr.ResponseHeaderTimeout = resolveTimeout
	tr.DisableKeepAlives = true
	return tr
}

func newMux(routes map[string]route, trackers []*tracker, monoHost string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.RequestURI, "/") {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		host := strings.TrimSuffix(strings.ToLower(stripPort(r.Host)), ".")
		rt, ok := routes[host]
		if !ok && monoHost != "" && !isProbePath(r.URL.Path) {
			rt, ok = routes[monoHost]
		}
		if !ok {
			serveProbe(w, r, trackers)
			return
		}
		rt.tracker.serveHTTP(w, r, rt.site)
	})
}

func isProbePath(p string) bool {
	return p == healthzPath || p == readyzPath
}

func serveProbe(w http.ResponseWriter, r *http.Request, trackers []*tracker) {
	if !isProbePath(r.URL.Path) {
		http.Error(w, "unknown deployment host", http.StatusNotFound)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Path == readyzPath {
		for _, t := range trackers {
			if !t.resolved.Load() {
				http.Error(w, "resolving leader", http.StatusServiceUnavailable)
				return
			}
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok")
}

func main() {
	cfgPath := flag.String("config", "/etc/usher/config.json", "config file path")
	addr := flag.String("addr", ":8080", "listen address")
	bigbrainURL := flag.String(
		"bigbrain",
		os.Getenv("USHER_BIGBRAIN_URL"),
		"bigbrain base URL (e.g. http://bigbrain.convex-system.svc.cluster.local:8081)",
	)
	mono := flag.Bool(
		"mono",
		false,
		"route every request to the single configured deployment regardless of Host (requires exactly one deployment)",
	)
	flag.Parse()
	data, err := os.ReadFile(*cfgPath)
	if err != nil {
		log.Fatalf("read config %s: %v", *cfgPath, err)
	}
	var cfg config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}
	if _, err = dec.Token(); !errors.Is(err, io.EOF) {
		log.Fatalf("parse config: trailing data after the configuration object")
	}
	if err = validateConfig(cfg, *bigbrainURL, *mono); err != nil {
		log.Fatalf("invalid config: %v", err)
	}
	maxBody, err := parseMaxBodyBytes(os.Getenv("USHER_MAX_BODY_BYTES"))
	if err != nil {
		log.Fatalf("invalid USHER_MAX_BODY_BYTES: %v", err)
	}
	if maxBody == 0 {
		log.Print("usher: request-body cap disabled (USHER_MAX_BODY_BYTES=0)")
	}
	var lc net.ListenConfig
	rawLn, err := lc.Listen(context.Background(), "tcp", *addr)
	if err != nil {
		log.Fatalf("usher: listen %s: %v", *addr, err)
	}
	os.Exit(run(cfg, *addr, *bigbrainURL, maxBody, *mono, rawLn))
}

func run(cfg config, addr, bigbrainURL string, maxBody int64, mono bool, ln net.Listener) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{Transport: newControlPlaneTransport()}
	routes := make(map[string]route)
	trackers := make([]*tracker, 0, len(cfg.Deployments))
	var monoHost string
	for _, d := range cfg.Deployments {
		t := startTracker(ctx, client, bigbrainURL, maxBody, d)
		trackers = append(trackers, t)
		routes[strings.ToLower(d.Host)] = route{tracker: t}
		if d.SiteHost != "" {
			routes[strings.ToLower(d.SiteHost)] = route{tracker: t, site: true}
		}
		if mono {
			monoHost = strings.ToLower(d.Host)
		}
	}
	//nolint:gosec // operator-configured values, not request data
	log.Printf("usher listening on %s, %d deployment(s), bigbrain=%q", addr, len(cfg.Deployments), bigbrainURL)
	srv := &http.Server{
		Handler:           newMux(routes, trackers, monoHost),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readHeaderTimeout + bodyReadGrace,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}
	serveErr := make(chan error, 1)
	go func() {
		serr := srv.Serve(ln)
		if serr != nil && !errors.Is(serr, http.ErrServerClosed) {
			log.Printf("usher: serve: %v", serr)
			serveErr <- serr
			stop()
			return
		}
		serveErr <- nil
	}()
	<-ctx.Done()
	log.Print("usher: shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if serr := srv.Shutdown(shutCtx); serr != nil {
		log.Printf("usher: shutdown: %v", serr)
	}
	if <-serveErr != nil {
		return 1
	}
	return 0
}

func validateConfig(cfg config, bigbrainURL string, mono bool) error {
	if len(cfg.Deployments) == 0 {
		return errors.New("at least one deployment must be configured")
	}
	if mono && len(cfg.Deployments) != 1 {
		return errors.New("mono mode requires exactly one deployment")
	}
	u, err := url.ParseRequestURI(bigbrainURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" ||
		u.ForceQuery {
		return errors.New("USHER_BIGBRAIN_URL must be an absolute http(s) URL without userinfo or query")
	}
	return validateDeployments(cfg.Deployments)
}

func validateDeployments(deployments []deploymentCfg) error {
	hosts := make(map[string]struct{})
	names := make(map[string]string, len(deployments))
	for _, d := range deployments {
		if d.Host == "" {
			return errors.New("deployment host must not be empty")
		}
		if !labelValueRe.MatchString(d.Name) {
			return fmt.Errorf("deployment %s: name %q must be a Kubernetes label value", d.Host, d.Name)
		}
		if prev, dup := names[d.Name]; dup {
			return fmt.Errorf("deployments %q and %q resolve to the same name %q", prev, d.Host, d.Name)
		}
		names[d.Name] = d.Host
		for _, host := range []string{d.Host, d.SiteHost} {
			if host == "" {
				continue
			}
			lower := strings.ToLower(host)
			if !hostnameRe.MatchString(lower) {
				return fmt.Errorf("deployment host %q must be a bare hostname", host)
			}
			if _, exists := hosts[lower]; exists {
				return fmt.Errorf("duplicate deployment host %q", lower)
			}
			hosts[lower] = struct{}{}
		}
	}
	return nil
}

func parseMaxBodyBytes(v string) (int64, error) {
	if v == "" {
		return defaultMaxBodyBytes, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %q: %w", v, err)
	}
	if n < 0 {
		return 0, fmt.Errorf("must be >= 0, got %d", n)
	}
	return n, nil
}

func stripPort(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return host
}
