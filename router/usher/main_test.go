package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

type hitLog struct {
	mu    sync.Mutex
	paths []string
}

func (h *hitLog) add(path string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.paths = append(h.paths, path)
}

func (h *hitLog) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.paths = nil
}

func (h *hitLog) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.paths...)
}

func (t *tracker) setLeader(leaderURL string) bool {
	return t.applyLeader(leaderResponse{LeaderURL: leaderURL, Seq: t.lastAppliedSeq + 1, Epoch: t.lastEpoch}, true)
}

func TestIsBlockedAPIPath(t *testing.T) {
	t.Parallel()
	blocked := []string{
		"/instance",
		"/instance/",
		"/instance/promote",
		"/instance/demote",
		"/instance/promote/",
		"/instance/demote/",
		"/instance/leadership",
		"/instance/foo",
		"/instance/promotething",
		"/instance/./promote",
		"/instance/../instance/promote",
		"/INSTANCE/promote",
		"/InStAnCe/leadership",
		"/http",
		"/http/",
		"/http/myaction",
		"/http/./myaction",
		"/api/../http/myaction",
		"/http/../myaction",
		"/metrics",
		"/METRICS",
		"/api/../metrics",
		"/metrics/x",
		"/readyz",
	}
	for _, p := range blocked {
		if !isBlockedAPIPath(p) {
			t.Errorf("path %q should be blocked", p)
		}
	}
	allowed := []string{
		"/api/query",
		"/sync",
		"/",
		"/instances",
		"/instancex",
		"/instance_name",
		"/instance_version",
		"/https",
		"/http_status",
		"/metricsx",
		"/readyzx",
	}
	for _, p := range allowed {
		if isBlockedAPIPath(p) {
			t.Errorf("path %q should NOT be blocked", p)
		}
	}
}

func TestServeHTTP_RequestGates(t *testing.T) {
	t.Parallel()
	var hits hitLog
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.add(r.URL.Path)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	tr := &tracker{host: "convex-dev.localtest.me", client: &http.Client{}, proxyTransport: newProxyTransport()}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install the proxy")
	}
	for _, c := range []struct {
		method, path, clientVersion string
		wantCode                    int
	}{
		{http.MethodPost, "/instance/promote", "", http.StatusNotFound},
		{http.MethodPost, "/http/myaction", "", http.StatusNotFound},
		{http.MethodPost, "/http/../myaction", "", http.StatusNotFound},
		{http.MethodPost, "/http%2Fmyaction", "", http.StatusNotFound},
		{http.MethodGet, "/metrics", "", http.StatusNotFound},
		{http.MethodGet, "/instance_name", "", http.StatusOK},
		{http.MethodPost, "/api/mutation", strings.Repeat("-", maxClientVersionBytes), http.StatusOK},
		{http.MethodPost, "/api/mutation", strings.Repeat("-", maxClientVersionBytes+1), http.StatusBadRequest},
	} {
		hits.reset()
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(c.method, c.path, nil)
		if c.clientVersion != "" {
			req.Header.Set("Convex-Client", c.clientVersion)
		}
		tr.serveHTTP(rr, req, false)
		hit := len(hits.snapshot()) > 0
		if rr.Code != c.wantCode || hit != (c.wantCode == http.StatusOK) {
			t.Errorf(
				"%s %s with a %d-byte Convex-Client: status=%d upstream hit=%v, want %d",
				c.method,
				c.path,
				len(c.clientVersion),
				rr.Code,
				hit,
				c.wantCode,
			)
		}
	}
}

func TestServeHTTP_MisdirectedResponseIsCleanAndNudgesResolve(t *testing.T) {
	t.Parallel()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "14")
		w.Header().Set("X-Internal", "secret")
		w.Header().Set(followerGateHeader, "1")
		w.WriteHeader(http.StatusMisdirectedRequest)
		_, _ = io.WriteString(w, "wrong backend\n")
	}))
	defer upstream.Close()
	tr := &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: newProxyTransport()}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	rr := httptest.NewRecorder()
	tr.serveHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/query", nil), false)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d want 503", rr.Code)
	}
	if rr.Header().Get("X-Internal") != "" {
		t.Fatal("synthesized 503 leaked an upstream header")
	}
	if rr.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After=%q want 1", rr.Header().Get("Retry-After"))
	}
	select {
	case <-tr.resolveCh:
	case <-time.After(time.Second):
		t.Fatal("misdirected response did not nudge resolution")
	}
	if rr.Header().Get(followerGateHeader) != "" {
		t.Fatal("internal follower-gate header leaked to the client")
	}
}

func TestServeHTTP_UnmarkedMisdirectedPassesThroughUntouched(t *testing.T) {
	t.Parallel()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-App", "keep-me")
		w.WriteHeader(http.StatusMisdirectedRequest)
		_, _ = io.WriteString(w, "user body\n")
	}))
	defer upstream.Close()
	tr := &tracker{
		host:           "api.example",
		siteHost:       "site.example",
		resolveCh:      make(chan struct{}, 1),
		proxyTransport: newProxyTransport(),
	}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	rr := httptest.NewRecorder()
	tr.serveHTTP(rr, httptest.NewRequest(http.MethodGet, "/hook", nil), true)
	if rr.Code != http.StatusMisdirectedRequest {
		t.Fatalf("status=%d want 421 preserved for a user httpAction response", rr.Code)
	}
	if got := rr.Body.String(); got != "user body\n" {
		t.Fatalf("body=%q want the user's body preserved", got)
	}
	if rr.Header().Get("X-App") != "keep-me" {
		t.Fatal("user response header was discarded")
	}
	select {
	case <-tr.resolveCh:
		t.Fatal("a user 421 must not nudge control-plane resolution")
	default:
	}
}

func TestServeHTTP_UnavailableLeaderReturns503AndNudgesResolve(t *testing.T) {
	t.Parallel()
	newTracker := func() *tracker {
		return &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: newProxyTransport()}
	}
	deadLeader := newTracker()
	deadLeader.proxyTransport.DialContext = func(context.Context, string, string) (net.Conn, error) {
		return nil, syscall.ECONNREFUSED
	}
	if !deadLeader.setLeader("http://10.0.0.1:3210") {
		t.Fatal("setLeader should install proxy")
	}
	for _, c := range []struct {
		state string
		tr    *tracker
	}{{"no leader", newTracker()}, {"dead leader", deadLeader}} {
		rr := httptest.NewRecorder()
		c.tr.serveHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/query", nil), false)
		if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "1" {
			t.Fatalf(
				"%s: status=%d Retry-After=%q, want 503 with Retry-After 1",
				c.state,
				rr.Code,
				rr.Header().Get("Retry-After"),
			)
		}
		select {
		case <-c.tr.resolveCh:
		default:
			t.Fatalf("%s: the 503 did not nudge resolution", c.state)
		}
	}
}

func TestServeHTTP_ForwardsPublicRequestMetadata(t *testing.T) {
	t.Parallel()
	var gotProto, gotHost, gotXFF, gotQuery string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotProto = r.Header.Get("X-Forwarded-Proto")
		gotHost = r.Header.Get("X-Forwarded-Host")
		gotXFF = r.Header.Get("X-Forwarded-For")
		gotQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	tr := &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: newProxyTransport()}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	fromEdge := httptest.NewRequest(http.MethodGet, "http://api.example/api/query?tag=red;blue&sort=name", nil)
	fromEdge.RemoteAddr = "192.0.2.10:4567"
	fromEdge.Host = "api.example"
	fromEdge.Header.Set("X-Forwarded-For", "203.0.113.7")
	fromEdge.Header.Set("X-Forwarded-Proto", "https")
	tr.serveHTTP(httptest.NewRecorder(), fromEdge, false)
	if gotXFF != "203.0.113.7, 192.0.2.10" {
		t.Fatalf("X-Forwarded-For=%q want %q (edge chain + usher-seen client)", gotXFF, "203.0.113.7, 192.0.2.10")
	}
	if gotProto != "https" || gotHost != "api.example" {
		t.Fatalf("forwarded proto/host = %q/%q want https/api.example", gotProto, gotHost)
	}
	if gotQuery != "tag=red;blue&sort=name" {
		t.Fatalf("query=%q want the client's raw query, semicolon included", gotQuery)
	}
	bare := httptest.NewRequest(http.MethodGet, "http://api.example/api/query", nil)
	bare.RemoteAddr = "192.0.2.11:4567"
	bare.Host = "api.example"
	tr.serveHTTP(httptest.NewRecorder(), bare, false)
	if gotProto != "http" {
		t.Fatalf("X-Forwarded-Proto=%q want http when the edge sent none (plaintext hop)", gotProto)
	}
	if gotXFF != "192.0.2.11" {
		t.Fatalf("X-Forwarded-For=%q want %q when the edge sent none", gotXFF, "192.0.2.11")
	}
}

func TestServeHTTP_UpgradeHalfCloseArmsUserTimeout(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("TCP_USER_TIMEOUT is a Linux socket option")
	}
	backendEOF := make(chan struct{})
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Connection"), "upgrade") {
			http.Error(w, "missing upgrade", http.StatusBadRequest)
			return
		}
		h, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "upstream cannot hijack", http.StatusInternalServerError)
			return
		}
		conn, rw, err := h.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n")
		_ = rw.Flush()
		_, _ = io.Copy(io.Discard, rw)
		close(backendEOF)
		<-release
	}))
	defer upstream.Close()
	defer close(release)
	pt := newProxyTransport()
	dial := pt.DialContext
	dialed := make(chan net.Conn, 1)
	pt.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err == nil {
			select {
			case dialed <- c:
			default:
			}
		}
		return c, err
	}
	tr := &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: pt}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.serveHTTP(w, r, false)
	}))
	defer edge.Close()
	u, _ := url.Parse(edge.URL)
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(
		conn,
		"GET /sync HTTP/1.1\r\nHost: api.example\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n",
	)
	buf := make([]byte, 128)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(buf[:n]), "101 Switching Protocols") {
		t.Fatalf("upgrade response=%q", buf[:n])
	}
	up := <-dialed
	if got := userTimeout(t, up); got != 0 {
		t.Fatalf("TCP_USER_TIMEOUT=%d before the half-close, want 0", got)
	}
	_ = conn.(*net.TCPConn).CloseWrite()
	select {
	case <-backendEOF:
	case <-time.After(5 * time.Second):
		t.Fatal("client half-close never reached the backend")
	}
	if got := userTimeout(t, up); got != upstreamHalfCloseMillis {
		t.Fatalf("TCP_USER_TIMEOUT=%d after the half-close, want %d", got, upstreamHalfCloseMillis)
	}
}

func userTimeout(t *testing.T, c net.Conn) int {
	t.Helper()
	raw, err := c.(syscall.Conn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v int
	var gerr error
	if err = raw.Control(func(fd uintptr) {
		v, gerr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, sockoptTCPUserTimeout)
	}); err != nil {
		t.Fatal(err)
	}
	if gerr != nil {
		t.Fatal(gerr)
	}
	return v
}

func TestServeHTTP_ZeroMaxBodyBytesDisablesCap(t *testing.T) {
	t.Parallel()
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	newTracker := func(maxBody int64) *tracker {
		tr := &tracker{
			host:           "api.example",
			maxBodyBytes:   maxBody,
			resolveCh:      make(chan struct{}, 1),
			proxyTransport: newProxyTransport(),
		}
		if !tr.setLeader(upstream.URL) {
			t.Fatal("setLeader should install proxy")
		}
		return tr
	}
	const body = "larger-than-four-bytes"
	capped := newTracker(4)
	rr := httptest.NewRecorder()
	capped.serveHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/storage/upload", strings.NewReader(body)), false)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("capped: status=%d want 413", rr.Code)
	}
	if hits.Load() != 0 {
		t.Fatalf("capped: upstream hits=%d want 0", hits.Load())
	}
	disabled := newTracker(0)
	rr = httptest.NewRecorder()
	disabled.serveHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/storage/upload", strings.NewReader(body)), false)
	if rr.Code != http.StatusOK {
		t.Fatalf("disabled: status=%d want 200 (no body cap)", rr.Code)
	}
	if hits.Load() != 1 {
		t.Fatalf("disabled: upstream hits=%d want 1", hits.Load())
	}
}

func TestValidateConfig(t *testing.T) {
	t.Parallel()
	one := func(host, siteHost, name string) config {
		return config{Deployments: []deploymentCfg{{Host: host, SiteHost: siteHost, Name: name}}}
	}
	for _, c := range []struct {
		name    string
		cfg     config
		wantErr bool
	}{
		{"valid", one("api.example", "site.example", "api"), false},
		{"name escaping the registry path", one("api.example", "", "../escape"), true},
		{"ported host", one("api.example:8443", "", "api"), true},
		{"ported siteHost", one("api.example", "site.example:8443", "api"), true},
		{"duplicate host after case folding", config{Deployments: []deploymentCfg{
			{Host: "api.example", SiteHost: "site.example", Name: "a"},
			{Host: "API.EXAMPLE", Name: "b"},
		}}, true},
		{"duplicate name", config{Deployments: []deploymentCfg{
			{Host: "api.a.example", Name: "convex"},
			{Host: "api.b.example", Name: "convex"},
		}}, true},
	} {
		if err := validateConfig(c.cfg, "http://bigbrain:8081", false); (err != nil) != c.wantErr {
			t.Errorf("%s: err=%v, want error=%v", c.name, err, c.wantErr)
		}
	}
}

func TestSiteProxy_PrefixesHTTPAndPassesControlPaths(t *testing.T) {
	t.Parallel()
	upstream := func(hits *hitLog) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.add(r.URL.Path)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	var first, second hitLog
	tr := &tracker{host: "api.example", siteHost: "site.example", proxyTransport: newProxyTransport()}
	if !tr.setLeader(upstream(&first)) {
		t.Fatal("setLeader should install proxies")
	}
	for _, p := range []string{"/instance/leadership", "/instance/promote", "/instance_version", "/arbitrary/action"} {
		first.reset()
		rr := httptest.NewRecorder()
		tr.serveHTTP(rr, httptest.NewRequest(http.MethodGet, p, nil), true)
		if got := first.snapshot(); rr.Code != http.StatusOK || len(got) != 1 || got[0] != "/http"+p {
			t.Errorf("site %s: status=%d upstream paths=%v, want 200 and [/http%s]", p, rr.Code, got, p)
		}
	}
	if !tr.setLeader(upstream(&second)) {
		t.Fatal("setLeader should swap to the new leader")
	}
	tr.serveHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/hook", nil), true)
	if got := second.snapshot(); len(got) != 1 || got[0] != "/http/hook" {
		t.Fatalf("after failover the site proxy must follow the new leader, upstream paths=%v", got)
	}
}

func TestResolveOnce_AuthoritativeAnswers(t *testing.T) {
	t.Parallel()
	const known = "http://10.0.0.5:3210"
	for _, c := range []struct {
		name, body string
		status     int
		wantReady  bool
		wantLeader string
	}{
		{"refused", "", 0, false, known},
		{"425", `{"error":"not yet published"}`, http.StatusTooEarly, false, known},
		{"404", "", http.StatusNotFound, false, known},
		{"503_error_body", `{"error":"boom"}`, http.StatusServiceUnavailable, false, known},
		{"503_garbage_body", "intermediary melted", http.StatusServiceUnavailable, false, known},
		{"503_with_epoch", `{"name":"test","seq":3,"epoch":42}`, http.StatusServiceUnavailable, true, ""},
		{"200", `{"leaderUrl":"http://10.0.0.9:3210","seq":101,"epoch":1}`, http.StatusOK, true, "http://10.0.0.9:3210"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			bigbrainURL := "http://127.0.0.1:1"
			if c.status != 0 {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(c.status)
					_, _ = io.WriteString(w, c.body)
				}))
				t.Cleanup(srv.Close)
				bigbrainURL = srv.URL
			}
			tr := &tracker{
				name:           "test",
				bigbrainURL:    bigbrainURL,
				client:         &http.Client{Timeout: time.Second},
				proxyTransport: newProxyTransport(),
			}
			tr.setLeader(known)
			tr.resolveOnce(context.Background())
			if got := tr.resolved.Load(); got != c.wantReady {
				t.Errorf("readiness latched=%v, want %v", got, c.wantReady)
			}
			if got := leaderSnapshot(tr); got != c.wantLeader {
				t.Errorf("leader=%q, want %q", got, c.wantLeader)
			}
		})
	}
}

func sseServer(t *testing.T, events ...string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, ev := range events {
			_, _ = io.WriteString(w, "event: leader\ndata: "+ev+"\n\n")
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func leaderSnapshot(tr *tracker) string {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.leaderURL
}

func TestLeaderSeqOrdering_AcrossPollAndStream(t *testing.T) {
	t.Parallel()
	var polls atomic.Int64
	poll := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if polls.Add(1) == 1 {
			_, _ = io.WriteString(w, `{"leaderUrl":"http://10.0.0.1:3210","seq":10,"epoch":7}`)
			return
		}
		_, _ = io.WriteString(w, `{"leaderUrl":"http://10.0.0.2:3210","seq":5,"epoch":7}`)
	}))
	defer poll.Close()
	tr := &tracker{
		name:           "test",
		bigbrainURL:    poll.URL,
		streamIdle:     streamIdleTimeout,
		client:         &http.Client{},
		proxyTransport: newProxyTransport(),
	}
	tr.resolveOnce(context.Background())
	if got := leaderSnapshot(tr); got != "http://10.0.0.1:3210" {
		t.Fatalf("poll seq 10 must apply, got leader %q", got)
	}
	stale := sseServer(t, `{"leaderUrl":"http://10.0.0.2:3210","seq":5,"epoch":7}`)
	tr.consumeStream(context.Background(), stale.URL)
	if got := leaderSnapshot(tr); got != "http://10.0.0.1:3210" {
		t.Fatalf("stale stream event (seq 5 <= 10) must be rejected, got leader %q", got)
	}
	tr.resolveOnce(context.Background())
	if got := leaderSnapshot(tr); got != "http://10.0.0.1:3210" {
		t.Fatalf("stale poll (seq 5 <= 10) must be rejected, got leader %q", got)
	}
	fresh := sseServer(t, `{"leaderUrl":"http://10.0.0.3:3210","seq":11,"epoch":7}`)
	tr.consumeStream(context.Background(), fresh.URL)
	if got := leaderSnapshot(tr); got != "http://10.0.0.3:3210" {
		t.Fatalf("newer stream event (seq 11 > 10) must apply, got leader %q", got)
	}
	foreign := sseServer(t, `{"leaderUrl":"http://10.0.0.4:3210","seq":12,"epoch":8}`)
	tr.consumeStream(context.Background(), foreign.URL)
	if got := leaderSnapshot(tr); got != "http://10.0.0.3:3210" {
		t.Fatalf("a stream event under another epoch must not apply, got leader %q", got)
	}
}

func TestApplyLeader_PollsOwnEpochTransitions(t *testing.T) {
	t.Parallel()
	tr := &tracker{host: "api.example", proxyTransport: newProxyTransport(), resolveCh: make(chan struct{}, 1)}
	event := func(u string, seq, epoch uint64) leaderResponse {
		return leaderResponse{LeaderURL: u, Seq: seq, Epoch: epoch}
	}
	if !tr.applyLeader(event("http://10.0.0.1:3210", 5, 100), true) {
		t.Fatal("epoch 100 seq 5 from a poll must install the leader")
	}
	if tr.applyLeader(event("http://10.0.0.2:3210", 3, 100), false) {
		t.Fatal("a lower seq within the same epoch must be rejected")
	}
	if tr.applyLeader(event("http://10.0.0.2:3210", 3, 200), false) {
		t.Fatal("a stream event from an unknown epoch must not be applied; it must trigger a poll")
	}
	select {
	case <-tr.resolveCh:
	default:
		t.Fatal("a foreign-epoch stream event must nudge a resolve")
	}
	if got := leaderSnapshot(tr); got != "http://10.0.0.1:3210" {
		t.Fatalf("leader=%q want the epoch-100 URL until a poll adopts the new epoch", got)
	}
	if !tr.applyLeader(event("http://10.0.0.2:3210", 3, 200), true) {
		t.Fatal("a poll carrying the new epoch (bigbrain restart) must reset the seq high-water and adopt a lower seq")
	}
	if tr.applyLeader(event("http://10.0.0.1:3210", 9, 100), false) {
		t.Fatal("a delayed event from the retired epoch must never come back")
	}
	if got := leaderSnapshot(tr); got != "http://10.0.0.2:3210" {
		t.Fatalf("leader=%q want the epoch-200 URL", got)
	}
}

func TestConsumeStream_IdleWatchdogCancelsSilentStream(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			for i := 1; i <= 10; i++ {
				_, _ = fmt.Fprintf(
					w,
					"event: leader\ndata: {\"leaderUrl\":\"http://10.0.0.%d:3210\",\"seq\":%d}\n\n",
					i,
					i,
				)
				_ = http.NewResponseController(w).Flush()
				time.Sleep(50 * time.Millisecond)
			}
			<-r.Context().Done()
		}))
		tr := &tracker{
			host:           "api.example",
			streamIdle:     300 * time.Millisecond,
			client:         srv.Client(),
			proxyTransport: newProxyTransport(),
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		tr.consumeStream(ctx, "http://bigbrain/leader-stream")
		if ctx.Err() != nil {
			t.Fatal("idle watchdog did not cancel the silent stream")
		}
		if got := leaderSnapshot(tr); got != "http://10.0.0.10:3210" {
			t.Fatalf("leader=%q want every event applied before the stream went silent", got)
		}
	})
}

func TestNewMux_HealthzOnlyOnUnknownHosts(t *testing.T) {
	t.Parallel()
	var hits hitLog
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.add(r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "upstream-reached")
	}))
	defer upstream.Close()
	tr := &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: newProxyTransport()}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	mux := newMux(map[string]route{"api.example": {tracker: tr}}, []*tracker{tr}, "")
	edge := httptest.NewServer(mux)
	defer edge.Close()
	resp, err := http.Get(edge.URL + "/usher/healthz")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("unknown-host healthz: status=%d body=%q", resp.StatusCode, body)
	}
	req, err := http.NewRequest(http.MethodGet, edge.URL+"/usher/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "api.example"
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "upstream-reached") {
		t.Fatalf("configured-host healthz must proxy to the leader: status=%d body=%q", resp.StatusCode, body)
	}
	if paths := hits.snapshot(); len(paths) != 1 || paths[0] != "/usher/healthz" {
		t.Fatalf("upstream paths=%v want exactly [/usher/healthz]", paths)
	}
}

func TestNewMux_ReadyzGatesOnFirstResolve(t *testing.T) {
	t.Parallel()
	tr := &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: newProxyTransport()}
	mux := newMux(map[string]route{"api.example": {tracker: tr}}, []*tracker{tr}, "")
	probe := func(path string) int {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Host = "probe.invalid"
		mux.ServeHTTP(rr, req)
		return rr.Code
	}
	if got := probe(readyzPath); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz before first resolve: want 503, got %d", got)
	}
	if got := probe(healthzPath); got != http.StatusOK {
		t.Fatalf("healthz must stay 200 for liveness regardless of resolve state, got %d", got)
	}
	tr.resolved.Store(true)
	if got := probe(readyzPath); got != http.StatusOK {
		t.Fatalf("readyz after first resolve completes: want 200, got %d", got)
	}
}

func TestNewMux_MethodAndHostGates(t *testing.T) {
	t.Parallel()
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer upstream.Close()
	tr := &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: newProxyTransport()}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	mux := newMux(map[string]route{"api.example": {tracker: tr}}, []*tracker{tr}, "")
	cases := []struct {
		method, host, path string
		want               int
	}{
		{http.MethodTrace, "probe.invalid", "/usher/healthz", http.StatusMethodNotAllowed},
		{http.MethodHead, "probe.invalid", "/usher/healthz", http.StatusOK},
		{http.MethodGet, "127.0.0.1:8080", "/usher/healthz", http.StatusOK},
		{http.MethodTrace, "api.example", "/api/query", http.StatusMethodNotAllowed},
		{http.MethodGet, "probe.invalid", "/api/query", http.StatusNotFound},
		{http.MethodGet, "api.example", "x:http://w/metrics", http.StatusBadRequest},
		{http.MethodGet, "api.example", "http://api.example/api/query", http.StatusBadRequest},
	}
	for _, c := range cases {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(c.method, c.path, nil)
		req.Host = c.host
		mux.ServeHTTP(rr, req)
		if rr.Code != c.want {
			t.Errorf("%s %s host=%s: status=%d want %d", c.method, c.path, c.host, rr.Code, c.want)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("gated requests reached the leader %d times", n)
	}
}

func TestNewMux_HostRoutingPreservesPublicHost(t *testing.T) {
	t.Parallel()
	var gotHost atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost.Store(r.Host)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	tr := &tracker{host: "api.example", resolveCh: make(chan struct{}, 1), proxyTransport: newProxyTransport()}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	mux := newMux(map[string]route{"api.example": {tracker: tr}}, []*tracker{tr}, "")
	edge := httptest.NewServer(mux)
	defer edge.Close()
	req, err := http.NewRequest(http.MethodGet, edge.URL+"/api/query", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "API.Example:8443"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d want 200 (routing must lowercase and strip the port)", resp.StatusCode)
	}
	if got, _ := gotHost.Load().(string); got != "API.Example:8443" {
		t.Fatalf("upstream r.Host=%q want the original public Host %q", got, "API.Example:8443")
	}
}

func TestServeHTTP_RejectsChunkedOversizedBody(t *testing.T) {
	t.Parallel()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	tr := &tracker{
		host:           "api.example",
		maxBodyBytes:   8,
		resolveCh:      make(chan struct{}, 1),
		proxyTransport: newProxyTransport(),
	}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxy")
	}
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.serveHTTP(w, r, false)
	}))
	defer edge.Close()
	req, err := http.NewRequest(http.MethodPost, edge.URL+"/api/mutation", strings.NewReader(strings.Repeat("x", 64)))
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = -1
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d want 413 for a chunked oversize body", resp.StatusCode)
	}
	select {
	case <-tr.resolveCh:
		t.Fatal("an oversize body must not nudge leader resolution")
	default:
	}
}

func TestConsumeStream_FailureFlipsGateDownAndNudges(t *testing.T) {
	t.Parallel()
	ended := sseServer(t, `{"leaderUrl":"http://10.0.0.9:3210","seq":4}`)
	for _, c := range []struct{ name, url, wantLeader string }{
		{"refused", "http://127.0.0.1:1/leader-stream", ""},
		{"ended", ended.URL, "http://10.0.0.9:3210"},
	} {
		tr := &tracker{
			host:           "api.example",
			resolveCh:      make(chan struct{}, 1),
			client:         &http.Client{Transport: newControlPlaneTransport()},
			streamIdle:     streamIdleTimeout,
			proxyTransport: newProxyTransport(),
		}
		if tr.consumeStream(t.Context(), c.url) {
			t.Errorf("%s: a stream that fails at once must not count as healthy", c.name)
		}
		if got := leaderSnapshot(tr); got != c.wantLeader {
			t.Errorf("%s: leader=%q want %q", c.name, got, c.wantLeader)
		}
		if !tr.streamGate.down.Load() {
			t.Errorf("%s: the stream gate must flip down", c.name)
		}
		select {
		case <-tr.resolveCh:
		default:
			t.Errorf("%s: the failure must queue an immediate resolve", c.name)
		}
	}
}

func TestNewMux_MonoRoutesUnknownHostToTheDeployment(t *testing.T) {
	t.Parallel()
	var hits hitLog
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.add(r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "upstream-reached")
	}))
	defer upstream.Close()
	tr := &tracker{
		host:           "api.example",
		siteHost:       "site.example",
		resolveCh:      make(chan struct{}, 1),
		proxyTransport: newProxyTransport(),
	}
	if !tr.setLeader(upstream.URL) {
		t.Fatal("setLeader should install proxies")
	}
	routes := map[string]route{
		"api.example":  {tracker: tr},
		"site.example": {tracker: tr, site: true},
	}
	mux := newMux(routes, []*tracker{tr}, "api.example")
	edge := httptest.NewServer(mux)
	defer edge.Close()
	do := func(method, path, host string) (int, string) {
		req, err := http.NewRequest(method, edge.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(body)
	}
	if code, body := do(http.MethodGet, "/api/query", "anything.bogus.invalid"); code != http.StatusOK ||
		!strings.Contains(body, "upstream-reached") {
		t.Fatalf("mono: an unconfigured Host must reach the sole deployment, got status=%d body=%q", code, body)
	}
	if code, _ := do(http.MethodPost, "/instance/promote", "anything.bogus.invalid"); code != http.StatusNotFound {
		t.Fatalf("mono: /instance/* must stay blocked on the catch-all (api surface), got %d", code)
	}
	if code, _ := do(http.MethodGet, "/http/myaction", "anything.bogus.invalid"); code != http.StatusNotFound {
		t.Fatalf("mono: /http/* must stay blocked on the catch-all (api surface), got %d", code)
	}
	if code, _ := do(http.MethodGet, readyzPath, "10.0.0.1:8080"); code != http.StatusServiceUnavailable {
		t.Fatalf("mono: readyz before first resolve must 503 (not proxy), got %d", code)
	}
	tr.resolved.Store(true)
	for _, p := range []string{healthzPath, readyzPath} {
		if code, body := do(http.MethodGet, p, "10.0.0.1:8080"); code != http.StatusOK || body != "ok" {
			t.Fatalf("mono: probe %s must be served by usher, not proxied: status=%d body=%q", p, code, body)
		}
	}
	if code, _ := do(http.MethodGet, "/myaction", "site.example"); code != http.StatusOK {
		t.Fatalf("mono: an exact siteHost match must reach the leader, got %d", code)
	}
	if got := hits.snapshot(); !slices.Equal(got, []string{"/api/query", "/http/myaction"}) {
		t.Fatalf("mono: upstream paths=%v, want blocked and probe paths kept at the edge, site on /http", got)
	}
}

func pacedEdge(t *testing.T, upstream http.Handler) (*tracker, string) {
	t.Helper()
	up := httptest.NewServer(upstream)
	t.Cleanup(up.Close)
	tr := &tracker{
		host:           "api.example",
		bodyGrace:      time.Second,
		bodyRate:       1024,
		resolveCh:      make(chan struct{}, 1),
		proxyTransport: newProxyTransport(),
	}
	if !tr.setLeader(up.URL) {
		t.Fatal("setLeader should install proxy")
	}
	edge := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.serveHTTP(w, r, false)
	}))
	edge.Config.ReadTimeout = tr.bodyGrace
	edge.Start()
	t.Cleanup(edge.Close)
	return tr, edge.Listener.Addr().String()
}

func trickle(t *testing.T, addr, path string) (string, time.Duration, error) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	start := time.Now()
	_, _ = fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: api.example\r\nTransfer-Encoding: chunked\r\n\r\n", path)
	go func() {
		for range 40 {
			if _, werr := fmt.Fprint(c, "1\r\nx\r\n"); werr != nil {
				return
			}
			time.Sleep(400 * time.Millisecond)
		}
	}()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	status, err := bufio.NewReader(c).ReadString('\n')
	return status, time.Since(start), err
}

func TestServeHTTP_TrickledBodyIsBounded(t *testing.T) {
	t.Parallel()
	tr, addr := pacedEdge(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	status, took, err := trickle(t, addr, "/api/storage/upload")
	if err == nil || took > 3*time.Second {
		t.Fatalf("a body trickled below the minimum rate must be aborted near the 1s grace: %q after %v", status, took)
	}
	status, took, err = trickle(t, addr, "/metrics")
	if err != nil || !strings.Contains(status, "404") || took > 3*time.Second {
		t.Fatalf("a rejected request must be answered near the 1s grace: %q err=%v after %v", status, err, took)
	}
	select {
	case <-tr.resolveCh:
		t.Fatal("a body-rate abort must not nudge leader resolution")
	default:
	}
}

func TestServeHTTP_ResponseStreamingPastBodyDeadlineIsNotCut(t *testing.T) {
	t.Parallel()
	_, addr := pacedEdge(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		_, _ = fmt.Fprintf(w, "read %d err=%v\n", n, err)
		for i := range 4 {
			_, _ = fmt.Fprintf(w, "data: %d\n\n", i)
			_ = http.NewResponseController(w).Flush()
			time.Sleep(250 * time.Millisecond)
		}
	}))
	pr, pw := io.Pipe()
	go func() {
		chunk := strings.Repeat("x", 205)
		for range 20 {
			if _, werr := io.WriteString(pw, chunk); werr != nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		_ = pw.Close()
	}()
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/api/stream", pr)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "api.example"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	sc := bufio.NewScanner(resp.Body)
	if !sc.Scan() || sc.Text() != "read 4100 err=<nil>" {
		t.Fatalf("a body above the floor past the grace was cut: %q", sc.Text())
	}
	events := 0
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), "data: ") {
			events++
		}
	}
	if events != 4 || sc.Err() != nil {
		t.Fatalf("a response streaming after the body ended must not be cut: %d/4 events, err=%v", events, sc.Err())
	}
}

type deadlineRecorder struct {
	http.ResponseWriter

	deadlines []time.Time
}

//nolint:unparam // http.ResponseController needs this exact signature
func (d *deadlineRecorder) SetReadDeadline(t time.Time) error {
	d.deadlines = append(d.deadlines, t)
	return nil
}

func TestPacedBody_NoDeadlineChangeAfterEOF(t *testing.T) {
	t.Parallel()
	rec := &deadlineRecorder{}
	body := &pacedBody{
		ReadCloser: io.NopCloser(strings.NewReader("x")),
		rc:         http.NewResponseController(rec),
		start:      time.Now().Add(-time.Hour),
		grace:      time.Second,
		perByte:    time.Millisecond,
	}
	if _, err := io.ReadAll(body); err != nil {
		t.Fatal(err)
	}
	settledAt := len(rec.deadlines)
	if settledAt == 0 || !rec.deadlines[settledAt-1].IsZero() {
		t.Fatalf("EOF must clear the deadline, got %v", rec.deadlines)
	}
	_, _ = body.Read(make([]byte, 1))
	if len(rec.deadlines) != settledAt {
		t.Fatalf("a read after EOF re-armed an expired deadline: %v", rec.deadlines[settledAt:])
	}
}
