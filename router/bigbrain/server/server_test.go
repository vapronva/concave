package server_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"git.horse/vapronva/concave/router/bigbrain/insights"
	"git.horse/vapronva/concave/router/bigbrain/registry"
	"git.horse/vapronva/concave/router/bigbrain/server"
)

type leaderResponse struct {
	Name      string `json:"name"`
	LeaderPod string `json:"leaderPod"`
	LeaderURL string `json:"leaderUrl"`
	Seq       uint64 `json:"seq"`
}

func newTestServer(t *testing.T) (*registry.Registry, http.Handler) {
	t.Helper()
	reg := registry.New()
	return reg, server.New(reg, insights.New(10), map[string]string{"dev": "usage-secret"}, nil).Handler()
}

func TestServer_Leader(t *testing.T) {
	t.Parallel()
	reg, h := newTestServer(t)
	reg.EnsureDeployment("dev", "convex-dev")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/registry/deployments/nope/leader", nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("unknown leader: want 404, got %d", rr.Code)
	}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/registry/deployments/dev/leader", nil))
	if rr.Code != http.StatusTooEarly {
		t.Fatalf("unreconciled: want 425, got %d", rr.Code)
	}
	reg.Update("dev", "", "")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/registry/deployments/dev/leader", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("known leaderless: want 503, got %d", rr.Code)
	}
	reg.Update("dev", "backend-0", "http://10.0.0.1:3210")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/registry/deployments/dev/leader", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("leader: want 200, got %d", rr.Code)
	}
	var lr leaderResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &lr); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if lr.LeaderURL != "http://10.0.0.1:3210" || lr.LeaderPod != "backend-0" {
		t.Fatalf("unexpected leader response: %+v", lr)
	}
	if lr.Seq == 0 {
		t.Fatalf("leader response must carry a non-zero seq: %+v", lr)
	}
}

func TestServer_LeaderStreamInitialEvent(t *testing.T) {
	t.Parallel()
	reg, h := newTestServer(t)
	reg.EnsureDeployment("dev", "convex-dev")
	reg.Update("dev", "backend-0", "http://10.0.0.1:3210")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/registry/deployments/dev/leader-stream", nil).WithContext(ctx)
	rr := &flushRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: cancel}
	h.ServeHTTP(rr, req)
	body := rr.Body.String()
	if !strings.Contains(body, "event: leader") || !strings.Contains(body, "http://10.0.0.1:3210") {
		t.Fatalf("stream did not emit initial leader event, got: %q", body)
	}
	if !strings.Contains(body, `"seq":`) || strings.Contains(body, `"seq":0`) {
		t.Fatalf("stream event must carry a non-zero seq, got: %q", body)
	}
}

func TestServer_LeaderStreamSkipsUnpublishedSnapshot(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reg, h := newTestServer(t)
		reg.EnsureDeployment("dev", "convex-dev")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			synctest.Wait()
			reg.Update("dev", "backend-1", "http://10.0.0.2:3210")
		}()
		req := httptest.NewRequest(http.MethodGet, "/registry/deployments/dev/leader-stream", nil).WithContext(ctx)
		rr := &flushRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: cancel}
		h.ServeHTTP(rr, req)
		body := rr.Body.String()
		if strings.Contains(body, `"leaderUrl":""`) {
			t.Fatalf("stream emitted an unreconciled snapshot: %q", body)
		}
		if !strings.Contains(body, "http://10.0.0.2:3210") {
			t.Fatalf("stream did not emit the first reconciled event, got: %q", body)
		}
	})
}

func TestServer_ShutdownEndsIdleLeaderStreamCleanly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reg := registry.New()
		reg.EnsureDeployment("dev", "convex-dev")
		reg.Update("dev", "backend-0", "http://10.0.0.1:3210")
		srv := server.New(reg, insights.New(10), nil, slog.New(slog.DiscardHandler))
		ts := httptest.NewTestServer(t, srv.Handler())
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		req, err := http.NewRequestWithContext(
			ctx,
			http.MethodGet,
			"http://bigbrain/registry/deployments/dev/leader-stream",
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("stream: want 200, got %d", resp.StatusCode)
		}
		if _, err = resp.Body.Read(make([]byte, 1)); err != nil {
			t.Fatalf("read initial event: %v", err)
		}
		time.Sleep(11 * time.Second)
		srv.Shutdown()
		if _, err = io.Copy(io.Discard, resp.Body); err != nil {
			t.Fatalf("shutdown after the last frame's write deadline must end the stream with a clean EOF: %v", err)
		}
	})
}

func TestServer_UsageEndpointsRequireTheDeploymentToken(t *testing.T) {
	t.Parallel()
	reg, h := newTestServer(t)
	reg.EnsureDeployment("dev", "convex-dev")
	post := func(deployment, auth, events string) int {
		rr := httptest.NewRecorder()
		body := `{"deployment":"` + deployment + `","read_limits":{"documents":1,"bytes":1,"warning_ratio":1},"events":` + events + `}`
		req := httptest.NewRequest(http.MethodPost, "/internal/usage", strings.NewReader(body))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		h.ServeHTTP(rr, req)
		return rr.Code
	}
	if code := post("dev", "Bearer usage-secret", "[]"); code != http.StatusOK {
		t.Fatalf("valid token: want 200, got %d", code)
	}
	if code := post("dev", "Bearer usage-secret", "17"); code != http.StatusBadRequest {
		t.Fatalf("malformed events with a valid token: want 400, got %d", code)
	}
	if code := post("dev", "Bearer wrong", "17"); code != http.StatusUnauthorized {
		t.Fatalf("malformed events with a wrong token must fail authentication first: want 401, got %d", code)
	}
	for _, tc := range []struct{ deployment, auth string }{
		{"dev", ""},
		{"dev", "bearerusage-secret"},
		{"dev", "Bearer usage-secret extra"},
		{"ghost", "Bearer usage-secret"},
	} {
		if code := post(tc.deployment, tc.auth, "[]"); code != http.StatusUnauthorized {
			t.Fatalf("deployment=%q auth=%q: want 401, got %d", tc.deployment, tc.auth, code)
		}
	}
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/dashboard/teams/0/usage/query?deploymentName=ghost", nil)
	req.Header.Set("Authorization", "Bearer usage-secret")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("query for an unknown deployment must be 401 (no existence leak), got %d", rr.Code)
	}
}

func TestServer_UsageIngestOversizedTrailingBytesIs413(t *testing.T) {
	t.Parallel()
	reg, h := newTestServer(t)
	reg.EnsureDeployment("dev", "convex-dev")
	const limit = 16 * 1024 * 1024
	head := `{"deployment":"dev","read_limits":{"documents":1,"bytes":1,"warning_ratio":1},"events":[],"pad":"`
	tail := `"}`
	body := head + strings.Repeat("x", limit-len(head)-len(tail)) + tail + "\n"
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/internal/usage", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer usage-secret")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("a value that fits with trailing bytes past the cap: want 413, got %d (%s)", rr.Code, rr.Body.String())
	}
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/internal/usage", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer wrong")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("a wrong token must be refused before the body is read: want 401, got %d", rr.Code)
	}
}

func TestServer_UsageIngestThenQuery(t *testing.T) {
	t.Parallel()
	reg, h := newTestServer(t)
	reg.EnsureDeployment("dev", "convex-dev")
	ingest := `{"deployment":"dev","read_limits":{"documents":64000,"bytes":16777216,"warning_ratio":0.8},"events":[` +
		`{"FunctionCall":{"is_occ":true,"udf_id":"mod:occFn","id":"o1","request_id":"q1",` +
		`"component_path":"-root-component-","occ_table_name":"docs","status":"failure"}},` +
		`{"InsightReadLimit":{"udf_id":"mod:readFn","id":"r1","request_id":"q2",` +
		`"component_path":"-root-component-","calls":[` +
		`{"table_name":"big","bytes_read":17000000,"documents_read":52000}]}}]}`
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/internal/usage", strings.NewReader(ingest))
	req.Header.Set("Authorization", "Bearer usage-secret")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("ingest: want 200, got %d (%s)", rr.Code, rr.Body.String())
	}
	var ing struct {
		Ingested int `json:"ingested"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &ing); err != nil {
		t.Fatalf("decode ingest resp: %v", err)
	}
	if ing.Ingested != 2 {
		t.Fatalf("ingested=%d want 2", ing.Ingested)
	}
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/internal/usage",
		strings.NewReader(strings.Replace(ingest, `"warning_ratio":0.8`, `"warning_ratio":0`, 1)))
	req.Header.Set("Authorization", "Bearer usage-secret")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("out-of-range read_limits: want 400, got %d (%s)", rr.Code, rr.Body.String())
	}
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet,
		"/api/dashboard/teams/0/usage/query?deploymentName=dev", nil)
	req.Header.Set("Authorization", "Bearer usage-secret")
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("query: want 200, got %d (%s)", rr.Code, rr.Body.String())
	}
	var rows [][]any
	if err := json.Unmarshal(rr.Body.Bytes(), &rows); err != nil {
		t.Fatalf("decode query rows: %v", err)
	}
	kinds := make(map[string]bool)
	for _, row := range rows {
		if len(row) != 4 {
			t.Fatalf("row must have 4 cells, got %d: %v", len(row), row)
		}
		k, _ := row[0].(string)
		if _, ok := row[3].(string); !ok {
			t.Fatalf("cell 4 must be a JSON string, got %T", row[3])
		}
		kinds[k] = true
	}
	if !kinds["occRetried"] || !kinds["bytesReadLimit"] || !kinds["documentsReadThreshold"] {
		t.Errorf("want occRetried, bytesReadLimit and (against the 64000 limit) documentsReadThreshold; got %v", rows)
	}
	if kinds["documentsReadLimit"] {
		t.Errorf("52,000 documents must be classified against the deployment's own limit, got %v", rows)
	}
}

type flushRecorder struct {
	*httptest.ResponseRecorder

	onFlush func()
	flushed bool
}

func (f *flushRecorder) Flush() {
	f.ResponseRecorder.Flush()
	if !f.flushed && f.Body.Len() > 0 {
		f.flushed = true
		if f.onFlush != nil {
			f.onFlush()
		}
	}
}
