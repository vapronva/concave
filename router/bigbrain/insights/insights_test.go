package insights_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"git.horse/vapronva/concave/router/bigbrain/insights"
)

func testLimits() insights.ReadLimits {
	return insights.ReadLimits{Documents: 32000, Bytes: 16 * 1024 * 1024, WarningRatio: 0.8}
}

func events(t *testing.T, raw string) []insights.Event {
	t.Helper()
	var out []insights.Event
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("decode events: %v", err)
	}
	return out
}

func queryAll(t *testing.T, i *insights.Insights, deployment string) [][]string {
	t.Helper()
	out, err := i.Query(deployment, "2000-01-01", "2100-01-01")
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func bodiesByKindAndFunction(t *testing.T, i *insights.Insights, deployment string) map[string]string {
	t.Helper()
	out := queryAll(t, i, deployment)
	bodies := make(map[string]string, len(out))
	for _, row := range out {
		bodies[row[0]+" "+row[1]] = row[3]
	}
	return bodies
}

func TestRingBufferCapPerDeployment(t *testing.T) {
	t.Parallel()
	i := insights.New(3)
	_, _ = i.Ingest("B", testLimits(), events(t, `[{"FunctionCall":{
		"is_occ":true,"udf_id":"fb","id":"xb","request_id":"rb",
		"component_path":"_default","occ_table_name":"tb","status":"failure"}}]`))
	for range 50 {
		_, _ = i.Ingest("A", testLimits(), events(t, `[{"FunctionCall":{"is_occ":true,"udf_id":"fa","id":"xa"}}]`))
	}
	out := queryAll(t, i, "B")
	if len(out) != 1 || out[0][1] != "fb" {
		t.Fatalf("flooding A evicted B's row: %v", out)
	}
	outA := queryAll(t, i, "A")
	if len(outA) != 1 {
		t.Fatalf("expected 1 grouped row for A, got %v", outA)
	}
	if !strings.Contains(outA[0][3], `"occCalls":3`) {
		t.Errorf("A should be capped at 3 rows: %s", outA[0][3])
	}
}

func TestRingEvictionSparesGroupsBelowTheirShare(t *testing.T) {
	t.Parallel()
	i := insights.New(5)
	_, _ = i.Ingest("p", testLimits(), events(t, `[
		{"FunctionCall":{"is_occ":true,"udf_id":"f","id":"perm","occ_failed_permanently":true,"status":"failure"}},
		{"FunctionCall":{"is_occ":true,"udf_id":"g","id":"rare","status":"failure"}},
		{"InsightReadLimit":{"udf_id":"r","id":"read","success":true,
			"calls":[{"table_name":"t","bytes_read":1,"documents_read":30000}]}}]`))
	retry := events(t, `[{"FunctionCall":{"is_occ":true,"udf_id":"f","id":"retry","status":"failure"}}]`)
	for range 100 {
		_, _ = i.Ingest("p", testLimits(), retry)
	}
	bodies := bodiesByKindAndFunction(t, i, "p")
	for key, want := range map[string]string{
		"occFailedPermanently f":   `"occCalls":1`,
		"occRetried g":             `"occCalls":1`,
		"documentsReadThreshold r": `"count":1`,
		"occRetried f":             `"occCalls":2`,
	} {
		if !strings.Contains(bodies[key], want) {
			t.Errorf("%s: want %s, got %q (all: %v)", key, want, bodies[key], bodies)
		}
	}
}

func TestRingEvictsOldestTimestampAcrossLateArrivals(t *testing.T) {
	t.Parallel()
	i := insights.New(2)
	_, _ = i.Ingest("p", testLimits(), events(t, `[
		{"FunctionCall":{"is_occ":true,"udf_id":"f","id":"first","timestamp":1796000000020}},
		{"FunctionCall":{"is_occ":true,"udf_id":"f","id":"late","timestamp":1796000000010}},
		{"FunctionCall":{"is_occ":true,"udf_id":"f","id":"new","timestamp":1796000000030}}]`))
	body := bodiesByKindAndFunction(t, i, "p")["occRetried f"]
	if !strings.Contains(body, `"id":"first"`) || !strings.Contains(body, `"id":"new"`) {
		t.Fatalf("expected the two newest events, got %s", body)
	}
}

func TestRingEvictionAgesOutAnOlderStorm(t *testing.T) {
	t.Parallel()
	i := insights.New(10)
	storm := func(fn string, startMs, n int) {
		for k := range n {
			_, _ = i.Ingest("q", testLimits(), events(t, fmt.Sprintf(
				`[{"FunctionCall":{"is_occ":true,"udf_id":%q,"id":"%s-%d","timestamp":%d,"status":"failure"}}]`,
				fn, fn, k, startMs+k,
			)))
		}
	}
	storm("old", 1_796_000_000_000, 10)
	storm("new", 1_796_000_100_000, 6)
	bodies := bodiesByKindAndFunction(t, i, "q")
	for key, want := range map[string]string{"occRetried old": `"occCalls":4`, "occRetried new": `"occCalls":6`} {
		if !strings.Contains(bodies[key], want) {
			t.Errorf("%s: want %s, got %q", key, want, bodies[key])
		}
	}
}

func TestIngestQueryRoundTripRowShapes(t *testing.T) {
	t.Parallel()
	i := insights.New(100)
	kept, _ := i.Ingest("p", testLimits(), events(t, `[
		{"FunctionCall":{"is_occ":false,"udf_id":"mod:plainFn"}},
		{"UnknownVariant":{"v":1}},
		{"FunctionCall":{"is_occ":true,"udf_id":"mod:occFn","id":"occ1","request_id":"rq1",
			"component_path":"-root-component-","occ_table_name":"docs","occ_retry_count":3,"status":"failure"}},
		{"InsightReadLimit":{"udf_id":"mod:readFn","id":"rd1","request_id":"rq2",
			"component_path":"-root-component-","success":false,
			"calls":[{"table_name":"big","bytes_read":2000000,"documents_read":40000}]}}]`))
	if kept != 2 {
		t.Fatalf("only OCC calls and read-limit insights are kept, got kept=%d", kept)
	}
	out := queryAll(t, i, "p")
	kinds := make(map[string][]string)
	for _, row := range out {
		kinds[row[0]] = row
	}
	occ, ok := kinds["occRetried"]
	if !ok {
		t.Fatalf("missing occRetried row; got %v", out)
	}
	if occ[1] != "mod:occFn" || occ[2] != "-root-component-" {
		t.Errorf("occ row udfId/comp = %v/%v", occ[1], occ[2])
	}
	if !strings.Contains(occ[3], `"occTableName":"docs"`) {
		t.Errorf("occ body missing occTableName: %s", occ[3])
	}
	if _, ok = kinds["documentsReadLimit"]; !ok {
		t.Errorf("missing documentsReadLimit row; got %v", out)
	}
	for _, kind := range []string{"bytesReadThreshold", "bytesReadLimit", "documentsReadThreshold"} {
		if _, ok = kinds[kind]; ok {
			t.Errorf("2 MB / 40,000 docs must not produce %s; got %v", kind, out)
		}
	}
}

func TestQueryOCCPermanenceSplitsGroups(t *testing.T) {
	t.Parallel()
	i := insights.New(100)
	_, _ = i.Ingest("p", testLimits(), events(t, `[
		{"FunctionCall":{"is_occ":true,"udf_id":"f","id":"a","component_path":"_default","occ_table_name":"t",
			"status":"failure"}},
		{"FunctionCall":{"is_occ":true,"udf_id":"f","id":"b","component_path":"_default","occ_table_name":"t",
			"status":"failure","occ_failed_permanently":true}}]`))
	bodies := bodiesByKindAndFunction(t, i, "p")
	for _, key := range []string{"occRetried f", "occFailedPermanently f"} {
		if body, ok := bodies[key]; !ok || !strings.Contains(body, `"occCalls":1`) {
			t.Errorf("want a %s row counting one call; got %v", key, bodies)
		}
	}
}

func TestQueryReadDimensionsCountTheirOwnRows(t *testing.T) {
	t.Parallel()
	i := insights.New(100)
	_, _ = i.Ingest("p", testLimits(), events(t, `[
		{"InsightReadLimit":{"udf_id":"f","id":"a","component_path":"_default",
			"calls":[{"table_name":"t","bytes_read":16777216,"documents_read":1}]}},
		{"InsightReadLimit":{"udf_id":"f","id":"b","component_path":"_default",
			"calls":[{"table_name":"t","bytes_read":1,"documents_read":32001}]}}]`))
	bodies := bodiesByKindAndFunction(t, i, "p")
	if len(bodies) != 2 {
		t.Fatalf("want one bytes row and one documents row, got %v", bodies)
	}
	for _, key := range []string{"bytesReadThreshold f", "documentsReadLimit f"} {
		if body, ok := bodies[key]; !ok || !strings.Contains(body, `"count":1`) {
			t.Errorf("want a %s row counting only its own execution (reading exactly the limit succeeds); got %v",
				key, bodies)
		}
	}
	if body := bodies["documentsReadLimit f"]; !strings.Contains(body, `"limit":32000`) ||
		!strings.Contains(body, `"threshold":25600`) {
		t.Errorf("a read row must carry the deployment's limit and threshold; got %s", body)
	}
}
