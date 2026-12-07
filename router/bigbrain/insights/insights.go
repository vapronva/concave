package insights

import (
	"cmp"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sync"
	"time"
)

const (
	rootComponent              = "-root-component-"
	maxRecentPerGroup          = 50
	inclusiveEndHours          = 24
	kindRead                   = "read"
	kindOCCRetried             = "occRetried"
	kindOCCFailedPermanent     = "occFailedPermanently"
	kindBytesReadLimit         = "bytesReadLimit"
	kindBytesReadThreshold     = "bytesReadThreshold"
	kindDocumentsReadLimit     = "documentsReadLimit"
	kindDocumentsReadThreshold = "documentsReadThreshold"
)

var (
	ErrBadDate       = errors.New("dates must be YYYY-MM-DD")
	ErrBadDateRange  = errors.New("from must be on or before to")
	ErrBadReadLimits = errors.New("read_limits needs documents > 0, bytes > 0 and 0 < warning_ratio <= 1")
)

type Row struct {
	TS             time.Time
	Kind           string
	UDFID          string
	ComponentPath  string
	RequestID      string
	ExecutionID    string
	OCCTableName   string
	OCCDocumentID  string
	OCCWriteSource string
	OCCRetryCount  int
	Success        *bool
	Calls          []Call
}

type Call struct {
	TableName     string `json:"table_name"`
	BytesRead     int    `json:"bytes_read"`
	DocumentsRead int    `json:"documents_read"`
}

type ReadLimits struct {
	Documents    int     `json:"documents"`
	Bytes        int     `json:"bytes"`
	WarningRatio float64 `json:"warning_ratio"`
}

func (l ReadLimits) valid() bool {
	return l.Documents > 0 && l.Bytes > 0 && l.WarningRatio > 0 && l.WarningRatio <= 1 &&
		float64(max(l.Documents, l.Bytes))*l.WarningRatio < math.MaxInt64
}

func (l ReadLimits) threshold(limit int) int {
	return int(float64(limit) * l.WarningRatio)
}

type Insights struct {
	mu          sync.Mutex
	deployments map[string]*deploymentRows
	ringCap     int
}

type deploymentRows struct {
	groups map[groupKey][]Row
	n      int
	limits ReadLimits
}

type groupKey struct {
	kind, udfID, comp, table string
}

func New(ringCap int) *Insights {
	return &Insights{deployments: make(map[string]*deploymentRows), ringCap: ringCap}
}

type Event struct {
	FunctionCall     *functionCall     `json:"FunctionCall"`
	InsightReadLimit *insightReadLimit `json:"InsightReadLimit"`
}

type execution struct {
	UDFID         string `json:"udf_id"`
	ComponentPath string `json:"component_path"`
	RequestID     string `json:"request_id"`
	ID            string `json:"id"`
	Timestamp     *int64 `json:"timestamp"`
}

type functionCall struct {
	execution

	IsOCC                bool   `json:"is_occ"`
	OCCTableName         string `json:"occ_table_name"`
	OCCDocumentID        string `json:"occ_document_id"`
	OCCWriteSource       string `json:"occ_write_source"`
	OCCRetryCount        int    `json:"occ_retry_count"`
	OCCFailedPermanently bool   `json:"occ_failed_permanently"`
}

type insightReadLimit struct {
	execution

	Success *bool  `json:"success"`
	Calls   []Call `json:"calls"`
}

func (i *Insights) Ingest(deployment string, limits ReadLimits, events []Event) (int, error) {
	if !limits.valid() {
		return 0, ErrBadReadLimits
	}
	rows := makeRows(events)
	i.mu.Lock()
	defer i.mu.Unlock()
	dep := i.deployments[deployment]
	if dep == nil {
		dep = &deploymentRows{groups: make(map[groupKey][]Row)}
		i.deployments[deployment] = dep
	}
	dep.limits = limits
	for _, r := range rows {
		dep.push(r, i.ringCap)
	}
	return len(rows), nil
}

func makeRows(events []Event) []Row {
	var rows []Row
	for _, ev := range events {
		if fc := ev.FunctionCall; fc != nil && fc.IsOCC {
			kind := kindOCCRetried
			if fc.OCCFailedPermanently {
				kind = kindOCCFailedPermanent
			}
			r := fc.row(kind)
			r.OCCTableName = fc.OCCTableName
			r.OCCDocumentID = fc.OCCDocumentID
			r.OCCWriteSource = fc.OCCWriteSource
			r.OCCRetryCount = fc.OCCRetryCount
			rows = append(rows, r)
		}
		if rl := ev.InsightReadLimit; rl != nil {
			r := rl.row(kindRead)
			r.Success = rl.Success
			r.Calls = rl.Calls
			rows = append(rows, r)
		}
	}
	return rows
}

func (e execution) row(kind string) Row {
	ts := time.Now().UTC()
	if e.Timestamp != nil {
		ts = time.UnixMilli(*e.Timestamp).UTC()
	}
	return Row{
		TS:            ts,
		Kind:          kind,
		UDFID:         e.UDFID,
		ComponentPath: e.ComponentPath,
		RequestID:     e.RequestID,
		ExecutionID:   e.ID,
	}
}

func (r Row) key() groupKey {
	return groupKey{r.Kind, r.UDFID, cmp.Or(r.ComponentPath, rootComponent), r.OCCTableName}
}

func (d *deploymentRows) push(r Row, ringCap int) {
	key := r.key()
	if d.n >= ringCap {
		d.evictOldestAtShare()
	}
	d.groups[key] = append(d.groups[key], r)
	d.n++
}

func (d *deploymentRows) evictOldestAtShare() {
	var oldest []Row
	var key groupKey
	for k, rows := range d.groups {
		if len(rows)*len(d.groups) >= d.n && (oldest == nil || rows[0].TS.Before(oldest[0].TS)) {
			oldest, key = rows, k
		}
	}
	oldest[0] = Row{}
	if len(oldest) == 1 {
		delete(d.groups, key)
	} else {
		d.groups[key] = oldest[1:]
	}
	d.n--
}

func (i *Insights) groupsBetween(deployment string, fromMs, toMs int64) (map[groupKey][]Row, ReadLimits) {
	i.mu.Lock()
	defer i.mu.Unlock()
	dep := i.deployments[deployment]
	if dep == nil {
		return nil, ReadLimits{}
	}
	out := make(map[groupKey][]Row, len(dep.groups))
	for key, rows := range dep.groups {
		var window []Row
		for _, r := range rows {
			if ms := r.TS.UnixMilli(); ms < fromMs || ms >= toMs {
				continue
			}
			if window == nil {
				window = make([]Row, 0, len(rows))
			}
			window = append(window, r)
		}
		if window != nil {
			out[key] = window
		}
	}
	return out, dep.limits
}

func (i *Insights) Query(deployment, fromDate, toDate string) ([][]string, error) {
	fromMs, toMs, err := parseRange(fromDate, toDate)
	if err != nil {
		return nil, err
	}
	groups, limits := i.groupsBetween(deployment, fromMs, toMs)
	out := aggregate(groups, limits)
	slices.SortFunc(out, slices.Compare)
	return out, nil
}

func parseRange(fromDate, toDate string) (int64, int64, error) {
	from, err := time.Parse(time.DateOnly, fromDate)
	if err != nil {
		return 0, 0, ErrBadDate
	}
	to, err := time.Parse(time.DateOnly, toDate)
	if err != nil {
		return 0, 0, ErrBadDate
	}
	fromMs := from.UnixMilli()
	toMs := to.Add(inclusiveEndHours * time.Hour).UnixMilli()
	if fromMs >= toMs {
		return 0, 0, ErrBadDateRange
	}
	return fromMs, toMs, nil
}

func aggregate(groups map[groupKey][]Row, limits ReadLimits) [][]string {
	dims := readDimensions(limits)
	out := make([][]string, 0, len(groups))
	for key, grp := range groups {
		if key.kind != kindRead {
			out = append(out, occRow(key, grp))
			continue
		}
		for _, dim := range dims {
			if row, ok := dim.row(key, grp); ok {
				out = append(out, row)
			}
		}
	}
	return out
}

func occRow(key groupKey, grp []Row) []string {
	body := map[string]any{
		"occCalls":     len(grp),
		"hourlyCounts": bucket(grp),
		"recentEvents": occRecent(mostRecent(grp)),
	}
	if key.table != "" {
		body["occTableName"] = key.table
	}
	return []string{key.kind, key.udfID, key.comp, string(mustJSON(body))}
}

func occRecent(rows []Row) []map[string]any {
	recent := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		rec := map[string]any{
			"timestamp":       r.TS.UTC().Format(time.RFC3339Nano),
			"id":              r.ExecutionID,
			"request_id":      r.RequestID,
			"occ_retry_count": r.OCCRetryCount,
		}
		if r.OCCDocumentID != "" {
			rec["occ_document_id"] = r.OCCDocumentID
		}
		if r.OCCWriteSource != "" {
			rec["occ_write_source"] = r.OCCWriteSource
		}
		recent = append(recent, rec)
	}
	return recent
}

type readDimension struct {
	limit         int
	threshold     int
	measure       func(Row) int
	kindLimit     string
	kindThreshold string
}

func readDimensions(limits ReadLimits) []readDimension {
	return []readDimension{{
		limit:         limits.Bytes,
		threshold:     limits.threshold(limits.Bytes),
		measure:       bytesRead,
		kindLimit:     kindBytesReadLimit,
		kindThreshold: kindBytesReadThreshold,
	}, {
		limit:         limits.Documents,
		threshold:     limits.threshold(limits.Documents),
		measure:       documentsRead,
		kindLimit:     kindDocumentsReadLimit,
		kindThreshold: kindDocumentsReadThreshold,
	}}
}

func (d readDimension) row(key groupKey, grp []Row) ([]string, bool) {
	var rows []Row
	peak := 0
	for _, r := range grp {
		v := d.measure(r)
		if v < d.threshold {
			continue
		}
		rows = append(rows, r)
		peak = max(peak, v)
	}
	if len(rows) == 0 {
		return nil, false
	}
	kind := d.kindThreshold
	if peak > d.limit {
		kind = d.kindLimit
	}
	body := map[string]any{
		"count":        len(rows),
		"limit":        d.limit,
		"threshold":    d.threshold,
		"hourlyCounts": bucket(rows),
		"recentEvents": readRecent(mostRecent(rows)),
	}
	return []string{kind, key.udfID, key.comp, string(mustJSON(body))}, true
}

func mostRecent(rows []Row) []Row {
	slices.SortFunc(rows, func(a, b Row) int { return b.TS.Compare(a.TS) })
	return rows[:min(len(rows), maxRecentPerGroup)]
}

func bytesRead(r Row) int {
	sum := 0
	for _, c := range r.Calls {
		sum += c.BytesRead
	}
	return sum
}

func documentsRead(r Row) int {
	sum := 0
	for _, c := range r.Calls {
		sum += c.DocumentsRead
	}
	return sum
}

func readRecent(grp []Row) []map[string]any {
	recent := make([]map[string]any, 0, len(grp))
	for _, r := range grp {
		succ := true
		if r.Success != nil {
			succ = *r.Success
		}
		recent = append(recent, map[string]any{
			"timestamp":  r.TS.UTC().Format(time.RFC3339Nano),
			"id":         r.ExecutionID,
			"request_id": r.RequestID,
			"calls":      r.Calls,
			"success":    succ,
		})
	}
	return recent
}

func bucket(rows []Row) []hourlyCount {
	counts := make(map[string]int)
	for _, r := range rows {
		counts[r.TS.UTC().Format("2006-01-02 15:00:00")]++
	}
	out := make([]hourlyCount, 0, len(counts))
	for hour, count := range counts {
		out = append(out, hourlyCount{Hour: hour, Count: count})
	}
	slices.SortFunc(out, func(a, b hourlyCount) int { return cmp.Compare(a.Hour, b.Hour) })
	return out
}

type hourlyCount struct {
	Hour  string `json:"hour"`
	Count int    `json:"count"`
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
