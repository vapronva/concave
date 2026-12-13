package insights

import (
	"cmp"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sort"
	"sync"
	"time"
)

const (
	rootComponent     = "-root-component-"
	maxRecentPerGroup = 50
	inclusiveEndHours = 24
	kindRead          = "read"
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
	groups map[groupKey]*rowGroup
	n      int
	limits ReadLimits
}

type rowGroup struct {
	rows    []Row
	evicted int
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
	i.mu.Lock()
	defer i.mu.Unlock()
	dep := i.deployments[deployment]
	if dep == nil {
		dep = &deploymentRows{groups: make(map[groupKey]*rowGroup)}
		i.deployments[deployment] = dep
	}
	dep.limits = limits
	kept := 0
	for _, ev := range events {
		if fc := ev.FunctionCall; fc != nil && fc.IsOCC {
			kind := "occRetried"
			if fc.OCCFailedPermanently {
				kind = "occFailedPermanently"
			}
			r := fc.row(kind)
			r.OCCTableName = fc.OCCTableName
			r.OCCDocumentID = fc.OCCDocumentID
			r.OCCWriteSource = fc.OCCWriteSource
			r.OCCRetryCount = fc.OCCRetryCount
			dep.add(r, i.ringCap)
			kept++
		}
		if rl := ev.InsightReadLimit; rl != nil {
			r := rl.row(kindRead)
			r.Success = rl.Success
			r.Calls = rl.Calls
			dep.add(r, i.ringCap)
			kept++
		}
	}
	return kept, nil
}

func (e execution) row(kind string) Row {
	var ts time.Time
	if e.Timestamp != nil {
		ts = time.UnixMilli(*e.Timestamp).UTC()
	} else {
		ts = time.Now().UTC()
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

func (d *deploymentRows) add(r Row, ringCap int) {
	if d.n >= ringCap {
		d.evictOldestAtShare()
	}
	key := r.key()
	g := d.groups[key]
	if g == nil {
		g = new(rowGroup)
		d.groups[key] = g
	}
	at := sort.Search(len(g.rows), func(j int) bool { return g.rows[j].TS.After(r.TS) })
	g.rows = slices.Insert(g.rows, at, r)
	d.n++
}

func (d *deploymentRows) evictOldestAtShare() {
	var oldest *rowGroup
	var key groupKey
	for k, g := range d.groups {
		if len(g.rows)*len(d.groups) >= d.n && (oldest == nil || g.rows[0].TS.Before(oldest.rows[0].TS)) {
			oldest, key = g, k
		}
	}
	if len(oldest.rows) == 1 {
		delete(d.groups, key)
	} else {
		oldest.dropFirst()
	}
	d.n--
}

func (g *rowGroup) dropFirst() {
	g.rows[0] = Row{}
	g.rows = g.rows[1:]
	g.evicted++
	if g.evicted >= len(g.rows) {
		g.rows = slices.Clone(g.rows)
		g.evicted = 0
	}
}

func (i *Insights) groupsBetween(deployment string, fromMs, toMs int64) ([][]Row, ReadLimits) {
	i.mu.Lock()
	defer i.mu.Unlock()
	dep := i.deployments[deployment]
	if dep == nil {
		return nil, ReadLimits{}
	}
	out := make([][]Row, 0, len(dep.groups))
	for _, g := range dep.groups {
		from := sort.Search(len(g.rows), func(j int) bool { return g.rows[j].TS.UnixMilli() >= fromMs })
		to := sort.Search(len(g.rows), func(j int) bool { return g.rows[j].TS.UnixMilli() >= toMs })
		if from < to {
			out = append(out, slices.Clone(g.rows[from:to]))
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

func aggregate(groups [][]Row, limits ReadLimits) [][]string {
	dimensions := []readDimension{
		{limits.Bytes, "bytesReadLimit", "bytesReadThreshold", func(c Call) int { return c.BytesRead }},
		{limits.Documents, "documentsReadLimit", "documentsReadThreshold", func(c Call) int { return c.DocumentsRead }},
	}
	out := make([][]string, 0, len(groups))
	for _, rows := range groups {
		key := rows[0].key()
		if key.kind != kindRead {
			out = append(out, occRow(key, rows))
			continue
		}
		for _, dim := range dimensions {
			if row := dim.row(key, rows, limits.threshold(dim.limit)); row != nil {
				out = append(out, row)
			}
		}
	}
	return out
}

type occDetails struct {
	Counts []hourlyCount `json:"hourlyCounts"`
	Calls  int           `json:"occCalls"`
	Table  string        `json:"occTableName,omitempty"`
	Recent []occEvent    `json:"recentEvents"`
}

type readDetails struct {
	Count     int           `json:"count"`
	Counts    []hourlyCount `json:"hourlyCounts"`
	Limit     int           `json:"limit"`
	Recent    []readEvent   `json:"recentEvents"`
	Threshold int           `json:"threshold"`
}

func occRow(key groupKey, rows []Row) []string {
	events := make([]*Row, len(rows))
	for j := range rows {
		events[j] = &rows[j]
	}
	return key.result(key.kind, occDetails{
		Counts: bucket(events),
		Calls:  len(rows),
		Table:  key.table,
		Recent: occRecent(mostRecent(events)),
	})
}

func (k groupKey) result(kind string, body any) []string {
	b, _ := json.Marshal(body)
	return []string{kind, k.udfID, k.comp, string(b)}
}

type readDimension struct {
	limit                    int
	kindLimit, kindThreshold string
	measure                  func(Call) int
}

func (d readDimension) row(key groupKey, grp []Row, threshold int) []string {
	rows := make([]*Row, 0, len(grp))
	kind := d.kindThreshold
	for j := range grp {
		r := &grp[j]
		total := 0
		for _, c := range r.Calls {
			total += d.measure(c)
		}
		if total < threshold {
			continue
		}
		rows = append(rows, r)
		if total > d.limit {
			kind = d.kindLimit
		}
	}
	if len(rows) == 0 {
		return nil
	}
	return key.result(kind, readDetails{
		Count:     len(rows),
		Counts:    bucket(rows),
		Limit:     d.limit,
		Recent:    readRecent(mostRecent(rows)),
		Threshold: threshold,
	})
}

type occEvent struct {
	ID          string `json:"id"`
	DocumentID  string `json:"occ_document_id,omitempty"`
	RetryCount  int    `json:"occ_retry_count"`
	WriteSource string `json:"occ_write_source,omitempty"`
	RequestID   string `json:"request_id"`
	Timestamp   string `json:"timestamp"`
}

func occRecent(rows []*Row) []occEvent {
	out := make([]occEvent, len(rows))
	for j, r := range rows {
		out[j] = occEvent{
			ID:          r.ExecutionID,
			DocumentID:  r.OCCDocumentID,
			RetryCount:  r.OCCRetryCount,
			WriteSource: r.OCCWriteSource,
			RequestID:   r.RequestID,
			Timestamp:   r.TS.Format(time.RFC3339Nano),
		}
	}
	return out
}

type readEvent struct {
	Calls     []Call `json:"calls"`
	ID        string `json:"id"`
	RequestID string `json:"request_id"`
	Success   bool   `json:"success"`
	Timestamp string `json:"timestamp"`
}

func readRecent(rows []*Row) []readEvent {
	out := make([]readEvent, len(rows))
	for j, r := range rows {
		out[j] = readEvent{
			Calls:     r.Calls,
			ID:        r.ExecutionID,
			RequestID: r.RequestID,
			Success:   r.Success == nil || *r.Success,
			Timestamp: r.TS.Format(time.RFC3339Nano),
		}
	}
	return out
}

func mostRecent(rows []*Row) []*Row {
	recent := slices.Clone(rows[max(0, len(rows)-maxRecentPerGroup):])
	slices.Reverse(recent)
	return recent
}

type hourlyCount struct {
	Hour  string `json:"hour"`
	Count int    `json:"count"`
}

func bucket(rows []*Row) []hourlyCount {
	counts := make(map[time.Time]int)
	for _, r := range rows {
		counts[r.TS.Truncate(time.Hour)]++
	}
	out := make([]hourlyCount, 0, len(counts))
	for hour, count := range counts {
		out = append(out, hourlyCount{Hour: hour.Format("2006-01-02 15:00:00"), Count: count})
	}
	slices.SortFunc(out, func(a, b hourlyCount) int { return cmp.Compare(a.Hour, b.Hour) })
	return out
}
