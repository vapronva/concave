package insights

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

//nolint:paralleltest // measures the process heap
func TestRingReleasesRowsOfGroupsThatShrank(t *testing.T) {
	const ringCap, floods = 20_000, 16
	d := &deploymentRows{groups: make(map[groupKey]*rowGroup)}
	at := time.UnixMilli(1_796_000_000_000)
	for flood := range floods {
		for range ringCap {
			at = at.Add(time.Millisecond)
			d.add(Row{TS: at, Kind: "occRetried", UDFID: fmt.Sprintf("f%d", flood)}, ringCap)
		}
	}
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	const rowBytes = 192
	if limit := uint64(3 * ringCap * rowBytes); stats.HeapAlloc > limit {
		t.Fatalf("%d groups that each peaked near the cap retain %d MiB for %d live rows (limit %d MiB)",
			len(d.groups), stats.HeapAlloc>>20, d.n, limit>>20)
	}
	runtime.KeepAlive(d)
}
