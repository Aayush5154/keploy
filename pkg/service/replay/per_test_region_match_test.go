package replay

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func TestPerTestRegionMatcher_ParityAndZeroDuplicateMap(t *testing.T) {
	const nFiltered = 30000
	filtered := make([]*models.Mock, 0, nFiltered+2)
	for i := 0; i < nFiltered; i++ {
		filtered = append(filtered, &models.Mock{
			Name: fmt.Sprintf("mock-f-%05d", i),
			Kind: models.PostgresV3,
		})
	}
	// Include a ConnectionFailure mock in raw lookup that AgentBound strips.
	connFail := &models.Mock{Name: "mock-connfail", Kind: models.ConnectionFailure}
	// Include unfiltered session mocks: one exclusive, one also in filtered.
	shared := filtered[0]
	unfiltOnly := &models.Mock{Name: "mock-session-only", Kind: models.PostgresV3}
	unfiltered := []*models.Mock{unfiltOnly, shared}

	lookup := newMockLookup(append(append([]*models.Mock(nil), filtered...), connFail), unfiltered)
	agentFiltered := models.AgentBound(append(append([]*models.Mock(nil), filtered...), connFail))

	runtime.GC()
	var before, afterMatch, afterMap runtime.MemStats
	runtime.ReadMemStats(&before)
	matcher := perTestRegionMatcher(lookup, true, agentFiltered, unfiltered)
	runtime.GC()
	runtime.ReadMemStats(&afterMatch)

	var matchDelta uint64
	if afterMatch.HeapAlloc > before.HeapAlloc {
		matchDelta = afterMatch.HeapAlloc - before.HeapAlloc
	}

	region := pkg.PerTestRegion(agentFiltered)
	runtime.GC()
	runtime.ReadMemStats(&afterMap)
	var mapDelta uint64
	if afterMap.HeapAlloc > afterMatch.HeapAlloc {
		mapDelta = afterMap.HeapAlloc - afterMatch.HeapAlloc
	}
	t.Logf("30k perTestRegion live heap: matcher=%.1f KiB vs PerTestRegion=%.2f MiB",
		float64(matchDelta)/1024, float64(mapDelta)/(1<<20))
	if matchDelta > 64<<10 {
		t.Fatalf("perTestRegionMatcher allocated %.1f KiB > 64 KiB on 30k mocks", float64(matchDelta)/1024)
	}

	// Exact parity against pkg.PerTestRegion on every category of name.
	probe := []string{
		filtered[0].Name,
		filtered[nFiltered/2].Name,
		filtered[nFiltered-1].Name,
		unfiltOnly.Name,
		connFail.Name,
		"never-existed",
		"",
	}
	for _, name := range probe {
		_, want := region[name]
		got := matcher(name)
		if got != want {
			t.Fatalf("matcher(%q) = %v, want %v", name, got, want)
		}
	}

	// ConsumedForAgentFunc must match ConsumedForAgent identically.
	total := map[string]models.MockState{
		filtered[0].Name:   {Name: filtered[0].Name, Kind: models.PostgresV3},
		filtered[100].Name: {Name: filtered[100].Name, Kind: models.PostgresV3},
		unfiltOnly.Name:    {Name: unfiltOnly.Name, Kind: models.PostgresV3},
		connFail.Name:      {Name: connFail.Name, Kind: models.ConnectionFailure},
		"other":            {Name: "other", Kind: models.HTTP},
	}
	gotNarrow := pkg.ConsumedForAgentFunc(total, matcher)
	wantNarrow := pkg.ConsumedForAgent(total, region)
	if len(gotNarrow) != len(wantNarrow) {
		t.Fatalf("ConsumedForAgentFunc len=%d, want %d", len(gotNarrow), len(wantNarrow))
	}
	for k := range wantNarrow {
		if _, ok := gotNarrow[k]; !ok {
			t.Fatalf("ConsumedForAgentFunc missing %q", k)
		}
	}

	// Partial-selection fallback (lookupExact=false) must exclude non-selected mocks.
	partial := perTestRegionMatcher(lookup, false, agentFiltered[:5], unfiltered)
	if !partial(filtered[0].Name) || partial(filtered[10].Name) {
		t.Fatalf("partial-selection matcher failed: [0]=%v [10]=%v", partial(filtered[0].Name), partial(filtered[10].Name))
	}
	runtime.KeepAlive(region)
	runtime.KeepAlive(matcher)
}

func TestWindowOwnershipOf_OmitsTimestampStringsAndPreservesAtStopAndAhead(t *testing.T) {
	base := time.Date(2026, 12, 27, 7, 0, 0, 0, time.UTC)
	cases := []*models.TestCase{
		{
			Name: "test-1",
			Kind: models.HTTP,
			HTTPReq: models.HTTPReq{
				Timestamp: base.Add(10 * time.Second),
			},
			HTTPResp: models.HTTPResp{
				Timestamp: base.Add(20 * time.Second),
			},
		},
	}
	bootMock := &models.Mock{
		Name: "boot-1",
		Kind: models.HTTP,
		Spec: models.MockSpec{
			ReqTimestampMock: base.Add(1 * time.Second),
			ResTimestampMock: base.Add(2 * time.Second),
		},
	}
	stopMock := &models.Mock{
		Name: "stop-1",
		Kind: models.HTTP,
		Spec: models.MockSpec{
			ReqTimestampMock: base.Add(25 * time.Second),
			ResTimestampMock: base.Add(26 * time.Second),
		},
	}
	inTestMock := &models.Mock{
		Name: "in-1",
		Kind: models.HTTP,
		Spec: models.MockSpec{
			ReqTimestampMock: base.Add(12 * time.Second),
			ResTimestampMock: base.Add(13 * time.Second),
		},
	}
	r := &Replayer{logger: zap.NewNop()}
	owned, worker, _ := r.windowOwnershipOf("ts-omit-ts", cases, "no-mappings", nil, []*models.Mock{bootMock, inTestMock, stopMock})
	if len(worker) != 2 {
		t.Fatalf("worker len = %d, want 2", len(worker))
	}
	if worker[0].Name != "boot-1" || worker[0].AtStop || worker[0].ReqTimestampMock != "" || worker[0].ResTimestampMock != "" {
		t.Fatalf("unexpected boot worker entry: %+v", worker[0])
	}
	if worker[1].Name != "stop-1" || !worker[1].AtStop || worker[1].ReqTimestampMock != "" || worker[1].ResTimestampMock != "" {
		t.Fatalf("expected stop-1 AtStop=true with empty timestamp strings, got %+v", worker[1])
	}
	if len(owned["test-1"]) != 1 || owned["test-1"][0].Name != "in-1" || owned["test-1"][0].ReqTimestampMock != "" {
		t.Fatalf("unexpected owned entry: %+v", owned["test-1"])
	}
}
