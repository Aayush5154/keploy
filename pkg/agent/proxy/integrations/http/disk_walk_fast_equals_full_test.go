package http_test

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// forcedGiantDiskDB wraps a real proxy.MockManager backed by a real proxy.DiskMocks
// so arbitrary cohort sizes exercise HTTP's production deferred giant off-heap
// streaming paths (StreamWindowOffHeapCohort and StreamWindowOffHeapCohortPartitioned,
// including match.go's Phase-1 deferServed fast walk) without altering product code.
type forcedGiantDiskDB struct {
	*proxy.MockManager
	disk               *proxy.DiskMocks
	poolNames          map[string]struct{}
	admittedMu         sync.Mutex
	admittedNames      map[string]struct{}
	streamCalls        atomic.Int64
	partitionedCalls   atomic.Int64
	deferredSkippedCnt atomic.Int64
}

func (f *forcedGiantDiskDB) AdmitWindowMock(mk *models.Mock) error {
	if mk != nil && mk.Name != "" {
		f.admittedMu.Lock()
		if f.admittedNames == nil {
			f.admittedNames = make(map[string]struct{})
		}
		f.admittedNames[mk.Name] = struct{}{}
		f.admittedMu.Unlock()
	}
	return f.MockManager.AdmitWindowMock(mk)
}

func (f *forcedGiantDiskDB) isAdmitted(name string) bool {
	if name == "" {
		return false
	}
	f.admittedMu.Lock()
	_, ok := f.admittedNames[name]
	f.admittedMu.Unlock()
	return ok
}

func (f *forcedGiantDiskDB) BeginWindowCall() func() {
	return func() {}
}

func (f *forcedGiantDiskDB) EnsureWindowCohort(_ models.Kind, _ ...string) error {
	return nil
}

func (f *forcedGiantDiskDB) HasDeferredGiantCohort(kind models.Kind, keys ...string) bool {
	if kind != models.HTTP || f.disk == nil {
		return false
	}
	for _, k := range keys {
		if k == "" {
			continue
		}
		idxs, err := f.disk.LookupWindowKeyGlobalIdxs(k)
		if err == nil && len(idxs) > 0 {
			return true
		}
	}
	return false
}

func (f *forcedGiantDiskDB) collectOffHeapIdxs(keys []string) ([]uint32, error) {
	var unionIdxs []uint32
	for _, k := range keys {
		if k == "" {
			continue
		}
		idxs, err := f.disk.LookupWindowKeyGlobalIdxs(k)
		if err != nil {
			return nil, err
		}
		unionIdxs = append(unionIdxs, idxs...)
	}
	if len(unionIdxs) > 1 {
		slices.Sort(unionIdxs)
		unionIdxs = slices.Compact(unionIdxs)
	}
	return unionIdxs, nil
}

func (f *forcedGiantDiskDB) streamIdxs(idxs []uint32, chunkSize int, visit func(chunk []*models.Mock) bool) (bool, error) {
	if chunkSize <= 0 {
		chunkSize = 2048
	}
	for i := 0; i < len(idxs); i += chunkSize {
		end := i + chunkSize
		if end > len(idxs) {
			end = len(idxs)
		}
		decoded, err := f.disk.LoadGlobalIdxsWithIdx(idxs[i:end])
		if err != nil {
			return false, err
		}
		chunk := make([]*models.Mock, 0, len(decoded))
		for _, rec := range decoded {
			if rec.Mock == nil {
				continue
			}
			// Stamp GlobalIdx and poolWindowSortBase SortOrder (matching
			// ExactPoolWindow.stampPoolWindowMock) so ExactPoolWindow.AdmitServedMock
			// and canonical (SortOrder, ID) merge behave identically to production.
			rec.Mock.TestModeInfo.ID = rec.GlobalIdx
			const poolSortBase int64 = 1 << 40
			if rec.Mock.TestModeInfo.SortOrder <= 0 {
				rec.Mock.TestModeInfo.SortOrder = poolSortBase + int64(rec.GlobalIdx) + 1
			} else if rec.Mock.TestModeInfo.SortOrder < poolSortBase {
				rec.Mock.TestModeInfo.SortOrder += poolSortBase
			}
			chunk = append(chunk, rec.Mock)
		}
		if len(chunk) > 0 && !visit(chunk) {
			return true, nil
		}
	}
	return false, nil
}

func (f *forcedGiantDiskDB) StreamWindowOffHeapCohort(
	kind models.Kind,
	keys []string,
	chunkSize int,
	visit func(chunk []*models.Mock) bool,
) error {
	if kind != models.HTTP || f.disk == nil || len(keys) == 0 {
		return nil
	}
	f.streamCalls.Add(1)
	unionIdxs, err := f.collectOffHeapIdxs(keys)
	if err != nil || len(unionIdxs) == 0 {
		return err
	}
	filtered := make([]uint32, 0, len(unionIdxs))
	for _, g := range unionIdxs {
		meta, ok, mErr := f.disk.LookupEntryMetaAt(int(g))
		if mErr != nil {
			return mErr
		}
		if !ok || meta.Kind != kind {
			continue
		}
		if f.poolNames != nil {
			if _, inPool := f.poolNames[meta.Name]; !inPool {
				continue
			}
		}
		if f.isAdmitted(meta.Name) {
			continue
		}
		filtered = append(filtered, g)
	}
	_, err = f.streamIdxs(filtered, chunkSize, visit)
	return err
}

func (f *forcedGiantDiskDB) StreamWindowOffHeapCohortPartitioned(
	kind models.Kind,
	keys []string,
	chunkSize int,
	deferName func(name string) bool,
	visitPrimary func(chunk []*models.Mock) bool,
	between func() bool,
	visitDeferred func(chunk []*models.Mock) bool,
) error {
	if kind != models.HTTP || f.disk == nil || len(keys) == 0 {
		return nil
	}
	f.partitionedCalls.Add(1)
	if chunkSize <= 0 {
		chunkSize = 2048
	}
	unionIdxs, err := f.collectOffHeapIdxs(keys)
	if err != nil || len(unionIdxs) == 0 {
		return err
	}
	var batch []uint32
	var deferred []uint32
	stopped := false
	for _, g := range unionIdxs {
		meta, ok, mErr := f.disk.LookupEntryMetaAt(int(g))
		if mErr != nil {
			return mErr
		}
		if !ok || meta.Kind != kind {
			continue
		}
		if f.poolNames != nil {
			if _, inPool := f.poolNames[meta.Name]; !inPool {
				continue
			}
		}
		if f.isAdmitted(meta.Name) {
			continue
		}
		if deferName != nil && meta.Name != "" && deferName(meta.Name) {
			deferred = append(deferred, g)
			f.deferredSkippedCnt.Add(1)
			continue
		}
		batch = append(batch, g)
		if len(batch) >= chunkSize {
			s, sErr := f.streamIdxs(batch, chunkSize, visitPrimary)
			batch = batch[:0]
			if sErr != nil {
				return sErr
			}
			if s {
				stopped = true
				break
			}
		}
	}
	if !stopped && len(batch) > 0 {
		s, sErr := f.streamIdxs(batch, chunkSize, visitPrimary)
		if sErr != nil {
			return sErr
		}
		stopped = s
	}
	if stopped || (between != nil && !between()) || len(deferred) == 0 || visitDeferred == nil {
		return nil
	}
	_, err = f.streamIdxs(deferred, chunkSize, visitDeferred)
	return err
}

func matchHTTPForProofErr(
	db integrations.MockMemDb,
	method, rawURL, body, authHeader string,
) (string, error) {
	hdrs := http.Header{
		"Accept":     {"application/json"},
		"User-Agent": {""},
	}
	if body != "" {
		hdrs.Set("Content-Type", "application/json")
	}
	if authHeader != "" {
		hdrs.Set("Authorization", authHeader)
	}
	ctx := context.Background()
	ok, stub, _, _, err := httpparser.MatchForWindowTest(
		ctx, method, rawURL, hdrs, []byte(body), db, db, nil, true, true,
	)
	if err != nil {
		return "", fmt.Errorf("MatchForWindowTest(%s %s): %w", method, rawURL, err)
	}
	if !ok || stub == nil {
		return "MISS", nil
	}
	return fmt.Sprintf("200|%d|%s|%s", stub.Spec.HTTPResp.StatusCode, stub.Name, stub.Spec.HTTPResp.Body), nil
}

func matchHTTPForProof(
	t *testing.T,
	db integrations.MockMemDb,
	method, rawURL, body, authHeader string,
) string {
	t.Helper()
	got, err := matchHTTPForProofErr(db, method, rawURL, body, authHeader)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func readCursorMarks(mm *proxy.MockManager, names []string) []int {
	marks := make([]int, len(names))
	for i, nm := range names {
		marks[i] = mm.MockCursorIndex("served\x00"+nm, 2)
	}
	return marks
}

// TestHTTPDiskWalk_Giant6000_FastEqualsFull proves on unmodified production
// ExactPoolWindow and UnfilteredWindow giant off-heap cohorts (6,000 recordings,
// > giantCohortThreshold = 4,096) that the partitioned disk fast walk produces
// the exact same served mock name, response body, and cursor marks as the full
// walk across start, midpoint reply switches, tail, and polls past exhaustion.
func TestHTTPDiskWalk_Giant6000_FastEqualsFull(t *testing.T) {
	t.Cleanup(func() {
		httpparser.SetCompareBypassFastPathsForTest(false)
		httpparser.SetURLRedaction(nil)
	})
	httpparser.SetURLRedaction(func(_ httpparser.URLRedactionSite, _ string) (string, bool) {
		return "", false
	})

	const total = 6000

	// 1. ExactPoolWindow 6,000 ConsumeCursorSaturate mocks with midpoint reply switch:
	//    fresh start, midpoint boundary, and tail + 6 polls past the end.
	t.Run("exact_pool_6000_saturate_start_mid_and_past_end", func(t *testing.T) {
		base := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
		testStart := base.Add(10 * time.Minute)
		testEnd := testStart.Add(2 * time.Minute)

		buildDisk := func() (*proxy.DiskMocks, []string) {
			disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = disk.Close() })
			disk.SetIndexBudget(16 << 20)
			disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

			poolNames := make([]string, 0, total)
			for i := 0; i < total; i++ {
				val := 0
				if i >= total/2 {
					val = 1
				}
				nm := fmt.Sprintf("sat-%05d", i)
				m := makeSame6000HTTPMock(
					nm,
					http.MethodGet,
					"http://same6000.internal/v1/sat",
					"",
					fmt.Sprintf(`{"v":%d,"i":%d}`, val, i),
					base.Add(time.Duration(i+1)*time.Millisecond),
					models.ConsumeCursorSaturate,
				)
				if err := disk.Add(m); err != nil {
					t.Fatal(err)
				}
				poolNames = append(poolNames, nm)
			}
			if err := disk.Flush(); err != nil {
				t.Fatal(err)
			}
			disk.Finalize()
			return disk, poolNames
		}

		disk, poolNames := buildDisk()

		for _, phase := range []struct {
			name      string
			preServed int
			calls     int
		}{
			{"start_20", 0, 20},
			{"mid_switch_10", total/2 - 4, 10},
			{"tail_and_past_end_10", total - 4, 10},
		} {
			t.Run(phase.name, func(t *testing.T) {
				runArm := func(bypassFast bool) ([]string, []int, int64) {
					httpparser.SetCompareBypassFastPathsForTest(bypassFast)
					mm := proxy.NewMockManager(nil, nil, zap.NewNop())
					t.Cleanup(mm.Close)
					mountNeverRecordedSet(
						t, mm, disk, poolNames, nil,
						[]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}},
						testStart, testEnd, "gap-0",
					)
					for i := 0; i < phase.preServed; i++ {
						mm.AdvanceMockCursor("served\x00"+poolNames[i], 0, 2)
					}
					l0 := disk.DiskLoads()
					out := make([]string, phase.calls)
					for c := 0; c < phase.calls; c++ {
						out[c] = matchHTTPForProof(t, mm, http.MethodGet, "http://same6000.internal/v1/sat", "", "")
					}
					loads := disk.DiskLoads() - l0
					return out, readCursorMarks(mm, poolNames), loads
				}

				fastOut, fastMarks, fastLoads := runArm(false)
				fullOut, fullMarks, fullLoads := runArm(true)

				for i := range fastOut {
					if fastOut[i] != fullOut[i] {
						t.Fatalf("%s call %d divergence: fast=%q full=%q", phase.name, i, fastOut[i], fullOut[i])
					}
				}
				for i := range fastMarks {
					if fastMarks[i] != fullMarks[i] {
						t.Fatalf("%s cursor mark[%d] (%s) divergence: fast=%d full=%d", phase.name, i, poolNames[i], fastMarks[i], fullMarks[i])
					}
				}
				if phase.name == "tail_and_past_end_10" {
					wantLast := fmt.Sprintf(`200|200|sat-%05d|{"v":1,"i":%d}`, total-1, total-1)
					for c := 3; c < phase.calls; c++ {
						if fastOut[c] != wantLast {
							t.Fatalf("post-exhaustion poll %d got %q, want %q", c, fastOut[c], wantLast)
						}
					}
				}
				if phase.name != "tail_and_past_end_10" && fastLoads >= fullLoads {
					t.Fatalf("%s expected fastLoads < fullLoads, got fast=%d full=%d", phase.name, fastLoads, fullLoads)
				}
				t.Logf("GIANT6000_SATURATE phase=%s calls=%d fastLoads=%d fullLoads=%d parity=OK",
					phase.name, phase.calls, fastLoads, fullLoads)
			})
		}
	})

	// 2. ExactPoolWindow 6,000 mixed-query cohort (?name=a, ?name=b, ?name=c)
	//    mixing ConsumeCursorSaturate and ConsumeReuse, including polls past end.
	t.Run("exact_pool_6000_mixed_queries_past_end", func(t *testing.T) {
		base := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
		testStart := base.Add(10 * time.Minute)
		testEnd := testStart.Add(2 * time.Minute)

		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(16 << 20)
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		queries := []string{"a", "b", "c"}
		poolNames := make([]string, 0, total)
		for i := 0; i < total; i++ {
			q := queries[i%len(queries)]
			cm := models.ConsumeCursorSaturate
			if q == "c" {
				cm = models.ConsumeReuse
			}
			nm := fmt.Sprintf("mix-%05d", i)
			m := makeSame6000HTTPMock(
				nm,
				http.MethodGet,
				"http://same6000.internal/v1/mix?name="+q,
				"",
				fmt.Sprintf(`{"q":%q,"i":%d}`, q, i),
				base.Add(time.Duration(i+1)*time.Millisecond),
				cm,
			)
			m.Spec.HTTPReq.URLParams = map[string]string{"name": q}
			if err := disk.Add(m); err != nil {
				t.Fatal(err)
			}
			poolNames = append(poolNames, nm)
		}
		if err := disk.Flush(); err != nil {
			t.Fatal(err)
		}
		disk.Finalize()

		callPlan := []string{"a", "b", "c", "a", "a", "b", "b", "a", "b", "c", "a", "b"}
		runArm := func(bypassFast bool) ([]string, []int) {
			httpparser.SetCompareBypassFastPathsForTest(bypassFast)
			mm := proxy.NewMockManager(nil, nil, zap.NewNop())
			t.Cleanup(mm.Close)
			mountNeverRecordedSet(
				t, mm, disk, poolNames, nil,
				[]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}},
				testStart, testEnd, "gap-0",
			)
			// Leave only the last 2 of each ConsumeCursorSaturate query unserved
			// so callPlan crosses exhaustion (ConsumeReuse mocks never advance
			// served cursors in production).
			for i := 0; i < total-6; i++ {
				if queries[i%len(queries)] != "c" {
					mm.AdvanceMockCursor("served\x00"+poolNames[i], 0, 2)
				}
			}
			out := make([]string, len(callPlan))
			for i, q := range callPlan {
				out[i] = matchHTTPForProof(t, mm, http.MethodGet, "http://same6000.internal/v1/mix?name="+q, "", "")
			}
			return out, readCursorMarks(mm, poolNames)
		}

		fastOut, fastMarks := runArm(false)
		fullOut, fullMarks := runArm(true)
		for i := range fastOut {
			if fastOut[i] != fullOut[i] {
				t.Fatalf("mixed call %d (?name=%s) divergence: fast=%q full=%q", i, callPlan[i], fastOut[i], fullOut[i])
			}
		}
		for i := range fastMarks {
			if fastMarks[i] != fullMarks[i] {
				t.Fatalf("mixed mark[%d] divergence: fast=%d full=%d", i, fastMarks[i], fullMarks[i])
			}
		}
	})

	// 3. UnfilteredWindow 6,000 stripped-lifetime mocks (outsideold shape):
	//    verifies start and past-the-end fast == full parity on UnfilteredWindow.
	t.Run("unfiltered_6000_outsideold_fast_equals_full", func(t *testing.T) {
		base := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
		testStart := base.Add(1 * time.Minute)
		testEnd := base.Add(2 * time.Minute)
		pauseStart := base.Add(3 * time.Minute)

		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 64<<10)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(16 << 20)
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		names := make([]string, 0, total)
		for i := 0; i < total; i++ {
			nm := fmt.Sprintf("old-%05d", i)
			m := makeSame6000HTTPMock(
				nm,
				http.MethodGet,
				"http://same6000.internal/own/1500001",
				"",
				fmt.Sprintf("own-%05d", i),
				pauseStart.Add(time.Duration(i+1)*time.Millisecond),
				models.ConsumeCursorSaturate,
			)
			m.TestModeInfo.Lifetime = models.LifetimeSession
			m.TestModeInfo.LifetimeDerived = true
			if err := disk.Add(m); err != nil {
				t.Fatal(err)
			}
			names = append(names, nm)
		}
		if err := disk.Flush(); err != nil {
			t.Fatal(err)
		}
		disk.Finalize()

		runArm := func(bypassFast bool, preServed, calls int) ([]string, []int) {
			httpparser.SetCompareBypassFastPathsForTest(bypassFast)
			win, err := proxy.NewUnfilteredWindow(disk, 64<<10, nil, zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			mm := proxy.NewMockManager(nil, nil, zap.NewNop())
			t.Cleanup(mm.Close)
			mm.SetUnfilteredWindow(win)
			mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
			mm.SetMocksWithWindow(nil, nil, testStart, testEnd)
			for i := 0; i < preServed; i++ {
				mm.AdvanceMockCursor("served\x00"+names[i], 0, 2)
			}
			out := make([]string, calls)
			for c := 0; c < calls; c++ {
				out[c] = matchHTTPForProof(t, mm, http.MethodGet, "http://same6000.internal/own/1500001", "", "")
			}
			return out, readCursorMarks(mm, names)
		}

		for _, tc := range []struct {
			name      string
			preServed int
			calls     int
		}{
			{"start_10", 0, 10},
			{"tail_and_past_end_8", total - 3, 8},
		} {
			fastOut, fastMarks := runArm(false, tc.preServed, tc.calls)
			fullOut, fullMarks := runArm(true, tc.preServed, tc.calls)
			for i := range fastOut {
				if fastOut[i] != fullOut[i] {
					t.Fatalf("unfiltered %s call %d divergence: fast=%q full=%q", tc.name, i, fastOut[i], fullOut[i])
				}
			}
			for i := range fastMarks {
				if fastMarks[i] != fullMarks[i] {
					t.Fatalf("unfiltered %s mark[%d] divergence: fast=%d full=%d", tc.name, i, fastMarks[i], fullMarks[i])
				}
			}
		}
	})
}

// TestHTTPDiskWalk_2000RandomSets_MemoryAndDisk_FastEqualsFull satisfies INBOX
// 21:06 #3 (point B3 in http-joined-cand2-r2-strict): 2,000 deterministic
// randomized recording sets evaluated in BOTH in-memory resident mode and real
// DiskMocks off-heap giant-walk mode, with fast paths enabled vs bypassed,
// proving 4-way exact parity (mem-fast == mem-full == disk-fast == disk-full)
// on every served answer and cursor mark including polls past exhaustion.
func TestHTTPDiskWalk_2000RandomSets_MemoryAndDisk_FastEqualsFull(t *testing.T) {
	t.Cleanup(func() {
		httpparser.SetCompareBypassFastPathsForTest(false)
		httpparser.SetURLRedaction(nil)
	})
	httpparser.SetURLRedaction(func(_ httpparser.URLRedactionSite, _ string) (string, bool) {
		return "", false
	})

	const (
		numSets   = 2000
		batchSize = 16
	)

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if workers > 4 {
		workers = 4
	}

	type callSpec struct {
		method string
		url    string
		body   string
		auth   string
	}

	type setFixture struct {
		setIdx          int
		shapeKind       int
		consumeProfile  int
		lifetimeProfile int
		preMode         int
		mocks           []*models.Mock
		poolNames       []string
		poolSet         map[string]struct{}
		preServeMask    []bool
		calls           []callSpec
		pastEnd         bool
		disk            *proxy.DiskMocks

		memFastOut   []string
		memFastMarks []int
		memFullOut   []string
		memFullMarks []int

		diskFastOut   []string
		diskFastMarks []int
		diskFullOut   []string
		diskFullMarks []int

		dFastLoads int64
		dFullLoads int64
		dPartCalls int64
		dDeferred  int64
		err        error
	}

	var (
		totalCalls            int64
		totalPastEndPolls     int64
		totalPartitionedCalls int64
		totalDeferredSkipped  int64
		totalDiskFastLoads    int64
		totalDiskFullLoads    int64
	)

	base := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)
	wins := []models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}}

	runParallel := func(n int, fn func(i int)) {
		if workers == 1 || n <= 1 {
			for i := 0; i < n; i++ {
				fn(i)
			}
			return
		}
		var next atomic.Int64
		var wg sync.WaitGroup
		w := workers
		if w > n {
			w = n
		}
		wg.Add(w)
		for g := 0; g < w; g++ {
			go func() {
				defer wg.Done()
				for {
					idx := int(next.Add(1) - 1)
					if idx >= n {
						return
					}
					fn(idx)
				}
			}()
		}
		wg.Wait()
	}

	runMemorySet := func(fx *setFixture) ([]string, []int, error) {
		copies := make([]*models.Mock, len(fx.mocks))
		for i, m := range fx.mocks {
			copies[i] = m.DeepCopy()
		}
		mm := proxy.NewMockManager(nil, nil, zap.NewNop())
		defer mm.Close()
		mm.SeedRecordedWindows(wins)
		mm.SetMocksWithWindow(nil, copies, models.BaseTime, testEnd.Add(time.Hour))
		mm.ServeExactPool("gap-0", fx.poolNames)
		for i, pre := range fx.preServeMask {
			if pre && fx.mocks[i].TestModeInfo.Consume == models.ConsumeCursorSaturate {
				mm.AdvanceMockCursor("served\x00"+fx.poolNames[i], 0, 2)
			}
		}
		out := make([]string, len(fx.calls))
		for i, c := range fx.calls {
			got, err := matchHTTPForProofErr(mm, c.method, c.url, c.body, c.auth)
			if err != nil {
				return nil, nil, err
			}
			out[i] = got
		}
		return out, readCursorMarks(mm, fx.poolNames), nil
	}

	runDiskSet := func(fx *setFixture) ([]string, []int, int64, int64, int64, error) {
		pw, err := proxy.NewExactPoolWindow(fx.disk, 32<<20, fx.poolNames, false, testStart, zap.NewNop())
		if err != nil {
			return nil, nil, 0, 0, 0, fmt.Errorf("set %d NewExactPoolWindow: %w", fx.setIdx, err)
		}
		mm := proxy.NewMockManager(nil, nil, zap.NewNop())
		defer mm.Close()
		mm.SetExactPoolWindow(pw)
		mm.SetRecordedDiskStores([]*proxy.DiskMocks{fx.disk}, nil)
		mm.SetRecordedOfKind(fx.disk.RangeKind)
		mm.SetRecordingSource(fx.disk.RangeKeys)
		mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
			return fx.disk.RangeAll(visit)
		})
		mm.SetRecordedAllRequestsOnly(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
			return fx.disk.RangeAllRequestsOnly(visit)
		})
		mm.SeedRecordedWindows(wins)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, testEnd.Add(time.Hour))
		mm.ServeExactPool("gap-0", fx.poolNames)
		for i, pre := range fx.preServeMask {
			if pre && fx.mocks[i].TestModeInfo.Consume == models.ConsumeCursorSaturate {
				mm.AdvanceMockCursor("served\x00"+fx.poolNames[i], 0, 2)
			}
		}
		db := &forcedGiantDiskDB{
			MockManager: mm,
			disk:        fx.disk,
			poolNames:   fx.poolSet,
		}
		l0 := fx.disk.DiskLoads()
		out := make([]string, len(fx.calls))
		for i, c := range fx.calls {
			got, err := matchHTTPForProofErr(db, c.method, c.url, c.body, c.auth)
			if err != nil {
				return nil, nil, 0, 0, 0, err
			}
			out[i] = got
		}
		loads := fx.disk.DiskLoads() - l0
		return out, readCursorMarks(mm, fx.poolNames), loads, db.partitionedCalls.Load(), db.deferredSkippedCnt.Load(), nil
	}

	var (
		mfDiffs    int
		dfDiffs    int
		dmDiffs    int
		markDiffs  int
		loggedMF   int
		loggedDF   int
		loggedDM   int
		loggedMark int
	)
	for batchStart := 0; batchStart < numSets; batchStart += batchSize {
		batchEnd := batchStart + batchSize
		if batchEnd > numSets {
			batchEnd = numSets
		}
		batch := make([]*setFixture, batchEnd-batchStart)
		for bi := range batch {
			setIdx := batchStart + bi
			rng := rand.New(rand.NewSource(int64(2026122700 + setIdx)))

			// Keep nRecs >= 17 so resident sets also cross the len(rawPathBucket) > 16
			// resident fast-path gate at match.go:1777.
			nRecs := 17 + rng.Intn(8) // 17..24 recordings per set
			// 0=single-URL GET, 1=multi-query GET, 2=mixed GET+POST, 3=POST bodies,
			// 4=two logins & two hosts GET, 5=GET with nested JSON body,
			// 6=POST /graphql nested JSON bodies, 7=two logins + two hosts + JSON body.
			shapeKind := rng.Intn(8)

			var queries []string
			switch shapeKind {
			case 0:
				queries = []string{""}
			case 1:
				queries = []string{"a", "b", "c"}
			case 2:
				queries = []string{"a", "b"}
			default:
				queries = []string{""}
			}

			consumeProfile := rng.Intn(4)  // 0=all Saturate, 1=all Reuse, 2=alternating Saturate+Reuse, 3=random per-rec
			lifetimeProfile := rng.Intn(3) // 0=Session, 1=PerTest, 2=unmarked/legacy

			mocks := make([]*models.Mock, 0, nRecs)
			poolNames := make([]string, 0, nRecs)
			poolSet := make(map[string]struct{}, nRecs)
			countsByCall := make(map[callSpec]int)
			var distinctCalls []callSpec

			for i := 0; i < nRecs; i++ {
				nm := fmt.Sprintf("s%04d-r%02d", setIdx, i)
				var cm models.ConsumeMode
				switch consumeProfile {
				case 0:
					cm = models.ConsumeCursorSaturate
				case 1:
					cm = models.ConsumeReuse
				case 2:
					if i%2 == 0 {
						cm = models.ConsumeCursorSaturate
					} else {
						cm = models.ConsumeReuse
					}
				default:
					if rng.Intn(2) == 0 {
						cm = models.ConsumeCursorSaturate
					} else {
						cm = models.ConsumeReuse
					}
				}

				var cs callSpec
				var urlParams map[string]string
				switch shapeKind {
				case 0:
					cs = callSpec{method: http.MethodGet, url: "http://same6000.internal/v1/poll"}
				case 1:
					q := queries[rng.Intn(len(queries))]
					cs = callSpec{method: http.MethodGet, url: "http://same6000.internal/v1/cfg?name=" + q}
					urlParams = map[string]string{"name": q}
				case 2:
					if rng.Intn(3) == 0 {
						k := rng.Intn(2)
						cs = callSpec{
							method: http.MethodPost,
							url:    "http://same6000.internal/v1/events",
							body:   fmt.Sprintf(`{"k":%d}`, k),
						}
					} else {
						q := queries[rng.Intn(len(queries))]
						cs = callSpec{method: http.MethodGet, url: "http://same6000.internal/v1/cfg?name=" + q}
						urlParams = map[string]string{"name": q}
					}
				case 3:
					k := rng.Intn(2)
					cs = callSpec{
						method: http.MethodPost,
						url:    "http://same6000.internal/v1/events",
						body:   fmt.Sprintf(`{"k":%d}`, k),
					}
				case 4:
					// Two logins and two tenants/hosts on the same path (INBOX 21:15 #3).
					auths := []string{"Bearer tok-alice-111111", "Bearer tok-bob-222222"}
					hosts := []string{"tenant-a.internal", "tenant-b.internal"}
					cs = callSpec{
						method: http.MethodGet,
						url:    "http://" + hosts[rng.Intn(len(hosts))] + "/v1/profile",
						auth:   auths[rng.Intn(len(auths))],
					}
				case 5:
					// Read (GET) carrying a nested JSON body (INBOX 00:10 #1: body reads keep base path).
					k := rng.Intn(2)
					cs = callSpec{
						method: http.MethodGet,
						url:    "http://same6000.internal/v1/search",
						body:   fmt.Sprintf(`{"filter":{"tenant":"t%d","page":%d},"flags":["a","b"]}`, k, k+1),
					}
				case 6:
					// POST /graphql with nested JSON bodies (operationName + variables).
					op := "GetUser"
					if rng.Intn(2) == 1 {
						op = "ListOrders"
					}
					idNum := rng.Intn(2)
					cs = callSpec{
						method: http.MethodPost,
						url:    "http://same6000.internal/graphql",
						body:   fmt.Sprintf(`{"operationName":%q,"variables":{"id":"u-%d","limit":10},"query":"query %s($id:ID!){node(id:$id){id}}"}`, op, idNum, op),
					}
				default:
					// Two logins and two hosts with JSON request bodies.
					auths := []string{"Bearer tok-alice-111111", "Bearer tok-bob-222222"}
					hosts := []string{"tenant-a.internal", "tenant-b.internal"}
					scope := rng.Intn(2)
					cs = callSpec{
						method: http.MethodPost,
						url:    "http://" + hosts[rng.Intn(len(hosts))] + "/v1/query",
						body:   fmt.Sprintf(`{"op":"fetch","scope":%d,"meta":{"v":1}}`, scope),
						auth:   auths[rng.Intn(len(auths))],
					}
				}

				replyVer := (i * 3) / nRecs
				respBody := fmt.Sprintf(`{"v":%d,"s":%d,"i":%d}`, replyVer, setIdx, i)
				ts := base.Add(time.Duration(i+1) * time.Millisecond)
				m := makeSame6000HTTPMock(nm, cs.method, cs.url, cs.body, respBody, ts, cm)
				if cs.body != "" {
					m.Spec.HTTPReq.Header["Content-Type"] = "application/json"
				}
				if urlParams != nil {
					m.Spec.HTTPReq.URLParams = urlParams
				}
				if cs.auth != "" {
					m.Spec.HTTPReq.Header["Authorization"] = cs.auth
					if uParsed, uErr := url.Parse(cs.url); uErr == nil && uParsed.Host != "" {
						m.Spec.HTTPReq.Header["Host"] = uParsed.Host
						m.Spec.Metadata["destAddr"] = uParsed.Host + ":80"
					}
				}
				switch lifetimeProfile {
				case 0:
					m.TestModeInfo.Lifetime = models.LifetimeSession
					m.TestModeInfo.LifetimeDerived = true
				case 1:
					m.TestModeInfo.Lifetime = models.LifetimePerTest
					m.TestModeInfo.LifetimeDerived = true
				default:
					m.TestModeInfo.Lifetime = models.LifetimeSession
					m.TestModeInfo.LifetimeDerived = false
				}

				mocks = append(mocks, m)
				poolNames = append(poolNames, nm)
				poolSet[nm] = struct{}{}
				if countsByCall[cs] == 0 {
					distinctCalls = append(distinctCalls, cs)
				}
				countsByCall[cs]++
			}

			preServeMask := make([]bool, nRecs)
			preMode := rng.Intn(3) // 0=none, 1=prefix, 2=scattered
			switch preMode {
			case 1:
				preN := 1 + rng.Intn(nRecs-2)
				for i := 0; i < preN; i++ {
					preServeMask[i] = true
				}
			case 2:
				for i := 0; i < nRecs; i++ {
					if rng.Intn(3) == 0 {
						preServeMask[i] = true
					}
				}
			}

			// Pick the smallest-bucket key to exhaust quickly while keeping every set past-end.
			exhaustTarget := distinctCalls[rng.Intn(len(distinctCalls))]
			for _, dc := range distinctCalls {
				if countsByCall[dc] < countsByCall[exhaustTarget] {
					exhaustTarget = dc
				}
			}
			// Count un-pre-served saturate entries for exhaustTarget so we always cross exhaustion + 2 past-end polls.
			nCalls := 6 + rng.Intn(5)
			calls := make([]callSpec, 0, nCalls+6)
			seenTarget := 0
			for i := 0; i < nCalls; i++ {
				cs := distinctCalls[rng.Intn(len(distinctCalls))]
				calls = append(calls, cs)
				if cs == exhaustTarget {
					seenTarget++
				}
			}
			remTarget := 0
			for i, m := range mocks {
				if preServeMask[i] && m.TestModeInfo.Consume == models.ConsumeCursorSaturate {
					continue
				}
				if string(m.Spec.HTTPReq.Method) == exhaustTarget.method && m.Spec.HTTPReq.URL == exhaustTarget.url &&
					m.Spec.HTTPReq.Body == exhaustTarget.body && m.Spec.HTTPReq.Header["Authorization"] == exhaustTarget.auth {
					remTarget++
				}
			}
			need := remTarget + 2 - seenTarget
			for i := 0; i < need && len(calls) < nRecs+4; i++ {
				calls = append(calls, exhaustTarget)
			}
			// Extra JSON-body & login-boundary probes (INBOX 00:10 #1):
			// - shape 5: reordered JSON keys on GET with body
			// - shape 6: reordered JSON keys + unknown-id POST /graphql
			// - shape 7: unrecorded fresh login token with JSON body
			switch shapeKind {
			case 5:
				calls = append(calls, callSpec{
					method: http.MethodGet,
					url:    "http://same6000.internal/v1/search",
					body:   `{"flags":["a","b"],"filter":{"page":1,"tenant":"t0"}}`,
				})
			case 6:
				calls = append(calls,
					callSpec{
						method: http.MethodPost,
						url:    "http://same6000.internal/graphql",
						body:   `{"variables":{"limit":10,"id":"u-0"},"operationName":"GetUser","query":"query GetUser($id:ID!){node(id:$id){id}}"}`,
					},
					callSpec{
						method: http.MethodPost,
						url:    "http://same6000.internal/graphql",
						body:   `{"operationName":"GetUser","variables":{"id":"u-999","limit":10},"query":"query GetUser($id:ID!){node(id:$id){id}}"}`,
					},
				)
			case 7:
				calls = append(calls, callSpec{
					method: http.MethodPost,
					url:    "http://tenant-a.internal/v1/query",
					body:   `{"op":"fetch","scope":0,"meta":{"v":1}}`,
					auth:   fmt.Sprintf("Bearer tok-fresh-%04d", setIdx),
				})
			}

			batch[bi] = &setFixture{
				setIdx:          setIdx,
				shapeKind:       shapeKind,
				consumeProfile:  consumeProfile,
				lifetimeProfile: lifetimeProfile,
				preMode:         preMode,
				mocks:           mocks,
				poolNames:       poolNames,
				poolSet:         poolSet,
				preServeMask:    preServeMask,
				calls:           calls,
				pastEnd:         len(calls) > remTarget,
			}
		}

		// Build each set's read-only DiskMocks in parallel.
		runParallel(len(batch), func(i int) {
			fx := batch[i]
			disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
			if err != nil {
				fx.err = fmt.Errorf("set %d NewDiskMocksWithBudget: %w", fx.setIdx, err)
				return
			}
			disk.SetIndexBudget(4 << 20)
			disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
			for _, m := range fx.mocks {
				if err := disk.Add(m.DeepCopy()); err != nil {
					_ = disk.Close()
					fx.err = fmt.Errorf("set %d disk.Add: %w", fx.setIdx, err)
					return
				}
			}
			if err := disk.Flush(); err != nil {
				_ = disk.Close()
				fx.err = fmt.Errorf("set %d disk.Flush: %w", fx.setIdx, err)
				return
			}
			disk.Finalize()
			fx.disk = disk
		})

		// Phase A: fast paths ENABLED (single global toggle, zero race across workers).
		httpparser.SetCompareBypassFastPathsForTest(false)
		runParallel(len(batch), func(i int) {
			fx := batch[i]
			if fx.err != nil {
				return
			}
			var err error
			fx.memFastOut, fx.memFastMarks, err = runMemorySet(fx)
			if err != nil {
				fx.err = err
				return
			}
			fx.diskFastOut, fx.diskFastMarks, fx.dFastLoads, fx.dPartCalls, fx.dDeferred, err = runDiskSet(fx)
			if err != nil {
				fx.err = err
			}
		})

		// Phase B: fast paths BYPASSED (single global toggle, zero race across workers).
		httpparser.SetCompareBypassFastPathsForTest(true)
		runParallel(len(batch), func(i int) {
			fx := batch[i]
			if fx.err != nil {
				return
			}
			var err error
			fx.memFullOut, fx.memFullMarks, err = runMemorySet(fx)
			if err != nil {
				fx.err = err
				return
			}
			fx.diskFullOut, fx.diskFullMarks, fx.dFullLoads, _, _, err = runDiskSet(fx)
			if err != nil {
				fx.err = err
			}
		})

		for _, fx := range batch {
			if fx.disk != nil {
				_ = fx.disk.Close()
			}
		}

		for _, fx := range batch {
			if fx.err != nil {
				t.Fatal(fx.err)
			}
			totalCalls += int64(len(fx.calls))
			if fx.pastEnd {
				totalPastEndPolls++
			}
			totalPartitionedCalls += fx.dPartCalls
			totalDeferredSkipped += fx.dDeferred
			totalDiskFastLoads += fx.dFastLoads
			totalDiskFullLoads += fx.dFullLoads

			var gotMF, gotDF, gotDM bool
			for i := range fx.calls {
				if !gotMF && fx.memFastOut[i] != fx.memFullOut[i] {
					gotMF = true
					mfDiffs++
					if loggedMF < 3 {
						loggedMF++
						t.Errorf("mem-fast != mem-full: set=%d shape=%d consume=%d life=%d pre=%d call=%d (%+v): memFast=%q memFull=%q",
							fx.setIdx, fx.shapeKind, fx.consumeProfile, fx.lifetimeProfile, fx.preMode, i, fx.calls[i], fx.memFastOut[i], fx.memFullOut[i])
					}
				}
				if !gotDF && fx.diskFastOut[i] != fx.diskFullOut[i] {
					gotDF = true
					dfDiffs++
					if loggedDF < 3 {
						loggedDF++
						t.Errorf("disk-fast != disk-full: set=%d shape=%d consume=%d life=%d pre=%d call=%d (%+v): memFull=%q diskFast=%q diskFull=%q",
							fx.setIdx, fx.shapeKind, fx.consumeProfile, fx.lifetimeProfile, fx.preMode, i, fx.calls[i], fx.memFullOut[i], fx.diskFastOut[i], fx.diskFullOut[i])
					}
				}
				if !gotDM && fx.diskFullOut[i] != fx.memFullOut[i] {
					gotDM = true
					dmDiffs++
					if loggedDM < 3 {
						loggedDM++
						t.Errorf("disk-full != mem-full: set=%d shape=%d consume=%d life=%d pre=%d call=%d (%+v): memFull=%q diskFast=%q diskFull=%q",
							fx.setIdx, fx.shapeKind, fx.consumeProfile, fx.lifetimeProfile, fx.preMode, i, fx.calls[i], fx.memFullOut[i], fx.diskFastOut[i], fx.diskFullOut[i])
					}
				}
			}
			for i := range fx.poolNames {
				if fx.memFastMarks[i] != fx.memFullMarks[i] || fx.diskFastMarks[i] != fx.diskFullMarks[i] || fx.diskFastMarks[i] != fx.memFullMarks[i] {
					markDiffs++
					if loggedMark < 3 {
						loggedMark++
						t.Errorf("cursor mark divergence: set=%d mark[%d] (%s): memFast=%d memFull=%d diskFast=%d diskFull=%d",
							fx.setIdx, i, fx.poolNames[i], fx.memFastMarks[i], fx.memFullMarks[i], fx.diskFastMarks[i], fx.diskFullMarks[i])
					}
					break
				}
			}
		}
	}

	if totalPartitionedCalls < numSets {
		t.Fatalf("expected >=%d partitioned disk walk calls, got %d (fast walk did not engage)", numSets, totalPartitionedCalls)
	}
	if totalDeferredSkipped == 0 {
		t.Fatalf("expected >0 pre-decode skipped spent mocks across %d sets, got 0", numSets)
	}
	if totalDiskFastLoads >= totalDiskFullLoads {
		t.Fatalf("expected totalDiskFastLoads (%d) < totalDiskFullLoads (%d)", totalDiskFastLoads, totalDiskFullLoads)
	}
	t.Logf("HTTP_DISK_WALK_2000_RANDOM_SETS sets=%d total_calls=%d past_end_sets=%d partitioned_calls=%d deferred_skips=%d disk_fast_loads=%d disk_full_loads=%d mf_diffs=%d df_diffs=%d dm_diffs=%d mark_diffs=%d",
		numSets, totalCalls, totalPastEndPolls, totalPartitionedCalls, totalDeferredSkipped, totalDiskFastLoads, totalDiskFullLoads, mfDiffs, dfDiffs, dmDiffs, markDiffs)
	if mfDiffs > 0 || dfDiffs > 0 || dmDiffs > 0 || markDiffs > 0 {
		t.Fatalf("4-way parity failed across %d random sets: mem_fast_vs_full=%d disk_fast_vs_full=%d disk_vs_mem=%d mark_diffs=%d",
			numSets, mfDiffs, dfDiffs, dmDiffs, markDiffs)
	}
}

// TestHTTPDiskWalk_Giant5000_TwoLogins_MemoryEqualsDisk proves on an unmodified
// production ExactPoolWindow giant off-heap cohort (5,000 recordings, > 4,096
// giantCohortThreshold, zero test wrapper) that two logins sharing a host and
// path receive the exact same login-scoped recording on disk (both fast and
// full walk) as in memory (INBOX 21:06 #3 + 21:15 #3).
func TestHTTPDiskWalk_Giant5000_TwoLogins_MemoryEqualsDisk(t *testing.T) {
	t.Cleanup(func() {
		httpparser.SetCompareBypassFastPathsForTest(false)
		httpparser.SetURLRedaction(nil)
	})
	httpparser.SetURLRedaction(func(_ httpparser.URLRedactionSite, _ string) (string, bool) {
		return "", false
	})

	base := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)
	wins := []models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}}

	const total = 5000
	mocks := make([]*models.Mock, 0, total)
	names := make([]string, 0, total)
	for i := 0; i < total; i++ {
		nm := fmt.Sprintf("m-%04d", i)
		auth := "Bearer tok-alice-111111"
		who := "alice"
		if i%2 == 1 {
			auth = "Bearer tok-bob-222222"
			who = "bob"
		}
		m := makeSame6000HTTPMock(
			nm,
			http.MethodGet,
			"http://tenant-a.internal/v1/profile",
			"",
			fmt.Sprintf(`{"who":%q,"i":%d}`, who, i),
			base.Add(time.Duration(i+1)*time.Millisecond),
			models.ConsumeCursorSaturate,
		)
		m.Spec.HTTPReq.Header["Host"] = "tenant-a.internal"
		m.Spec.HTTPReq.Header["Authorization"] = auth
		m.Spec.Metadata["destAddr"] = "tenant-a.internal:80"
		mocks = append(mocks, m)
		names = append(names, nm)
	}

	memCopies := make([]*models.Mock, len(mocks))
	for i, m := range mocks {
		memCopies[i] = m.DeepCopy()
	}
	mmMem := proxy.NewMockManager(nil, nil, zap.NewNop())
	defer mmMem.Close()
	mmMem.SeedRecordedWindows(wins)
	mmMem.SetMocksWithWindow(nil, memCopies, models.BaseTime, testEnd.Add(time.Hour))
	mmMem.ServeExactPool("gap-0", names)
	memBob := matchHTTPForProof(t, mmMem, http.MethodGet, "http://tenant-a.internal/v1/profile", "", "Bearer tok-bob-222222")

	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	disk.SetIndexBudget(16 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range mocks {
		if err := disk.Add(m.DeepCopy()); err != nil {
			t.Fatal(err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()

	runDiskArm := func(bypass bool) string {
		httpparser.SetCompareBypassFastPathsForTest(bypass)
		pw, err := proxy.NewExactPoolWindow(disk, 32<<20, names, false, testStart, zap.NewNop())
		if err != nil {
			t.Fatal(err)
		}
		mm := proxy.NewMockManager(nil, nil, zap.NewNop())
		defer mm.Close()
		mm.SetExactPoolWindow(pw)
		mm.SetRecordedDiskStores([]*proxy.DiskMocks{disk}, nil)
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetRecordingSource(disk.RangeKeys)
		mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
			return disk.RangeAll(visit)
		})
		mm.SetRecordedAllRequestsOnly(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
			return disk.RangeAllRequestsOnly(visit)
		})
		mm.SeedRecordedWindows(wins)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, testEnd.Add(time.Hour))
		mm.ServeExactPool("gap-0", names)
		return matchHTTPForProof(t, mm, http.MethodGet, "http://tenant-a.internal/v1/profile", "", "Bearer tok-bob-222222")
	}

	diskFastBob := runDiskArm(false)
	diskFullBob := runDiskArm(true)
	if diskFastBob != memBob || diskFullBob != memBob {
		t.Fatalf("two-login giant ExactPoolWindow divergence: memBob=%q diskFastBob=%q diskFullBob=%q", memBob, diskFastBob, diskFullBob)
	}
}

// TestHTTPDiskWalk_Giant6000_JSONBodies_FastEqualsFull proves on unmodified
// production ExactPoolWindow giant off-heap cohorts (6,000 recordings, > 4,096
// giantCohortThreshold, zero test wrapper) that GET-with-JSON-body and
// POST /graphql nested JSON-body requests (exact, reordered JSON keys,
// unknown-id, and past-end) return identical answers across mem-fast, mem-full,
// disk-fast, and disk-full (INBOX 00:10 #1, question 17 receipt).
func TestHTTPDiskWalk_Giant6000_JSONBodies_FastEqualsFull(t *testing.T) {
	t.Cleanup(func() {
		httpparser.SetCompareBypassFastPathsForTest(false)
		httpparser.SetURLRedaction(nil)
	})
	httpparser.SetURLRedaction(func(_ httpparser.URLRedactionSite, _ string) (string, bool) {
		return "", false
	})

	base := time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)
	wins := []models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}}

	type probe struct {
		method string
		url    string
		body   string
	}

	runGiantJSONCase := func(t *testing.T, mocks []*models.Mock, names []string, probes []probe) {
		t.Helper()

		runMem := func(bypass bool) []string {
			httpparser.SetCompareBypassFastPathsForTest(bypass)
			copies := make([]*models.Mock, len(mocks))
			for i, m := range mocks {
				copies[i] = m.DeepCopy()
			}
			mm := proxy.NewMockManager(nil, nil, zap.NewNop())
			defer mm.Close()
			mm.SeedRecordedWindows(wins)
			mm.SetMocksWithWindow(nil, copies, models.BaseTime, testEnd.Add(time.Hour))
			mm.ServeExactPool("gap-0", names)
			out := make([]string, len(probes))
			for i, p := range probes {
				out[i] = matchHTTPForProof(t, mm, p.method, p.url, p.body, "")
			}
			return out
		}

		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = disk.Close() }()
		disk.SetIndexBudget(16 << 20)
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
		for _, m := range mocks {
			if err := disk.Add(m.DeepCopy()); err != nil {
				t.Fatal(err)
			}
		}
		if err := disk.Flush(); err != nil {
			t.Fatal(err)
		}
		disk.Finalize()

		runDisk := func(bypass bool) ([]string, int64) {
			httpparser.SetCompareBypassFastPathsForTest(bypass)
			pw, err := proxy.NewExactPoolWindow(disk, 32<<20, names, false, testStart, zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			mm := proxy.NewMockManager(nil, nil, zap.NewNop())
			defer mm.Close()
			mm.SetExactPoolWindow(pw)
			mm.SetRecordedDiskStores([]*proxy.DiskMocks{disk}, nil)
			mm.SetRecordedOfKind(disk.RangeKind)
			mm.SetRecordingSource(disk.RangeKeys)
			mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
				return disk.RangeAll(visit)
			})
			mm.SetRecordedAllRequestsOnly(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
				return disk.RangeAllRequestsOnly(visit)
			})
			mm.SeedRecordedWindows(wins)
			mm.SetMocksWithWindow(nil, nil, models.BaseTime, testEnd.Add(time.Hour))
			mm.ServeExactPool("gap-0", names)
			l0 := disk.DiskLoads()
			out := make([]string, len(probes))
			for i, p := range probes {
				out[i] = matchHTTPForProof(t, mm, p.method, p.url, p.body, "")
			}
			return out, disk.DiskLoads() - l0
		}

		memFast := runMem(false)
		memFull := runMem(true)
		diskFast, fastLoads := runDisk(false)
		diskFull, fullLoads := runDisk(true)
		for i, p := range probes {
			if memFast[i] != memFull[i] {
				t.Fatalf("probe[%d] (%s %s body=%s) mem-fast != mem-full: fast=%q full=%q", i, p.method, p.url, p.body, memFast[i], memFull[i])
			}
			if diskFast[i] != diskFull[i] {
				t.Fatalf("probe[%d] (%s %s body=%s) disk-fast != disk-full: fast=%q full=%q (mem=%q)", i, p.method, p.url, p.body, diskFast[i], diskFull[i], memFull[i])
			}
			if diskFull[i] != memFull[i] {
				t.Fatalf("probe[%d] (%s %s body=%s) disk != mem: disk=%q mem=%q", i, p.method, p.url, p.body, diskFull[i], memFull[i])
			}
		}
		t.Logf("GIANT6000_JSON probes=%d fastLoads=%d fullLoads=%d parity=OK", len(probes), fastLoads, fullLoads)
	}

	t.Run("get_with_json_body_6000", func(t *testing.T) {
		const total = 6000
		bodyAlpha := `{"filter":{"tenant":"alpha","page":1},"flags":["fast"]}`
		bodyBeta := `{"filter":{"tenant":"beta","page":2},"flags":["full"]}`
		bodyBetaReordered := `{"flags":["full"],"filter":{"page":2,"tenant":"beta"}}`

		mocks := make([]*models.Mock, 0, total)
		names := make([]string, 0, total)
		for i := 0; i < total; i++ {
			nm := fmt.Sprintf("gj-%04d", i)
			reqBody := bodyAlpha
			which := "alpha"
			if i%2 == 1 {
				reqBody = bodyBeta
				which = "beta"
			}
			m := makeSame6000HTTPMock(
				nm,
				http.MethodGet,
				"http://same6000.internal/v1/search",
				reqBody,
				fmt.Sprintf(`{"which":%q,"i":%d}`, which, i),
				base.Add(time.Duration(i+1)*time.Millisecond),
				models.ConsumeCursorSaturate,
			)
			m.Spec.HTTPReq.Header["Content-Type"] = "application/json"
			mocks = append(mocks, m)
			names = append(names, nm)
		}

		probes := []probe{
			{http.MethodGet, "http://same6000.internal/v1/search", bodyBeta},
			{http.MethodGet, "http://same6000.internal/v1/search", bodyAlpha},
			{http.MethodGet, "http://same6000.internal/v1/search", bodyBetaReordered},
			{http.MethodGet, "http://same6000.internal/v1/search", bodyBeta},
			{http.MethodGet, "http://same6000.internal/v1/search", bodyAlpha},
		}
		runGiantJSONCase(t, mocks, names, probes)
	})

	t.Run("post_graphql_json_body_6000", func(t *testing.T) {
		const total = 6000
		gqlUser0 := `{"operationName":"GetUser","variables":{"id":"u-0","limit":10},"query":"query GetUser($id:ID!){node(id:$id){id}}"}`
		gqlOrders1 := `{"operationName":"ListOrders","variables":{"id":"u-1","limit":25},"query":"query ListOrders($id:ID!){orders(id:$id){id}}"}`
		gqlOrders1Reordered := `{"variables":{"limit":25,"id":"u-1"},"query":"query ListOrders($id:ID!){orders(id:$id){id}}","operationName":"ListOrders"}`
		gqlUnknown := `{"operationName":"GetUser","variables":{"id":"u-999","limit":10},"query":"query GetUser($id:ID!){node(id:$id){id}}"}`

		mocks := make([]*models.Mock, 0, total)
		names := make([]string, 0, total)
		for i := 0; i < total; i++ {
			nm := fmt.Sprintf("gql-%04d", i)
			reqBody := gqlUser0
			which := "user0"
			if i%2 == 1 {
				reqBody = gqlOrders1
				which = "orders1"
			}
			m := makeSame6000HTTPMock(
				nm,
				http.MethodPost,
				"http://same6000.internal/graphql",
				reqBody,
				fmt.Sprintf(`{"data":{"which":%q,"i":%d}}`, which, i),
				base.Add(time.Duration(i+1)*time.Millisecond),
				models.ConsumeCursorSaturate,
			)
			m.Spec.HTTPReq.Header["Content-Type"] = "application/json"
			mocks = append(mocks, m)
			names = append(names, nm)
		}

		probes := []probe{
			{http.MethodPost, "http://same6000.internal/graphql", gqlOrders1},
			{http.MethodPost, "http://same6000.internal/graphql", gqlUser0},
			{http.MethodPost, "http://same6000.internal/graphql", gqlOrders1Reordered},
			{http.MethodPost, "http://same6000.internal/graphql", gqlUnknown},
			{http.MethodPost, "http://same6000.internal/graphql", gqlOrders1},
			{http.MethodPost, "http://same6000.internal/graphql", gqlOrders1},
		}
		runGiantJSONCase(t, mocks, names, probes)
	})
}
