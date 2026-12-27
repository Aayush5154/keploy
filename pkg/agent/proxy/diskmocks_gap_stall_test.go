package proxy

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func makeGapStallTestMock(name string, kind models.Kind, path string, ts time.Time) *models.Mock {
	m := &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    kind,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				models.MetadataLifetimeKey: models.MetadataLifetimePerTest,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
		},
		TestModeInfo: models.TestModeInfo{
			Lifetime:        models.LifetimePerTest,
			LifetimeDerived: true,
		},
	}
	if kind == models.HTTP2 {
		m.Spec.HTTP2Req = &models.HTTP2Req{
			Method:    "GET",
			Authority: "svc.local:8443",
			URL:       path,
			Headers:   map[string]string{"content-type": "application/json"},
		}
		m.Spec.HTTP2Resp = &models.HTTP2Resp{
			StatusCode: 200,
			Headers:    map[string]string{"content-type": "application/json"},
			Body:       `{"ok":true}`,
		}
	}
	return m
}

// TestDiskMocks_RangeKeys_200Callers_GapStall_6003And30000 verifies INBOX 07:04:
//   - 200 concurrent callers on 6,003 and 30,000 equal recordings in the gap
//     (plus segmented compact index) across 20 repeats build the key's sorted
//     candidate list ONCE per staging (keyBuildCount == 1), never walk under
//     d.mu, keep slowest round well under 1s, and serve CountByKind concurrently
//     without blocking on d.mu.
func TestDiskMocks_RangeKeys_200Callers_GapStall_6003And30000(t *testing.T) {
	const exactKey = "h2:gap-stall-equal"
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 {
			return nil
		}
		return []string{exactKey}
	})
	t.Cleanup(unregReq)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)

	cases := []struct {
		name        string
		copies      int
		indexBudget int64
		wantSeg     bool
	}{
		{name: "flat_6003", copies: 6003, indexBudget: 8 << 20, wantSeg: false},
		{name: "flat_30000", copies: 30000, indexBudget: 32 << 20, wantSeg: false},
		{name: "segmented_6003", copies: 6003, indexBudget: 1, wantSeg: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
			if err != nil {
				t.Fatalf("NewDiskMocksWithBudget: %v", err)
			}
			t.Cleanup(func() { _ = disk.Close() })
			disk.SetIndexBudget(tc.indexBudget)
			disk.SetSortByReqTime()

			for i := 0; i < tc.copies; i++ {
				nm := fmt.Sprintf("gap-%05d", i)
				ts := base.Add(21*time.Second + time.Duration(i)*time.Microsecond)
				if err := disk.Add(makeGapStallTestMock(nm, models.HTTP2, "/item?id=1500001", ts)); err != nil {
					t.Fatalf("disk.Add(%s): %v", nm, err)
				}
			}
			if err := disk.Flush(); err != nil {
				t.Fatalf("disk.Flush: %v", err)
			}
			disk.Finalize()
			if gotSeg := disk.IndexSegmented(); gotSeg != tc.wantSeg {
				t.Fatalf("IndexSegmented()=%v want %v", gotSeg, tc.wantSeg)
			}

			const (
				callers      = 200
				countCallers = 30
				repeats      = 20
				skipToIndex  = 500
			)

			runtime.GC()
			var msBefore, msAfter runtime.MemStats
			runtime.ReadMemStats(&msBefore)

			var maxRound time.Duration
			var sumRound time.Duration
			for r := 0; r < repeats; r++ {
				t0 := time.Now()
				var wg sync.WaitGroup
				errCh := make(chan error, callers+countCallers)
				for g := 0; g < callers; g++ {
					wg.Add(1)
					go func(id int) {
						defer wg.Done()
						seen := 0
						stopAt := (id % skipToIndex) + 1
						err := disk.RangeKeys(models.HTTP2, []string{exactKey}, func(name string, _ func() (*models.Mock, error)) bool {
							seen++
							return seen < stopAt
						})
						if err != nil {
							errCh <- err
						} else if seen != stopAt {
							errCh <- fmt.Errorf("caller %d saw %d, want %d", id, seen, stopAt)
						}
					}(g)
				}
				for g := 0; g < countCallers; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						if got := disk.CountByKind(models.HTTP2); got != tc.copies {
							errCh <- fmt.Errorf("CountByKind=%d want %d", got, tc.copies)
						}
					}()
				}
				wg.Wait()
				close(errCh)
				for e := range errCh {
					t.Fatalf("round %d error: %v", r, e)
				}
				d := time.Since(t0)
				sumRound += d
				if d > maxRound {
					maxRound = d
				}
			}

			runtime.ReadMemStats(&msAfter)
			builds := disk.keyBuildCount.Load()
			if builds != 1 {
				t.Fatalf("%s: expected keyBuildCount == 1 across %d rounds x %d callers, got %d", tc.name, repeats, callers, builds)
			}
			if maxRound >= time.Second {
				t.Fatalf("%s: slowest round %v >= 1s", tc.name, maxRound)
			}
			allocMB := float64(msAfter.TotalAlloc-msBefore.TotalAlloc) / (1024 * 1024)
			t.Logf("GAP_STALL_RECEIPT case=%s copies=%d segmented=%v callers=%d repeats=%d builds=%d max_round_ms=%.2f avg_round_ms=%.2f total_alloc_mb=%.2f",
				tc.name, tc.copies, tc.wantSeg, callers, repeats, builds,
				float64(maxRound.Microseconds())/1000.0,
				float64((sumRound/repeats).Microseconds())/1000.0,
				allocMB)
		})
	}
}

// TestDiskMocks_RangeKeys_200Callers_OpenTest_6003And30000 verifies INBOX 07:34 #3:
// inside an OPEN test, 200 concurrent callers querying the same key through
// RangeRecordedSetByKeys + WindowKindActive on 6,003 and 30,000 equal
// recordings share ONE candidate-list build (keyBuildCount == 1) and finish
// every round well under 1s.
func TestDiskMocks_RangeKeys_200Callers_OpenTest_6003And30000(t *testing.T) {
	const exactKey = "h2:open-test-equal"
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 {
			return nil
		}
		return []string{exactKey}
	})
	t.Cleanup(unregReq)
	unregPaged := integrations.RegisterExactPoolRequestKeyKind(models.HTTP2)
	t.Cleanup(unregPaged)
	unregWin := integrations.RegisterWindowKeyExtractor(models.HTTP2, func(m *models.Mock) ([]string, bool, uint8) {
		if m == nil || m.Kind != models.HTTP2 {
			return nil, true, 0
		}
		return []string{exactKey}, false, 0
	})
	t.Cleanup(unregWin)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
		{Start: base.Add(30 * time.Second), End: base.Add(40 * time.Second)},
	}

	for _, copies := range []int{6003, 30000} {
		t.Run(fmt.Sprintf("open_test_%d", copies), func(t *testing.T) {
			disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
			if err != nil {
				t.Fatalf("NewDiskMocksWithBudget: %v", err)
			}
			t.Cleanup(func() { _ = disk.Close() })
			disk.SetIndexBudget(32 << 20)
			disk.SetSortByReqTime()
			disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

			poolList := make([]string, 0, copies)
			for i := 0; i < copies; i++ {
				nm := fmt.Sprintf("open-%05d", i)
				ts := base.Add(11*time.Second + time.Duration(i)*time.Microsecond)
				if err := disk.Add(makeGapStallTestMock(nm, models.HTTP2, "/item?id=1500001", ts)); err != nil {
					t.Fatalf("disk.Add: %v", err)
				}
				poolList = append(poolList, nm)
			}
			if err := disk.Flush(); err != nil {
				t.Fatalf("disk.Flush: %v", err)
			}
			disk.Finalize()

			pw, err := NewExactPoolWindow(disk, 32<<10, poolList, true, windows[0].Start, zap.NewNop())
			if err != nil {
				t.Fatalf("NewExactPoolWindow: %v", err)
			}
			mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
			t.Cleanup(mm.Close)
			mm.ResetForReplaySession()
			mm.SetExactMatching(true)
			mm.SeedRecordedWindows(windows)
			mm.SetExactPoolWindow(pw)
			mm.SetRecordingSource(disk.RangeKeys)
			mm.SetAppStartRecordingSource(disk.RangeKeys)
			mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
			mm.ServeExactPool(models.PoolKeyNone, poolList)
			mm.ServeExactTest("test-1", nil)

			const (
				callers = 200
				repeats = 20
			)
			var maxRound time.Duration
			for r := 0; r < repeats; r++ {
				t0 := time.Now()
				var wg sync.WaitGroup
				errCh := make(chan error, callers)
				for g := 0; g < callers; g++ {
					wg.Add(1)
					go func(id int) {
						defer wg.Done()
						if !integrations.WindowKindActive(mm, models.HTTP2) {
							errCh <- fmt.Errorf("WindowKindActive=false")
							return
						}
						seen := 0
						stopAt := (id % 200) + 1
						usedIdx, err := integrations.RangeRecordedSetByKeys(mm, models.HTTP2, []string{exactKey}, func(_ string, _ func() (*models.Mock, error)) bool {
							seen++
							return seen < stopAt
						})
						if err != nil {
							errCh <- err
						} else if !usedIdx || seen != stopAt {
							errCh <- fmt.Errorf("caller %d usedIdx=%v seen=%d want %d", id, usedIdx, seen, stopAt)
						}
					}(g)
				}
				wg.Wait()
				close(errCh)
				for e := range errCh {
					t.Fatalf("open test round %d error: %v", r, e)
				}
				if d := time.Since(t0); d > maxRound {
					maxRound = d
				}
			}

			if builds := disk.keyBuildCount.Load(); builds != 1 {
				t.Fatalf("open_test_%d: expected keyBuildCount == 1, got %d", copies, builds)
			}
			if maxRound >= time.Second {
				t.Fatalf("open_test_%d: slowest round %v >= 1s", copies, maxRound)
			}
			t.Logf("OPEN_TEST_STALL_RECEIPT copies=%d callers=%d repeats=%d builds=%d max_round_ms=%.2f",
				copies, callers, repeats, disk.keyBuildCount.Load(), float64(maxRound.Microseconds())/1000.0)
		})
	}
}

// TestDiskMocks_CountByKind_LockFreeUnderHeldMutex proves CountByKind reads its
// finalized atomic snapshot without ever acquiring d.mu.
func TestDiskMocks_CountByKind_LockFreeUnderHeldMutex(t *testing.T) {
	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 12; i++ {
		if err := disk.Add(makeGapStallTestMock(fmt.Sprintf("h2-%02d", i), models.HTTP2, "/a", base.Add(time.Duration(i)*time.Millisecond))); err != nil {
			t.Fatalf("Add h2: %v", err)
		}
	}
	for i := 0; i < 5; i++ {
		if err := disk.Add(makeGapStallTestMock(fmt.Sprintf("grpc-%02d", i), models.GRPC_EXPORT, "/g", base.Add(time.Duration(i)*time.Millisecond))); err != nil {
			t.Fatalf("Add grpc: %v", err)
		}
	}
	disk.Finalize()

	disk.mu.Lock()
	done := make(chan [2]int, 1)
	go func() {
		done <- [2]int{disk.CountByKind(models.HTTP2), disk.CountByKind(models.GRPC_EXPORT)}
	}()
	select {
	case got := <-done:
		disk.mu.Unlock()
		if got[0] != 12 || got[1] != 5 {
			t.Fatalf("CountByKind under held d.mu: got (%d, %d), want (12, 5)", got[0], got[1])
		}
	case <-time.After(500 * time.Millisecond):
		disk.mu.Unlock()
		t.Fatalf("CountByKind blocked on d.mu after Finalize")
	}
}

// TestDiskMocks_RangeKeys_CacheInvalidationDupAndMultiKey verifies cache
// invalidation on Add/ShrinkCaches/Close, duplicate-name latest-wins semantics,
// and multi-key deduplicated request-time order.
func TestDiskMocks_RangeKeys_CacheInvalidationDupAndMultiKey(t *testing.T) {
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 || m.Spec.HTTP2Req == nil {
			return nil
		}
		if m.Spec.HTTP2Req.URL == "/both" {
			return []string{"k1", "k2"}
		}
		return []string{m.Spec.HTTP2Req.URL}
	})
	t.Cleanup(unregReq)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	disk.SetIndexBudget(8 << 20)
	disk.SetSortByReqTime()

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	if err := disk.Add(makeGapStallTestMock("dup-1", models.HTTP2, "k1", base.Add(1*time.Second))); err != nil {
		t.Fatal(err)
	}
	if err := disk.Add(makeGapStallTestMock("both-1", models.HTTP2, "/both", base.Add(2*time.Second))); err != nil {
		t.Fatal(err)
	}
	if err := disk.Add(makeGapStallTestMock("k2-1", models.HTTP2, "k2", base.Add(3*time.Second))); err != nil {
		t.Fatal(err)
	}
	// Duplicate name with later timestamp: latest must win.
	if err := disk.Add(makeGapStallTestMock("dup-1", models.HTTP2, "k1", base.Add(4*time.Second))); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()

	collect := func(keys ...string) []string {
		var out []string
		if err := disk.RangeKeys(models.HTTP2, keys, func(name string, _ func() (*models.Mock, error)) bool {
			out = append(out, name)
			return true
		}); err != nil {
			t.Fatalf("RangeKeys(%v): %v", keys, err)
		}
		return out
	}

	got := collect("k1", "k2")
	want := []string{"both-1", "k2-1", "dup-1"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("multi-key + dup order: got %v, want %v", got, want)
	}

	buildsBefore := disk.keyBuildCount.Load()
	disk.ShrinkCaches()
	got2 := collect("k1")
	if len(got2) != 2 || got2[0] != "both-1" || got2[1] != "dup-1" {
		t.Fatalf("after ShrinkCaches got %v, want [both-1 dup-1]", got2)
	}
	if disk.keyBuildCount.Load() != buildsBefore+1 {
		t.Fatalf("expected 1 rebuild after ShrinkCaches, got delta %d", disk.keyBuildCount.Load()-buildsBefore)
	}

	if err := disk.Add(makeGapStallTestMock("k1-late", models.HTTP2, "k1", base.Add(5*time.Second))); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()
	if gotCnt := disk.CountByKind(models.HTTP2); gotCnt != 5 {
		t.Fatalf("CountByKind after Add+Finalize=%d want 5", gotCnt)
	}
	got3 := collect("k1")
	if len(got3) != 3 || got3[2] != "k1-late" {
		t.Fatalf("after Add got %v, want 3 entries ending in k1-late", got3)
	}

	if err := disk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := disk.RangeKeys(models.HTTP2, []string{"k1"}, func(string, func() (*models.Mock, error)) bool { return true }); err != ErrDiskMocksClosed {
		t.Fatalf("RangeKeys after Close: got %v, want ErrDiskMocksClosed", err)
	}
}

// TestDiskMocks_RangeKeys_100kUnknownKeys_ZeroCacheRetention verifies INBOX 09:00 #3,
// memtwo A1, and cc2 mem Finding #1: 100,000 distinct unknown keys must NOT be
// stored in keyCache (0 entries, 0 bytes accounted, flat live heap after GC).
func TestDiskMocks_RangeKeys_100kUnknownKeys_ZeroCacheRetention(t *testing.T) {
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 || m.Spec.HTTP2Req == nil {
			return nil
		}
		return []string{m.Spec.HTTP2Req.URL}
	})
	t.Cleanup(unregReq)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetSortByReqTime()

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 64; i++ {
		if err := disk.Add(makeGapStallTestMock(fmt.Sprintf("known-%03d", i), models.HTTP2, "/known", base.Add(time.Duration(i)*time.Millisecond))); err != nil {
			t.Fatal(err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	const unknownKeys = 100000
	for i := 0; i < unknownKeys; i++ {
		k := fmt.Sprintf("/orders/unknown-uuid-%08d-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", i)
		visited := 0
		if err := disk.RangeKeys(models.HTTP2, []string{k}, func(string, func() (*models.Mock, error)) bool {
			visited++
			return true
		}); err != nil {
			t.Fatalf("RangeKeys(%s): %v", k, err)
		}
		if visited != 0 {
			t.Fatalf("unknown key %s visited %d entries", k, visited)
		}
	}

	disk.keyCacheMu.RLock()
	cacheLen := len(disk.keyCache)
	cacheBytes := disk.keyCacheBytes
	disk.keyCacheMu.RUnlock()
	if cacheLen != 0 || cacheBytes != 0 {
		t.Fatalf("100k unknown keys must retain 0 cache entries/bytes, got len=%d bytes=%d", cacheLen, cacheBytes)
	}

	runtime.GC()
	runtime.ReadMemStats(&after)
	deltaKB := (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / 1024
	if deltaKB > 4096 {
		t.Fatalf("100k unknown keys retained too much live heap: delta=%d KB (before=%d KB after=%d KB)", deltaKB, before.HeapAlloc/1024, after.HeapAlloc/1024)
	}
	t.Logf("UNKNOWN_100K_RECEIPT keys=%d cacheLen=%d cacheBytes=%d heapBeforeKB=%d heapAfterKB=%d heapDeltaKB=%d",
		unknownKeys, cacheLen, cacheBytes, before.HeapAlloc/1024, after.HeapAlloc/1024, deltaKB)
}

// TestDiskMocks_RangeKeys_CacheCapSingleEntryKeys_BoundedHeap verifies cc2 mem
// Finding #1 (second half): filling keyCache past maxKeyCacheBytes with many
// distinct 1-recording keys keeps accounted bytes <= maxKeyCacheBytes and live
// heap bounded.
func TestDiskMocks_RangeKeys_CacheCapSingleEntryKeys_BoundedHeap(t *testing.T) {
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 || m.Spec.HTTP2Req == nil {
			return nil
		}
		return []string{m.Spec.HTTP2Req.URL}
	})
	t.Cleanup(unregReq)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(16 << 20)
	disk.SetSortByReqTime()

	const totalKeys = 2000
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	keys := make([]string, totalKeys)
	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("/single-key-%05d-%064d", i, i)
		keys[i] = k
		if err := disk.Add(makeGapStallTestMock(fmt.Sprintf("sk-%05d", i), models.HTTP2, k, base.Add(time.Duration(i)*time.Microsecond))); err != nil {
			t.Fatal(err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()

	for _, k := range keys {
		seen := 0
		if err := disk.RangeKeys(models.HTTP2, []string{k}, func(string, func() (*models.Mock, error)) bool {
			seen++
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if seen != 1 {
			t.Fatalf("key %s: seen=%d want 1", k, seen)
		}
	}

	disk.keyCacheMu.RLock()
	cacheLen := len(disk.keyCache)
	cacheBytes := disk.keyCacheBytes
	disk.keyCacheMu.RUnlock()
	if cacheLen == 0 || cacheBytes <= int64(cacheLen)*256 {
		t.Fatalf("expected realistic key+candidate accounting (>=256 B/entry), got len=%d bytes=%d", cacheLen, cacheBytes)
	}
	if cacheBytes > maxKeyCacheBytes {
		t.Fatalf("keyCacheBytes=%d exceeded cap=%d", cacheBytes, maxKeyCacheBytes)
	}
}

// TestDiskMocks_RangeKeys_ResetKeyCacheDropsOldInFlightAfterAdd verifies
// memtwo A2: resetKeyCache clears keyInFlight so post-Add callers never join
// a stale pre-Add flight or have their new flight deleted by the old flight.
func TestDiskMocks_RangeKeys_ResetKeyCacheDropsOldInFlightAfterAdd(t *testing.T) {
	const exactKey = "h2:inflight-invalidation"
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m != nil && m.Kind == models.HTTP2 {
			return []string{exactKey}
		}
		return nil
	})
	t.Cleanup(unregReq)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetSortByReqTime()

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	if err := disk.Add(makeGapStallTestMock("m1", models.HTTP2, "/a", base.Add(1*time.Second))); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()

	lookupKey := diskKey(models.HTTP2, exactKey)
	staleFlight := &keyCandidatesFlight{
		done: make(chan struct{}),
		cs:   []keyCandidate{{name: "stale-only"}},
	}
	disk.keyCacheMu.Lock()
	disk.keyInFlight = map[string]*keyCandidatesFlight{lookupKey: staleFlight}
	disk.keyCacheMu.Unlock()

	// Add invalidates keyCache and clears keyInFlight so callers after Add
	// never join staleFlight (which isn't even closed yet).
	if err := disk.Add(makeGapStallTestMock("m2", models.HTTP2, "/a", base.Add(2*time.Second))); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()

	gotDone := make(chan []string, 1)
	go func() {
		var names []string
		_ = disk.RangeKeys(models.HTTP2, []string{exactKey}, func(name string, _ func() (*models.Mock, error)) bool {
			names = append(names, name)
			return true
		})
		gotDone <- names
	}()

	select {
	case got := <-gotDone:
		if len(got) != 2 || got[0] != "m1" || got[1] != "m2" {
			t.Fatalf("post-Add RangeKeys got %v, want [m1 m2]", got)
		}
	case <-time.After(500 * time.Millisecond):
		close(staleFlight.done)
		t.Fatalf("post-Add RangeKeys joined stale pre-Add keyInFlight")
	}
	close(staleFlight.done)
}

// TestDiskMocks_RangeKeys_RandomParity_CachedVsUncached closes cc2 mem Finding #2
// (Q17): compares cached vs uncached results across seeded random keys, multi-key
// queries, mixed lifetimes, RangeKeys, RangeKeysTimed, RangeKeysSessionOnly, and
// RangeKeysAppStartTimed with changing residency on both flat and segmented indexes.
func TestDiskMocks_RangeKeys_RandomParity_CachedVsUncached(t *testing.T) {
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 || m.Spec.HTTP2Req == nil {
			return nil
		}
		return []string{m.Spec.HTTP2Req.URL, "coarse:" + m.Spec.HTTP2Req.Authority}
	})
	t.Cleanup(unregReq)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "flat", budget: 8 << 20},
		{name: "segmented", budget: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(20261227))
			diskCached, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = diskCached.Close() })
			diskCached.SetIndexBudget(tc.budget)
			diskCached.SetSortByReqTime()

			diskFresh, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = diskFresh.Close() })
			diskFresh.SetIndexBudget(tc.budget)
			diskFresh.SetSortByReqTime()

			const nMocks = 300
			names := make([]string, nMocks)
			for i := 0; i < nMocks; i++ {
				nm := fmt.Sprintf("rp-%04d", i)
				names[i] = nm
				key := fmt.Sprintf("/k/%d", rng.Intn(12))
				ts := base.Add(time.Duration(rng.Intn(5000)) * time.Millisecond)
				mk := makeGapStallTestMock(nm, models.HTTP2, key, ts)
				mk.Spec.HTTP2Req.Authority = fmt.Sprintf("auth-%d", rng.Intn(3))
				if rng.Intn(4) == 0 {
					mk.TestModeInfo.Lifetime = models.LifetimeSession
					mk.Spec.Metadata[models.MetadataLifetimeKey] = models.MetadataLifetimeSession
				}
				cp := *mk
				if err := diskCached.Add(mk); err != nil {
					t.Fatal(err)
				}
				if err := diskFresh.Add(&cp); err != nil {
					t.Fatal(err)
				}
			}
			diskCached.Finalize()
			diskFresh.Finalize()

			query := func(d *DiskMocks, mode int, keys []string, res map[string]bool) []string {
				var out []string
				isRes := func(nm string) bool { return res[nm] }
				switch mode {
				case 0:
					_ = d.RangeKeys(models.HTTP2, keys, func(nm string, _ func() (*models.Mock, error)) bool {
						out = append(out, nm)
						return true
					})
				case 1:
					_ = d.RangeKeysTimed(models.HTTP2, keys, func(nm string, ts int64, _ func() (*models.Mock, error)) bool {
						out = append(out, fmt.Sprintf("%s@%d", nm, ts))
						return true
					})
				case 2:
					_ = d.RangeKeysSessionOnly(models.HTTP2, keys, func(nm string, _ func() (*models.Mock, error)) bool {
						out = append(out, nm)
						return true
					})
				case 3:
					_ = d.RangeKeysAppStartTimed(models.HTTP2, keys, true, isRes, func(nm string, ts int64, _ func() (*models.Mock, error)) bool {
						out = append(out, fmt.Sprintf("%s@%d", nm, ts))
						return true
					})
				default:
					_ = d.RangeKeysAppStartTimed(models.HTTP2, keys, false, isRes, func(nm string, ts int64, _ func() (*models.Mock, error)) bool {
						out = append(out, fmt.Sprintf("%s@%d", nm, ts))
						return true
					})
				}
				return out
			}

			// 300 seeded random queries across all 5 doors + changing residency.
			for q := 0; q < 300; q++ {
				var keys []string
				switch rng.Intn(4) {
				case 0:
					keys = []string{fmt.Sprintf("/k/%d", rng.Intn(15))} // includes misses
				case 1:
					keys = []string{fmt.Sprintf("/k/%d", rng.Intn(12)), fmt.Sprintf("/k/%d", rng.Intn(12))}
				case 2:
					keys = []string{fmt.Sprintf("coarse:auth-%d", rng.Intn(3))}
				default:
					keys = []string{fmt.Sprintf("/k/%d", rng.Intn(12)), fmt.Sprintf("coarse:auth-%d", rng.Intn(3))}
				}
				res := make(map[string]bool, 32)
				for j := 0; j < 40; j++ {
					res[names[rng.Intn(len(names))]] = true
				}
				mode := rng.Intn(5)
				// Force uncached rebuild on diskFresh for every call.
				diskFresh.ShrinkCaches()
				gotCached := query(diskCached, mode, keys, res)
				gotFresh := query(diskFresh, mode, keys, res)
				if len(gotCached) != len(gotFresh) {
					t.Fatalf("q=%d mode=%d keys=%v len mismatch: cached=%d fresh=%d", q, mode, keys, len(gotCached), len(gotFresh))
				}
				for i := range gotCached {
					if gotCached[i] != gotFresh[i] {
						t.Fatalf("q=%d mode=%d keys=%v idx=%d mismatch: cached=%q fresh=%q", q, mode, keys, i, gotCached[i], gotFresh[i])
					}
				}
			}
		})
	}
}
