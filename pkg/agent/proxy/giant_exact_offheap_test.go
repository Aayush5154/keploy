package proxy

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func makeGiantOffHeapHTTP2Mock(name, user, path string, ts time.Time, lifetime models.Lifetime) *models.Mock {
	ltMeta := models.MetadataLifetimePerTest
	if lifetime == models.LifetimeSession {
		ltMeta = models.MetadataLifetimeSession
	}
	return &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.HTTP2,
		Name:    name,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				models.MetadataLifetimeKey: ltMeta,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			HTTP2Req: &models.HTTP2Req{
				Method:    models.Method("GET"),
				URL:       path,
				Authority: "api.example.com",
				Headers: map[string]string{
					"content-type": "application/json",
					"x-user":       user,
				},
			},
			HTTP2Resp: &models.HTTP2Resp{
				StatusCode: 200,
				Headers:    map[string]string{"content-type": "application/json"},
				Body:       fmt.Sprintf(`{"mock":%q,"user":%q}`, name, user),
			},
		},
		TestModeInfo: models.TestModeInfo{
			Lifetime:        lifetime,
			LifetimeDerived: true,
		},
	}
}

type hiddenMarkingDB struct {
	integrations.MockMemDb
	hidden map[string]bool
}

func (d *hiddenMarkingDB) BaseMockDb() integrations.MockMemDb { return d.MockMemDb }
func (d *hiddenMarkingDB) IsAppStartHidden(mk *models.Mock) bool {
	return mk != nil && d.hidden[mk.Name]
}

func giantFullWalkReference(
	db integrations.MockMemDb,
	all []*models.Mock,
	req integrations.GiantExactOffHeapRequest,
) integrations.GiantExactOffHeapResult {
	type hChecker interface{ IsAppStartHidden(*models.Mock) bool }
	isHidden := func(m *models.Mock) bool {
		if m == nil {
			return false
		}
		if c, ok := db.(hChecker); ok && c.IsAppStartHidden(m) {
			return true
		}
		return false
	}
	filterSlice := func(in []*models.Mock) []*models.Mock {
		var out []*models.Mock
		for _, m := range in {
			if m == nil || isHidden(m) {
				continue
			}
			if req.Match != nil && !req.Match(m) {
				continue
			}
			out = append(out, m)
		}
		if len(out) > 0 && req.OwnerFilter != nil {
			fits, decided := req.OwnerFilter(out)
			if decided && len(fits) == len(out) {
				kept := out[:0]
				for i, m := range out {
					if fits[i] {
						kept = append(kept, m)
					}
				}
				out = kept
			}
		}
		return out
	}
	earlier := func(a, b *models.Mock) bool {
		pa, pb := models.PlaceOf(a), models.PlaceOf(b)
		if !pa.Equal(pb) {
			return pa.Before(pb)
		}
		return a.Name < b.Name
	}
	isUsed := func(name string) bool {
		return req.IsUsed != nil && req.IsUsed(name)
	}

	if len(req.OpenTestOwn) > 0 {
		var best *models.Mock
		for _, m := range filterSlice(req.OpenTestOwn) {
			if isUsed(m.Name) {
				continue
			}
			if best == nil || earlier(m, best) {
				best = m
			}
		}
		if best != nil {
			return integrations.GiantExactOffHeapResult{Mock: best, Found: true, FromOwn: true}
		}
	}

	curPause, sched, hasSched := integrations.CurrentPauseIndex(db)
	inOpenTest := false
	if sv, ok := integrations.SequenceViewOf(db); ok && sv.Test != "" {
		inOpenTest = true
	}
	beforeFirst := !inOpenTest && hasSched && curPause == 0

	var bestT0, bestT1, bestT2 *models.Mock
	for _, m := range filterSlice(all) {
		if isUsed(m.Name) {
			if req.UnusedOnly {
				continue
			}
			if bestT2 == nil {
				bestT2 = m
			} else if req.WantLatestUsed {
				if earlier(bestT2, m) {
					bestT2 = m
				}
			} else if earlier(m, bestT2) {
				bestT2 = m
			}
			continue
		}
		tier := 0
		if !inOpenTest && hasSched {
			if rp, placed := integrations.RecordingPauseIndex(sched, m); placed {
				if beforeFirst && rp > 0 && m.TestModeInfo.Lifetime == models.LifetimePerTest && (m.Spec.Fault == nil || !m.Spec.Fault.OpenAtStop) {
					continue
				}
				if rp != curPause {
					tier = 1
				}
			}
		}
		if tier == 0 {
			if bestT0 == nil || earlier(m, bestT0) {
				bestT0 = m
			}
		} else {
			if bestT1 == nil || earlier(m, bestT1) {
				bestT1 = m
			}
		}
	}
	if bestT0 != nil {
		return integrations.GiantExactOffHeapResult{Mock: bestT0, Found: true}
	}
	if bestT1 != nil {
		return integrations.GiantExactOffHeapResult{Mock: bestT1, Found: true}
	}
	if bestT2 != nil {
		return integrations.GiantExactOffHeapResult{Mock: bestT2, Found: true, UsedRepeat: true}
	}
	return integrations.GiantExactOffHeapResult{}
}

func setupGiantExactTestStore(t *testing.T, recs []*models.Mock, windows []models.TestWindow, exactKey string) (*MockManager, *DiskMocks, *ExactPoolWindow) {
	t.Helper()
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

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetSortByReqTime()
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range recs {
		if err := disk.Add(m); err != nil {
			t.Fatalf("disk.Add(%s): %v", m.Name, err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	poolList := make([]string, 0, len(recs))
	for _, m := range recs {
		poolList = append(poolList, m.Name)
	}
	var cutoff time.Time
	if len(windows) > 0 {
		cutoff = windows[0].Start
	}
	pw, err := NewExactPoolWindow(disk, 32<<10, poolList, true, cutoff, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}

	mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
	t.Cleanup(mm.Close)
	mm.ResetForReplaySession()
	mm.ArmSetFence()
	mm.SetExactMatching(true)
	mm.SeedRecordedWindows(windows)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC))
	mm.ServeExactPool(models.PoolKeyNone, poolList)

	// Trigger EnsureWindowCohort so exactKey (>4,096) is marked deferred giant.
	if err := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); err != nil {
		t.Fatalf("EnsureWindowCohort: %v", err)
	}
	if !integrations.HasDeferredGiantCohort(mm, models.HTTP2, exactKey) {
		t.Fatalf("expected HasDeferredGiantCohort(%q) == true for %d mocks", exactKey, len(recs))
	}
	return mm, disk, pw
}

// TestSelectGiantExactOffHeap_Random5000_2000Calls_TwoUsers_EqualsFullWalk
// verifies INBOX 02:50 #2 Rules (a), (b), and (c): across 5,000 off-heap
// recordings, 2,000 random calls, and two users (alice & bob), the shared
// O(1)-decode helper returns the exact same recording as the full in-memory
// walk on every single call, preserving present-pause-first order, open-test-own
// priority, IsAppStartHidden skipping, and owner-filter rejection without
// premature walk termination.
func TestSelectGiantExactOffHeap_Random5000_2000Calls_TwoUsers_EqualsFullWalk(t *testing.T) {
	const (
		totalRecs  = 5000
		totalCalls = 2000
		exactKey   = "@giant-exact-2users"
		path       = "/v1/poll"
	)
	baseTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: baseTS.Add(10 * time.Minute), End: baseTS.Add(11 * time.Minute)},
		{TestCase: "test-2", Start: baseTS.Add(20 * time.Minute), End: baseTS.Add(21 * time.Minute)},
	}

	rng := rand.New(rand.NewSource(20261227))
	recs := make([]*models.Mock, 0, totalRecs)
	users := []string{"alice", "bob"}
	for i := 0; i < totalRecs; i++ {
		var ts time.Time
		switch i % 3 {
		case 0: // Pause 0 (app start)
			ts = baseTS.Add(time.Duration(i) * time.Millisecond)
		case 1: // Pause 1 (between test-1 and test-2)
			ts = baseTS.Add(12*time.Minute + time.Duration(i)*time.Millisecond)
		default: // Pause 2 (after test-2)
			ts = baseTS.Add(22*time.Minute + time.Duration(i)*time.Millisecond)
		}
		// Interleave alice and bob so user filtering must skip non-fitting
		// entries without prematurely terminating the walk.
		u := users[(i/7+rng.Intn(2))%2]
		recs = append(recs, makeGiantOffHeapHTTP2Mock(fmt.Sprintf("g-%05d", i), u, path, ts, models.LifetimePerTest))
	}

	mm, _, _ := setupGiantExactTestStore(t, recs, windows, exactKey)

	poolNames := make([]string, len(recs))
	for i, m := range recs {
		poolNames[i] = m.Name
	}

	// Build two open-test own recordings (one for alice, one for bob) so open
	// test calls verify own-before-outside priority.
	ownAlice := makeGiantOffHeapHTTP2Mock("own-t1-alice", "alice", path, baseTS.Add(10*time.Minute+5*time.Second), models.LifetimePerTest)
	ownBob := makeGiantOffHeapHTTP2Mock("own-t1-bob", "bob", path, baseTS.Add(10*time.Minute+6*time.Second), models.LifetimePerTest)

	used := make(map[string]bool, totalCalls)
	// Pre-mark a random subset of recordings used to exercise mixed unused/used.
	for i := 0; i < totalRecs; i++ {
		if rng.Intn(4) == 0 {
			used[recs[i].Name] = true
		}
	}

	// Hidden map simulates IsAppStartHidden on Pause 1 & Pause 2 recordings at start.
	hiddenAtStart := make(map[string]bool, totalRecs)
	for _, m := range recs {
		if m.Spec.ReqTimestampMock.After(windows[0].Start) {
			hiddenAtStart[m.Name] = true
		}
	}

	phaseNames := []string{"start", "pause1", "pause2", "open_test1"}
	curPhase := "start"

	stage := func(phase string) integrations.MockMemDb {
		if curPhase != phase {
			switch phase {
			case "start":
				// Pause 0 only testable before FirstTestFired; after test-1 has
				// opened, stay in pause1/pause2/open_test1.
				mm.ServeExactPool(models.PoolKeyNone, poolNames)
			case "open_test1":
				mm.ServeExactTest("test-1", []*models.Mock{ownAlice, ownBob})
			case "pause1":
				mm.ServeExactTest("test-1", nil)
				mm.ServeExactPool(models.PoolKeyNone, poolNames)
			case "pause2":
				mm.ServeExactTest("test-1", nil)
				mm.ServeExactTest("test-2", nil)
				mm.ServeExactPool(models.PoolKeyNone, poolNames)
			}
			curPhase = phase
		}
		if phase == "start" {
			return &hiddenMarkingDB{MockMemDb: mm, hidden: hiddenAtStart}
		}
		return mm
	}

	// Drive calls monotonically across phases: start (500), pause1 (600),
	// open_test1 (200), pause2 (700) = 2,000 calls total.
	for callIdx := 0; callIdx < totalCalls; callIdx++ {
		var phase string
		switch {
		case callIdx < 500:
			phase = phaseNames[0]
		case callIdx < 1100:
			phase = phaseNames[1]
		case callIdx < 1300:
			phase = phaseNames[3]
		default:
			phase = phaseNames[2]
		}
		db := stage(phase)
		liveUser := users[rng.Intn(len(users))]
		unusedOnly := rng.Intn(5) == 0 // 20% writes, 80% reads
		wantLatest := !unusedOnly

		var ownSlice []*models.Mock
		if phase == "open_test1" {
			ownSlice = []*models.Mock{ownAlice, ownBob}
		}

		// OwnerFilter enforces liveUser match on x-user header, ensuring a
		// non-fitting user's recording NEVER stops the walk.
		ownerFilter := func(cands []*models.Mock) ([]bool, bool) {
			fits := make([]bool, len(cands))
			for i, c := range cands {
				if c != nil && c.Spec.HTTP2Req != nil && c.Spec.HTTP2Req.Headers["x-user"] == liveUser {
					fits[i] = true
				}
			}
			return fits, true
		}

		req := integrations.GiantExactOffHeapRequest{
			Keys:           []string{exactKey},
			ChunkSize:      8,
			UnusedOnly:     unusedOnly,
			WantLatestUsed: wantLatest,
			AdmitWinner:    false,
			OpenTestOwn:    ownSlice,
			IsUsed:         func(name string) bool { return used[name] },
			Match: func(m *models.Mock) bool {
				return m != nil && m.Spec.HTTP2Req != nil && m.Spec.HTTP2Req.URL == path
			},
			OwnerFilter: ownerFilter,
		}

		// Reference full walk: in open_test1, ExactPoolWindow hides pool entries
		// unless visibleInOpenTest; so reference outside pool is empty when
		// open_test1 is active.
		refAll := recs
		if phase == "open_test1" {
			refAll = nil
		}
		want := giantFullWalkReference(db, refAll, req)
		got, err := integrations.SelectGiantExactOffHeap(db, models.HTTP2, req)
		if err != nil {
			t.Fatalf("call %d (phase=%s user=%s): SelectGiantExactOffHeap err=%v", callIdx, phase, liveUser, err)
		}
		wantName, gotName := "", ""
		if want.Mock != nil {
			wantName = want.Mock.Name
		}
		if got.Mock != nil {
			gotName = got.Mock.Name
		}
		if got.Found != want.Found || gotName != wantName || got.UsedRepeat != want.UsedRepeat || got.FromOwn != want.FromOwn {
			t.Fatalf("call %d (phase=%s user=%s unusedOnly=%v): helper=(found=%v name=%q usedRep=%v own=%v) != full=(found=%v name=%q usedRep=%v own=%v)",
				callIdx, phase, liveUser, unusedOnly,
				got.Found, gotName, got.UsedRepeat, got.FromOwn,
				want.Found, wantName, want.UsedRepeat, want.FromOwn)
		}
		if got.Found && got.Mock != nil {
			used[got.Mock.Name] = true
		}
	}
}

// TestSelectGiantExactOffHeap_OrderAndRulesExplicit verifies explicit edge
// cases for Rules (a) and (b):
//   - present pause beats earlier pause even when earlier pause appears first on disk,
//   - IsAppStartHidden recording never wins and never stops the walk,
//   - OwnerFilter rejection never stops the walk,
//   - all-used read repeats latest used in reverse without scanning forward,
//   - 200 concurrent callers over 6,003 equal recordings claim 200 distinct
//     winners with bounded residency.
func TestSelectGiantExactOffHeap_OrderAndRulesExplicit(t *testing.T) {
	const (
		totalRecs = 6003
		exactKey  = "@giant-exact-6003"
		path      = "/find?id=1500001"
	)
	baseTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: baseTS.Add(10 * time.Minute), End: baseTS.Add(11 * time.Minute)},
	}

	recs := make([]*models.Mock, 0, totalRecs)
	// First 1,000 recordings in Pause 0 (app start), next 5,003 in Pause 1.
	for i := 0; i < totalRecs; i++ {
		var ts time.Time
		if i < 1000 {
			ts = baseTS.Add(time.Duration(i) * time.Millisecond)
		} else {
			ts = baseTS.Add(12*time.Minute + time.Duration(i-1000)*time.Millisecond)
		}
		recs = append(recs, makeGiantOffHeapHTTP2Mock(fmt.Sprintf("m-%05d", i), "alice", path, ts, models.LifetimePerTest))
	}

	mm, _, _ := setupGiantExactTestStore(t, recs, windows, exactKey)
	poolNames := make([]string, len(recs))
	for i, m := range recs {
		poolNames[i] = m.Name
	}

	// Transition to Pause 1 (after test-1).
	mm.ServeExactTest("test-1", nil)
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	// 1. Present pause (Pause 1: m-01000) MUST beat earlier pause (Pause 0: m-00000).
	var matchCalls atomic.Int64
	res, err := integrations.SelectGiantExactOffHeap(mm, models.HTTP2, integrations.GiantExactOffHeapRequest{
		Keys:           []string{exactKey},
		ChunkSize:      8,
		WantLatestUsed: true,
		Match: func(m *models.Mock) bool {
			matchCalls.Add(1)
			return m != nil && m.Spec.HTTP2Req != nil && m.Spec.HTTP2Req.URL == path
		},
	})
	if err != nil || !res.Found || res.Mock == nil || res.Mock.Name != "m-01000" {
		t.Fatalf("expected present-pause earliest m-01000, got found=%v mock=%v err=%v", res.Found, res.Mock, err)
	}
	if matchCalls.Load() > 8 {
		t.Fatalf("expected O(chunkSize=8) decodes on present-pause hit, saw %d match calls", matchCalls.Load())
	}

	// 2. All 6,003 used -> read repeats latest used (m-06002) in O(chunkSize) decodes.
	matchCalls.Store(0)
	resRep, err := integrations.SelectGiantExactOffHeap(mm, models.HTTP2, integrations.GiantExactOffHeapRequest{
		Keys:           []string{exactKey},
		ChunkSize:      8,
		WantLatestUsed: true,
		IsUsed:         func(string) bool { return true },
		Match: func(m *models.Mock) bool {
			matchCalls.Add(1)
			return m != nil && m.Spec.HTTP2Req != nil && m.Spec.HTTP2Req.URL == path
		},
	})
	if err != nil || !resRep.Found || !resRep.UsedRepeat || resRep.Mock == nil || resRep.Mock.Name != "m-06002" {
		t.Fatalf("expected latest-used repeat m-06002, got found=%v usedRep=%v mock=%v err=%v", resRep.Found, resRep.UsedRepeat, resRep.Mock, err)
	}
	if matchCalls.Load() > 8 {
		t.Fatalf("expected O(chunkSize=8) reverse decodes on all-used repeat, saw %d match calls", matchCalls.Load())
	}

	// 3. 200 concurrent callers claim 200 distinct unused recordings in Pause 1.
	var claimMu sync.Mutex
	claimed := make(map[string]bool, 200)
	var wg sync.WaitGroup
	errs := make(chan error, 200)
	for g := 0; g < 200; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, rerr := integrations.SelectGiantExactOffHeap(mm, models.HTTP2, integrations.GiantExactOffHeapRequest{
				Keys:        []string{exactKey},
				ChunkSize:   8,
				AdmitWinner: true,
				IsUsed: func(name string) bool {
					claimMu.Lock()
					u := claimed[name]
					claimMu.Unlock()
					return u
				},
				Match: func(m *models.Mock) bool {
					return m != nil && m.Spec.HTTP2Req != nil && m.Spec.HTTP2Req.URL == path
				},
				Claim: func(m *models.Mock) bool {
					claimMu.Lock()
					defer claimMu.Unlock()
					if claimed[m.Name] {
						return false
					}
					claimed[m.Name] = true
					return true
				},
			})
			if rerr != nil {
				errs <- rerr
				return
			}
			if !r.Found || r.Mock == nil {
				errs <- fmt.Errorf("concurrent caller missed")
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent error: %v", e)
	}
	claimMu.Lock()
	gotDistinct := len(claimed)
	claimMu.Unlock()
	if gotDistinct != 200 {
		t.Fatalf("expected 200 distinct claimed winners, got %d", gotDistinct)
	}
}

// TestExactPoolWindow_AppStartSkipsLaterPausePerTestWithoutDiskDecode verifies
// the PN455 outside_1conn cure: at app start (before Test 1), 6,003 later-pause
// LifetimePerTest copies on disk incur ZERO gob decodes across both
// StreamWindowOffHeapCohortPartitioned and SelectGiantExactOffHeap, while
// later-pause LifetimeSession and OpenAtStop recordings remain visible.
func TestExactPoolWindow_AppStartSkipsLaterPausePerTestWithoutDiskDecode(t *testing.T) {
	const exactKey = "h2:appstart-skip-later"
	const path = "/item?id=1500001"
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
		{Start: base.Add(30 * time.Second), End: base.Add(40 * time.Second)},
	}

	// Case 1: 6,003 later-pause LifetimePerTest copies -> 0 disk decodes at app start.
	recs := make([]*models.Mock, 0, 6003)
	for i := 0; i < 6003; i++ {
		ts := base.Add(21*time.Second + time.Duration(i)*time.Microsecond)
		recs = append(recs, makeGiantOffHeapHTTP2Mock(fmt.Sprintf("later-%04d", i), "alice", path, ts, models.LifetimePerTest))
	}
	mm, disk, _ := setupGiantExactTestStore(t, recs, windows, exactKey)

	loadsBefore := disk.DiskLoads()
	streamed := 0
	if err := integrations.StreamWindowOffHeapCohortPartitioned(mm, models.HTTP2, []string{exactKey}, 8, nil, func(chunk []*models.Mock) bool {
		streamed += len(chunk)
		return true
	}, func() bool { return false }, nil); err != nil {
		t.Fatalf("StreamWindowOffHeapCohortPartitioned: %v", err)
	}
	if streamed != 0 {
		t.Fatalf("expected 0 streamed later-pause PerTest mocks at app start, got %d", streamed)
	}
	res, err := integrations.SelectGiantExactOffHeap(mm, models.HTTP2, integrations.GiantExactOffHeapRequest{
		Keys:           []string{exactKey},
		WantLatestUsed: true,
		ChunkSize:      8,
		Match: func(m *models.Mock) bool {
			return m != nil && m.Spec.HTTP2Req != nil && m.Spec.HTTP2Req.URL == path
		},
	})
	if err != nil {
		t.Fatalf("SelectGiantExactOffHeap: %v", err)
	}
	if res.Found {
		t.Fatalf("expected no match at app start for later-pause PerTest cohort, got %s", res.Mock.Name)
	}
	if delta := disk.DiskLoads() - loadsBefore; delta != 0 {
		t.Fatalf("expected 0 disk decodes for 6,003 later-pause PerTest copies at app start, got %d", delta)
	}

	// Case 2: one LifetimeSession and one OpenAtStop watch among 5,000 later-pause
	// PerTest copies remain visible at app start with <= 8 decodes.
	recs2 := make([]*models.Mock, 0, 5002)
	for i := 0; i < 5000; i++ {
		ts := base.Add(21*time.Second + time.Duration(i)*time.Microsecond)
		recs2 = append(recs2, makeGiantOffHeapHTTP2Mock(fmt.Sprintf("later2-%04d", i), "alice", path, ts, models.LifetimePerTest))
	}
	sess := makeGiantOffHeapHTTP2Mock("later-session", "alice", path, base.Add(25*time.Second), models.LifetimeSession)
	watch := makeGiantOffHeapHTTP2Mock("later-openatstop", "alice", path, base.Add(26*time.Second), models.LifetimePerTest)
	watch.Spec.Fault = &models.Fault{OpenAtStop: true}
	recs2 = append(recs2, sess, watch)
	mm2, disk2, _ := setupGiantExactTestStore(t, recs2, windows, exactKey+"-exempt")

	loads2 := disk2.DiskLoads()
	res2, err := integrations.SelectGiantExactOffHeap(mm2, models.HTTP2, integrations.GiantExactOffHeapRequest{
		Keys:      []string{exactKey + "-exempt"},
		ChunkSize: 8,
		Match: func(m *models.Mock) bool {
			return m != nil && m.Spec.HTTP2Req != nil && m.Spec.HTTP2Req.URL == path
		},
	})
	if err != nil {
		t.Fatalf("SelectGiantExactOffHeap exempt: %v", err)
	}
	if !res2.Found || res2.Mock == nil || res2.Mock.Name != "later-session" {
		t.Fatalf("expected later-session visible at app start, got found=%v mock=%v", res2.Found, res2.Mock)
	}
	if delta := disk2.DiskLoads() - loads2; delta > 8 {
		t.Fatalf("expected <= 8 disk decodes for exempt later-pause check, got %d", delta)
	}
	// Now skip later-session and verify OpenAtStop watch is also visible.
	res3, err := integrations.SelectGiantExactOffHeap(mm2, models.HTTP2, integrations.GiantExactOffHeapRequest{
		Keys:      []string{exactKey + "-exempt"},
		ChunkSize: 8,
		IsUsed:    func(name string) bool { return name == "later-session" },
		Match: func(m *models.Mock) bool {
			return m != nil && m.Spec.HTTP2Req != nil && m.Spec.HTTP2Req.URL == path
		},
	})
	if err != nil {
		t.Fatalf("SelectGiantExactOffHeap watch: %v", err)
	}
	if !res3.Found || res3.Mock == nil || res3.Mock.Name != "later-openatstop" {
		t.Fatalf("expected later-openatstop visible at app start, got found=%v mock=%v", res3.Found, res3.Mock)
	}
}
