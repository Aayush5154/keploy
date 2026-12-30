package proxy

import (
	"fmt"
	"math/rand"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func makeMemCureMock(name string, kind models.Kind, ts time.Time, lifetime models.Lifetime, filtered bool, protoPhase bool, urlPath string) *models.Mock {
	meta := map[string]string{"type": "mocks"}
	if protoPhase {
		meta["operation"] = "AUTH"
		meta["protocol_phase"] = "true"
	}
	mk := &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    kind,
		Spec: models.MockSpec{
			Metadata:         meta,
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
		},
		TestModeInfo: models.TestModeInfo{
			Lifetime:   lifetime,
			IsFiltered: filtered,
		},
	}
	if kind == models.HTTP {
		mk.Spec.HTTPReq = &models.HTTPReq{
			Method: models.Method("GET"),
			URL:    "http://svc.local" + urlPath,
		}
		mk.Spec.HTTPResp = &models.HTTPResp{StatusCode: 200, Body: name}
	} else {
		mk.Spec.GenericRequests = []models.Payload{
			{Message: []models.OutputBinary{{Type: "utf-8", Data: "GET " + urlPath}}},
		}
		mk.Spec.GenericResponses = []models.Payload{
			{Message: []models.OutputBinary{{Type: "utf-8", Data: "+OK " + name}}},
		}
	}
	return mk
}

// TestTreeDbMemCure_NextDay8070LazyAndAliasBound pins all four shared
// MockManager/TreeDb memory cures on the 8,070-mock nextday- shape (70 per-test
// + 8,000 unfiltered single-kind session mocks):
//  1. keyPart leaves byNameFirst/byNameDup nil when full-pool views walk rest.
//  2. unfiltered keeps byNameLazy=true / byName=nil even after ServeExactPool,
//     ServeExactWorker, findResidentMockByName, and lookupLiveOutsideMock.
//  3. single-kind unfilteredByKind[REDIS] delegates via backing=unfiltered with
//     rbt=nil, trackByName=false, byName=nil (zero duplicate tree/idIndex).
//  4. rebuildHitIndex indexes all 8,070 names with tight capHint + slab counters.
func TestTreeDbMemCure_NextDay8070LazyAndAliasBound(t *testing.T) {
	const (
		nFiltered   = 70
		nUnfiltered = 8000
	)
	base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	filtered := make([]*models.Mock, nFiltered)
	for i := 0; i < nFiltered; i++ {
		filtered[i] = makeMemCureMock(
			fmt.Sprintf("pt-redis-%04d", i),
			models.REDIS,
			winStart.Add(time.Duration(i)*time.Millisecond),
			models.LifetimePerTest,
			true,
			false,
			fmt.Sprintf("/k/%d", i%32),
		)
	}
	unfiltered := make([]*models.Mock, nUnfiltered)
	poolNames := make([]string, nUnfiltered)
	for i := 0; i < nUnfiltered; i++ {
		name := fmt.Sprintf("pool-redis-%05d", i)
		poolNames[i] = name
		unfiltered[i] = makeMemCureMock(
			name,
			models.REDIS,
			base.Add(time.Duration(i)*time.Millisecond),
			models.LifetimeSession,
			false,
			false,
			fmt.Sprintf("/p/%d", i%64),
		)
	}

	runtime.GC()
	runtime.GC()
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	mm.SetMocksWithWindow(filtered, unfiltered, winStart, winEnd)
	mm.ServeExactPoolWithTrailing("pause-0", poolNames, nil, nil)
	mm.ServeExactWorker(poolNames[:16])

	gotUnf, err := mm.GetUnFilteredMocks()
	if err != nil {
		t.Fatalf("GetUnFilteredMocks: %v", err)
	}
	if len(gotUnf) != nUnfiltered {
		t.Fatalf("GetUnFilteredMocks len = %d, want %d", len(gotUnf), nUnfiltered)
	}
	gotByKind, err := mm.GetUnFilteredMocksByKind(models.REDIS)
	if err != nil {
		t.Fatalf("GetUnFilteredMocksByKind: %v", err)
	}
	if len(gotByKind) != nUnfiltered {
		t.Fatalf("GetUnFilteredMocksByKind len = %d, want %d", len(gotByKind), nUnfiltered)
	}
	for i := 0; i < nUnfiltered; i++ {
		if gotUnf[i].Name != gotByKind[i].Name {
			t.Fatalf("order mismatch at %d: unf=%q byKind=%q", i, gotUnf[i].Name, gotByKind[i].Name)
		}
	}

	// Name lookups on resident unfiltered mocks must hit findUnfilteredByNameFast
	// without materializing unfiltered.byName.
	res, err := mm.findResidentMockByName(models.REDIS, "pool-redis-04321")
	if err != nil || res == nil || res.Name != "pool-redis-04321" {
		t.Fatalf("findResidentMockByName = (%v, %v), want pool-redis-04321", res, err)
	}
	live := mm.lookupLiveOutsideMock(&models.Mock{Name: "pool-redis-07999", Kind: models.REDIS})
	if live == nil || live.Name != "pool-redis-07999" {
		t.Fatalf("lookupLiveOutsideMock = %v, want pool-redis-07999", live)
	}

	// Verify Cure 1: keyPart.byNameFirst stayed nil on the full-pool walk.
	mm.treesMu.RLock()
	unfRoot := mm.unfiltered
	unfKind := mm.unfilteredByKind[models.REDIS]
	fltRoot := mm.filtered
	fltKind := mm.filteredByKind[models.REDIS]
	mm.treesMu.RUnlock()

	p := unfRoot.rlockPart(kindIndex, string(models.REDIS))
	hasPartMap := p.byNameFirst != nil || p.byNameDup != nil
	unfRoot.mu.RUnlock()
	if hasPartMap {
		t.Fatal("Cure 1 violated: keyPart materialized byName map during full-pool view")
	}

	// Verify Cure 2: unfiltered root keeps trackByName=true, byNameLazy=true, byName=nil.
	unfRoot.mu.RLock()
	unfTrack := unfRoot.trackByName
	unfLazy := unfRoot.byNameLazy
	unfMapNil := unfRoot.byName == nil
	unfRoot.mu.RUnlock()
	if !unfTrack || !unfLazy || !unfMapNil {
		t.Fatalf("Cure 2 violated: unfiltered trackByName=%v byNameLazy=%v byNameNil=%v, want true true true",
			unfTrack, unfLazy, unfMapNil)
	}

	// Verify Cure 3: single-kind per-kind trees share backing root without duplicating rbt/idIndex.
	if unfKind == nil || unfKind == unfRoot || unfKind.backing != unfRoot || unfKind.rbt != nil || unfKind.idIndex != nil {
		t.Fatalf("Cure 3 violated on unfilteredByKind[REDIS]: nil=%v samePtr=%v backingMatch=%v rbtNil=%v idNil=%v",
			unfKind == nil, unfKind == unfRoot, unfKind != nil && unfKind.backing == unfRoot,
			unfKind != nil && unfKind.rbt == nil, unfKind != nil && unfKind.idIndex == nil)
	}
	if unfKind.trackByName || unfKind.byName != nil {
		t.Fatalf("Cure 3 wrapper must keep trackByName=false and byName=nil")
	}
	if fltKind == nil || fltKind == fltRoot || fltKind.backing != fltRoot || fltKind.rbt != nil {
		t.Fatalf("Cure 3 violated on filteredByKind[REDIS]")
	}

	// Verify Cure 4: all 8,070 names indexed in hitIdx.
	mm.hitMu.RLock()
	hitLen := len(mm.hitIdx)
	mm.hitMu.RUnlock()
	if hitLen != nFiltered+nUnfiltered {
		t.Fatalf("hitIdx len = %d, want %d", hitLen, nFiltered+nUnfiltered)
	}

	runtime.GC()
	runtime.GC()
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)
	deltaMiB := float64(int64(msAfter.HeapAlloc)-int64(msBefore.HeapAlloc)) / (1024 * 1024)
	t.Logf("NEXTDAY_8070_CURED_HEAP_DELTA=%.2f MiB (before=%.2f after=%.2f)",
		deltaMiB, float64(msBefore.HeapAlloc)/(1024*1024), float64(msAfter.HeapAlloc)/(1024*1024))
}

// TestTreeDbMemCure_Q21_30kRecordingsFirstAnd200ConcurrentCallsCost verifies
// per-call cost on a 30,000-recording single-kind pool: the first call builds
// at most one keyIndex/keyPart and zero rangeValues walks, and 200 concurrent
// callers add ZERO keyIndexBuilds, ZERO shownBuilds, and ZERO rangeValues
// walks while keeping unfiltered.byName unmaterialized and unfilteredByKind
// aliased.
func TestTreeDbMemCure_Q21_30kRecordingsFirstAnd200ConcurrentCallsCost(t *testing.T) {
	const N = 30000
	base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	unf := make([]*models.Mock, N)
	poolNames := make([]string, N)
	for i := 0; i < N; i++ {
		name := fmt.Sprintf("q21-30k-%05d", i)
		poolNames[i] = name
		unf[i] = makeMemCureMock(name, models.REDIS, base.Add(time.Duration(i)*time.Microsecond), models.LifetimeSession, false, false, fmt.Sprintf("/q/%d", i%128))
	}

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	mm.SetMocksWithWindow(nil, unf, winStart, winEnd)
	mm.ServeExactPoolWithTrailing("q21-p0", poolNames, nil, nil)
	mm.ServeExactWorker(poolNames[:8])

	// Disable test-only exactViewVerify so counters measure real production
	// lookup work rather than the verify cross-check walk (same as
	// exact_cold_cache_test.go and exact_shown_cache_test.go).
	prevVerify := exactViewVerify.Swap(false)
	t.Cleanup(func() { exactViewVerify.Store(prevVerify) })

	var rangeWalks atomic.Uint64
	watchFn := func(db *TreeDb) {
		if db == mm.unfiltered || db == mm.filtered || db == mm.startup {
			rangeWalks.Add(1)
		}
	}
	rangeValuesWatch.Store(&watchFn)
	defer rangeValuesWatch.Store(nil)

	ki0 := keyIndexBuilds.Load()
	sb0 := shownBuilds.Load()
	rw0 := rangeWalks.Load()

	// 1st call
	got1, err := mm.GetUnFilteredMocksByKind(models.REDIS)
	if err != nil || len(got1) != N {
		t.Fatalf("first call GetUnFilteredMocksByKind len=%d err=%v, want %d", len(got1), err, N)
	}
	res1, err := mm.findResidentMockByName(models.REDIS, "q21-30k-29999")
	if err != nil || res1 == nil || res1.Name != "q21-30k-29999" {
		t.Fatalf("first call findResidentMockByName = (%v, %v)", res1, err)
	}
	if !mm.MarkMockAsUsed(*got1[0]) {
		t.Fatal("first call MarkMockAsUsed returned false")
	}

	firstKI := keyIndexBuilds.Load() - ki0
	firstSB := shownBuilds.Load() - sb0
	firstRW := rangeWalks.Load() - rw0
	// One-time per-staging cold builds on 1st call:
	//   - keyIndexBuilds <= 2 (unfiltered + startup kindIndex),
	//   - shownBuilds    <= 4 (buildPartLocked + buildSharedShownLocked x2 tiers),
	//   - rangeWalks     <= 3 (prepareOutside once on first outside MarkMockAsUsed).
	// Subsequent 200 concurrent callers below must do 0 of each.
	if firstKI > 2 || firstSB > 4 || firstRW > 3 {
		t.Fatalf("first call on 30k pool did excessive work: keyIndexBuilds=%d shownBuilds=%d rangeWalks=%d (want <=2, <=4, <=3)",
			firstKI, firstSB, firstRW)
	}

	// 200 concurrent callers at once
	ki1 := keyIndexBuilds.Load()
	sb1 := shownBuilds.Load()
	rw1 := rangeWalks.Load()

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var errCount atomic.Int64
	for g := 0; g < 200; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			got, e := mm.GetUnFilteredMocksByKind(models.REDIS)
			if e != nil || len(got) != N {
				errCount.Add(1)
				return
			}
			r, e := mm.findResidentMockByName(models.REDIS, poolNames[(g*137)%N])
			if e != nil || r == nil {
				errCount.Add(1)
				return
			}
			if !mm.MarkMockAsUsed(*got[(g*137)%N]) {
				errCount.Add(1)
			}
		}()
	}
	close(startCh)
	wg.Wait()
	if ec := errCount.Load(); ec != 0 {
		t.Fatalf("200 concurrent callers had %d errors", ec)
	}

	concKI := keyIndexBuilds.Load() - ki1
	concSB := shownBuilds.Load() - sb1
	concRW := rangeWalks.Load() - rw1
	t.Logf("Q21_30K_COST first=(ki=%d sb=%d rw=%d) conc200=(ki=%d sb=%d rw=%d)",
		firstKI, firstSB, firstRW, concKI, concSB, concRW)
	if concKI != 0 || concSB != 0 || concRW != 0 {
		t.Fatalf("200 concurrent callers on 30k pool rebuilt/walked: keyIndexBuilds=%d shownBuilds=%d rangeWalks=%d, want 0 0 0",
			concKI, concSB, concRW)
	}

	mm.treesMu.RLock()
	unfRoot := mm.unfiltered
	unfKind := mm.unfilteredByKind[models.REDIS]
	mm.treesMu.RUnlock()
	unfRoot.mu.RLock()
	byNameLen := len(unfRoot.byName)
	unfRoot.mu.RUnlock()
	if byNameLen != 0 || unfKind.rbt != nil {
		t.Fatalf("30k pool materialized eager duplicate structures: byNameLen=%d unfKind.rbtNil=%v", byNameLen, unfKind.rbt == nil)
	}
}

// TestTreeDbMemCure_SingleKindAliasDetachesOnSecondKind verifies that a
// single-kind backing alias cleanly materializes into an independent per-kind
// tree if a second kind is introduced via ensureKindTrees or UpdateUnFilteredMock.
func TestTreeDbMemCure_SingleKindAliasDetachesOnSecondKind(t *testing.T) {
	base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	u0 := makeMemCureMock("r-0", models.REDIS, base, models.LifetimeSession, false, false, "/a")
	u1 := makeMemCureMock("r-1", models.REDIS, base.Add(time.Second), models.LifetimeSession, false, false, "/b")

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	mm.SetUnFilteredMocks([]*models.Mock{u0, u1})

	mm.treesMu.RLock()
	if mm.unfilteredByKind[models.REDIS].backing != mm.unfiltered {
		mm.treesMu.RUnlock()
		t.Fatal("precondition: single-kind REDIS should be backed by unfiltered root")
	}
	mm.treesMu.RUnlock()

	// Move r-1 from REDIS to HTTP via UpdateUnFilteredMock.
	gotBefore, _ := mm.GetUnFilteredMocks()
	if len(gotBefore) != 2 {
		t.Fatalf("gotBefore len = %d, want 2", len(gotBefore))
	}
	moved := gotBefore[1].ShallowCopy()
	moved.Kind = models.HTTP
	moved.Spec.HTTPReq = &models.HTTPReq{Method: models.Method("GET"), URL: "http://svc.local/moved"}
	if !mm.UpdateUnFilteredMock(gotBefore[1], moved) {
		t.Fatal("UpdateUnFilteredMock cross-kind failed")
	}

	mm.treesMu.RLock()
	redisTree := mm.unfilteredByKind[models.REDIS]
	httpTree := mm.unfilteredByKind[models.HTTP]
	mm.treesMu.RUnlock()
	if redisTree == nil || redisTree.backing != nil {
		t.Fatalf("REDIS tree must detach from root after cross-kind move: %+v", redisTree)
	}
	if httpTree == nil || httpTree.backing != nil {
		t.Fatalf("HTTP tree must be standalone after cross-kind move: %+v", httpTree)
	}

	gotRedis, err := mm.GetUnFilteredMocksByKind(models.REDIS)
	if err != nil || len(gotRedis) != 1 || gotRedis[0].Name != "r-0" {
		t.Fatalf("GetUnFilteredMocksByKind(REDIS) = %v err=%v, want [r-0]", mockNamesList(gotRedis), err)
	}
	gotHTTP, err := mm.GetUnFilteredMocksByKind(models.HTTP)
	if err != nil || len(gotHTTP) != 1 || gotHTTP[0].Name != "r-1" {
		t.Fatalf("GetUnFilteredMocksByKind(HTTP) = %v err=%v, want [r-1]", mockNamesList(gotHTTP), err)
	}
}

func mockNamesList(ms []*models.Mock) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		if m != nil {
			out[i] = m.Name
		}
	}
	return out
}

func consumedSummary(states []models.MockState) []string {
	out := make([]string, len(states))
	for i, st := range states {
		out[i] = fmt.Sprintf("%s|%s|%v|%v|%d", st.Name, st.Kind, st.Usage, st.Lifetime, st.SortOrder)
	}
	slices.Sort(out)
	return out
}

// forceEagerMode converts a MockManager's trees to the pre-cure eager layout
// (eager byName on all tier roots, materialized separate per-kind trees, and
// eager keyPart.byName) for strict head-to-head parity comparison.
func forceEagerMode(mm *MockManager) {
	mm.treesMu.Lock()
	if mm.filtered != nil {
		mm.filtered.enableNameIndex()
		detachKindAliasLocked(mm.filtered, mm.filteredByKind, "", true)
	}
	if mm.unfiltered != nil {
		mm.unfiltered.enableNameIndex()
		detachKindAliasLocked(mm.unfiltered, mm.unfilteredByKind, "", true)
	}
	if mm.startup != nil {
		mm.startup.enableNameIndex()
	}
	mm.unfilteredDeleted.Store(true) // force eager TreeDb.byName path instead of unfilteredByName fast-path
	mm.treesMu.Unlock()
}

// TestTreeDbMemCure_RandomParityOrderHitsAndUsedMarks runs seeded random
// schedules across single-kind and multi-kind datasets (including duplicate
// mock names, protocol-phase mocks, worker scopes, full and partial pools,
// open tests, keyed reads, updates, deletes, and hits) and proves exact parity
// on mock ordering, hit counts, used marks, and name lookups between the cured
// lazy/aliased MockManager and the eager baseline.
func TestTreeDbMemCure_RandomParityOrderHitsAndUsedMarks(t *testing.T) {
	keyIx := &integrations.MockIndex{Keys: func(m *models.Mock) []string {
		if m == nil {
			return nil
		}
		if m.Spec.HTTPReq != nil {
			return []string{"H:" + m.Spec.HTTPReq.URL}
		}
		if len(m.Spec.GenericRequests) > 0 && len(m.Spec.GenericRequests[0].Message) > 0 {
			return []string{"G:" + m.Spec.GenericRequests[0].Message[0].Data}
		}
		return []string{"N:" + m.Name}
	}}

	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	for seed := int64(1); seed <= 12; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed_%02d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed * 7919))
			singleKind := seed%2 == 1
			kinds := []models.Kind{models.REDIS}
			if !singleKind {
				kinds = []models.Kind{models.REDIS, models.HTTP}
			}

			buildDataset := func() (flt, unf, st []*models.Mock, allNames []string) {
				nF := 12 + rng.Intn(25)
				nU := 25 + rng.Intn(50)
				nS := 6 + rng.Intn(10)
				flt = make([]*models.Mock, 0, nF)
				unf = make([]*models.Mock, 0, nU)
				st = make([]*models.Mock, 0, nS)
				for i := 0; i < nF; i++ {
					k := kinds[rng.Intn(len(kinds))]
					name := fmt.Sprintf("f-%02d", i)
					if i > 0 && rng.Intn(8) == 0 {
						name = fmt.Sprintf("f-%02d", i-1) // duplicate mock name
					}
					mk := makeMemCureMock(name, k, winStart.Add(time.Duration(i)*time.Millisecond), models.LifetimePerTest, true, i%11 == 0, fmt.Sprintf("/f/%d", i%6))
					flt = append(flt, mk)
					allNames = append(allNames, name)
				}
				for i := 0; i < nU; i++ {
					k := kinds[rng.Intn(len(kinds))]
					name := fmt.Sprintf("u-%02d", i)
					if i > 0 && rng.Intn(9) == 0 {
						name = fmt.Sprintf("u-%02d", i-1) // duplicate mock name
					}
					mk := makeMemCureMock(name, k, base.Add(time.Duration(i)*time.Millisecond), models.LifetimeSession, false, i%13 == 0, fmt.Sprintf("/u/%d", i%7))
					unf = append(unf, mk)
					allNames = append(allNames, name)
				}
				for i := 0; i < nS; i++ {
					k := kinds[rng.Intn(len(kinds))]
					name := fmt.Sprintf("s-%02d", i)
					mk := makeMemCureMock(name, k, base.Add(-time.Hour+time.Duration(i)*time.Millisecond), models.LifetimeSession, false, i%5 == 0, fmt.Sprintf("/s/%d", i%4))
					st = append(st, mk)
					allNames = append(allNames, name)
				}
				return flt, unf, st, allNames
			}

			cloneSlice := func(in []*models.Mock) []*models.Mock {
				out := make([]*models.Mock, len(in))
				for i, m := range in {
					out[i] = m.ShallowCopy()
				}
				return out
			}

			flt, unf, st, allNames := buildDataset()
			cured := NewMockManager(nil, nil, zap.NewNop())
			defer cured.Close()
			eager := NewMockManager(nil, nil, zap.NewNop())
			defer eager.Close()

			cured.SeedStartupCutoff(winStart)
			eager.SeedStartupCutoff(winStart)
			cured.SetMocksWithWindowThreeTier(cloneSlice(flt), cloneSlice(unf), cloneSlice(st), winStart, winEnd)
			eager.SetMocksWithWindowThreeTier(cloneSlice(flt), cloneSlice(unf), cloneSlice(st), winStart, winEnd)
			// Arm exact-serving name indexing identically on both managers (lazy on
			// cured, eager on eager) before the random schedule begins.
			cured.enableTierNameIndexes()
			eager.enableTierNameIndexes()
			forceEagerMode(eager)

			assertParity := func(step int, op string) {
				t.Helper()
				cf, _ := cured.GetFilteredMocks()
				ef, _ := eager.GetFilteredMocks()
				if !slices.Equal(mockNamesList(cf), mockNamesList(ef)) {
					t.Fatalf("seed=%d step=%d (%s) GetFilteredMocks order mismatch:\ncured=%v\neager=%v",
						seed, step, op, mockNamesList(cf), mockNamesList(ef))
				}
				cu, _ := cured.GetUnFilteredMocks()
				eu, _ := eager.GetUnFilteredMocks()
				if !slices.Equal(mockNamesList(cu), mockNamesList(eu)) {
					t.Fatalf("seed=%d step=%d (%s) GetUnFilteredMocks order mismatch:\ncured=%v\neager=%v",
						seed, step, op, mockNamesList(cu), mockNamesList(eu))
				}
				cs, _ := cured.GetSessionMocks()
				es, _ := eager.GetSessionMocks()
				if !slices.Equal(mockNamesList(cs), mockNamesList(es)) {
					t.Fatalf("seed=%d step=%d (%s) GetSessionMocks order mismatch:\ncured=%v\neager=%v",
						seed, step, op, mockNamesList(cs), mockNamesList(es))
				}
				for _, k := range kinds {
					cfk, _ := cured.GetFilteredMocksByKind(k)
					efk, _ := eager.GetFilteredMocksByKind(k)
					if !slices.Equal(mockNamesList(cfk), mockNamesList(efk)) {
						t.Fatalf("seed=%d step=%d (%s) GetFilteredMocksByKind(%s) mismatch:\ncured=%v\neager=%v",
							seed, step, op, k, mockNamesList(cfk), mockNamesList(efk))
					}
					cuk, _ := cured.GetUnFilteredMocksByKind(k)
					euk, _ := eager.GetUnFilteredMocksByKind(k)
					if !slices.Equal(mockNamesList(cuk), mockNamesList(euk)) {
						t.Fatalf("seed=%d step=%d (%s) GetUnFilteredMocksByKind(%s) mismatch:\ncured=%v\neager=%v",
							seed, step, op, k, mockNamesList(cuk), mockNamesList(euk))
					}
				}
				// Keyed read parity (exercises keyPart lazy byName vs eager byName)
				probeKey := fmt.Sprintf("G:GET /u/%d", step%7)
				if !singleKind && step%2 == 1 {
					probeKey = fmt.Sprintf("H:http://svc.local/u/%d", step%7)
				}
				var ckNames, ekNames []string
				_ = cured.RangePerTestMocksWithKey(keyIx, probeKey, func(mk *models.Mock) bool {
					ckNames = append(ckNames, mk.Name)
					return true
				})
				_ = eager.RangePerTestMocksWithKey(keyIx, probeKey, func(mk *models.Mock) bool {
					ekNames = append(ekNames, mk.Name)
					return true
				})
				if !slices.Equal(ckNames, ekNames) {
					t.Fatalf("seed=%d step=%d (%s) keyed read(%q) mismatch:\ncured=%v\neager=%v",
						seed, step, op, probeKey, ckNames, ekNames)
				}
				// Hit counts parity
				ch := cured.SessionMockHitCounts()
				eh := eager.SessionMockHitCounts()
				if !reflect.DeepEqual(ch, eh) {
					t.Fatalf("seed=%d step=%d (%s) SessionMockHitCounts mismatch:\ncured=%v\neager=%v",
						seed, step, op, ch, eh)
				}
				// Used/consumed marks parity
				cm := consumedSummary(cured.GetConsumedMocks())
				em := consumedSummary(eager.GetConsumedMocks())
				if !slices.Equal(cm, em) {
					t.Fatalf("seed=%d step=%d (%s) GetConsumedMocks mismatch:\ncured=%v\neager=%v",
						seed, step, op, cm, em)
				}
			}

			assertParity(0, "init")

			for step := 1; step <= 80; step++ {
				op := rng.Intn(9)
				switch op {
				case 0: // Full pool view (default path, keyPart.byName stays unbuilt)
					pool := make([]string, len(unf))
					for i, m := range unf {
						pool[i] = m.Name
					}
					key := fmt.Sprintf("p-%d", step)
					cured.ServeExactPoolWithTrailing(key, pool, nil, nil)
					eager.ServeExactPoolWithTrailing(key, pool, nil, nil)
					assertParity(step, "ServeExactPool_full")
				case 1: // Small subset pool (looks*8 < len(p.rest), exercises lazy keyPart.ensureByName)
					nSub := 1 + rng.Intn(3)
					sub := make([]string, 0, nSub)
					for i := 0; i < nSub && i < len(unf); i++ {
						sub = append(sub, unf[rng.Intn(len(unf))].Name)
					}
					key := fmt.Sprintf("sub-%d", step)
					cured.ServeExactPoolWithTrailing(key, sub, nil, nil)
					eager.ServeExactPoolWithTrailing(key, sub, nil, nil)
					assertParity(step, "ServeExactPool_small")
				case 2: // Growing worker scope
					nW := 1 + rng.Intn(6)
					ws := make([]string, 0, nW)
					for i := 0; i < nW; i++ {
						ws = append(ws, allNames[rng.Intn(len(allNames))])
					}
					cured.ServeExactWorker(ws)
					eager.ServeExactWorker(ws)
					assertParity(step, "ServeExactWorker")
				case 3: // Open test with owned mocks
					cf, _ := cured.GetFilteredMocks()
					ef, _ := eager.GetFilteredMocks()
					nOwn := min(len(cf), 1+rng.Intn(4))
					var cOwn, eOwn []*models.Mock
					for i := 0; i < nOwn; i++ {
						cOwn = append(cOwn, cf[i].ShallowCopy())
						eOwn = append(eOwn, ef[i].ShallowCopy())
					}
					testName := fmt.Sprintf("tc-%d", step)
					cured.ServeExactTest(testName, cOwn)
					eager.ServeExactTest(testName, eOwn)
					assertParity(step, "ServeExactTest")
				case 4: // MarkMockAsUsed on unfiltered or filtered mock
					cu, _ := cured.GetUnFilteredMocks()
					eu, _ := eager.GetUnFilteredMocks()
					if len(cu) > 0 {
						idx := rng.Intn(len(cu))
						cOK := cured.MarkMockAsUsed(*cu[idx])
						eOK := eager.MarkMockAsUsed(*eu[idx])
						if cOK != eOK {
							t.Fatalf("seed=%d step=%d MarkMockAsUsed(%s) cured=%v eager=%v", seed, step, cu[idx].Name, cOK, eOK)
						}
					}
					assertParity(step, "MarkMockAsUsed")
				case 5: // DeleteFilteredMock
					cf, _ := cured.GetFilteredMocks()
					ef, _ := eager.GetFilteredMocks()
					if len(cf) > 0 {
						idx := rng.Intn(len(cf))
						cOK := cured.DeleteFilteredMock(*cf[idx])
						eOK := eager.DeleteFilteredMock(*ef[idx])
						if cOK != eOK {
							t.Fatalf("seed=%d step=%d DeleteFilteredMock(%s) cured=%v eager=%v", seed, step, cf[idx].Name, cOK, eOK)
						}
					}
					assertParity(step, "DeleteFilteredMock")
				case 6: // DeleteUnFilteredMock
					cu, _ := cured.GetUnFilteredMocks()
					eu, _ := eager.GetUnFilteredMocks()
					if len(cu) > 0 {
						idx := rng.Intn(len(cu))
						cOK := cured.DeleteUnFilteredMock(*cu[idx])
						eOK := eager.DeleteUnFilteredMock(*eu[idx])
						if cOK != eOK {
							t.Fatalf("seed=%d step=%d DeleteUnFilteredMock(%s) cured=%v eager=%v", seed, step, cu[idx].Name, cOK, eOK)
						}
					}
					assertParity(step, "DeleteUnFilteredMock")
				case 7: // UpdateUnFilteredMock (same-kind or cross-kind)
					cu, _ := cured.GetUnFilteredMocks()
					eu, _ := eager.GetUnFilteredMocks()
					if len(cu) > 0 {
						idx := rng.Intn(len(cu))
						cNew := cu[idx].ShallowCopy()
						eNew := eu[idx].ShallowCopy()
						cNew.TestModeInfo.SortOrder += 1000 + int64(step)
						eNew.TestModeInfo.SortOrder += 1000 + int64(step)
						if !singleKind && rng.Intn(4) == 0 {
							nextK := models.HTTP
							if cNew.Kind == models.HTTP {
								nextK = models.REDIS
							}
							cNew.Kind = nextK
							eNew.Kind = nextK
						}
						cOK := cured.UpdateUnFilteredMock(cu[idx], cNew)
						eOK := eager.UpdateUnFilteredMock(eu[idx], eNew)
						if cOK != eOK {
							t.Fatalf("seed=%d step=%d UpdateUnFilteredMock(%s) cured=%v eager=%v", seed, step, cu[idx].Name, cOK, eOK)
						}
					}
					assertParity(step, "UpdateUnFilteredMock")
				case 8: // Name lookup parity (findResidentMockByName + lookupLiveOutsideMock)
					probeName := allNames[rng.Intn(len(allNames))]
					probeKind := kinds[rng.Intn(len(kinds))]
					cr, _ := cured.findResidentMockByName(probeKind, probeName)
					er, _ := eager.findResidentMockByName(probeKind, probeName)
					if (cr == nil) != (er == nil) || (cr != nil && cr.Name != er.Name) {
						t.Fatalf("seed=%d step=%d findResidentMockByName(%s,%s) cured=%v eager=%v",
							seed, step, probeKind, probeName, cr, er)
					}
					cl := cured.lookupLiveOutsideMock(&models.Mock{Name: probeName, Kind: probeKind})
					el := eager.lookupLiveOutsideMock(&models.Mock{Name: probeName, Kind: probeKind})
					if (cl == nil) != (el == nil) || (cl != nil && cl.Name != el.Name) {
						t.Fatalf("seed=%d step=%d lookupLiveOutsideMock(%s) cured=%v eager=%v",
							seed, step, probeName, cl, el)
					}
				}
			}
		})
	}
}

// TestTreeDbMemCure_ConcurrentLazyAndAliasRace exercises concurrent readers,
// lazy byName materializers, hit counters, and mutators under go test -race.
func TestTreeDbMemCure_ConcurrentLazyAndAliasRace(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	const N = 200
	flt := make([]*models.Mock, 32)
	for i := range flt {
		flt[i] = makeMemCureMock(fmt.Sprintf("rf-%03d", i), models.REDIS, winStart.Add(time.Duration(i)*time.Millisecond), models.LifetimePerTest, true, false, fmt.Sprintf("/rf/%d", i%8))
	}
	unf := make([]*models.Mock, N)
	poolNames := make([]string, N)
	for i := range unf {
		name := fmt.Sprintf("ru-%03d", i)
		poolNames[i] = name
		unf[i] = makeMemCureMock(name, models.REDIS, base.Add(time.Duration(i)*time.Millisecond), models.LifetimeSession, false, false, fmt.Sprintf("/ru/%d", i%16))
	}

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	mm.SetMocksWithWindow(flt, unf, winStart, winEnd)
	mm.ServeExactPoolWithTrailing("race-p0", poolNames[:10], nil, nil)
	mm.ServeExactWorker(poolNames[:20])

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				name := poolNames[(g*13+i)%N]
				switch (g + i) % 6 {
				case 0:
					_, _ = mm.GetUnFilteredMocks()
				case 1:
					_, _ = mm.GetUnFilteredMocksByKind(models.REDIS)
				case 2:
					_, _ = mm.findResidentMockByName(models.REDIS, name)
				case 3:
					_ = mm.lookupLiveOutsideMock(&models.Mock{Name: name, Kind: models.REDIS})
				case 4:
					_ = mm.MarkMockAsUsed(*unf[(g*7+i)%N])
				case 5:
					if i%15 == 0 {
						mm.ServeExactWorker(poolNames[:min(N, 20+i)])
					}
					_, _ = mm.GetFilteredMocksByKind(models.REDIS)
				}
			}
		}()
	}
	wg.Wait()
	if got := mm.SessionMockHitCounts(); len(got) == 0 {
		t.Fatal("expected non-zero SessionMockHitCounts after concurrent race workload")
	}
}

// TestTreeDbMemCure_ConcurrentSwapDetachAndMutateNoPanicRace exercises B1:
// racing SetMocksWithWindow (single-kind alias swaps), ensureKindTrees(HTTP)
// (concurrent detach), DeleteFilteredMock, DeleteUnFilteredMock, and
// UpdateUnFilteredMock under -race must never panic on a backing alias or
// corrupt per-kind trees.
func TestTreeDbMemCure_ConcurrentSwapDetachAndMutateNoPanicRace(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	makeSet := func(gen int) ([]*models.Mock, []*models.Mock) {
		flt := make([]*models.Mock, 16)
		for i := range flt {
			flt[i] = makeMemCureMock(fmt.Sprintf("sw-f-%d-%02d", gen, i), models.REDIS, winStart.Add(time.Duration(i)*time.Millisecond), models.LifetimePerTest, true, false, fmt.Sprintf("/sf/%d", i))
		}
		unf := make([]*models.Mock, 32)
		for i := range unf {
			unf[i] = makeMemCureMock(fmt.Sprintf("sw-u-%d-%02d", gen, i), models.REDIS, base.Add(time.Duration(i)*time.Millisecond), models.LifetimeSession, false, false, fmt.Sprintf("/su/%d", i))
		}
		return flt, unf
	}

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	f0, u0 := makeSet(0)
	mm.SetMocksWithWindow(f0, u0, winStart, winEnd)

	var wg sync.WaitGroup
	wg.Add(5)
	// G1: repeatedly restage fresh single-kind trees.
	go func() {
		defer wg.Done()
		for g := 1; g <= 30; g++ {
			f, u := makeSet(g)
			mm.SetMocksWithWindow(f, u, winStart, winEnd)
		}
	}()
	// G2: concurrently introduce a second kind to trigger detachKindAliasLocked.
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			mm.ensureKindTrees(models.HTTP)
		}
	}()
	// G3: concurrently delete filtered mocks.
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			if cur, _ := mm.GetFilteredMocks(); len(cur) > 0 {
				mm.DeleteFilteredMock(*cur[i%len(cur)])
			}
		}
	}()
	// G4: concurrently delete unfiltered mocks.
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			if cur, _ := mm.GetUnFilteredMocks(); len(cur) > 0 {
				mm.DeleteUnFilteredMock(*cur[i%len(cur)])
			}
		}
	}()
	// G5: concurrently update unfiltered mocks (same-kind and cross-kind).
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			if cur, _ := mm.GetUnFilteredMocks(); len(cur) > 0 {
				orig := cur[i%len(cur)]
				next := orig.ShallowCopy()
				next.TestModeInfo.SortOrder += int64(1000 + i)
				if i%5 == 0 {
					next.Kind = models.HTTP
				}
				mm.UpdateUnFilteredMock(orig, next)
			}
		}
	}()
	wg.Wait()
}

// TestTreeDbMemCure_FindUnfilteredByNameFastConcurrentUpdateDeleteNoStale
// exercises B2: concurrent UpdateUnFilteredMock + DeleteUnFilteredMock raced
// against findResidentMockByName and lookupLiveOutsideMock must never return
// a deleted mock after DeleteUnFilteredMock returns or leak a stale pre-update
// pointer via findUnfilteredByNameFast.
func TestTreeDbMemCure_FindUnfilteredByNameFastConcurrentUpdateDeleteNoStale(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	const N = 40
	unf := make([]*models.Mock, N)
	poolNames := make([]string, N)
	for i := range unf {
		name := fmt.Sprintf("b2-u-%02d", i)
		poolNames[i] = name
		unf[i] = makeMemCureMock(name, models.REDIS, base.Add(time.Duration(i)*time.Millisecond), models.LifetimeSession, false, false, fmt.Sprintf("/b2/%d", i))
	}

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	mm.SetMocksWithWindow(nil, unf, winStart, winEnd)
	// Enable lazy tier name indexes directly (without exact serving) so
	// DeleteUnFilteredMock actually deletes from m.unfiltered and sets
	// m.unfilteredDeleted under treesMu rather than only marking exact-view spend.
	mm.enableTierNameIndexes()

	// Deterministic check: delete one mock while another is updated; after
	// DeleteUnFilteredMock returns, neither findResidentMockByName nor
	// lookupLiveOutsideMock may ever return the deleted mock.
	staged, _ := mm.GetUnFilteredMocks()
	if len(staged) != N {
		t.Fatalf("staged len = %d, want %d", len(staged), N)
	}

	var deletedIdx atomic.Int64
	deletedIdx.Store(-1)
	var wg sync.WaitGroup
	wg.Add(4)
	// G1: update even-indexed mocks.
	go func() {
		defer wg.Done()
		for i := 0; i < N; i += 2 {
			orig := staged[i]
			next := orig.ShallowCopy()
			next.TestModeInfo.SortOrder += 5000 + int64(i)
			mm.UpdateUnFilteredMock(orig, next)
		}
	}()
	// G2: delete odd-indexed mocks sequentially and publish highest deleted odd index.
	go func() {
		defer wg.Done()
		for i := 1; i < N; i += 2 {
			if mm.DeleteUnFilteredMock(*staged[i]) {
				deletedIdx.Store(int64(i))
			}
		}
	}()
	// G3 & G4: concurrently query by name; any mock already deleted before the
	// query must never be returned as live.
	var staleErr atomic.Int64
	for r := 0; r < 2; r++ {
		go func() {
			defer wg.Done()
			for iter := 0; iter < 400; iter++ {
				di := int(deletedIdx.Load())
				if di >= 1 {
					name := poolNames[di]
					if res, _ := mm.findResidentMockByName(models.REDIS, name); res != nil {
						staleErr.Add(1)
					}
					if live := mm.lookupLiveOutsideMock(&models.Mock{Name: name, Kind: models.REDIS}); live != nil {
						staleErr.Add(1)
					}
				}
				evenName := poolNames[(iter*2)%N]
				_, _ = mm.findResidentMockByName(models.REDIS, evenName)
				_ = mm.lookupLiveOutsideMock(&models.Mock{Name: evenName, Kind: models.REDIS})
			}
		}()
	}
	wg.Wait()
	if got := staleErr.Load(); got != 0 {
		t.Fatalf("findResidentMockByName / lookupLiveOutsideMock returned deleted mock %d times", got)
	}
}

// TestTreeDbMemCure_B1_WindowReclaimSingleKindMySQLNoPanicOrDeadlock pins the
// Claude B1 single-kind window-reclaim scenario: when inner's per-test tier
// holds only MySQL recordings (so filteredByKind[MySQL] is a backing alias with
// rbt == nil), CommitWindowReclaim -> takeReclaimedReplacement must delete from
// m.filtered without panicking on the alias or leaving m.treesMu locked.
func TestTreeDbMemCure_B1_WindowReclaimSingleKindMySQLNoPanicOrDeadlock(t *testing.T) {
	mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SeedRecordedWindows([]models.TestWindow{
		{TestCase: "outer", Start: pms(1000), End: pms(1100)},
		{TestCase: "inner", Start: pms(1010), End: pms(1020)},
		{TestCase: "unrelated", Start: pms(1080), End: pms(1090)},
	})
	mk := func(name string, at time.Time) *models.Mock {
		return &models.Mock{
			Name: name,
			Kind: models.MySQL,
			Spec: models.MockSpec{
				Metadata:         map[string]string{"type": "mocks"},
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(100 * time.Microsecond),
			},
			TestModeInfo: models.TestModeInfo{
				Lifetime:        models.LifetimePerTest,
				LifetimeDerived: true,
				IsFiltered:      true,
			},
		}
	}
	mm.SetMocksWithWindow([]*models.Mock{mk("m-in", pms(1015)), mk("m-out", pms(1085))}, nil, pms(1000), pms(1100))
	staged, err := mm.GetPerTestMocksInWindow()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*models.Mock{}
	for _, m := range staged {
		byName[m.Name] = m
	}
	in, out := byName["m-in"], byName["m-out"]
	if in == nil || out == nil {
		t.Fatalf("outer staging missing m-in/m-out: %v", byName)
	}
	if !mm.DeleteFilteredMock(*in) {
		t.Fatal("DeleteFilteredMock(m-in) returned false")
	}
	mm.RecordWindowAlternatives(in, pms(1000), pms(1100), []*models.Mock{out})
	_ = mm.GetConsumedMocks()

	// Stage inner with ONE in-window MySQL recording so filteredByKind[MySQL]
	// is a single-kind backing alias (rbt == nil).
	mm.SetMocksWithWindow([]*models.Mock{mk("m-inner-users", pms(1012))}, nil, pms(1010), pms(1020))
	mm.treesMu.RLock()
	fltAlias := mm.filteredByKind[models.MySQL]
	mm.treesMu.RUnlock()
	if fltAlias == nil || fltAlias.backing != mm.filtered || fltAlias.rbt != nil {
		t.Fatalf("precondition: expected single-kind MySQL alias (backing==filtered, rbt==nil); got %+v", fltAlias)
	}

	got, ok := mm.CommitWindowReclaim(in, pms(1010), pms(1020))
	if !ok || got == nil || got.Name != "m-out" {
		t.Fatalf("CommitWindowReclaim(m-in) = (%v, %v); want m-out", got, ok)
	}

	// Verify treesMu is NOT stuck locked and follow-up reads/stagings succeed.
	after, err := mm.GetFilteredMocksByKind(models.MySQL)
	if err != nil || len(after) != 1 || after[0].Name != "m-inner-users" {
		t.Fatalf("post-reclaim GetFilteredMocksByKind(MySQL) = (%d, %v); want 1 (m-inner-users)", len(after), err)
	}
	credit := map[string]string{}
	for _, st := range mm.GetConsumedMocks() {
		credit[st.Name] = st.CreditTo + "/" + st.CreditReplaces
	}
	if credit["m-out"] != "outer/m-in" {
		t.Fatalf("reclaim credit for m-out = %q, want outer/m-in (all=%v)", credit["m-out"], credit)
	}
}

// TestTreeDbMemCure_B1_WindowReclaimSingleKind200CallersMySQLAndHTTP_Race
// verifies one-kind sets (MySQL and HTTP) under 200 concurrent callers racing
// CommitWindowReclaim, GetFilteredMocksByKind (present and absent kinds), and
// GetConsumedMocks through the real MockManager with -race: exactly one caller
// wins the reclaim, zero panics, zero treesMu deadlocks, and the single-kind
// alias stays intact on absent-kind reads.
func TestTreeDbMemCure_B1_WindowReclaimSingleKind200CallersMySQLAndHTTP_Race(t *testing.T) {
	for _, tc := range []struct {
		name       string
		kind       models.Kind
		absentKind models.Kind
	}{
		{name: "MySQL", kind: models.MySQL, absentKind: models.Postgres},
		{name: "HTTP", kind: models.HTTP, absentKind: models.REDIS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
			t.Cleanup(mm.Close)
			mm.SeedRecordedWindows([]models.TestWindow{
				{TestCase: "outer", Start: pms(1000), End: pms(1100)},
				{TestCase: "inner", Start: pms(1010), End: pms(1020)},
				{TestCase: "unrelated", Start: pms(1080), End: pms(1090)},
			})
			mk := func(name string, at time.Time) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: tc.kind,
					Spec: models.MockSpec{
						Metadata:         map[string]string{"type": "mocks"},
						ReqTimestampMock: at,
						ResTimestampMock: at.Add(100 * time.Microsecond),
					},
					TestModeInfo: models.TestModeInfo{
						Lifetime:        models.LifetimePerTest,
						LifetimeDerived: true,
						IsFiltered:      true,
					},
				}
			}

			mm.SetMocksWithWindow([]*models.Mock{mk("m-in", pms(1015)), mk("m-out", pms(1085))}, nil, pms(1000), pms(1100))
			staged, err := mm.GetPerTestMocksInWindow()
			if err != nil {
				t.Fatal(err)
			}
			var in, out *models.Mock
			for _, m := range staged {
				switch m.Name {
				case "m-in":
					in = m
				case "m-out":
					out = m
				}
			}
			if in == nil || out == nil {
				t.Fatalf("missing m-in/m-out in staging")
			}
			if !mm.DeleteFilteredMock(*in) {
				t.Fatal("DeleteFilteredMock(m-in) returned false")
			}
			mm.RecordWindowAlternatives(in, pms(1000), pms(1100), []*models.Mock{out})
			_ = mm.GetConsumedMocks()

			// Stage inner with 4 in-window mocks of tc.kind only -> single-kind alias.
			innerMocks := []*models.Mock{
				mk("m-inner-1", pms(1011)),
				mk("m-inner-2", pms(1012)),
				mk("m-inner-3", pms(1013)),
				mk("m-inner-4", pms(1014)),
			}
			mm.SetMocksWithWindow(innerMocks, nil, pms(1010), pms(1020))

			var wins atomic.Int64
			var errCnt atomic.Int64
			startCh := make(chan struct{})
			var wg sync.WaitGroup
			for g := 0; g < 200; g++ {
				g := g
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startCh
					if got, ok := mm.CommitWindowReclaim(in, pms(1010), pms(1020)); ok {
						if got == nil || got.Name != "m-out" {
							errCnt.Add(1)
						}
						wins.Add(1)
					}
					if list, e := mm.GetFilteredMocksByKind(tc.kind); e != nil || len(list) != 4 {
						errCnt.Add(1)
					}
					if absent, e := mm.GetFilteredMocksByKind(tc.absentKind); e != nil || len(absent) != 0 {
						errCnt.Add(1)
					}
					if g%10 == 0 {
						_ = mm.GetConsumedMocks()
					}
				}()
			}
			close(startCh)
			wg.Wait()

			if ec := errCnt.Load(); ec != 0 {
				t.Fatalf("%s 200c reclaim race had %d errors", tc.name, ec)
			}
			if w := wins.Load(); w != 1 {
				t.Fatalf("%s CommitWindowReclaim winners = %d, want 1", tc.name, w)
			}
			mm.treesMu.RLock()
			alias := mm.filteredByKind[tc.kind]
			absentEntry := mm.filteredByKind[tc.absentKind]
			mm.treesMu.RUnlock()
			if alias == nil || alias.backing != mm.filtered || alias.rbt != nil {
				t.Fatalf("%s single-kind alias was unexpectedly detached: %+v", tc.name, alias)
			}
			if absentEntry != nil {
				t.Fatalf("%s absent-kind read unexpectedly materialized filteredByKind[%s]", tc.name, tc.absentKind)
			}
		})
	}
}

// TestTreeDbMemCure_F1_AbsentKindReadDoesNotDetachSingleKindAlias verifies that
// reading absent kinds via GetFilteredMocksByKind / GetUnFilteredMocksByKind on
// a 30,000-recording single-kind pool neither detaches the single-kind alias nor
// copies the 30k tree (both non-exact and exact serving modes).
func TestTreeDbMemCure_F1_AbsentKindReadDoesNotDetachSingleKindAlias(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	const N = 30000
	unf := make([]*models.Mock, N)
	poolNames := make([]string, N)
	for i := 0; i < N; i++ {
		name := fmt.Sprintf("f1-30k-%05d", i)
		poolNames[i] = name
		unf[i] = makeMemCureMock(name, models.REDIS, base.Add(time.Duration(i)*time.Microsecond), models.LifetimeSession, false, false, fmt.Sprintf("/f1/%d", i%64))
	}
	flt := []*models.Mock{
		makeMemCureMock("f1-flt-0", models.REDIS, winStart.Add(time.Millisecond), models.LifetimePerTest, true, false, "/f1/flt"),
	}

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	mm.SetMocksWithWindow(flt, unf, winStart, winEnd)

	checkAbsent := func(mode string) {
		t.Helper()
		t0 := time.Now()
		for _, k := range []models.Kind{models.Postgres, models.HTTP, models.MySQL, models.Mongo} {
			gf, err := mm.GetFilteredMocksByKind(k)
			if err != nil || len(gf) != 0 {
				t.Fatalf("%s GetFilteredMocksByKind(%s) = (%d, %v), want (0, nil)", mode, k, len(gf), err)
			}
			gu, err := mm.GetUnFilteredMocksByKind(k)
			if err != nil || len(gu) != 0 {
				t.Fatalf("%s GetUnFilteredMocksByKind(%s) = (%d, %v), want (0, nil)", mode, k, len(gu), err)
			}
		}
		elapsed := time.Since(t0)
		mm.treesMu.RLock()
		unfAlias := mm.unfilteredByKind[models.REDIS]
		fltAlias := mm.filteredByKind[models.REDIS]
		unfKinds := len(mm.unfilteredByKind)
		fltKinds := len(mm.filteredByKind)
		mm.treesMu.RUnlock()
		if unfAlias == nil || unfAlias.backing != mm.unfiltered || unfAlias.rbt != nil {
			t.Fatalf("%s unfiltered single-kind alias detached on absent-kind read: %+v", mode, unfAlias)
		}
		if fltAlias == nil || fltAlias.backing != mm.filtered || fltAlias.rbt != nil {
			t.Fatalf("%s filtered single-kind alias detached on absent-kind read: %+v", mode, fltAlias)
		}
		if unfKinds != 1 || fltKinds != 1 {
			t.Fatalf("%s absent-kind read polluted byKind maps: unfKinds=%d fltKinds=%d, want 1, 1", mode, unfKinds, fltKinds)
		}
		t.Logf("F1_ABSENT_KIND mode=%s 4_absent_kinds_elapsed=%s unfAlias.rbt=nil fltAlias.rbt=nil", mode, elapsed)
	}

	checkAbsent("non_exact")
	mm.ServeExactPoolWithTrailing("f1-p0", poolNames, nil, nil)
	checkAbsent("exact")
}

// TestTreeDbMemCure_F2_AliasWriterGuardNoPanic verifies every TreeDb writer and
// index-mutation method is a safe no-op on a single-kind backing alias (rbt == nil)
// and leaves the underlying root TreeDb completely untouched.
func TestTreeDbMemCure_F2_AliasWriterGuardNoPanic(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	root := newTreeDbLazyIndexedWithCap(customComparator, 4)
	mk := makeMemCureMock("f2-root-0", models.MySQL, base, models.LifetimePerTest, true, false, "/f2")
	mk.TestModeInfo.ID = 1
	mk.TestModeInfo.SortOrder = 1
	root.insert(mk.TestModeInfo, mk)

	alias := &TreeDb{backing: root}
	alias.hold(map[*models.Mock]struct{}{mk: {}})
	alias.armLazyNameIndex()
	alias.enableNameIndex()
	alias.insert(mk.TestModeInfo, mk)
	alias.insertBatchIncremental([]treeBatchEntry{{key: mk.TestModeInfo, mk: mk}})
	if n := alias.removeBatchIncremental([]models.TestModeInfo{mk.TestModeInfo}); n != 0 {
		t.Fatalf("alias.removeBatchIncremental = %d, want 0", n)
	}
	if alias.delete(mk.TestModeInfo) {
		t.Fatal("alias.delete returned true, want false")
	}
	if ok, _ := alias.deleteMockReturning(mk.TestModeInfo, *mk); ok {
		t.Fatal("alias.deleteMockReturning returned true, want false")
	}
	if alias.deleteByName(mk.Name) {
		t.Fatal("alias.deleteByName returned true, want false")
	}
	if alias.swapValue(mk.TestModeInfo, mk, mk) {
		t.Fatal("alias.swapValue returned true, want false")
	}
	if alias.removeValue(mk.TestModeInfo, mk) {
		t.Fatal("alias.removeValue returned true, want false")
	}
	if ok, _, _ := alias.updateReplacingWithKey(mk.TestModeInfo, mk.TestModeInfo, mk, *mk); ok {
		t.Fatal("alias.updateReplacingWithKey returned true, want false")
	}
	alias.deleteAll()

	if root.size() != 1 {
		t.Fatalf("root.size() after alias writer calls = %d, want 1", root.size())
	}
	if alias.size() != 1 {
		t.Fatalf("alias.size() = %d, want 1", alias.size())
	}
	if alias.trackByName || alias.byName != nil || alias.rbt != nil {
		t.Fatalf("alias mutated: trackByName=%v byName=%v rbt=%v", alias.trackByName, alias.byName, alias.rbt)
	}
}

// TestTreeDbMemCure_F3_RandomParityWithRestageReclaimAndAbsentKind exercises 12
// seeded random sequences mixing mid-run restages (SetMocksWithWindow), window
// reclaims (CommitWindowReclaim), absent-kind reads, updates, deletes, and
// consumed-credit drains, comparing cured single-kind alias+lazy mode against
// eager detached mode step-by-step.
func TestTreeDbMemCure_F3_RandomParityWithRestageReclaimAndAbsentKind(t *testing.T) {
	runArm := func(seed int64, forceEager bool) []string {
		rng := rand.New(rand.NewSource(seed))
		mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
		defer mm.Close()

		mm.SeedRecordedWindows([]models.TestWindow{
			{TestCase: "outer", Start: pms(1000), End: pms(1200)},
			{TestCase: "inner", Start: pms(1010), End: pms(1030)},
			{TestCase: "unrelated", Start: pms(1150), End: pms(1180)},
		})

		kind := models.MySQL
		absentKind := models.Postgres
		if seed%2 == 1 {
			kind = models.HTTP
			absentKind = models.REDIS
		}
		mkMock := func(name string, at time.Time, perTest bool) *models.Mock {
			lt := models.LifetimeSession
			if perTest {
				lt = models.LifetimePerTest
			}
			return &models.Mock{
				Name: name,
				Kind: kind,
				Spec: models.MockSpec{
					Metadata:         map[string]string{"type": "mocks"},
					ReqTimestampMock: at,
					ResTimestampMock: at.Add(100 * time.Microsecond),
				},
				TestModeInfo: models.TestModeInfo{
					Lifetime:        lt,
					LifetimeDerived: true,
					IsFiltered:      perTest,
				},
			}
		}

		detachIfEager := func() {
			if !forceEager {
				return
			}
			mm.treesMu.Lock()
			detachKindAliasLocked(mm.filtered, mm.filteredByKind, "", true)
			detachKindAliasLocked(mm.unfiltered, mm.unfilteredByKind, "", true)
			mm.treesMu.Unlock()
			mm.filtered.enableNameIndex()
			mm.unfiltered.enableNameIndex()
		}

		var trace []string
		for round := 0; round < 4; round++ {
			tag := fmt.Sprintf("r%d", round)
			inName := tag + "-in"
			outName := tag + "-out"
			unfA := tag + "-u0"
			unfB := tag + "-u1"

			mm.SetMocksWithWindow(
				[]*models.Mock{mkMock(inName, pms(1015), true), mkMock(outName, pms(1160), true)},
				[]*models.Mock{mkMock(unfA, pms(900), false), mkMock(unfB, pms(910), false)},
				pms(1000), pms(1200),
			)
			detachIfEager()

			// Absent-kind reads must match and never disturb present-kind views.
			absF, _ := mm.GetFilteredMocksByKind(absentKind)
			absU, _ := mm.GetUnFilteredMocksByKind(absentKind)
			trace = append(trace, fmt.Sprintf("%s:abs=%d/%d", tag, len(absF), len(absU)))

			staged, _ := mm.GetPerTestMocksInWindow()
			var inMk, outMk *models.Mock
			for _, m := range staged {
				if m.Name == inName {
					inMk = m
				} else if m.Name == outName {
					outMk = m
				}
			}
			if inMk != nil && outMk != nil && rng.Intn(2) == 0 {
				delOK := mm.DeleteFilteredMock(*inMk)
				mm.RecordWindowAlternatives(inMk, pms(1000), pms(1200), []*models.Mock{outMk})
				_ = mm.GetConsumedMocks()

				// Restage inner with 1..3 single-kind in-window mocks -> exercises alias + reclaim.
				nInner := 1 + rng.Intn(3)
				innerList := make([]*models.Mock, nInner)
				for j := 0; j < nInner; j++ {
					innerList[j] = mkMock(fmt.Sprintf("%s-inner-%d", tag, j), pms(1011+j), true)
				}
				mm.SetMocksWithWindow(innerList, []*models.Mock{mkMock(unfA, pms(900), false)}, pms(1010), pms(1030))
				detachIfEager()

				rec, recOK := mm.CommitWindowReclaim(inMk, pms(1010), pms(1030))
				recName := ""
				if rec != nil {
					recName = rec.Name
				}
				fltAfter, _ := mm.GetFilteredMocksByKind(kind)
				unfAfter, _ := mm.GetUnFilteredMocksByKind(kind)
				var fNames, uNames []string
				for _, m := range fltAfter {
					fNames = append(fNames, m.Name)
				}
				for _, m := range unfAfter {
					uNames = append(uNames, m.Name)
				}
				var credits []string
				for _, st := range mm.GetConsumedMocks() {
					credits = append(credits, fmt.Sprintf("%s:%s/%s", st.Name, st.CreditTo, st.CreditReplaces))
				}
				slices.Sort(credits)
				trace = append(trace, fmt.Sprintf("%s:del=%v:rec=%v/%s:f=%v:u=%v:c=%v",
					tag, delOK, recOK, recName, fNames, uNames, credits))
			} else {
				// Alternate path: update unfiltered + absent-kind read + lookup.
				uList, _ := mm.GetUnFilteredMocksByKind(kind)
				if len(uList) > 0 {
					orig := uList[0]
					upd := orig.ShallowCopy()
					upd.TestModeInfo.SortOrder += 100
					ok := mm.UpdateUnFilteredMock(orig, upd)
					res, _ := mm.findResidentMockByName(kind, orig.Name)
					resSort := int64(-1)
					if res != nil {
						resSort = res.TestModeInfo.SortOrder
					}
					trace = append(trace, fmt.Sprintf("%s:upd=%v:sort=%d", tag, ok, resSort))
				}
			}
		}
		return trace
	}

	for seed := int64(1); seed <= 12; seed++ {
		want := runArm(seed, true)
		got := runArm(seed, false)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("seed %d parity mismatch:\ngot =%v\nwant=%v", seed, got, want)
		}
	}
}
