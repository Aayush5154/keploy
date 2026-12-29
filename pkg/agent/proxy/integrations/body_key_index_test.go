package integrations

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type bodyKeyTestStore struct {
	MockMemDb
	mu           sync.Mutex
	keep         map[any]any
	restageHooks map[any]func()
	recGen       uint64
	stageEpoch   uint64
	stageGen     uint64
	outsideRev   uint64
	beforeFirst  bool
	closed       bool
	curPause     int
	sched        *models.WindowSchedule
	byName       map[string]*models.Mock
	diskReads    atomic.Int64
}

func newBodyKeyTestStore() *bodyKeyTestStore {
	return &bodyKeyTestStore{
		keep:         make(map[any]any),
		restageHooks: make(map[any]func()),
		recGen:       1,
		stageEpoch:   1,
		stageGen:     1,
		outsideRev:   1,
		byName:       make(map[string]*models.Mock),
	}
}

func (s *bodyKeyTestStore) Keep(slot any, mk func() any) (any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false
	}
	if v, ok := s.keep[slot]; ok {
		return v, true
	}
	v := mk()
	s.keep[slot] = v
	return v, true
}

func (s *bodyKeyTestStore) WhenRestaged(slot any, fn func()) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		fn()
		return
	}
	s.restageHooks[slot] = fn
	s.mu.Unlock()
}

func (s *bodyKeyTestStore) restage() {
	s.mu.Lock()
	s.recGen++
	s.stageEpoch++
	s.outsideRev++
	hooks := make([]func(), 0, len(s.restageHooks))
	for _, fn := range s.restageHooks {
		hooks = append(hooks, fn)
	}
	s.restageHooks = make(map[any]func())
	s.mu.Unlock()
	for _, fn := range hooks {
		fn()
	}
}

func (s *bodyKeyTestStore) RecordedSetGen() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recGen
}

func (s *bodyKeyTestStore) StagingEpoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stageEpoch
}

func (s *bodyKeyTestStore) StructuralStagingGeneration() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stageEpoch
}

func (s *bodyKeyTestStore) StagingGeneration() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stageGen
}

func (s *bodyKeyTestStore) StagingGenerationByKind(models.Kind) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stageGen
}

func (s *bodyKeyTestStore) MockSpent(string) bool { return false }

func (s *bodyKeyTestStore) consumeBump() {
	s.mu.Lock()
	s.stageGen++
	s.outsideRev++
	s.mu.Unlock()
}

func (s *bodyKeyTestStore) OutsidePoolRevision(models.Kind) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.outsideRev, true
}

func (s *bodyKeyTestStore) BeforeFirstTest() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.beforeFirst
}

var _ RunPlacer = (*bodyKeyTestStore)(nil)

func (s *bodyKeyTestStore) RunPlace() models.RunPlace {
	s.mu.Lock()
	defer s.mu.Unlock()
	return models.RunPlace{
		Windows: s.sched,
		Reached: s.curPause * 2,
	}
}

func (s *bodyKeyTestStore) RunPlaceChanged() <-chan struct{} { return nil }
func (s *bodyKeyTestStore) IdleUntilRunPlaceChanges(<-chan struct{}, func() func()) (func(), bool) {
	return nil, false
}
func (s *bodyKeyTestStore) OpenTestRecordings() []*models.Mock    { return nil }
func (s *bodyKeyTestStore) ClaimHold(string) bool                 { return false }
func (s *bodyKeyTestStore) IsTestWindowActive() bool              { return false }
func (s *bodyKeyTestStore) GetTestWindow() (time.Time, time.Time) { return time.Time{}, time.Time{} }

func (s *bodyKeyTestStore) LoadWindowMockByName(_ models.Kind, targetName string) (*models.Mock, error) {
	s.diskReads.Add(1)
	s.mu.Lock()
	m := s.byName[targetName]
	s.mu.Unlock()
	return m, nil
}

func makeBodyKeyMock(name, body string, ts time.Time) *models.Mock {
	return &models.Mock{
		Name: name,
		Kind: models.HTTP2,
		Spec: models.MockSpec{
			ReqTimestampMock: ts,
			HTTP2Req: &models.HTTP2Req{
				Method:    "POST",
				URL:       "/own/find",
				Authority: "orders.svc:443",
				Body:      body,
			},
		},
	}
}

func extractTestJSONBodyKey(m *models.Mock) BodyKeyExtracted {
	if m == nil || m.Spec.HTTP2Req == nil {
		return BodyKeyExtracted{Skip: true}
	}
	body := []byte(m.Spec.HTTP2Req.Body)
	kr := ComputeCanonicalJSONBodyKey([]byte("POST:/own/find"), body, BodyKeyJSONOpts{})
	if !kr.OK {
		return BodyKeyExtracted{Unindexed: true, RecUnix: m.Spec.ReqTimestampMock.UnixNano()}
	}
	rawSum := sha256.Sum256(body)
	tplHash := sha256.New()
	_, _ = tplHash.Write(kr.FullSHA256[:])
	_, _ = tplHash.Write(kr.DateWeekdayHash[:])
	var td [32]byte
	tplHash.Sum(td[:0])
	return BodyKeyExtracted{
		PrimaryKey:      kr.PrimaryKey,
		HasCoarseKey:    kr.NonOpaqueIDCount > 0,
		CoarseKey:       kr.CoarseKey,
		RawHash:         binary.LittleEndian.Uint64(rawSum[:8]),
		HasTemplateHash: true,
		TemplateHash:    td,
		RecUnix:         m.Spec.ReqTimestampMock.UnixNano(),
	}
}

func TestBodyKeyIndex_TableSizesShapesCollisionAndCap(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)

	t.Run("single_body_sizes_1900_7600_30000_disk_read_counter", func(t *testing.T) {
		for _, n := range []int{1900, 7600, 30000} {
			t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
				store := newBodyKeyTestStore()
				mocks := make([]*models.Mock, n)
				for i := 0; i < n; i++ {
					status := "open"
					if i%2 == 1 {
						status = "closed"
					}
					body := fmt.Sprintf(
						`{"request_id":"req-%07d","filters":[{"field":"created_at","op":"gte","value":"2026-12-28"},{"field":"status","op":"eq","value":"%s"}]}`,
						2000000+i, status,
					)
					mk := makeBodyKeyMock(fmt.Sprintf("rec-%05d", i), body, baseTime.Add(time.Duration(i)*time.Millisecond))
					mocks[i] = mk
					store.byName[mk.Name] = mk
				}

				var stats BodyKeyStats
				core, logs := observer.New(zap.DebugLevel)
				logger := zap.New(core)
				var streamPasses atomic.Int64

				cfg := BodyKeyConfig{
					Kind:     models.HTTP2,
					ViewTag:  "read",
					RouteKey: fmt.Sprintf("POST:/own/find:%d", n),
					Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
						streamPasses.Add(1)
						for _, m := range mocks {
							if !visit(m) {
								return nil
							}
						}
						return nil
					},
					Extract: extractTestJSONBodyKey,
					Stats:   &stats,
					Logger:  logger,
				}

				// Build in ONE pass via WrapStreamWithBodyKeyBuilder (no extra walk on call 1).
				wrapped := WrapStreamWithBodyKeyBuilder(store, cfg)
				if err := wrapped(ctx, func(*models.Mock) bool { return true }); err != nil {
					t.Fatalf("wrapped build(n=%d): %v", n, err)
				}
				if streamPasses.Load() != 1 {
					t.Fatalf("n=%d: want 1 single-pass stream build, got %d", n, streamPasses.Load())
				}

				idx, ok := GetBodyKeyIndex(store, cfg)
				if !ok || idx == nil {
					t.Fatalf("GetBodyKeyIndex(n=%d) missed after single-pass build", n)
				}
				if idx.IsOverCap() || idx.EstimatedBytes() > DefaultBodyKeyMaxRouteBytes {
					t.Fatalf("n=%d must fit within 4 MiB route cap: overCap=%v est=%d", n, idx.IsOverCap(), idx.EstimatedBytes())
				}

				// 1,300 sequential calls: disk reads strictly bounded (<=64/call, actual 1/call).
				const calls = 1300
				for i := 0; i < calls; i++ {
					beforeReads := store.diskReads.Load()
					idx2, ok2, err2 := LoadBodyKeyIndex(ctx, store, cfg)
					if err2 != nil || !ok2 || idx2 != idx {
						t.Fatalf("cached load %d failed: ok=%v err=%v", i, ok2, err2)
					}
					live := []byte(fmt.Sprintf(
						`{"request_id":"req-%07d","filters":[{"field":"created_at","op":"gte","value":"2026-12-28"},{"field":"status","op":"eq","value":"open"}]}`,
						9000000+i,
					))
					kr := ComputeCanonicalJSONBodyKey([]byte("POST:/own/find"), live, BodyKeyJSONOpts{})
					res := idx2.Lookup(BodyKeyQuery{PrimaryKey: kr.PrimaryKey}, &stats, logger)
					if res.Fallback || !res.HitPrimary {
						t.Fatalf("n=%d call %d: want primary hit without fallback, got %+v", n, i, res)
					}
					if res.BucketCount != n/2 {
						t.Fatalf("n=%d call %d: want bucket count %d, got %d", n, i, n/2, res.BucketCount)
					}
					loaded, lErr := LoadBodyKeyCandidates(ctx, store, idx2, res.CandidatePositions, BodyKeyLoadOpts{
						Limit: MaxBodyKeyLoadLimit,
						Stats: &stats,
					})
					if lErr != nil || len(loaded) != 1 || loaded[0].Name != "rec-00000" {
						t.Fatalf("n=%d call %d: want single candidate rec-00000, got len=%d err=%v", n, i, len(loaded), lErr)
					}
					callReads := store.diskReads.Load() - beforeReads
					if callReads > MaxBodyKeyLoadLimit {
						t.Fatalf("n=%d call %d: disk reads %d exceeded cap %d", n, i, callReads, MaxBodyKeyLoadLimit)
					}
					// Simulate consuming a recording on every call (bumping StagingGeneration
					// and OutsidePoolRevision while StructuralStagingGeneration stays fixed).
					store.consumeBump()
				}
				if builds := stats.Builds.Load(); builds != 1 {
					t.Fatalf("n=%d: consuming %d recordings must keep exactly 1 build, got %d", n, calls, builds)
				}
				if entries := BodyKeyStoreEntryCount(store); entries != 1 {
					t.Fatalf("n=%d: consuming %d recordings must leave exactly 1 cache entry, got %d", n, calls, entries)
				}
				if streamPasses.Load() != 1 {
					t.Fatalf("n=%d: expected zero extra stream walks during %d calls, got %d", n, calls, streamPasses.Load())
				}
				if totalReads := store.diskReads.Load(); totalReads != calls {
					t.Fatalf("n=%d: want exactly %d targeted disk reads (1/call), got %d", n, calls, totalReads)
				}
				if hits := stats.KeyHits.Load(); hits != calls {
					t.Fatalf("n=%d: want %d key hits, got %d", n, calls, hits)
				}
				if logs.FilterMessage("body-key index lookup hit").Len() == 0 {
					t.Fatalf("n=%d: expected debug hit log entry", n)
				}
			})
		}
	})

	t.Run("5000_different_customers_at_30000_disk_read_counter", func(t *testing.T) {
		const (
			numCustomers = 5000
			recsPerCust  = 6
			total        = numCustomers * recsPerCust
		)
		store := newBodyKeyTestStore()
		mocks := make([]*models.Mock, total)
		for i := 0; i < total; i++ {
			custIdx := i % numCustomers
			body := fmt.Sprintf(
				`{"request_id":"req-%07d","customer":"cust-%04d","filters":[{"field":"created_at","op":"gte","value":"2026-12-28"},{"field":"status","op":"eq","value":"open"}]}`,
				2000000+i, custIdx,
			)
			mk := makeBodyKeyMock(fmt.Sprintf("c%04d-r%02d", custIdx, i/numCustomers), body, baseTime.Add(time.Duration(i)*time.Millisecond))
			mocks[i] = mk
			store.byName[mk.Name] = mk
		}

		var stats BodyKeyStats
		cfg := BodyKeyConfig{
			Kind:     models.HTTP2,
			ViewTag:  "read",
			RouteKey: "POST:/own/find:5000cust",
			Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
				for _, m := range mocks {
					if !visit(m) {
						return nil
					}
				}
				return nil
			},
			Extract: extractTestJSONBodyKey,
			Stats:   &stats,
		}

		idx, ok, err := LoadBodyKeyIndex(ctx, store, cfg)
		if err != nil || !ok || idx == nil {
			t.Fatalf("LoadBodyKeyIndex(5000cust): ok=%v err=%v", ok, err)
		}
		if idx.IsOverCap() || idx.EstimatedBytes() > DefaultBodyKeyMaxRouteBytes {
			t.Fatalf("5000cust at 30000 must stay under 4 MiB cap: overCap=%v est=%d", idx.IsOverCap(), idx.EstimatedBytes())
		}

		const calls = 1300
		for i := 0; i < calls; i++ {
			custIdx := (i * 17) % numCustomers
			beforeReads := store.diskReads.Load()
			live := []byte(fmt.Sprintf(
				`{"request_id":"req-%07d","customer":"cust-%04d","filters":[{"field":"created_at","op":"gte","value":"2026-12-29"},{"field":"status","op":"eq","value":"open"}]}`,
				9500000+i, custIdx,
			))
			kr := ComputeCanonicalJSONBodyKey([]byte("POST:/own/find"), live, BodyKeyJSONOpts{})
			res := idx.Lookup(BodyKeyQuery{PrimaryKey: kr.PrimaryKey}, &stats, nil)
			if res.Fallback || !res.HitPrimary {
				t.Fatalf("call %d cust %d: want hit without fallback, got %+v", i, custIdx, res)
			}
			if res.BucketCount != recsPerCust {
				t.Fatalf("call %d cust %d: want bucket count %d, got %d", i, custIdx, recsPerCust, res.BucketCount)
			}
			loaded, lErr := LoadBodyKeyCandidates(ctx, store, idx, res.CandidatePositions, BodyKeyLoadOpts{
				Limit: MaxBodyKeyLoadLimit,
				Stats: &stats,
			})
			wantFirst := fmt.Sprintf("c%04d-r00", custIdx)
			if lErr != nil || len(loaded) != recsPerCust || loaded[0].Name != wantFirst {
				t.Fatalf("call %d cust %d: want all %d bucket candidates starting with %s, got len=%d err=%v", i, custIdx, recsPerCust, wantFirst, len(loaded), lErr)
			}
			if callReads := store.diskReads.Load() - beforeReads; callReads > MaxBodyKeyLoadLimit {
				t.Fatalf("call %d cust %d: disk reads %d exceeded cap %d", i, custIdx, callReads, MaxBodyKeyLoadLimit)
			}
		}
		if store.diskReads.Load() != calls*recsPerCust {
			t.Fatalf("5000cust %d calls: want %d disk reads (%d/call <=64), got %d", calls, calls*recsPerCust, recsPerCust, store.diskReads.Load())
		}
	})

	t.Run("loader_present_pause_first_recorded_order_and_64_cap", func(t *testing.T) {
		windows := []models.TestWindow{
			{TestCase: "t1", Start: baseTime.Add(10 * time.Second), End: baseTime.Add(20 * time.Second)},
			{TestCase: "t2", Start: baseTime.Add(40 * time.Second), End: baseTime.Add(50 * time.Second)},
		}
		sched := models.NewWindowSchedule(windows)
		store := newBodyKeyTestStore()
		store.sched = sched
		store.curPause = 2 // pause after t2 (>=50s)

		var forcedKey [16]byte
		forcedKey[0] = 0x42
		mocks := make([]*models.Mock, 0, 80)
		// 50 recordings in pause 1 (22s..22.05s) and 30 recordings in pause 2 (55s..55.03s).
		for i := 0; i < 50; i++ {
			mk := makeBodyKeyMock(fmt.Sprintf("p1-%02d", i), `{"v":"x"}`, baseTime.Add(22*time.Second+time.Duration(i)*time.Millisecond))
			mocks = append(mocks, mk)
			store.byName[mk.Name] = mk
		}
		for i := 0; i < 30; i++ {
			mk := makeBodyKeyMock(fmt.Sprintf("p2-%02d", i), `{"v":"x"}`, baseTime.Add(55*time.Second+time.Duration(i)*time.Millisecond))
			mocks = append(mocks, mk)
			store.byName[mk.Name] = mk
		}

		b := NewBodyKeyBuilder(store, BodyKeyConfig{
			Kind:     models.HTTP2,
			ViewTag:  "read",
			RouteKey: "POST:/pause-order",
			Extract: func(m *models.Mock) BodyKeyExtracted {
				return BodyKeyExtracted{
					PrimaryKey: forcedKey,
					RecUnix:    m.Spec.ReqTimestampMock.UnixNano(),
				}
			},
		})
		for _, m := range mocks {
			b.Add(m)
		}
		idx, ok := b.Commit()
		if !ok || idx == nil {
			t.Fatalf("builder commit failed")
		}
		allPos := make([]uint32, idx.NumRecs())
		for i := range allPos {
			allPos[i] = uint32(i)
		}
		loaded, err := LoadBodyKeyCandidates(ctx, store, idx, allPos, BodyKeyLoadOpts{
			Limit:             100, // must clamp to 64
			PresentPauseFirst: true,
		})
		if err != nil {
			t.Fatalf("LoadBodyKeyCandidates: %v", err)
		}
		if len(loaded) != MaxBodyKeyLoadLimit {
			t.Fatalf("want hard 64 cap, got %d", len(loaded))
		}
		// First 30 must be p2-00..p2-29 (present pause, recorded order); next 34 must be p1-00..p1-33.
		for i := 0; i < 30; i++ {
			want := fmt.Sprintf("p2-%02d", i)
			if loaded[i].Name != want {
				t.Fatalf("pos %d: want %s, got %s", i, want, loaded[i].Name)
			}
		}
		for i := 0; i < 34; i++ {
			want := fmt.Sprintf("p1-%02d", i)
			if loaded[30+i].Name != want {
				t.Fatalf("pos %d: want %s, got %s", 30+i, want, loaded[30+i].Name)
			}
		}
		if store.diskReads.Load() != MaxBodyKeyLoadLimit {
			t.Fatalf("want exactly 64 disk reads, got %d", store.diskReads.Load())
		}
	})

	t.Run("lookup_present_pause_first_small_and_large_buckets", func(t *testing.T) {
		windows := []models.TestWindow{
			{TestCase: "t1", Start: baseTime.Add(10 * time.Second), End: baseTime.Add(20 * time.Second)},
			{TestCase: "t2", Start: baseTime.Add(40 * time.Second), End: baseTime.Add(50 * time.Second)},
		}
		sched := models.NewWindowSchedule(windows)
		for _, tc := range []struct {
			name string
			p1   int
			p2   int
		}{
			{name: "small_bucket_20", p1: 10, p2: 10},
			{name: "large_bucket_120", p1: 60, p2: 60},
		} {
			t.Run(tc.name, func(t *testing.T) {
				store := newBodyKeyTestStore()
				store.sched = sched
				store.curPause = 2
				mocks := make([]*models.Mock, 0, tc.p1+tc.p2)
				for i := 0; i < tc.p1; i++ {
					body := fmt.Sprintf(`{"request_id":"req-p1-%03d","status":"open"}`, i)
					mk := makeBodyKeyMock(fmt.Sprintf("p1-%02d", i), body, baseTime.Add(22*time.Second+time.Duration(i)*time.Millisecond))
					mocks = append(mocks, mk)
					store.byName[mk.Name] = mk
				}
				for i := 0; i < tc.p2; i++ {
					body := fmt.Sprintf(`{"request_id":"req-p2-%03d","status":"open"}`, i)
					mk := makeBodyKeyMock(fmt.Sprintf("p2-%02d", i), body, baseTime.Add(55*time.Second+time.Duration(i)*time.Millisecond))
					mocks = append(mocks, mk)
					store.byName[mk.Name] = mk
				}
				cfg := BodyKeyConfig{
					Kind:     models.HTTP2,
					ViewTag:  "read",
					RouteKey: "POST:/pause-lookup/" + tc.name,
					Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
						for _, m := range mocks {
							if !visit(m) {
								return nil
							}
						}
						return nil
					},
					Extract: extractTestJSONBodyKey,
				}
				idx, ok, err := LoadBodyKeyIndex(ctx, store, cfg)
				if err != nil || !ok || idx == nil {
					t.Fatalf("LoadBodyKeyIndex: ok=%v err=%v", ok, err)
				}
				live := []byte(`{"request_id":"req-live-999","status":"open"}`)
				kr := ComputeCanonicalJSONBodyKey([]byte("POST:/own/find"), live, BodyKeyJSONOpts{})
				res := idx.Lookup(BodyKeyQuery{PrimaryKey: kr.PrimaryKey}, nil, nil)
				if res.Fallback || !res.HitPrimary {
					t.Fatalf("expected primary hit, got %+v", res)
				}
				if tc.p1+tc.p2 <= bodyKeySmallBucketCap && len(res.CandidatePositions) != tc.p1+tc.p2 {
					t.Fatalf("small bucket must surface all %d members, got %d", tc.p1+tc.p2, len(res.CandidatePositions))
				}
				loaded, lErr := LoadBodyKeyCandidates(ctx, store, idx, res.CandidatePositions, BodyKeyLoadOpts{
					Limit:             MaxBodyKeyLoadLimit,
					PresentPauseFirst: true,
				})
				if lErr != nil || len(loaded) == 0 {
					t.Fatalf("LoadBodyKeyCandidates: len=%d err=%v", len(loaded), lErr)
				}
				if loaded[0].Name != "p2-00" {
					t.Fatalf("present pause recording p2-00 must lead ahead of p1-00, got %s", loaded[0].Name)
				}
			})
		}
	})

	t.Run("singleflight_leader_panic_and_cancel_do_not_hang_or_fail_waiters", func(t *testing.T) {
		mocks := []*models.Mock{
			makeBodyKeyMock("ok-0", `{"request_id":"req-1","status":"open"}`, baseTime),
		}

		// Subcase 1: leader panics inside Stream; waiter must wake cleanly and next build must succeed.
		storePanic := newBodyKeyTestStore()
		var panicStats BodyKeyStats
		var panicOnce atomic.Bool
		started := make(chan struct{})
		release := make(chan struct{})
		cfgPanic := BodyKeyConfig{
			Kind:     models.HTTP2,
			ViewTag:  "read",
			RouteKey: "POST:/sf-panic",
			Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
				if panicOnce.CompareAndSwap(false, true) {
					close(started)
					<-release
					panic("simulated stream panic")
				}
				for _, m := range mocks {
					if !visit(m) {
						return nil
					}
				}
				return nil
			},
			Extract: extractTestJSONBodyKey,
			Stats:   &panicStats,
		}

		leaderDone := make(chan any, 1)
		go func() {
			defer func() { leaderDone <- recover() }()
			_, _, _ = LoadBodyKeyIndex(ctx, storePanic, cfgPanic)
		}()
		<-started

		waiterDone := make(chan error, 1)
		go func() {
			_, ok, err := LoadBodyKeyIndex(ctx, storePanic, cfgPanic)
			if err != nil {
				waiterDone <- fmt.Errorf("waiter got unexpected err=%v", err)
				return
			}
			if ok {
				waiterDone <- fmt.Errorf("waiter expected fallback ok=false after leader panic")
				return
			}
			waiterDone <- nil
		}()
		for panicStats.SingleflightWaits.Load() == 0 {
			runtime.Gosched()
		}
		close(release)

		if rec := <-leaderDone; rec == nil {
			t.Fatalf("expected leader panic to propagate to leader caller")
		}
		if err := <-waiterDone; err != nil {
			t.Fatalf("waiter after leader panic: %v", err)
		}
		idxNext, okNext, errNext := LoadBodyKeyIndex(ctx, storePanic, cfgPanic)
		if errNext != nil || !okNext || idxNext == nil {
			t.Fatalf("subsequent build after leader panic must succeed: ok=%v err=%v", okNext, errNext)
		}

		// Subcase 2: leader cancels ctx mid-stream; live waiter must not receive context.Canceled.
		storeCancel := newBodyKeyTestStore()
		var cancelStats BodyKeyStats
		startedC := make(chan struct{})
		leaderCtx, cancelLeader := context.WithCancel(ctx)
		cfgCancel := BodyKeyConfig{
			Kind:     models.HTTP2,
			ViewTag:  "read",
			RouteKey: "POST:/sf-cancel",
			Stream: func(sctx context.Context, visit func(m *models.Mock) bool) error {
				close(startedC)
				<-sctx.Done()
				return sctx.Err()
			},
			Extract: extractTestJSONBodyKey,
			Stats:   &cancelStats,
		}
		leaderErrCh := make(chan error, 1)
		go func() {
			_, _, err := LoadBodyKeyIndex(leaderCtx, storeCancel, cfgCancel)
			leaderErrCh <- err
		}()
		<-startedC
		waiterErrCh := make(chan error, 1)
		go func() {
			_, _, err := LoadBodyKeyIndex(ctx, storeCancel, cfgCancel)
			waiterErrCh <- err
		}()
		for cancelStats.SingleflightWaits.Load() == 0 {
			runtime.Gosched()
		}
		cancelLeader()
		if err := <-leaderErrCh; err == nil {
			t.Fatalf("canceled leader expected ctx.Err()")
		}
		if err := <-waiterErrCh; err != nil {
			t.Fatalf("live waiter must not receive canceled leader's error, got %v", err)
		}
	})

	t.Run("hash_collision_surfaces_all_distinct_candidates", func(t *testing.T) {
		var forcedKey [16]byte
		forcedKey[0] = 0xAB
		m1 := makeBodyKeyMock("cust-A", `{"customer":"A"}`, baseTime)
		m2 := makeBodyKeyMock("cust-B", `{"customer":"B"}`, baseTime.Add(time.Second))
		mocks := []*models.Mock{m1, m2}

		store := newBodyKeyTestStore()
		cfg := BodyKeyConfig{
			Kind:     models.HTTP2,
			ViewTag:  "read",
			RouteKey: "POST:/collision",
			Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
				for _, m := range mocks {
					if !visit(m) {
						return nil
					}
				}
				return nil
			},
			Extract: func(m *models.Mock) BodyKeyExtracted {
				td := sha256.Sum256([]byte(m.Spec.HTTP2Req.Body))
				return BodyKeyExtracted{
					PrimaryKey:      forcedKey,
					HasTemplateHash: true,
					TemplateHash:    td,
					RecUnix:         m.Spec.ReqTimestampMock.UnixNano(),
				}
			},
		}

		idx, ok, err := LoadBodyKeyIndex(ctx, store, cfg)
		if err != nil || !ok || idx == nil {
			t.Fatalf("LoadBodyKeyIndex(collision): ok=%v err=%v", ok, err)
		}
		res := idx.Lookup(BodyKeyQuery{PrimaryKey: forcedKey}, nil, nil)
		if res.Fallback || !res.HitPrimary {
			t.Fatalf("collision lookup must hit without fallback: %+v", res)
		}
		if len(res.CandidateNames) != 2 || res.CandidateNames[0] != "cust-A" || res.CandidateNames[1] != "cust-B" {
			t.Fatalf("collision must return both candidates so full comparison decides, got %v", res.CandidateNames)
		}
	})

	t.Run("over_byte_cap_returns_fallback_and_logs_once", func(t *testing.T) {
		const n = 500
		mocks := make([]*models.Mock, n)
		for i := 0; i < n; i++ {
			mocks[i] = makeBodyKeyMock(
				fmt.Sprintf("rec-%05d", i),
				fmt.Sprintf(`{"request_id":"req-%d","customer":"cust-%05d"}`, i, i),
				baseTime.Add(time.Duration(i)*time.Millisecond),
			)
		}
		store := newBodyKeyTestStore()
		var stats BodyKeyStats
		core, logs := observer.New(zap.InfoLevel)
		logger := zap.New(core)
		cfg := BodyKeyConfig{
			Kind:          models.HTTP2,
			ViewTag:       "read",
			RouteKey:      "POST:/overcap",
			MaxRouteBytes: 4096,
			Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
				for _, m := range mocks {
					if !visit(m) {
						return nil
					}
				}
				return nil
			},
			Extract: extractTestJSONBodyKey,
			Stats:   &stats,
			Logger:  logger,
		}

		for i := 0; i < 5; i++ {
			idx, ok, err := LoadBodyKeyIndex(ctx, store, cfg)
			if err != nil || !ok || idx == nil {
				t.Fatalf("call %d: expected cached over-cap sentinel, got ok=%v err=%v", i, ok, err)
			}
			if !idx.IsOverCap() {
				t.Fatalf("call %d: expected OverCap=true", i)
			}
			res := idx.Lookup(BodyKeyQuery{}, &stats, logger)
			if !res.Fallback {
				t.Fatalf("call %d: over-cap lookup must return Fallback=true (never refuse)", i)
			}
		}
		if stats.Builds.Load() != 1 || stats.OverCapBuilds.Load() != 1 {
			t.Fatalf("want 1 build and 1 over-cap build, got builds=%d overCap=%d", stats.Builds.Load(), stats.OverCapBuilds.Load())
		}
		if gotLogs := logs.FilterMessage("body-key index exceeded route byte cap; falling back to scan").Len(); gotLogs != 1 {
			t.Fatalf("want exactly 1 over-cap notice, got %d", gotLogs)
		}
	})

	t.Run("singleflight_restage_and_debug_miss_stats", func(t *testing.T) {
		const n = 400
		mocks := make([]*models.Mock, n)
		for i := 0; i < n; i++ {
			mocks[i] = makeBodyKeyMock(
				fmt.Sprintf("sf-%04d", i),
				fmt.Sprintf(`{"request_id":"req-%d","status":"open"}`, i),
				baseTime.Add(time.Duration(i)*time.Millisecond),
			)
		}
		store := newBodyKeyTestStore()
		var stats BodyKeyStats
		gate := make(chan struct{})
		started := make(chan struct{}, 1)
		cfg := BodyKeyConfig{
			Kind:     models.HTTP2,
			ViewTag:  "read",
			RouteKey: "POST:/sf",
			Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
				select {
				case started <- struct{}{}:
				default:
				}
				<-gate
				for _, m := range mocks {
					if !visit(m) {
						return nil
					}
				}
				return nil
			},
			Extract: extractTestJSONBodyKey,
			Stats:   &stats,
		}

		const workers = 32
		var wg sync.WaitGroup
		idxs := make([]*BodyKeyIndex, workers)
		errs := make([]error, workers)
		for i := 0; i < workers; i++ {
			i := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				idx, ok, err := LoadBodyKeyIndex(ctx, store, cfg)
				if err != nil {
					errs[i] = err
					return
				}
				if !ok || idx == nil {
					errs[i] = fmt.Errorf("worker %d got ok=%v idx=%v", i, ok, idx)
					return
				}
				idxs[i] = idx
			}()
		}
		<-started
		close(gate)
		wg.Wait()

		for i := 0; i < workers; i++ {
			if errs[i] != nil {
				t.Fatalf("worker %d failed: %v", i, errs[i])
			}
			if idxs[i] != idxs[0] {
				t.Fatalf("worker %d received distinct index instance", i)
			}
		}
		if stats.Builds.Load() != 1 {
			t.Fatalf("singleflight must build once across %d concurrent callers, got %d", workers, stats.Builds.Load())
		}

		store.restage()
		cfgFast := cfg
		cfgFast.Stream = func(_ context.Context, visit func(m *models.Mock) bool) error {
			for _, m := range mocks {
				if !visit(m) {
					return nil
				}
			}
			return nil
		}
		idxAfter, okAfter, errAfter := LoadBodyKeyIndex(ctx, store, cfgFast)
		if errAfter != nil || !okAfter || idxAfter == nil {
			t.Fatalf("post-restage load failed: ok=%v err=%v", okAfter, errAfter)
		}
		if idxAfter == idxs[0] {
			t.Fatalf("post-restage load must not return stale pre-restage index")
		}
		if stats.Builds.Load() != 2 {
			t.Fatalf("expected 2nd build after restage, got %d", stats.Builds.Load())
		}

		coreM, logsM := observer.New(zap.DebugLevel)
		loggerM := zap.New(coreM)
		var missKey [16]byte
		missKey[15] = 0x77
		resMiss := idxAfter.Lookup(BodyKeyQuery{PrimaryKey: missKey}, &stats, loggerM)
		if resMiss.Fallback || resMiss.HitPrimary {
			t.Fatalf("expected clean miss, got %+v", resMiss)
		}
		if stats.KeyMisses.Load() != 1 {
			t.Fatalf("want 1 key miss, got %d", stats.KeyMisses.Load())
		}
		if logsM.FilterMessage("body-key index lookup miss").Len() != 1 {
			t.Fatalf("expected 1 debug miss log")
		}
		exactBody := []byte(`{"request_id":"req-250","status":"open"}`)
		krExact := ComputeCanonicalJSONBodyKey([]byte("POST:/own/find"), exactBody, BodyKeyJSONOpts{})
		rawSum := sha256.Sum256(exactBody)
		resExact := idxAfter.Lookup(BodyKeyQuery{
			PrimaryKey: krExact.PrimaryKey,
			HasRawHash: true,
			RawHash:    binary.LittleEndian.Uint64(rawSum[:8]),
		}, &stats, loggerM)
		if resExact.Fallback || !resExact.HitPrimary || len(resExact.ExactCandidateNames) != 1 || resExact.ExactCandidateNames[0] != "sf-0250" {
			t.Fatalf("expected exact candidate sf-0250, got %+v", resExact)
		}
	})
}
