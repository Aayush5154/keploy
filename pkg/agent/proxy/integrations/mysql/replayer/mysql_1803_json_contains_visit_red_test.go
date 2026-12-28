package replayer_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

type countedJSONContainsDB struct {
	*proxy.MockManager
	streamCalls atomic.Int64
	streamMocks atomic.Int64
}

func (c *countedJSONContainsDB) StreamWindowOffHeapCohort(kind models.Kind, keys []string, chunkSize int, visit func(chunk []*models.Mock) bool) error {
	c.streamCalls.Add(1)
	return c.MockManager.StreamWindowOffHeapCohort(kind, keys, chunkSize, func(chunk []*models.Mock) bool {
		c.streamMocks.Add(int64(len(chunk)))
		return visit(chunk)
	})
}

func (c *countedJSONContainsDB) StreamWindowOffHeapCohortPartitioned(
	kind models.Kind,
	keys []string,
	chunkSize int,
	deferName func(name string) bool,
	visitPrimary func(chunk []*models.Mock) bool,
	between func() bool,
	visitDeferred func(chunk []*models.Mock) bool,
) error {
	c.streamCalls.Add(1)
	return c.MockManager.StreamWindowOffHeapCohortPartitioned(kind, keys, chunkSize, deferName,
		func(chunk []*models.Mock) bool {
			c.streamMocks.Add(int64(len(chunk)))
			return visitPrimary(chunk)
		},
		between,
		func(chunk []*models.Mock) bool {
			c.streamMocks.Add(int64(len(chunk)))
			return visitDeferred(chunk)
		},
	)
}

type jsonContainsVisitEnv struct {
	db             *countedJSONContainsDB
	diskLoads      *atomic.Int64
	rangeKeyVisits *atomic.Int64
	rangeAllVisits *atomic.Int64
	totalMocks     int
}

func (e *jsonContainsVisitEnv) snapshot() (loads, keyVis, allVis, streams, streamM int64) {
	return e.diskLoads.Load(), e.rangeKeyVisits.Load(), e.rangeAllVisits.Load(),
		e.db.streamCalls.Load(), e.db.streamMocks.Load()
}

// TestMySQL_JSONContainsPrepared_GapAndOpen_VisitCounterRed verifies that on
// a giant off-heap cohort of prepared JSON_CONTAINS(tag, ?) reads with today's
// date in BOTH between-tests (gap) and open-test (T2 open with 5 own rows on
// the same shape) states, without marks, with 6 marked recordings in test 5,
// and with 5 outside marked recordings:
//   - 200 concurrent callers carrying a recorded UUID present across pauses
//     (>64 recordings of the same UUID, matching repeated-pause traffic) get
//     200/200 own rows WITHOUT walking the shape per caller;
//   - 200 concurrent callers carrying a mix (11 in current pause + 89 recorded
//     once in another pause + 100 never recorded) get the right answers
//     WITHOUT walking the shape per caller;
//   - 200 concurrent callers with never-recorded UUIDs stay O(1).
//
// Visit and disk-load counters are asserted directly so the test catches
// O(callers * N) shape walks reliably under both normal and -race builds.
func TestMySQL_JSONContainsPrepared_GapAndOpen_VisitCounterRed(t *testing.T) {
	ctx := context.Background()
	recBase := time.Date(2026, 12, 27, 17, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 28, 17, 0, 0, 0, time.UTC)
	const (
		prepSQL        = "SELECT value FROM own WHERE JSON_CONTAINS(tag, ?) AND made<?"
		numPauses      = 10
		sharedPerPause = 10   // 10 * 10 = 100 (>64 giant bucket cap) for recorded UUID 1500001
		p1UniqCount    = 4150 // >4,096 giant threshold inside pause 1 alone
		otherUniqCount = 100  // per pause for pauses 2..10
	)
	const totalBackground = numPauses*sharedPerPause + p1UniqCount + (numPauses-1)*otherUniqCount // 5,150 off-heap mocks (>4,096)
	sharedUID := r11UUID(1500001)

	mkRec := func(name, uid, rowVal string, ts time.Time, sortOrd int64) *models.Mock {
		p0 := fmt.Sprintf(`{"ids":["%s"]}`, uid)
		m := mkCountedSelectExecMock(
			name,
			prepSQL,
			[]mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: p0},
				{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-27"},
			},
			rowVal,
			ts,
			sortOrd,
		)
		m.Spec.Metadata["database"] = "shop"
		m.Spec.Metadata["connID"] = "c1"
		m.TestModeInfo.Lifetime = models.LifetimeSession
		return m
	}

	mkLive := func(uid string) (mysql.Request, *wire.DecodeContext) {
		p0 := fmt.Sprintf(`{"ids":["%s"]}`, uid)
		req, dc := mkPauseExecLive(prepSQL, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: p0},
			{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-28"},
		})
		dc.Database = "shop"
		return req, dc
	}

	type markMode struct {
		name            string
		t5Marks         int
		outsideMarks    int
		onlyP1InGapPool bool
		openT2          bool
	}
	modes := []markMode{
		{name: "gap_no_marks", t5Marks: 0, outsideMarks: 0, onlyP1InGapPool: false, openT2: false},
		{name: "gap_t5_6marks_p1_only", t5Marks: 6, outsideMarks: 0, onlyP1InGapPool: true, openT2: false},
		{name: "gap_outside_5marks", t5Marks: 0, outsideMarks: 5, onlyP1InGapPool: false, openT2: false},
		{name: "open_t2_5own_t5_6marks", t5Marks: 6, outsideMarks: 0, onlyP1InGapPool: false, openT2: true},
	}

	buildEnv := func(t *testing.T, mmode markMode) *jsonContainsVisitEnv {
		t.Helper()
		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
		if err != nil {
			t.Fatalf("NewDiskMocksWithBudget: %v", err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(16 << 20)
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		// 10 test windows T1..T10 separated by 10 pauses of 20s each:
		// T_k: [base + k*30s, base + k*30s + 5s], Pause_k: [base + k*30s + 6s .. +28s].
		wins := make([]models.TestWindow, 0, numPauses)
		for k := 0; k < numPauses; k++ {
			tStart := recBase.Add(time.Duration(k*30+10) * time.Second)
			wins = append(wins, models.TestWindow{
				TestCase: fmt.Sprintf("T%d", k+1),
				Start:    tStart,
				End:      tStart.Add(5 * time.Second),
			})
		}

		allBGNames := make([]string, 0, totalBackground+mmode.outsideMarks)
		p1BGNames := make([]string, 0, sharedPerPause+p1UniqCount+mmode.outsideMarks)
		sortOrd := int64(1)

		// Optional outside marked recordings in startup/pause 1 (openj- shape).
		for i := 0; i < mmode.outsideMarks; i++ {
			ts := recBase.Add(time.Duration(2+i) * time.Second)
			m := mkRec(
				fmt.Sprintf("out-marked-%02d", i),
				r11UUID(6090000+i),
				fmt.Sprintf("out-marked-val-%02d", i),
				ts,
				sortOrd,
			)
			sortOrd++
			m.Spec.ReqBodyNoise = map[string][]string{"body.parameters.0.value": {}}
			if err := disk.Add(m); err != nil {
				t.Fatalf("disk.Add out-marked %d: %v", i, err)
			}
			allBGNames = append(allBGNames, m.Name)
			p1BGNames = append(p1BGNames, m.Name)
		}

		for p := 0; p < numPauses; p++ {
			pauseStart := wins[p].End.Add(1 * time.Second)
			for j := 0; j < sharedPerPause; j++ {
				ts := pauseStart.Add(time.Duration(j) * 10 * time.Millisecond)
				m := mkRec(
					fmt.Sprintf("p%02d-shared-%03d", p+1, j),
					sharedUID,
					fmt.Sprintf("shared-own-p%02d-%03d", p+1, j),
					ts,
					sortOrd,
				)
				sortOrd++
				if err := disk.Add(m); err != nil {
					t.Fatalf("disk.Add shared p=%d j=%d: %v", p, j, err)
				}
				allBGNames = append(allBGNames, m.Name)
				if p == 0 {
					p1BGNames = append(p1BGNames, m.Name)
				}
			}
			uCount := otherUniqCount
			if p == 0 {
				uCount = p1UniqCount
			}
			for j := 0; j < uCount; j++ {
				ts := pauseStart.Add(time.Duration(sharedPerPause+j) * 4 * time.Millisecond)
				uid := r11UUID(6100000 + p*10000 + j)
				m := mkRec(
					fmt.Sprintf("p%02d-uniq-%04d", p+1, j),
					uid,
					fmt.Sprintf("uniq-own-p%02d-%04d", p+1, j),
					ts,
					sortOrd,
				)
				sortOrd++
				if err := disk.Add(m); err != nil {
					t.Fatalf("disk.Add uniq p=%d j=%d: %v", p, j, err)
				}
				allBGNames = append(allBGNames, m.Name)
				if p == 0 {
					p1BGNames = append(p1BGNames, m.Name)
				}
			}
		}

		// 5 unmarked own recordings for Test 2 on the same shape (open_t2 mode).
		const t2OwnCount = 5
		t2Own := make([]*models.Mock, 0, t2OwnCount)
		if mmode.openT2 {
			for i := 0; i < t2OwnCount; i++ {
				ts := wins[1].Start.Add(time.Duration(100+i*100) * time.Millisecond)
				m := mkRec(
					fmt.Sprintf("t2-own-%02d", i),
					r11UUID(6520000+i),
					fmt.Sprintf("t2-own-val-%02d", i),
					ts,
					sortOrd,
				)
				sortOrd++
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				m.TestModeInfo.IsFiltered = true
				if err := disk.Add(m); err != nil {
					t.Fatalf("disk.Add t2-own %d: %v", i, err)
				}
				t2Own = append(t2Own, m)
			}
		}

		// Optional 6 noise-marked recordings belonging to Test 5 (mrowl- shape).
		for i := 0; i < mmode.t5Marks; i++ {
			ts := wins[4].Start.Add(time.Duration(100+i*100) * time.Millisecond)
			m := mkRec(
				fmt.Sprintf("t5-marked-%02d", i),
				r11UUID(6550000+i),
				fmt.Sprintf("t5-marked-val-%02d", i),
				ts,
				sortOrd,
			)
			sortOrd++
			m.TestModeInfo.Lifetime = models.LifetimePerTest
			m.TestModeInfo.IsFiltered = true
			m.Spec.ReqBodyNoise = map[string][]string{"body.parameters.0.value": {}}
			if err := disk.Add(m); err != nil {
				t.Fatalf("disk.Add t5-marked %d: %v", i, err)
			}
		}

		if err := disk.Flush(); err != nil {
			t.Fatalf("disk.Flush: %v", err)
		}
		disk.Finalize()

		var diskLoads, rangeKeyVisits, rangeAllVisits atomic.Int64
		disk.SetOnLoad(func(*models.Mock) {
			diskLoads.Add(1)
		})

		poolNames := allBGNames
		if mmode.onlyP1InGapPool {
			poolNames = p1BGNames
		}
		pw, err := proxy.NewExactPoolWindow(disk, 1, poolNames, false, time.Time{}, zap.NewNop())
		if err != nil {
			t.Fatalf("NewExactPoolWindow: %v", err)
		}
		mm := proxy.NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(mm.Close)
		mm.SetExactMatching(true)
		mm.SeedStartupCutoff(wins[0].Start)
		mm.SeedRecordedWindows(wins)
		mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
		mm.SetExactPoolWindow(pw)
		mm.SetRecordedDiskStores([]*proxy.DiskMocks{disk}, nil)
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetRecordingSource(func(kind models.Kind, keys []string, visit func(name string, load func() (*models.Mock, error)) bool) error {
			return disk.RangeKeys(kind, keys, func(name string, load func() (*models.Mock, error)) bool {
				rangeKeyVisits.Add(1)
				return visit(name, load)
			})
		})
		mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
			return disk.RangeAll(func(name string, load func() (*models.Mock, error)) bool {
				rangeAllVisits.Add(1)
				return visit(name, load)
			})
		})
		mm.SetRecordedAllRequestsOnly(disk.RangeAllRequestsOnly)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, recBase.Add(time.Hour))
		ks := dynamicval.NewKnownSet()
		ks.Freeze()
		mm.SetInboundOrigin(ks, false)

		mm.ServeExactWorker(poolNames)
		mm.ServeExactTest("T1", nil)
		mm.ReleaseExactTest("T1", wins[0].End)
		mm.ServeExactPool("gap1", poolNames)
		if mmode.openT2 {
			mm.ServeExactTest("T2", t2Own)
		}
		if !mm.WindowKindActive(models.MySQL) {
			t.Fatal("precondition: expected ExactPoolWindow active for MySQL")
		}

		diskLoads.Store(0)
		rangeKeyVisits.Store(0)
		rangeAllVisits.Store(0)
		return &jsonContainsVisitEnv{
			db:             &countedJSONContainsDB{MockManager: mm},
			diskLoads:      &diskLoads,
			rangeKeyVisits: &rangeKeyVisits,
			rangeAllVisits: &rangeAllVisits,
			totalMocks:     totalBackground + mmode.outsideMarks + mmode.t5Marks + len(t2Own),
		}
	}

	for _, mmode := range modes {
		t.Run(mmode.name, func(t *testing.T) {
			t.Run("recorded_1500001_today_200c", func(t *testing.T) {
				env := buildEnv(t, mmode)

				// Warm the index once with a never-recorded UUID so the
				// steady-state visit/load counters measure per-caller work
				// cleanly (separate from the one-time index build).
				wReq, wDC := mkLive(r11UUID(9900001))
				_, _, _, _ = replayer.MatchForTest(ctx, zap.NewNop(), wReq, env.db, wDC)
				bLoads, bKeyVis, bAllVis, bStreams, bStreamM := env.snapshot()

				// Single-caller probe first: catches per-caller giant stream
				// immediately without waiting minutes for 200 concurrent walks.
				p1Req, p1DC := mkLive(sharedUID)
				p1Resp, p1OK, p1Miss, p1Err := replayer.MatchForTest(ctx, zap.NewNop(), p1Req, env.db, p1DC)
				if p1Err != nil || !p1OK || p1Resp == nil {
					t.Fatalf("1-caller probe 1500001+today refused: ok=%v err=%v miss=%s", p1OK, p1Err, p1Miss)
				}
				if got := firstRowString(p1Resp); !strings.HasPrefix(got, "shared-own-") {
					t.Fatalf("1-caller probe 1500001+today got %q want shared-own-*", got)
				}
				pLoads, pKeyVis, pAllVis, pStreams, pStreamM := env.snapshot()
				if pStreams-bStreams > 0 || pLoads-bLoads > 128 || (pKeyVis-bKeyVis)+(pAllVis-bAllVis) > 128 {
					t.Fatalf("1-caller probe 1500001+today walked giant shape: diskLoads=%d rangeKeyVisits=%d rangeAllVisits=%d streamCalls=%d streamMocks=%d (totalMocks=%d; want 0 streams and <=128 loads/visits)",
						pLoads-bLoads, pKeyVis-bKeyVis, pAllVis-bAllVis, pStreams-bStreams, pStreamM-bStreamM, env.totalMocks)
				}

				var (
					wg       sync.WaitGroup
					ownOK    atomic.Int64
					t5Leaks  atomic.Int64
					wrong    atomic.Int64
					firstBad atomic.Value
				)
				start := make(chan struct{})
				t0 := time.Now()
				for c := 0; c < 200; c++ {
					wg.Add(1)
					go func(ci int) {
						defer wg.Done()
						<-start
						req, dc := mkLive(sharedUID)
						resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, env.db, dc)
						if err != nil || !ok || resp == nil {
							wrong.Add(1)
							firstBad.CompareAndSwap(nil, fmt.Sprintf("caller=%d refused ok=%v err=%v miss=%s", ci, ok, err, miss))
							return
						}
						got := firstRowString(resp)
						if strings.HasPrefix(got, "t5-marked-") {
							t5Leaks.Add(1)
							firstBad.CompareAndSwap(nil, fmt.Sprintf("caller=%d leaked T5 %q", ci, got))
							return
						}
						if !strings.HasPrefix(got, "shared-own-") {
							wrong.Add(1)
							firstBad.CompareAndSwap(nil, fmt.Sprintf("caller=%d got=%q want shared-own-*", ci, got))
							return
						}
						ownOK.Add(1)
					}(c)
				}
				close(start)
				wg.Wait()
				elapsed := time.Since(t0)

				aLoads, aKeyVis, aAllVis, aStreams, aStreamM := env.snapshot()
				dLoads := aLoads - bLoads
				dKeyVis := aKeyVis - bKeyVis
				dAllVis := aAllVis - bAllVis
				dStreams := aStreams - bStreams
				dStreamM := aStreamM - bStreamM

				t.Logf("[%s 1500001+today 200c] wall=%v ownOK=%d t5Leaks=%d wrong=%d | steady: diskLoads=%d rangeKeyVisits=%d rangeAllVisits=%d streamCalls=%d streamMocks=%d (totalMocks=%d)",
					mmode.name, elapsed, ownOK.Load(), t5Leaks.Load(), wrong.Load(),
					dLoads, dKeyVis, dAllVis, dStreams, dStreamM, env.totalMocks)

				if t5Leaks.Load() != 0 {
					t.Fatalf("leaked T5 marked rows %d/200 (%v)", t5Leaks.Load(), firstBad.Load())
				}
				if ownOK.Load() != 200 || wrong.Load() != 0 {
					t.Fatalf("want 200/200 own rows, got ownOK=%d wrong=%d (%v)", ownOK.Load(), wrong.Load(), firstBad.Load())
				}
				// Rule 13 (2): a recorded ID with a new date must be found via
				// the index, NOT by per-caller off-heap shape walks or full-set
				// batched fallback streams.
				if dStreams > 0 {
					t.Fatalf("recorded UUID 1500001 + today forced %d off-heap giant streams (%d streamed mocks, %d diskLoads, wall=%v; want 0 streams)",
						dStreams, dStreamM, dLoads, elapsed)
				}
				const maxSteadyLoads = int64(600)
				if dLoads > maxSteadyLoads {
					t.Fatalf("recorded UUID 1500001 + today performed %d steady disk loads for 200 callers (want <= %d; per-caller shape walk)",
						dLoads, maxSteadyLoads)
				}
				if dKeyVis+dAllVis > maxSteadyLoads {
					t.Fatalf("recorded UUID 1500001 + today performed %d steady range visits (key=%d all=%d, want <= %d)",
						dKeyVis+dAllVis, dKeyVis, dAllVis, maxSteadyLoads)
				}
			})

			t.Run("mix_today_200c", func(t *testing.T) {
				env := buildEnv(t, mmode)

				// Warm the index once with a never-recorded UUID.
				wReq, wDC := mkLive(r11UUID(9900002))
				_, _, _, _ = replayer.MatchForTest(ctx, zap.NewNop(), wReq, env.db, wDC)
				bLoads, bKeyVis, bAllVis, bStreams, bStreamM := env.snapshot()

				// Single-caller probe for an other-pause UUID first: catches
				// per-caller giant walk on hydrateOne==nil immediately.
				p2Req, p2DC := mkLive(r11UUID(6100000 + 10000 + 95))
				if p2Resp, p2OK, _, p2Err := replayer.MatchForTest(ctx, zap.NewNop(), p2Req, env.db, p2DC); p2Err == nil && p2OK && p2Resp != nil {
					got := firstRowString(p2Resp)
					if strings.HasPrefix(got, "t5-marked-") || (got != "uniq-own-p02-0095") {
						t.Fatalf("1-caller other-pause probe got wrong/stolen row %q", got)
					}
				}
				pLoads, pKeyVis, pAllVis, pStreams, pStreamM := env.snapshot()
				if pStreams-bStreams > 0 || pLoads-bLoads > 128 || (pKeyVis-bKeyVis)+(pAllVis-bAllVis) > 128 {
					t.Fatalf("1-caller other-pause probe walked giant shape: diskLoads=%d rangeKeyVisits=%d rangeAllVisits=%d streamCalls=%d streamMocks=%d (totalMocks=%d; want 0 streams and <=128 loads/visits)",
						pLoads-bLoads, pKeyVis-bKeyVis, pAllVis-bAllVis, pStreams-bStreams, pStreamM-bStreamM, env.totalMocks)
				}

				// 200 callers:
				//   0..10   (11): recorded once in pause 1 (current pause)
				//   11..99  (89): recorded once in pause 2 (another pause)
				//   100..199 (100): never recorded
				var (
					wg          sync.WaitGroup
					p1OwnOK     atomic.Int64
					p1Wrong     atomic.Int64
					otherRef    atomic.Int64
					otherOwn    atomic.Int64
					otherStolen atomic.Int64
					newRef      atomic.Int64
					newUnmarked atomic.Int64
					t5Leaks     atomic.Int64
					firstBad    atomic.Value
				)
				start := make(chan struct{})
				t0 := time.Now()
				for c := 0; c < 200; c++ {
					wg.Add(1)
					go func(ci int) {
						defer wg.Done()
						<-start
						switch {
						case ci < 11:
							uid := r11UUID(6100000 + ci)
							req, dc := mkLive(uid)
							resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, env.db, dc)
							if err != nil || !ok || resp == nil {
								p1Wrong.Add(1)
								firstBad.CompareAndSwap(nil, fmt.Sprintf("p1 caller=%d refused ok=%v err=%v miss=%s", ci, ok, err, miss))
								return
							}
							got := firstRowString(resp)
							if strings.HasPrefix(got, "t5-marked-") {
								t5Leaks.Add(1)
								firstBad.CompareAndSwap(nil, fmt.Sprintf("p1 caller=%d leaked T5 %q", ci, got))
								return
							}
							want := fmt.Sprintf("uniq-own-p01-%04d", ci)
							if got != want {
								p1Wrong.Add(1)
								firstBad.CompareAndSwap(nil, fmt.Sprintf("p1 caller=%d got=%q want=%q", ci, got, want))
								return
							}
							p1OwnOK.Add(1)
						case ci < 100:
							j := ci - 11
							uid := r11UUID(6100000 + 10000 + j) // pause 2
							req, dc := mkLive(uid)
							resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, env.db, dc)
							if err != nil || !ok || resp == nil {
								otherRef.Add(1)
								return
							}
							got := firstRowString(resp)
							switch {
							case strings.HasPrefix(got, "t5-marked-"):
								t5Leaks.Add(1)
								firstBad.CompareAndSwap(nil, fmt.Sprintf("other caller=%d leaked T5 %q", ci, got))
							case got == fmt.Sprintf("uniq-own-p02-%04d", j):
								otherOwn.Add(1)
							default:
								otherStolen.Add(1)
								firstBad.CompareAndSwap(nil, fmt.Sprintf("other caller=%d got=%q (marked or wrong row)", ci, got))
							}
						default:
							uid := r11UUID(9910000 + ci)
							req, dc := mkLive(uid)
							resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, env.db, dc)
							if err != nil || !ok || resp == nil {
								newRef.Add(1)
								return
							}
							got := firstRowString(resp)
							if strings.HasPrefix(got, "t5-marked-") {
								t5Leaks.Add(1)
								firstBad.CompareAndSwap(nil, fmt.Sprintf("new caller=%d leaked T5 %q", ci, got))
							} else if !strings.HasPrefix(got, "out-marked-") && !strings.HasPrefix(got, "t2-own-val-") {
								newUnmarked.Add(1)
								firstBad.CompareAndSwap(nil, fmt.Sprintf("new caller=%d got unmarked %q", ci, got))
							}
						}
					}(c)
				}
				close(start)
				wg.Wait()
				elapsed := time.Since(t0)

				aLoads, aKeyVis, aAllVis, aStreams, aStreamM := env.snapshot()
				dLoads := aLoads - bLoads
				dKeyVis := aKeyVis - bKeyVis
				dAllVis := aAllVis - bAllVis
				dStreams := aStreams - bStreams
				dStreamM := aStreamM - bStreamM

				t.Logf("[%s mix+today 200c] wall=%v p1Own=%d/11 other(ref=%d own=%d stolen=%d) new(ref=%d unmarked=%d) t5=%d | steady: diskLoads=%d rangeKeyVisits=%d rangeAllVisits=%d streamCalls=%d streamMocks=%d",
					mmode.name, elapsed, p1OwnOK.Load(), otherRef.Load(), otherOwn.Load(), otherStolen.Load(),
					newRef.Load(), newUnmarked.Load(), t5Leaks.Load(),
					dLoads, dKeyVis, dAllVis, dStreams, dStreamM)

				if t5Leaks.Load() != 0 {
					t.Fatalf("mix leaked T5 marked rows %d times (%v)", t5Leaks.Load(), firstBad.Load())
				}
				if p1OwnOK.Load() != 11 || p1Wrong.Load() != 0 {
					t.Fatalf("mix pause-1 callers: want 11/11 own rows, got %d wrong=%d (%v)", p1OwnOK.Load(), p1Wrong.Load(), firstBad.Load())
				}
				if otherStolen.Load() != 0 {
					t.Fatalf("mix other-pause callers got %d stolen/wrong rows (%v)", otherStolen.Load(), firstBad.Load())
				}
				if newUnmarked.Load() != 0 {
					t.Fatalf("mix new callers got %d unmarked rows (%v)", newUnmarked.Load(), firstBad.Load())
				}
				if dStreams > 0 {
					t.Fatalf("mix + today forced %d off-heap giant streams (%d streamed mocks, %d diskLoads, wall=%v; want 0 streams)",
						dStreams, dStreamM, dLoads, elapsed)
				}
				const maxSteadyLoads = int64(600)
				if dLoads > maxSteadyLoads {
					t.Fatalf("mix + today performed %d steady disk loads for 200 callers (want <= %d; per-caller shape walk)",
						dLoads, maxSteadyLoads)
				}
				if dKeyVis+dAllVis > maxSteadyLoads {
					t.Fatalf("mix + today performed %d steady range visits (key=%d all=%d, want <= %d)",
						dKeyVis+dAllVis, dKeyVis, dAllVis, maxSteadyLoads)
				}
			})

			t.Run("new_uuids_today_200c", func(t *testing.T) {
				env := buildEnv(t, mmode)
				wReq, wDC := mkLive(r11UUID(9900003))
				_, _, _, _ = replayer.MatchForTest(ctx, zap.NewNop(), wReq, env.db, wDC)
				bLoads, bKeyVis, bAllVis, bStreams, bStreamM := env.snapshot()

				var (
					wg          sync.WaitGroup
					refused     atomic.Int64
					t5Leaks     atomic.Int64
					newUnmarked atomic.Int64
				)
				start := make(chan struct{})
				for c := 0; c < 200; c++ {
					wg.Add(1)
					go func(ci int) {
						defer wg.Done()
						<-start
						req, dc := mkLive(r11UUID(9920000 + ci))
						resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, env.db, dc)
						if err != nil || !ok || resp == nil {
							refused.Add(1)
							return
						}
						got := firstRowString(resp)
						if strings.HasPrefix(got, "t5-marked-") {
							t5Leaks.Add(1)
						} else if !strings.HasPrefix(got, "out-marked-") && !strings.HasPrefix(got, "t2-own-val-") {
							newUnmarked.Add(1)
						}
					}(c)
				}
				close(start)
				wg.Wait()

				aLoads, aKeyVis, aAllVis, aStreams, aStreamM := env.snapshot()
				dLoads := aLoads - bLoads
				dKeyVis := aKeyVis - bKeyVis
				dAllVis := aAllVis - bAllVis
				dStreams := aStreams - bStreams
				dStreamM := aStreamM - bStreamM

				t.Logf("[%s new+today 200c] ref=%d t5=%d unmarked=%d | steady: diskLoads=%d rangeKeyVisits=%d rangeAllVisits=%d streamCalls=%d streamMocks=%d",
					mmode.name, refused.Load(), t5Leaks.Load(), newUnmarked.Load(),
					dLoads, dKeyVis, dAllVis, dStreams, dStreamM)

				if t5Leaks.Load() != 0 || newUnmarked.Load() != 0 {
					t.Fatalf("new_uuids_today_200c: t5Leaks=%d newUnmarked=%d", t5Leaks.Load(), newUnmarked.Load())
				}
				if dStreams > 0 {
					t.Fatalf("new_uuids_today_200c forced %d off-heap giant streams (%d mocks)", dStreams, dStreamM)
				}
			})
		})
	}
}
