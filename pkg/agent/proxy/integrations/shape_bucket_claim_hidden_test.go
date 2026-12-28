package integrations

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
)

type hiddenClaimWindowStore struct {
	MockMemDb
	sched *models.WindowSchedule
}

func (s *hiddenClaimWindowStore) GetFilteredMocks() ([]*models.Mock, error)      { return nil, nil }
func (s *hiddenClaimWindowStore) GetUnFilteredMocks() ([]*models.Mock, error)    { return nil, nil }
func (s *hiddenClaimWindowStore) UpdateUnFilteredMock(_, _ *models.Mock) bool    { return false }
func (s *hiddenClaimWindowStore) DeleteFilteredMock(_ models.Mock) bool          { return false }
func (s *hiddenClaimWindowStore) DeleteUnFilteredMock(_ models.Mock) bool        { return false }
func (s *hiddenClaimWindowStore) GetMySQLCountsTotal() (int, int, int)           { return 0, 0, 0 }
func (s *hiddenClaimWindowStore) RecordedWindowSchedule() *models.WindowSchedule { return s.sched }

func buildHiddenRowsTestIndex(
	t *testing.T,
	inTestCount int,
	outsideCount int,
	tagOutsideFlag bool,
	inTestOnlyVal string,
) (*ShapeBucketIndex, *models.WindowSchedule, time.Time) {
	t.Helper()
	recBase := time.Date(2026, 12, 27, 11, 0, 0, 0, time.UTC)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "t1", Start: recBase.Add(10 * time.Second), End: recBase.Add(20 * time.Second)},
		{TestCase: "t2", Start: recBase.Add(40 * time.Second), End: recBase.Add(50 * time.Second)},
	})
	store := &hiddenClaimWindowStore{sched: sched}

	total := inTestCount + outsideCount
	mocks := make([]*models.Mock, 0, total+1)
	vals := make(map[string]string, total+1)
	isOut := make(map[string]bool, total+1)

	for i := 0; i < inTestCount; i++ {
		name := fmt.Sprintf("intest-%04d", i)
		m := &models.Mock{
			Name: name,
			Kind: models.HTTP,
			Spec: models.MockSpec{
				ReqTimestampMock: recBase.Add(11*time.Second + time.Duration(i)*time.Millisecond),
			},
			TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
		}
		mocks = append(mocks, m)
		vals[name] = "shared-key"
	}
	if inTestOnlyVal != "" {
		name := "intest-only-val"
		m := &models.Mock{
			Name: name,
			Kind: models.HTTP,
			Spec: models.MockSpec{
				ReqTimestampMock: recBase.Add(15 * time.Second),
			},
			TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
		}
		mocks = append(mocks, m)
		vals[name] = inTestOnlyVal
	}
	for i := 0; i < outsideCount; i++ {
		name := fmt.Sprintf("pause1-%04d", i)
		m := &models.Mock{
			Name: name,
			Kind: models.HTTP,
			Spec: models.MockSpec{
				ReqTimestampMock: recBase.Add(25*time.Second + time.Duration(i)*time.Millisecond),
			},
			TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimeSession},
		}
		mocks = append(mocks, m)
		vals[name] = "shared-key"
		isOut[name] = true
	}

	idx, _, err := GetOrBuildShapeBucketIndex(context.Background(), store, ShapeBucketConfig{
		Kind:    models.HTTP,
		SubKind: 1,
		Shape:   "GET:/quota",
		Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
			for _, m := range mocks {
				if !visit(m) {
					break
				}
			}
			return nil
		},
		Extract: func(m *models.Mock) ShapeBucketExtracted {
			var fl ShapeBucketRecFlags
			if tagOutsideFlag && isOut[m.Name] {
				fl |= ShapeBucketRecOutside
			}
			return ShapeBucketExtracted{
				Slots: []ShapeBucketSlot{
					{FieldName: "key", Value: vals[m.Name], Class: ShapeBucketSlotPlain},
					{FieldName: "day", Value: "2026-12-27", Class: ShapeBucketSlotDate},
				},
				AnswerHasData: true,
				Flags:         fl,
			}
		},
	})
	if err != nil || idx == nil || !idx.Complete {
		t.Fatalf("build index failed: err=%v idx=%v", err, idx)
	}
	return idx, sched, recBase.Add(24 * time.Hour)
}

func TestShapeBucketClaim_SkipHiddenAndOutsideOnly_80InTestBeforePause(t *testing.T) {
	for _, tagOutside := range []bool{false, true} {
		name := fmt.Sprintf("tagOutside=%v", tagOutside)
		t.Run(name, func(t *testing.T) {
			idx, _, liveNow := buildHiddenRowsTestIndex(t, 80, 260, tagOutside, "")
			liveSlots := []ShapeBucketSlot{
				{FieldName: "key", Value: "shared-key", Class: ShapeBucketSlotPlain},
				{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
			}

			// Baseline: without OutsideOnly, returning SkipCaller on 80 hidden
			// rows exhausts MaxLooks=64 and triggers WindowEnded.
			baseOpts := ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC}
			baseRes := idx.Query(liveSlots, baseOpts)
			if !baseRes.GiantBucket {
				t.Fatalf("expected GiantBucket, got %+v", baseRes)
			}
			cBase, err := idx.ClaimNextOrderedDetailed(
				context.Background(), baseRes.BucketSig, liveSlots, baseOpts,
				ShapeBucketClaimOpts{RepeatableRead: true, MaxLooks: 64}, nil,
				func(_ uint32, recName string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
					if strings.HasPrefix(recName, "intest-") {
						return ShapeBucketClaimSkipCaller, nil
					}
					return ShapeBucketClaimWonKeepUnspent, nil
				},
			)
			if err != nil || cBase.Outcome != ShapeBucketClaimOutcomeWindowEnded {
				t.Fatalf("baseline SkipCaller expected WindowEnded, got res=%+v err=%v", cBase, err)
			}

			// Cure 1: ShapeBucketClaimSkipHidden does NOT count toward MaxLooks
			// (both RepeatableRead=true and RepeatableRead=false, 1 and 200 callers).
			for _, repeatable := range []bool{true, false} {
				idxFresh, _, _ := buildHiddenRowsTestIndex(t, 80, 260, tagOutside, "")
				qRes := idxFresh.Query(liveSlots, baseOpts)
				var hiddenSeen atomic.Int64
				claimOne := func() (ShapeBucketClaimResult, string, error) {
					var wonName string
					res, cerr := idxFresh.ClaimNextOrderedDetailed(
						context.Background(), qRes.BucketSig, liveSlots, baseOpts,
						ShapeBucketClaimOpts{RepeatableRead: repeatable, MaxLooks: 64}, nil,
						func(_ uint32, recName string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
							if strings.HasPrefix(recName, "intest-") {
								hiddenSeen.Add(1)
								return ShapeBucketClaimSkipHidden, nil
							}
							wonName = recName
							if repeatable {
								return ShapeBucketClaimWonKeepUnspent, nil
							}
							return ShapeBucketClaimWon, nil
						},
					)
					return res, wonName, cerr
				}

				res1, wn1, err1 := claimOne()
				if err1 != nil || !res1.Won || !strings.HasPrefix(wn1, "pause1-") {
					t.Fatalf("SkipHidden repeatable=%v 1-caller: got res=%+v name=%q err=%v", repeatable, res1, wn1, err1)
				}
				if hiddenSeen.Load() != 80 {
					t.Fatalf("SkipHidden repeatable=%v expected 80 hidden skips before pause1-0000, got %d", repeatable, hiddenSeen.Load())
				}

				// 200 concurrent callers.
				var wg sync.WaitGroup
				var wins atomic.Int64
				errs := make(chan error, 200)
				for g := 0; g < 200; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						r, wn, ce := claimOne()
						if ce != nil || !r.Won || !strings.HasPrefix(wn, "pause1-") {
							errs <- fmt.Errorf("repeatable=%v got res=%+v name=%q err=%v", repeatable, r, wn, ce)
							return
						}
						wins.Add(1)
					}()
				}
				wg.Wait()
				close(errs)
				for e := range errs {
					t.Fatal(e)
				}
				if wins.Load() != 200 {
					t.Fatalf("SkipHidden repeatable=%v 200-callers: wins=%d want 200", repeatable, wins.Load())
				}
			}

			// Cure 2: QueryOpts.OutsideOnly drops all 80 in-test rows at leaf
			// level -> 0 hidden tryClaim calls (0 loads), 1 and 200 callers.
			for _, repeatable := range []bool{true, false} {
				idxOut, _, _ := buildHiddenRowsTestIndex(t, 80, 260, tagOutside, "")
				outOpts := ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC, OutsideOnly: true}
				outRes := idxOut.Query(liveSlots, outOpts)
				if outRes.Status != ShapeBucketQueryMatched || !outRes.GiantBucket {
					t.Fatalf("OutsideOnly Query expected Matched+GiantBucket, got %+v", outRes)
				}
				var hiddenCalls atomic.Int64
				var wg sync.WaitGroup
				errs := make(chan error, 200)
				for g := 0; g < 200; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						var wn string
						r, ce := idxOut.ClaimNextOrderedDetailed(
							context.Background(), outRes.BucketSig, liveSlots, outOpts,
							ShapeBucketClaimOpts{RepeatableRead: repeatable, MaxLooks: 64}, nil,
							func(_ uint32, recName string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
								if strings.HasPrefix(recName, "intest-") {
									hiddenCalls.Add(1)
									return ShapeBucketClaimSkipHidden, nil
								}
								wn = recName
								if repeatable {
									return ShapeBucketClaimWonKeepUnspent, nil
								}
								return ShapeBucketClaimWon, nil
							},
						)
						if ce != nil || !r.Won || !strings.HasPrefix(wn, "pause1-") {
							errs <- fmt.Errorf("OutsideOnly repeatable=%v got res=%+v name=%q err=%v", repeatable, r, wn, ce)
						}
					}()
				}
				wg.Wait()
				close(errs)
				for e := range errs {
					t.Fatal(e)
				}
				if hiddenCalls.Load() != 0 {
					t.Fatalf("OutsideOnly repeatable=%v expected 0 tryClaim calls on in-test rows, got %d", repeatable, hiddenCalls.Load())
				}
			}
		})
	}
}

func TestShapeBucketQuery_OutsideOnly_ValueOnlyInTestsIsNoneVisibleNotNeverRecorded(t *testing.T) {
	for _, tagOutside := range []bool{false, true} {
		t.Run(fmt.Sprintf("tagOutside=%v", tagOutside), func(t *testing.T) {
			idx, _, liveNow := buildHiddenRowsTestIndex(t, 80, 260, tagOutside, "only-inside-test")
			inTestSlots := []ShapeBucketSlot{
				{FieldName: "key", Value: "only-inside-test", Class: ShapeBucketSlotPlain},
				{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
			}
			// Between tests with OutsideOnly=true: D3 NeverRecorded MUST stay false!
			resOut := idx.Query(inTestSlots, ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC, OutsideOnly: true})
			if resOut.NeverRecorded || resOut.Status != ShapeBucketQueryNoneVisible {
				t.Fatalf("value recorded ONLY inside tests with OutsideOnly=true must be NoneVisible (NeverRecorded=false), got %+v", resOut)
			}
			// Without OutsideOnly (open test): the exact same index still finds it!
			resAll := idx.Query(inTestSlots, ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC, OutsideOnly: false})
			if resAll.Status != ShapeBucketQueryMatched || len(resAll.Candidates) != 1 {
				t.Fatalf("same value with OutsideOnly=false must match 1 candidate, got %+v", resAll)
			}
			// Truly never recorded value: NeverRecorded MUST stay true!
			missingSlots := []ShapeBucketSlot{
				{FieldName: "key", Value: "never-recorded-anywhere", Class: ShapeBucketSlotPlain},
				{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
			}
			resMiss := idx.Query(missingSlots, ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC, OutsideOnly: true})
			if !resMiss.NeverRecorded || resMiss.Status != ShapeBucketQueryNeverRecorded {
				t.Fatalf("never-recorded value must still return NeverRecorded, got %+v", resMiss)
			}
		})
	}
}

func TestShapeBucketClaim_OnlyHiddenRowsMetReturnsNotUsableNeverWindowEnded(t *testing.T) {
	for _, repeatable := range []bool{true, false} {
		t.Run(fmt.Sprintf("repeatable=%v_exhausted", repeatable), func(t *testing.T) {
			idx, _, liveNow := buildHiddenRowsTestIndex(t, 120, 0, false, "")
			liveSlots := []ShapeBucketSlot{
				{FieldName: "key", Value: "shared-key", Class: ShapeBucketSlotPlain},
				{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
			}
			opts := ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC}
			qRes := idx.Query(liveSlots, opts)
			cRes, err := idx.ClaimNextOrderedDetailed(
				context.Background(), qRes.BucketSig, liveSlots, opts,
				ShapeBucketClaimOpts{RepeatableRead: repeatable, MaxLooks: 64}, nil,
				func(_ uint32, _ string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
					return ShapeBucketClaimSkipHidden, nil
				},
			)
			if err != nil || cRes.Outcome != ShapeBucketClaimOutcomeNotUsable {
				t.Fatalf("all-hidden exhausted expected NotUsable, got res=%+v err=%v", cRes, err)
			}
		})

		t.Run(fmt.Sprintf("repeatable=%v_cap_bounded", repeatable), func(t *testing.T) {
			// 5000 hidden rows (> shapeBucketDefaultMaxHiddenSkips=4096) without OutsideOnly:
			// stops cleanly at cap and returns NotUsable, NEVER WindowEnded.
			idx, _, liveNow := buildHiddenRowsTestIndex(t, 5000, 0, false, "")
			liveSlots := []ShapeBucketSlot{
				{FieldName: "key", Value: "shared-key", Class: ShapeBucketSlotPlain},
				{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
			}
			opts := ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC}
			qRes := idx.Query(liveSlots, opts)
			var calls int
			cRes, err := idx.ClaimNextOrderedDetailed(
				context.Background(), qRes.BucketSig, liveSlots, opts,
				ShapeBucketClaimOpts{RepeatableRead: repeatable, MaxLooks: 64}, nil,
				func(_ uint32, _ string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
					calls++
					return ShapeBucketClaimSkipHidden, nil
				},
			)
			if err != nil || cRes.Outcome != ShapeBucketClaimOutcomeNotUsable {
				t.Fatalf("capped hidden expected NotUsable, got res=%+v err=%v", cRes, err)
			}
			if calls != shapeBucketDefaultMaxHiddenSkips {
				t.Fatalf("expected bounded hidden skips=%d, got %d", shapeBucketDefaultMaxHiddenSkips, calls)
			}
		})

		t.Run(fmt.Sprintf("repeatable=%v_mixed_hidden_and_visible_maxlooks", repeatable), func(t *testing.T) {
			// 80 hidden rows + 100 visible non-fitting SkipCaller rows ->
			// hidden rows do NOT consume looks; visible SkipCaller rows hit MaxLooks=64 -> WindowEnded.
			idx, _, liveNow := buildHiddenRowsTestIndex(t, 80, 100, false, "")
			liveSlots := []ShapeBucketSlot{
				{FieldName: "key", Value: "shared-key", Class: ShapeBucketSlotPlain},
				{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
			}
			opts := ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC}
			qRes := idx.Query(liveSlots, opts)
			var hiddenCalls, visibleCalls int
			cRes, err := idx.ClaimNextOrderedDetailed(
				context.Background(), qRes.BucketSig, liveSlots, opts,
				ShapeBucketClaimOpts{RepeatableRead: repeatable, MaxLooks: 64}, nil,
				func(_ uint32, recName string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
					if strings.HasPrefix(recName, "intest-") {
						hiddenCalls++
						return ShapeBucketClaimSkipHidden, nil
					}
					visibleCalls++
					return ShapeBucketClaimSkipCaller, nil
				},
			)
			if err != nil || cRes.Outcome != ShapeBucketClaimOutcomeWindowEnded {
				t.Fatalf("mixed hidden+visible expected WindowEnded, got res=%+v err=%v", cRes, err)
			}
			if hiddenCalls != 80 || visibleCalls != 64 {
				t.Fatalf("expected 80 hidden + 64 visible calls, got hidden=%d visible=%d", hiddenCalls, visibleCalls)
			}
		})
	}
}

func TestShapeBucketClaim_OutsideOnlyRankCacheIsolationAndNoWindowScheduleFallback(t *testing.T) {
	// 1. Verify rank-plan cache isolates OutsideOnly=false vs OutsideOnly=true on
	// the exact same index (no cross-contamination between open-test and between-tests plans).
	idx, _, liveNow := buildHiddenRowsTestIndex(t, 80, 260, false, "")
	liveSlots := []ShapeBucketSlot{
		{FieldName: "key", Value: "shared-key", Class: ShapeBucketSlotPlain},
		{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
	}
	optsAll := ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC, OutsideOnly: false}
	optsOut := ShapeBucketQueryOpts{Now: liveNow, AppZone: time.UTC, OutsideOnly: true}
	qAll := idx.Query(liveSlots, optsAll)
	qOut := idx.Query(liveSlots, optsOut)

	var firstAll, firstOut string
	rAll, err := idx.ClaimNextOrderedDetailed(
		context.Background(), qAll.BucketSig, liveSlots, optsAll,
		ShapeBucketClaimOpts{RepeatableRead: true, MaxLooks: 64}, nil,
		func(_ uint32, recName string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
			firstAll = recName
			return ShapeBucketClaimWonKeepUnspent, nil
		},
	)
	if err != nil || !rAll.Won || !strings.HasPrefix(firstAll, "intest-") {
		t.Fatalf("OutsideOnly=false expected intest-* first, got res=%+v name=%q err=%v", rAll, firstAll, err)
	}
	rOut, err := idx.ClaimNextOrderedDetailed(
		context.Background(), qOut.BucketSig, liveSlots, optsOut,
		ShapeBucketClaimOpts{RepeatableRead: true, MaxLooks: 64}, nil,
		func(_ uint32, recName string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
			firstOut = recName
			return ShapeBucketClaimWonKeepUnspent, nil
		},
	)
	if err != nil || !rOut.Won || !strings.HasPrefix(firstOut, "pause1-") {
		t.Fatalf("OutsideOnly=true after OutsideOnly=false must hit pause1-* (isolated rank cache), got res=%+v name=%q err=%v", rOut, firstOut, err)
	}

	// 2. Verify LifetimePerTest fixed fallback when no WindowSchedule is attached.
	storeNoSched := &hiddenClaimWindowStore{sched: nil}
	recTime := time.Date(2026, 12, 27, 11, 0, 0, 0, time.UTC)
	mocks := make([]*models.Mock, 0, 340)
	for i := 0; i < 80; i++ {
		mocks = append(mocks, &models.Mock{
			Name:         fmt.Sprintf("pertest-%04d", i),
			Kind:         models.HTTP,
			Spec:         models.MockSpec{ReqTimestampMock: recTime.Add(time.Duration(i) * time.Millisecond)},
			TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
		})
	}
	for i := 0; i < 260; i++ {
		mocks = append(mocks, &models.Mock{
			Name:         fmt.Sprintf("session-%04d", i),
			Kind:         models.HTTP,
			Spec:         models.MockSpec{ReqTimestampMock: recTime.Add(time.Minute + time.Duration(i)*time.Millisecond)},
			TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimeSession},
		})
	}
	idxNoSched, _, bErr := GetOrBuildShapeBucketIndex(context.Background(), storeNoSched, ShapeBucketConfig{
		Kind:    models.HTTP,
		SubKind: 2,
		Shape:   "GET:/nosched",
		Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
			for _, m := range mocks {
				if !visit(m) {
					break
				}
			}
			return nil
		},
		Extract: func(m *models.Mock) ShapeBucketExtracted {
			var fl ShapeBucketRecFlags
			if strings.HasPrefix(m.Name, "session-") {
				fl |= ShapeBucketRecOutside
			}
			return ShapeBucketExtracted{
				Slots: []ShapeBucketSlot{
					{FieldName: "key", Value: "k", Class: ShapeBucketSlotPlain},
					{FieldName: "day", Value: "2026-12-27", Class: ShapeBucketSlotDate},
				},
				AnswerHasData: true,
				Flags:         fl,
			}
		},
	})
	if bErr != nil || idxNoSched == nil || !idxNoSched.Complete {
		t.Fatalf("build no-sched index failed: err=%v idx=%v", bErr, idxNoSched)
	}
	nsSlots := []ShapeBucketSlot{
		{FieldName: "key", Value: "k", Class: ShapeBucketSlotPlain},
		{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
	}
	qNS := idxNoSched.Query(nsSlots, optsOut)
	if qNS.Status != ShapeBucketQueryMatched || !qNS.GiantBucket {
		t.Fatalf("no-sched OutsideOnly expected Matched+GiantBucket, got %+v", qNS)
	}
	var gotNS string
	rNS, err := idxNoSched.ClaimNextOrderedDetailed(
		context.Background(), qNS.BucketSig, nsSlots, optsOut,
		ShapeBucketClaimOpts{RepeatableRead: true, MaxLooks: 64}, nil,
		func(_ uint32, recName string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
			if strings.HasPrefix(recName, "pertest-") {
				t.Errorf("no-sched OutsideOnly must not visit LifetimePerTest mock %q", recName)
				return ShapeBucketClaimSkipHidden, nil
			}
			gotNS = recName
			return ShapeBucketClaimWonKeepUnspent, nil
		},
	)
	if err != nil || !rNS.Won || !strings.HasPrefix(gotNS, "session-") {
		t.Fatalf("no-sched OutsideOnly expected session-*, got res=%+v name=%q err=%v", rNS, gotNS, err)
	}
}
