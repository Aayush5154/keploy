package proxy

import (
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

func TestMockManager_SharedLockNameRefusedInAllStatesM0AndM1(t *testing.T) {
	for _, proven := range []bool{false, true} {
		mode := "M0_nonexact"
		if proven {
			mode = "M1_exact"
		}
		t.Run(mode, func(t *testing.T) {
			provenswitch.Pin(proven)
			t.Cleanup(provenswitch.Unpin)

			base := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
			w1 := models.TestWindow{TestCase: "test-1", Start: base.Add(10 * time.Second), End: base.Add(12 * time.Second)}
			w2 := models.TestWindow{TestCase: "test-2", Start: base.Add(20 * time.Second), End: base.Add(22 * time.Second)}

			lockBoot := &models.Mock{
				Version: models.GetVersion(),
				Name:    "pg-lock-boot",
				Kind:    models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "UPDATE shedlock SET lock_until = $1, locked_at = $2, locked_by = $3 WHERE name = $4",
							Relations:     []string{"public.shedlock"},
						},
					},
					ReqTimestampMock: base.Add(1 * time.Second),
					ResTimestampMock: base.Add(1*time.Second + 2*time.Millisecond),
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimeSession},
			}
			// Lock recording captured INSIDE test-1's window (own == true when test-1 opens).
			lockInTest1 := &models.Mock{
				Version: models.GetVersion(),
				Name:    "pg-lock-t1-own",
				Kind:    models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "UPDATE shedlock SET lock_until = $1, locked_at = $2, locked_by = $3 WHERE name = $4",
							Relations:     []string{"public.shedlock"},
						},
					},
					ReqTimestampMock: w1.Start.Add(50 * time.Millisecond),
					ResTimestampMock: w1.Start.Add(52 * time.Millisecond),
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest, IsFiltered: true},
			}
			// Ordinary table recording captured INSIDE test-1's window (own == true).
			ordInTest1 := &models.Mock{
				Version: models.GetVersion(),
				Name:    "pg-ord-t1-own",
				Kind:    models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "UPDATE stock SET seen_at = $1 WHERE sku = $2",
							Relations:     []string{"public.stock"},
						},
					},
					ReqTimestampMock: w1.Start.Add(60 * time.Millisecond),
					ResTimestampMock: w1.Start.Add(62 * time.Millisecond),
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest, IsFiltered: true},
			}
			// HTTP/2 lock recording captured INSIDE test-1's window.
			h2LockInTest1 := &models.Mock{
				Version: models.GetVersion(),
				Name:    "h2-lock-t1-own",
				Kind:    models.HTTP2,
				Spec: models.MockSpec{
					HTTP2Req: &models.HTTP2Req{
						Method: models.Method("PUT"),
						URL:    "/locks/job1",
					},
					ReqTimestampMock: w1.Start.Add(70 * time.Millisecond),
					ResTimestampMock: w1.Start.Add(72 * time.Millisecond),
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest, IsFiltered: true},
			}

			mm := NewMockManager(nil, nil, zap.NewNop())
			t.Cleanup(mm.Close)
			mm.SeedRecordedWindows([]models.TestWindow{w1, w2})
			mm.SeedStartupCutoff(w1.Start)

			mm.SetMocksWithWindow([]*models.Mock{lockInTest1, ordInTest1, h2LockInTest1}, []*models.Mock{lockBoot}, models.BaseTime, base.Add(time.Hour))
			if proven {
				mm.ServeExactPool(models.PoolKeyNone, []string{lockBoot.Name})
			}

			// 1. App start: unrecorded lock name refused; clock/pod allowed.
			bootHeld, _ := integrations.HoldToRound(mm, mm.MarkCallRound())
			if integrations.AllowOutsideRecordingChangedValueWithKind(bootHeld, lockBoot, dynamicval.VerdictUnclear, dynamicval.KindNone, false, false) {
				t.Fatalf("app-start unrecorded lock name must be refused")
			}
			if !integrations.AllowOutsideRecordingChangedValueWithKind(bootHeld, lockBoot, dynamicval.VerdictAppMinted, dynamicval.KindTimestamp, false, false) {
				t.Fatalf("app-start lock clock shift must stay allowed")
			}
			if !integrations.AllowOutsideRecordingChangedValueWithKind(bootHeld, lockBoot, dynamicval.VerdictUnclear, dynamicval.KindNone, false, true) {
				t.Fatalf("app-start lock pod owner write payload must stay allowed")
			}

			// 2. Open test-1: own==true lock name refused; own==true ordinary table allowed!
			if proven {
				mm.ServeExactTest("test-1", []*models.Mock{lockInTest1, ordInTest1, h2LockInTest1})
			} else {
				mm.SetMocksWithWindow([]*models.Mock{lockInTest1, ordInTest1, h2LockInTest1}, []*models.Mock{lockBoot}, w1.Start, w1.End)
			}
			openHeld, _ := integrations.HoldToRound(mm, mm.MarkCallRound())
			stagedOpen, err := openHeld.GetFilteredMocksInWindow()
			if err != nil {
				t.Fatalf("GetFilteredMocksInWindow: %v", err)
			}
			byName := make(map[string]*models.Mock, len(stagedOpen))
			for _, mk := range stagedOpen {
				if mk != nil {
					byName[mk.Name] = mk
				}
			}
			stagedLock := byName[lockInTest1.Name]
			stagedOrd := byName[ordInTest1.Name]
			stagedH2Lock := byName[h2LockInTest1.Name]
			if stagedLock == nil || stagedOrd == nil || stagedH2Lock == nil {
				t.Fatalf("missing staged open-test mocks: lock=%v ord=%v h2=%v", stagedLock != nil, stagedOrd != nil, stagedH2Lock != nil)
			}
			if !integrations.OwnedByOpenTest(openHeld, stagedLock) || !integrations.OwnedByOpenTest(openHeld, stagedOrd) {
				t.Fatalf("expected staged test-1 mocks to be OwnedByOpenTest")
			}
			if integrations.AllowOutsideRecordingChangedValueWithKind(openHeld, stagedLock, dynamicval.VerdictUnclear, dynamicval.KindNone, false, false) {
				t.Fatalf("open-test own==true PG lock name must be refused")
			}
			if integrations.AllowOutsideRecordingChangedValueWithKind(openHeld, stagedH2Lock, dynamicval.VerdictUnclear, dynamicval.KindNone, false, true, integrations.OutsideRecordingWriteRefuseLockName) {
				t.Fatalf("open-test own==true HTTP/2 lock name must be refused")
			}
			if !integrations.AllowOutsideRecordingChangedValueWithKind(openHeld, stagedOrd, dynamicval.VerdictUnclear, dynamicval.KindNone, false, false) {
				t.Fatalf("open-test own==true ordinary table unused VerdictUnclear must stay allowed (v3.13.23)")
			}

			// 3. Gap after test-1: unrecorded lock name refused.
			if proven {
				mm.ServeExactPool(models.PoolKeyNone, []string{lockBoot.Name})
				mm.EndRunTest("test-1")
			} else {
				mm.CloseActiveTestWindow()
				mm.EndRunTest("test-1")
			}
			gapHeld, _ := integrations.HoldToRound(mm, mm.MarkCallRound())
			if integrations.AllowOutsideRecordingChangedValueWithKind(gapHeld, lockBoot, dynamicval.VerdictUnclear, dynamicval.KindNone, false, false) {
				t.Fatalf("gap unrecorded lock name must be refused")
			}
		})
	}
}
