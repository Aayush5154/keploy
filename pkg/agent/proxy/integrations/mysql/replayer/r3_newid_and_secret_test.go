package replayer_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

// TestMySQL_SecretOnlyNoiseDoesNotCoverMaskedEmail verifies that a redacted
// request-side secret never counts as proof that a masked email place is
// covered:
//
// A v3.13.23 recording of `UPDATE users SET password_hash=? WHERE email=?`
// (>=16 recordings) has:
//   - keployPII + keployPIIFields="email: mysql.email"
//   - NO keployPIINoise and NO keployRedaction
//   - Mock.Noise containing ONLY the anchored redacted password_hash secret
//     (`^secret-hash-redacted-...$`)
//
// The redacted secret must NEVER count as proof that the email slot is covered:
// indexing email as Plain caused the live real email to miss and be refused as
// NeverRecorded between tests (where v3.13.23 answers).
func TestMySQL_SecretOnlyNoiseDoesNotCoverMaskedEmail(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}
	const sqlText = "UPDATE users SET password_hash=? WHERE email=?"
	// Use >256 recordings so ShapeBucketIndex is active and use a
	// format-preserving masked email matching Keploy's real PII redactor.
	const nRecs = 300
	allMocks := make([]*models.Mock, 0, nRecs)
	poolNames := make([]string, 0, nRecs)
	for i := 0; i < nRecs; i++ {
		name := fmt.Sprintf("secret-email-%03d", i)
		secretHash := fmt.Sprintf("sha256-redacted-hash-val-%03d", i)
		fakeEmail := fmt.Sprintf("zxcvbn-qwert-%03d@shop-mail.com", i)
		ts := t0.Add(20*time.Second + time.Duration(i)*10*time.Millisecond)
		m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: secretHash},
			{Type: uint16(mysql.FieldTypeVarString), Value: fakeEmail},
		}, ts, int64(i+1))
		m.Spec.Metadata["keployPII"] = "v1:261cb5b74abcc6972f6bdeda"
		m.Spec.Metadata["keployPIIFields"] = "email: mysql.email"
		// Secret-only Mock.Noise: anchored literal matching password_hash ONLY;
		// NO keployPIINoise and NO keployRedaction (exact v3.13.23 shape).
		m.Noise = []string{"^" + secretHash + "$"}
		allMocks = append(allMocks, m)
		poolNames = append(poolNames, name)
	}

	mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, false, 64<<20)

	// Replay between tests with a real live email (same format-preserving form)
	// and a live password_hash.
	req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeVarString), Value: "sha256-live-hash-val-999"},
		{Type: uint16(mysql.FieldTypeVarString), Value: "actual-users-999@shop-mail.com"},
	})
	dc.Database = "shop"
	resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
	if err != nil || !ok || resp == nil {
		t.Fatalf("secret-only noise with masked email between tests must be answered (not refused as NeverRecorded), got ok=%v err=%v miss=%s", ok, err, miss)
	}
}

// TestMySQL_CaseE_NewID_AllEqualAnswersRead_StartGapOpen verifies that a read
// carrying a fresh request UUID in every call with identical recorded answers
// is answered in all states without consuming recordings:
//
// `SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?`
// recorded 20 times with 20 distinct request UUIDs (1 at app start, 18 across
// pauses, 1 inside open test 8) where ALL 20 recorded answers are identical
// (`0`). Replayed with brand-new UUIDs at app start, in every pause (including
// more calls than recorded mocks to prove nothing is consumed), and inside an
// open test: MUST be answered in ALL states.
//
// Negative controls verify strict refusal stays intact when:
//   - answers differ across recordings,
//   - recorded values repeat instead of being all distinct,
//   - live UUID is known from an inbound request, or
//   - values are plain business words instead of app-made IDs.
func TestMySQL_CaseE_NewID_AllEqualAnswersRead_StartGapOpen(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	const sqlText = "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?"

	windows := make([]models.TestWindow, 0, 9)
	for i := 1; i <= 9; i++ {
		base := t0.Add(time.Duration(i*10) * time.Second)
		windows = append(windows, models.TestWindow{
			TestCase: fmt.Sprintf("T%d", i),
			Start:    base,
			End:      base.Add(3 * time.Second),
		})
	}

	buildEnv := func(t *testing.T, state string, varyAnswer bool, repeatVal bool, useWords bool, inboundKnown string) *proxy.MockManager {
		t.Helper()
		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1<<20)
		if err != nil {
			t.Fatalf("NewDiskMocksWithBudget: %v", err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(64 << 20)
		disk.SetSortByReqTime()
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		var (
			sortOrd     int64 = 1
			startupList []*models.Mock
			workerNames []string
			t8Own       []*models.Mock
		)
		valFor := func(idx int) string {
			if useWords {
				return fmt.Sprintf("table_alpha_%02d", idx)
			}
			if repeatVal && idx <= 19 {
				return r11UUID(7100001)
			}
			return r11UUID(7100000 + idx)
		}
		ansFor := func(idx int) string {
			if varyAnswer && idx == 10 {
				return "1"
			}
			return "0"
		}
		add := func(name string, idx int, ts time.Time, ownT8 bool) {
			m := mkCountedSelectExecMock(name, sqlText, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: valFor(idx)},
			}, ansFor(idx), ts, sortOrd)
			sortOrd++
			m.Spec.Metadata["database"] = "shop"
			m.Spec.Metadata["connID"] = "c1"
			if ownT8 {
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				m.TestModeInfo.IsFiltered = true
				t8Own = append(t8Own, m)
			} else {
				m.TestModeInfo.Lifetime = models.LifetimeSession
				m.TestModeInfo.IsFiltered = false
				if idx == 1 {
					startupList = append(startupList, m)
				}
				workerNames = append(workerNames, m.Name)
			}
			if err := disk.Add(m); err != nil {
				t.Fatalf("disk.Add(%s): %v", name, err)
			}
		}

		// 1 at app start (+1s).
		add("newid-start", 1, t0.Add(1*time.Second), false)
		// 2 in each of 9 pauses (+15s, +25s, ...).
		idx := 2
		for p := 1; p <= 9; p++ {
			base := t0.Add(time.Duration(p*10+5) * time.Second)
			add(fmt.Sprintf("newid-p%d-a", p), idx, base, false)
			idx++
			add(fmt.Sprintf("newid-p%d-b", p), idx, base.Add(200*time.Millisecond), false)
			idx++
		}
		// 1 inside Test 8 (+81s).
		add("newid-open8", idx, t0.Add(81*time.Second), true)

		if err := disk.Flush(); err != nil {
			t.Fatalf("disk.Flush: %v", err)
		}
		disk.Finalize()

		pw, err := proxy.NewExactPoolWindow(disk, 64<<10, workerNames, false, t0, zap.NewNop())
		if err != nil {
			t.Fatalf("NewExactPoolWindow: %v", err)
		}
		mm := proxy.NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(func() { mm.Close() })
		mm.SetExactMatching(true)
		mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
		mm.SeedRecordedWindows(windows)
		mm.SetExactPoolWindow(pw)
		mm.SetRecordedAll(disk.RangeAll)
		mm.SetRecordingSource(disk.RangeKeys)
		mm.SetAppStartRecordingSource(disk.RangeKeys)
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetMocksWithWindow(nil, startupList, models.BaseTime, t0.Add(2*time.Hour))

		switch state {
		case "start":
			// Before T1: app-start state.
			mm.ServeExactPool("boot", workerNames)
		case "gap":
			mm.ServeExactTest("T1", nil)
			mm.ReleaseExactTest("T1", windows[0].End)
			mm.ServeExactPool("gap1", workerNames)
		case "open8":
			mm.ServeExactTest("T1", nil)
			mm.ReleaseExactTest("T1", windows[0].End)
			mm.ServeExactWorker(workerNames)
			mm.ServeExactTest("T8", t8Own)
		case "open_no_own":
			mm.ServeExactTest("T1", nil)
			mm.ReleaseExactTest("T1", windows[0].End)
			mm.ServeExactWorker(workerNames)
			mm.ServeExactTest("T2", nil)
		default:
			t.Fatalf("unknown state %q", state)
		}

		ks := dynamicval.NewKnownSet()
		if inboundKnown != "" {
			ks.Add(inboundKnown)
		}
		ks.Freeze()
		mm.SetInboundOrigin(ks, false)
		return mm
	}

	// Positive: ALL states answer with "0" and consume nothing (25 > 20 recs).
	for _, state := range []string{"start", "gap", "open8", "open_no_own"} {
		state := state
		t.Run("positive_"+state, func(t *testing.T) {
			mm := buildEnv(t, state, false, false, false, "")
			nCalls := 3
			if state == "gap" {
				nCalls = 25 // more than 20 recorded mocks -> proves nothing consumed
			}
			for c := 0; c < nCalls; c++ {
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(9200000 + c)},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
				if err != nil || !ok || resp == nil {
					t.Fatalf("state=%s call=%d: want answered '0', got ok=%v err=%v miss=%s", state, c, ok, err, miss)
				}
				if got := firstRowString(resp); got != "0" {
					t.Fatalf("state=%s call=%d: want row '0', got %q", state, c, got)
				}
			}
		})
	}

	// Negative 1: differing answers -> MUST refuse in gap.
	t.Run("negative_differing_answers_refused", func(t *testing.T) {
		mm := buildEnv(t, "gap", true, false, false, "")
		req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(9300001)},
		})
		dc.Database = "shop"
		if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc); err != nil || (ok && resp != nil) {
			t.Fatalf("differing answers in gap must refuse, got ok=%v resp=%v err=%v", ok, resp, err)
		}
	})

	// Negative 2: repeating recorded value (not all distinct) -> MUST refuse in gap.
	t.Run("negative_repeating_value_refused", func(t *testing.T) {
		mm := buildEnv(t, "gap", false, true, false, "")
		req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(9300002)},
		})
		dc.Database = "shop"
		if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc); err != nil || (ok && resp != nil) {
			t.Fatalf("repeating recorded UUID in gap must refuse, got ok=%v resp=%v err=%v", ok, resp, err)
		}
	})

	// Negative 3: inbound-known live UUID -> MUST refuse in gap.
	t.Run("negative_inbound_known_uuid_refused", func(t *testing.T) {
		liveID := r11UUID(9300003)
		mm := buildEnv(t, "gap", false, false, false, liveID)
		req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: liveID},
		})
		dc.Database = "shop"
		if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc); err != nil || (ok && resp != nil) {
			t.Fatalf("inbound-known UUID in gap must refuse, got ok=%v resp=%v err=%v", ok, resp, err)
		}
	})

	// Negative 4: plain business words (not app-made IDs) -> MUST refuse in gap.
	t.Run("negative_plain_words_refused", func(t *testing.T) {
		mm := buildEnv(t, "gap", false, false, true, "")
		req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: "payments_table"},
		})
		dc.Database = "shop"
		if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc); err != nil || (ok && resp != nil) {
			t.Fatalf("plain word table_name in gap must refuse, got ok=%v resp=%v err=%v", ok, resp, err)
		}
	})
}

// TestMySQL_CaseE_NewID_CacheInvalidatesAcrossMultipleRestages verifies that
// mysqlReadEqualAnswerCache clears and re-arms across repeated restages on a
// single MockManager so Set 3 (differing answers) never receives Set 2's stale
// equal-answer mock and Set 4 (equal "1") never receives Set 2's stale "0".
func TestMySQL_CaseE_NewID_CacheInvalidatesAcrossMultipleRestages(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	const sqlText = "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?"

	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
	}

	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(func() { mm.Close() })
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })

	stageSet := func(t *testing.T, setNum int, baseAnswer string, varyLast bool) {
		t.Helper()
		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1<<20)
		if err != nil {
			t.Fatalf("set %d NewDiskMocksWithBudget: %v", setNum, err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(64 << 20)
		disk.SetSortByReqTime()
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		var workerNames []string
		for i := 1; i <= 10; i++ {
			ans := baseAnswer
			if varyLast && i == 10 {
				ans = "9"
			}
			m := mkCountedSelectExecMock(
				fmt.Sprintf("set%d-m%02d", setNum, i),
				sqlText,
				[]mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(setNum*10000 + i)}},
				ans,
				t0.Add(20*time.Second+time.Duration(i)*10*time.Millisecond),
				int64(i),
			)
			m.Spec.Metadata["database"] = "shop"
			m.Spec.Metadata["connID"] = "c1"
			m.TestModeInfo.Lifetime = models.LifetimeSession
			m.TestModeInfo.IsFiltered = false
			if err := disk.Add(m); err != nil {
				t.Fatalf("set %d disk.Add: %v", setNum, err)
			}
			workerNames = append(workerNames, m.Name)
		}
		if err := disk.Flush(); err != nil {
			t.Fatalf("set %d disk.Flush: %v", setNum, err)
		}
		disk.Finalize()

		pw, err := proxy.NewExactPoolWindow(disk, 64<<10, workerNames, false, t0, zap.NewNop())
		if err != nil {
			t.Fatalf("set %d NewExactPoolWindow: %v", setNum, err)
		}
		mm.SeedRecordedWindows(windows)
		mm.SetExactPoolWindow(pw)
		mm.SetRecordedAll(disk.RangeAll)
		mm.SetRecordingSource(disk.RangeKeys)
		mm.SetAppStartRecordingSource(disk.RangeKeys)
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(2*time.Hour))
		mm.ServeExactTest("T1", nil)
		mm.ReleaseExactTest("T1", windows[0].End)
		mm.ServeExactPool(fmt.Sprintf("gap-set%d", setNum), workerNames)
		ks := dynamicval.NewKnownSet()
		ks.Freeze()
		mm.SetInboundOrigin(ks, false)
	}

	callLive := func(idSeed int) (*mysql.Response, bool, string, error) {
		req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(idSeed)},
		})
		dc.Database = "shop"
		return replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
	}

	// Set 1: all equal "0" -> answered "0" (populates cache).
	stageSet(t, 1, "0", false)
	if resp, ok, miss, err := callLive(950001); err != nil || !ok || resp == nil || firstRowString(resp) != "0" {
		t.Fatalf("set 1: want '0', got ok=%v row=%q err=%v miss=%s", ok, firstRowString(resp), err, miss)
	}

	// Restage -> Set 2: all equal "0" -> answered "0" (populates Set 2 after
	// first restage consumed initial WhenRestaged hook).
	stageSet(t, 2, "0", false)
	if resp, ok, miss, err := callLive(950002); err != nil || !ok || resp == nil || firstRowString(resp) != "0" {
		t.Fatalf("set 2: want '0', got ok=%v row=%q err=%v miss=%s", ok, firstRowString(resp), err, miss)
	}

	// Restage -> Set 3: differing answers ("0" vs "9") -> MUST refuse (never
	// leak Set 2's stale cached "0").
	stageSet(t, 3, "0", true)
	if resp, ok, _, err := callLive(950003); err != nil || (ok && resp != nil) {
		t.Fatalf("set 3 (differing answers after 2nd restage) must refuse, got ok=%v row=%q err=%v", ok, firstRowString(resp), err)
	}

	// Restage -> Set 4: all equal "1" -> MUST answer "1" (never stale "0").
	stageSet(t, 4, "1", false)
	if resp, ok, miss, err := callLive(950004); err != nil || !ok || resp == nil || firstRowString(resp) != "1" {
		t.Fatalf("set 4 (all equal '1' after 3rd restage): want '1', got ok=%v row=%q err=%v miss=%s", ok, firstRowString(resp), err, miss)
	}
}

// TestMySQL_HBeatTwo_PartialPauseWindowUsesWholeShape verifies that when a
// two-pod heartbeat shape (podA x10, podB x10 across the whole set) enters p1
// with only {podA, podB, podA} visible in the local pause window, the repeat
// guard inspects the whole shape (zero singletons) and confirms a new boot ID.
func TestMySQL_HBeatTwo_PartialPauseWindowUsesWholeShape(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	const sqlText = "INSERT INTO beats (instance_id, at) VALUES (?, ?)"
	podA := r11UUID(7700001)
	podB := r11UUID(7700002)

	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
	}
	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1<<20)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(64 << 20)
	disk.SetSortByReqTime()
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	var p1Subset []string
	for i := 0; i < 20; i++ {
		id := podA
		if i%2 == 1 {
			id = podB
		}
		ts := t0.Add(20*time.Second + time.Duration(i)*200*time.Millisecond)
		if i == 0 {
			ts = t0.Add(1 * time.Second)
		} else if i >= 3 {
			ts = t0.Add(50*time.Second + time.Duration(i)*200*time.Millisecond)
		}
		m := mkBareOKExecWriteMock(
			fmt.Sprintf("hb2-%02d", i),
			sqlText,
			[]mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: id},
				{Type: uint16(mysql.FieldTypeVarString), Value: ts.Format(time.RFC3339)},
			},
			ts,
			int64(i+1),
		)
		m.Spec.Metadata["database"] = "shop"
		m.Spec.Metadata["connID"] = "c1"
		if err := disk.Add(m); err != nil {
			t.Fatalf("disk.Add %d: %v", i, err)
		}
		// Only expose {podA, podB, podA} in gap1 pool window.
		if i < 3 {
			p1Subset = append(p1Subset, m.Name)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 64<<10, p1Subset, false, t0, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(func() { mm.Close() })
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	mm.SeedRecordedWindows(windows)
	mm.SetExactPoolWindow(pw)
	mm.SetRecordedAll(disk.RangeAll)
	mm.SetRecordingSource(disk.RangeKeys)
	mm.SetAppStartRecordingSource(disk.RangeKeys)
	mm.SetRecordedOfKind(disk.RangeKind)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(2*time.Hour))
	mm.ServeExactTest("T1", nil)
	mm.ReleaseExactTest("T1", windows[0].End)
	mm.ServeExactPool("gap1", p1Subset)
	ks := dynamicval.NewKnownSet()
	ks.Freeze()
	mm.SetInboundOrigin(ks, false)

	req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8800001)},
		{Type: uint16(mysql.FieldTypeVarString), Value: liveNow.Format(time.RFC3339)},
	})
	dc.Database = "shop"
	resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
	if err != nil || !ok || resp == nil {
		t.Fatalf("hbeattwo p1 with partial window {A,B,A} must confirm using whole-shape summary, got ok=%v err=%v miss=%s", ok, err, miss)
	}
}
