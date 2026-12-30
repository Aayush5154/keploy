package http_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

func mkGateAHTTPTestMock(name, method, rawURL, reqBody, respBody string, ts time.Time, perTest bool) *models.Mock {
	lifetime := models.LifetimePerTest
	metaLifetime := models.MetadataLifetimePerTest
	if !perTest {
		lifetime = models.LifetimeSession
		metaLifetime = models.MetadataLifetimeSession
	}
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.HTTP,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"type":                     "Http",
				models.MetadataLifetimeKey: metaLifetime,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			HTTPReq: &models.HTTPReq{
				Method:     models.Method(method),
				ProtoMajor: 1,
				ProtoMinor: 1,
				URL:        rawURL,
				Header: map[string]string{
					"Host":         "svc.internal",
					"Accept":       "application/json",
					"Content-Type": "application/json",
				},
				Body: reqBody,
			},
			HTTPResp: &models.HTTPResp{
				StatusCode: 200,
				Header: map[string]string{
					"Content-Type": "application/json",
				},
				Body: respBody,
			},
		},
		TestModeInfo: models.TestModeInfo{
			Lifetime:   lifetime,
			IsFiltered: perTest,
		},
	}
}

// TestHTTPExactPoolWindowGateA_3300Start_27000Pause_ByteIdenticalParity
// verifies off-heap startup window parity for HTTP/1.1:
//   - 3,300 pre-cutoff startup recordings + 27,000 pause recordings (spanning
//     both small keyed routes and a >4,096 giant route cohort) + open-test own
//     recordings + last-pause recordings.
//   - Window ON (ExactPoolWindow with preCutoffOffHeap=true, zero startup/pause
//     mocks eagerly loaded into MockManager.startup) vs Window OFF (all 30,300
//     mocks eagerly resident in RAM) produce byte-identical responses and
//     identical refusals across ALL 4 states: app start, open test, pause
//     between tests, and last pause.
//   - Disk-only startup recordings never count as "never recorded" at any door.
func TestHTTPExactPoolWindowGateA_3300Start_27000Pause_ByteIdenticalParity(t *testing.T) {
	t.Setenv(provenswitch.Env, "1")
	ctx := context.Background()
	base := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	w1Start := base.Add(10 * time.Minute)
	w1End := w1Start.Add(10 * time.Second)
	w2Start := base.Add(20 * time.Minute)
	w2End := w2Start.Add(10 * time.Second)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: w1Start, End: w1End},
		{TestCase: "test-2", Start: w2Start, End: w2End},
	}

	const (
		numStart = 3300
		numPause = 27000
	)

	allMocks := make([]*models.Mock, 0, numStart+numPause+4)
	poolNames := make([]string, 0, numStart+numPause)
	startupNames := make([]string, 0, numStart)

	// 3,300 pre-cutoff startup mocks:
	//   - first 100 on unique small routes (/boot/small/0..99)
	//   - remaining 3,200 on shared giant cohort route (/items)
	for i := 0; i < numStart; i++ {
		name := fmt.Sprintf("boot-%05d", i)
		ts := base.Add(time.Duration(i) * time.Millisecond)
		var urlStr, reqBody, respBody string
		if i < 100 {
			urlStr = fmt.Sprintf("http://svc.internal/boot/small/%d", i)
			reqBody = fmt.Sprintf(`{"kind":"boot-small","id":%d}`, i)
			respBody = fmt.Sprintf(`{"ans":"boot-small-%d"}`, i)
		} else {
			urlStr = "http://svc.internal/items"
			reqBody = fmt.Sprintf(`{"customer":"boot-cust-%05d","op":"read"}`, i)
			respBody = fmt.Sprintf(`{"ans":"boot-giant-%05d"}`, i)
		}
		mk := mkGateAHTTPTestMock(name, "POST", urlStr, reqBody, respBody, ts, false)
		allMocks = append(allMocks, mk)
		poolNames = append(poolNames, name)
		startupNames = append(startupNames, name)
	}

	// Open-test own mocks for test-1 and test-2.
	own1 := mkGateAHTTPTestMock("own-t1", "POST", "http://svc.internal/own/order", `{"order":"ord-t1"}`, `{"ans":"own-t1"}`, w1Start.Add(2*time.Second), true)
	own2 := mkGateAHTTPTestMock("own-t2", "POST", "http://svc.internal/own/order", `{"order":"ord-t2"}`, `{"ans":"own-t2"}`, w2Start.Add(2*time.Second), true)

	// 27,000 pause mocks: 13,500 in gap1 (between test-1 and test-2) + 13,500 in last pause (after test-2).
	//   - first 100 of each half on unique small routes (/gap1/small/0..99, /last/small/0..99)
	//   - remaining 13,400 of each half on the shared giant route (/items)
	for i := 0; i < numPause; i++ {
		inGap1 := i < numPause/2
		localIdx := i
		if !inGap1 {
			localIdx = i - numPause/2
		}
		var name, urlStr, reqBody, respBody string
		var ts time.Time
		if inGap1 {
			name = fmt.Sprintf("gap1-%05d", localIdx)
			ts = w1End.Add(time.Second + time.Duration(localIdx)*time.Microsecond)
			if localIdx < 100 {
				urlStr = fmt.Sprintf("http://svc.internal/gap1/small/%d", localIdx)
				reqBody = fmt.Sprintf(`{"kind":"gap1-small","id":%d}`, localIdx)
				respBody = fmt.Sprintf(`{"ans":"gap1-small-%d"}`, localIdx)
			} else {
				urlStr = "http://svc.internal/items"
				reqBody = fmt.Sprintf(`{"customer":"gap1-cust-%05d","op":"read"}`, localIdx)
				respBody = fmt.Sprintf(`{"ans":"gap1-giant-%05d"}`, localIdx)
			}
		} else {
			name = fmt.Sprintf("last-%05d", localIdx)
			ts = w2End.Add(time.Second + time.Duration(localIdx)*time.Microsecond)
			if localIdx < 100 {
				urlStr = fmt.Sprintf("http://svc.internal/last/small/%d", localIdx)
				reqBody = fmt.Sprintf(`{"kind":"last-small","id":%d}`, localIdx)
				respBody = fmt.Sprintf(`{"ans":"last-small-%d"}`, localIdx)
			} else {
				urlStr = "http://svc.internal/items"
				reqBody = fmt.Sprintf(`{"customer":"last-cust-%05d","op":"read"}`, localIdx)
				respBody = fmt.Sprintf(`{"ans":"last-giant-%05d"}`, localIdx)
			}
		}
		mk := mkGateAHTTPTestMock(name, "POST", urlStr, reqBody, respBody, ts, false)
		allMocks = append(allMocks, mk)
		poolNames = append(poolNames, name)
	}

	// Build Window OFF (eager RAM) MockManager with identical background/startup seeding.
	eagerMocks := make([]*models.Mock, 0, len(allMocks))
	bgRecs := make([]models.BackgroundRecording, 0, numStart)
	for _, m := range allMocks {
		cp := m.DeepCopy()
		eagerMocks = append(eagerMocks, cp)
		if m.Spec.ReqTimestampMock.Before(w1Start) {
			bgRecs = append(bgRecs, models.BackgroundRecording{
				Mock:    cp,
				Startup: models.StartupDeclarable(cp),
			})
		}
	}
	memMM := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(memMM.Close)
	memMM.ArmSetFence()
	memMM.SetExactMatching(true)
	memMM.SeedStartupCutoff(w1Start)
	memMM.SeedRecordedWindows(windows)
	memMM.SeedBackgroundRecordingsWithStartupOwned(bgRecs, nil)
	memMM.SetExplicitWorkerStartupMocks(startupNames)
	memMM.SetMocksWithWindow(nil, eagerMocks, models.BaseTime, w2End.Add(time.Hour))
	memMM.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, m := range eagerMocks {
			if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
				break
			}
		}
		return nil
	})
	memMM.ServeExactBackground(models.RecordedWithS12Routing, nil, nil)
	memMM.ServeExactPool(models.PoolKeyNone, poolNames)

	// Build Window ON (ExactPoolWindow with preCutoffOffHeap=true) MockManager.
	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(32 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range allMocks {
		if err := disk.Add(m.DeepCopy()); err != nil {
			t.Fatalf("disk.Add(%s): %v", m.Name, err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 32<<20, poolNames, true, w1Start, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	diskMM := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(diskMM.Close)
	diskMM.ArmSetFence()
	diskMM.SetExactMatching(true)
	diskMM.SeedStartupCutoff(w1Start)
	diskMM.SeedRecordedWindows(windows)
	diskMM.SetExactPoolWindow(pw)
	// Off-heap declarable startup names seeded atomically (matching Window OFF).
	diskMM.SeedBackgroundRecordingsWithStartupOwned(nil, startupNames)
	diskMM.SetExplicitWorkerStartupMocks(startupNames)
	diskMM.SetMocksWithWindow(nil, nil, models.BaseTime, w2End.Add(time.Hour))
	diskMM.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		return disk.RangeAll(visit)
	})
	diskMM.ServeExactBackground(models.RecordedWithS12Routing, nil, nil)
	diskMM.ServeExactPool(models.PoolKeyNone, poolNames)

	if !diskMM.WindowKindActive(models.HTTP) {
		t.Fatal("precondition: ExactPoolWindow must be active for HTTP")
	}
	if st, _ := diskMM.GetStartupMocks(); len(st) != 0 {
		t.Fatalf("precondition: expected 0 eagerly loaded HTTP startup mocks, got %d", len(st))
	}

	hdrs := http.Header{
		"Host":         {"svc.internal"},
		"Accept":       {"application/json"},
		"Content-Type": {"application/json"},
	}

	type callCase struct {
		label      string
		url        string
		body       string
		wantOK     bool
		wantBody   string
		diskExists bool
	}

	assertParity := func(state string, cases []callCase) {
		t.Helper()
		for _, tc := range cases {
			mOK, mMock, mMiss, mRep, mErr := httpparser.MatchForWindowTest(ctx, "POST", tc.url, hdrs, []byte(tc.body), memMM, memMM, nil, false, true)
			dOK, dMock, dMiss, dRep, dErr := httpparser.MatchForWindowTest(ctx, "POST", tc.url, hdrs, []byte(tc.body), diskMM, diskMM, nil, false, true)
			if mErr != nil || dErr != nil {
				t.Fatalf("[%s/%s] errors: mem=%v disk=%v", state, tc.label, mErr, dErr)
			}
			if mOK != tc.wantOK || dOK != mOK {
				t.Fatalf("[%s/%s] ok mismatch: want=%v mem=%v disk=%v", state, tc.label, tc.wantOK, mOK, dOK)
			}
			if tc.wantOK {
				if mMock == nil || dMock == nil || mMock.Spec.HTTPResp == nil || dMock.Spec.HTTPResp == nil {
					t.Fatalf("[%s/%s] nil mock/resp: mem=%v disk=%v", state, tc.label, mMock, dMock)
				}
				if mMock.Spec.HTTPResp.StatusCode != dMock.Spec.HTTPResp.StatusCode ||
					mMock.Spec.HTTPResp.Body != dMock.Spec.HTTPResp.Body ||
					dMock.Spec.HTTPResp.Body != tc.wantBody {
					t.Fatalf("[%s/%s] response mismatch: mem=(%d %q) disk=(%d %q) want=%q",
						state, tc.label,
						mMock.Spec.HTTPResp.StatusCode, mMock.Spec.HTTPResp.Body,
						dMock.Spec.HTTPResp.StatusCode, dMock.Spec.HTTPResp.Body,
						tc.wantBody,
					)
				}
			} else {
				// Miss classification must stay byte-identical between Window OFF and Window ON.
				if mMiss != dMiss {
					t.Fatalf("[%s/%s] miss reason mismatch: mem=%q disk=%q", state, tc.label, mMiss, dMiss)
				}
				if (mRep == nil) != (dRep == nil) {
					t.Fatalf("[%s/%s] mismatch report nil skew: mem=%v disk=%v", state, tc.label, mRep, dRep)
				}
				if mRep != nil && dRep != nil {
					if mRep.MatchPhase != dRep.MatchPhase || mRep.NextSteps != dRep.NextSteps ||
						(mRep.ClosestMock != "") != (dRep.ClosestMock != "") ||
						(tc.diskExists && mRep.ClosestMock != dRep.ClosestMock) {
						t.Fatalf("[%s/%s] mismatch report diverged: mem={Closest:%q Phase:%q Next:%q} disk={Closest:%q Phase:%q Next:%q}",
							state, tc.label,
							mRep.ClosestMock, mRep.MatchPhase, mRep.NextSteps,
							dRep.ClosestMock, dRep.MatchPhase, dRep.NextSteps,
						)
					}
					if tc.diskExists && dRep.ClosestMock == "" && dMiss == "" {
						t.Fatalf("[%s/%s] disk-only recording was misclassified as never-recorded: %+v", state, tc.label, dRep)
					}
				}
			}
		}
	}

	// State 1: App start (before test-1) -- disk-only startup mocks must answer
	// identically and never count as "never recorded".
	assertParity("app_start", []callCase{
		{label: "boot_small_hit", url: "http://svc.internal/boot/small/42", body: `{"kind":"boot-small","id":42}`, wantOK: true, wantBody: `{"ans":"boot-small-42"}`},
		{label: "boot_giant_hit", url: "http://svc.internal/items", body: `{"customer":"boot-cust-02500","op":"read"}`, wantOK: true, wantBody: `{"ans":"boot-giant-02500"}`},
		{label: "never_recorded_miss", url: "http://svc.internal/items", body: `{"customer":"never-cust-99999","op":"read"}`, wantOK: false},
	})

	// State 2: Open test-1 -- own mock answers identically; disk-only startup
	// and pause mocks refuse with identical miss classification (never counted
	// as "never recorded") and never-recorded calls refuse identically.
	memMM.ServeExactTest("test-1", []*models.Mock{own1.DeepCopy()})
	diskMM.ServeExactTest("test-1", []*models.Mock{own1.DeepCopy()})
	assertParity("open_test_1", []callCase{
		{label: "own_t1_hit", url: "http://svc.internal/own/order", body: `{"order":"ord-t1"}`, wantOK: true, wantBody: `{"ans":"own-t1"}`},
		{label: "boot_small_in_open_test", url: "http://svc.internal/boot/small/17", body: `{"kind":"boot-small","id":17}`, wantOK: false, diskExists: true},
		{label: "boot_giant_in_open_test", url: "http://svc.internal/items", body: `{"customer":"boot-cust-02100","op":"read"}`, wantOK: false, diskExists: true},
		{label: "gap1_small_in_open_test", url: "http://svc.internal/gap1/small/22", body: `{"kind":"gap1-small","id":22}`, wantOK: false, diskExists: true},
		{label: "never_recorded_open_miss", url: "http://svc.internal/items", body: `{"customer":"never-open-99999","op":"read"}`, wantOK: false},
	})

	// State 3: Pause between test-1 and test-2 (gap1) -- both disk-only startup
	// and disk-only gap1 mocks answer identically.
	memMM.ServeExactPool("gap1", poolNames)
	diskMM.ServeExactPool("gap1", poolNames)
	assertParity("pause_gap1", []callCase{
		{label: "boot_small_in_gap1", url: "http://svc.internal/boot/small/77", body: `{"kind":"boot-small","id":77}`, wantOK: true, wantBody: `{"ans":"boot-small-77"}`},
		{label: "gap1_small_hit", url: "http://svc.internal/gap1/small/55", body: `{"kind":"gap1-small","id":55}`, wantOK: true, wantBody: `{"ans":"gap1-small-55"}`},
		{label: "gap1_giant_hit", url: "http://svc.internal/items", body: `{"customer":"gap1-cust-10000","op":"read"}`, wantOK: true, wantBody: `{"ans":"gap1-giant-10000"}`},
		{label: "never_recorded_gap1_miss", url: "http://svc.internal/items", body: `{"customer":"never-gap1-99999","op":"read"}`, wantOK: false},
	})

	// State 4: Open test-2 -> Last pause (after test-2) -- disk-only last-pause
	// and startup mocks answer identically.
	memMM.ServeExactTest("test-2", []*models.Mock{own2.DeepCopy()})
	diskMM.ServeExactTest("test-2", []*models.Mock{own2.DeepCopy()})
	assertParity("open_test_2", []callCase{
		{label: "own_t2_hit", url: "http://svc.internal/own/order", body: `{"order":"ord-t2"}`, wantOK: true, wantBody: `{"ans":"own-t2"}`},
	})
	memMM.ServeExactPool("last_pause", poolNames)
	diskMM.ServeExactPool("last_pause", poolNames)
	assertParity("last_pause", []callCase{
		{label: "boot_giant_in_last_pause", url: "http://svc.internal/items", body: `{"customer":"boot-cust-03100","op":"read"}`, wantOK: true, wantBody: `{"ans":"boot-giant-03100"}`},
		{label: "last_small_hit", url: "http://svc.internal/last/small/88", body: `{"kind":"last-small","id":88}`, wantOK: true, wantBody: `{"ans":"last-small-88"}`},
		{label: "last_giant_hit", url: "http://svc.internal/items", body: `{"customer":"last-cust-12345","op":"read"}`, wantOK: true, wantBody: `{"ans":"last-giant-12345"}`},
		{label: "never_recorded_last_miss", url: "http://svc.internal/items", body: `{"customer":"never-last-99999","op":"read"}`, wantOK: false},
	})
}

// TestHTTP_GateA_300StartCalls_BoundedDiskLoads verifies that 300 app-start
// calls against a giant >30,000 HTTP/1.1 cohort (3,335 pre-cutoff start +
// 26,692 post-cutoff pause recordings sharing POST /own/find, where each call
// has a new request_id UUID and a recorded customer UUID) resolve via the
// compact in-memory field key index with ~300 disk loads total (~1 per call),
// NOT 300 x 3,335 or 300 x 30,027, and that an absent key skips all 26,692
// later-pause recordings in metadata before decoding.
func TestHTTP_GateA_300StartCalls_BoundedDiskLoads(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	w1Start := base.Add(10 * time.Minute)
	w1End := w1Start.Add(10 * time.Second)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: w1Start, End: w1End},
	}

	const (
		numStart = 3335
		numPause = 26692
		numCalls = 300
	)

	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(32 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	poolNames := make([]string, 0, numStart+numPause)
	startupNames := make([]string, 0, numStart)

	mkFindMock := func(name, reqUUID, custUUID string, ts time.Time) *models.Mock {
		body := fmt.Sprintf(`{"request_id":%q,"customer":%q,"filters":[{"field":"created_at","op":"gte","value":"2026-12-30"},{"field":"status","op":"eq","value":"open"}]}`, reqUUID, custUUID)
		m := mkGateAHTTPTestMock(name, "POST", "http://127.0.0.1:8097/own/find", body, "own-"+custUUID, ts, true)
		m.Spec.HTTPReq.Header["Host"] = "127.0.0.1:8097"
		return m
	}
	for i := 0; i < numStart; i++ {
		name := fmt.Sprintf("start-find-%05d", i)
		reqUUID := fmt.Sprintf("11111111-1111-4111-8111-%012d", i)
		custUUID := fmt.Sprintf("aaaaaaaa-aaaa-4aaa-8aaa-%012d", i)
		m := mkFindMock(name, reqUUID, custUUID, base.Add(time.Duration(i)*time.Millisecond))
		if err := disk.Add(m); err != nil {
			t.Fatalf("disk.Add(%s): %v", name, err)
		}
		startupNames = append(startupNames, name)
		poolNames = append(poolNames, name)
	}
	for i := 0; i < numPause; i++ {
		name := fmt.Sprintf("pause-find-%05d", i)
		reqUUID := fmt.Sprintf("22222222-2222-4222-8222-%012d", i)
		custUUID := fmt.Sprintf("bbbbbbbb-bbbb-4bbb-8bbb-%012d", i)
		m := mkFindMock(name, reqUUID, custUUID, w1End.Add(time.Second+time.Duration(i)*time.Microsecond))
		if err := disk.Add(m); err != nil {
			t.Fatalf("disk.Add(%s): %v", name, err)
		}
		poolNames = append(poolNames, name)
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 32<<20, poolNames, true, w1Start, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	diskMM := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(diskMM.Close)
	diskMM.SetExactMatching(true)
	diskMM.SeedStartupCutoff(w1Start)
	diskMM.SeedRecordedWindows(windows)
	diskMM.SetExactPoolWindow(pw)
	diskMM.SeedBackgroundRecordingsWithStartupOwned(nil, startupNames)
	diskMM.SetExplicitWorkerStartupMocks(startupNames)
	diskMM.SetMocksWithWindow(nil, nil, models.BaseTime, w1End.Add(time.Hour))
	diskMM.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		return disk.RangeAll(visit)
	})
	diskMM.ServeExactBackground(models.RecordedWithS12Routing, startupNames, nil)
	diskMM.ServeExactPool(models.PoolKeyNone, poolNames)

	hdrs := http.Header{
		"Host":         {"127.0.0.1:8097"},
		"Accept":       {"application/json"},
		"Content-Type": {"application/json"},
	}

	beforeLoads := disk.DiskLoads()
	for i := 0; i < numCalls; i++ {
		idx := (i * 11) % numStart
		custUUID := fmt.Sprintf("aaaaaaaa-aaaa-4aaa-8aaa-%012d", idx)
		newReqUUID := fmt.Sprintf("99999999-9999-4999-8999-%012d", i)
		body := fmt.Sprintf(`{"request_id":%q,"customer":%q,"filters":[{"field":"created_at","op":"gte","value":"2026-12-30"},{"field":"status","op":"eq","value":"open"}]}`, newReqUUID, custUUID)
		ok, mk, miss, _, mErr := httpparser.MatchForWindowTest(ctx, "POST", "http://127.0.0.1:8097/own/find", hdrs, []byte(body), diskMM, diskMM, nil, false, true)
		if mErr != nil || !ok || mk == nil {
			t.Fatalf("call %d (idx=%d): want match, got ok=%v miss=%q err=%v", i, idx, ok, miss, mErr)
		}
		wantBody := "own-" + custUUID
		if mk.Spec.HTTPResp == nil || mk.Spec.HTTPResp.Body != wantBody {
			t.Fatalf("call %d (idx=%d): got body %q, want %q", i, idx, mk.Spec.HTTPResp.Body, wantBody)
		}
	}
	loads300 := disk.DiskLoads() - beforeLoads
	t.Logf("HTTP_300_START_CALLS diskLoads=%d (numStart=%d numPause=%d)", loads300, numStart, numPause)
	if loads300 > 650 {
		t.Fatalf("300 HTTP start calls performed %d disk loads (want <= 650, <=2 per call even with 1B cache, never 300 x %d)", loads300, numStart)
	}

	// Verify pre-decode later-pause metadata skip: even if a completely novel
	// customer misses all field keys, none of the 26,692 post-cutoff pause
	// recordings are decoded from disk at app start.
	missBefore := disk.DiskLoads()
	missBody := `{"request_id":"88888888-8888-4888-8888-000000000001","customer":"cccccccc-cccc-4ccc-8ccc-000000000001","filters":[{"field":"created_at","op":"gte","value":"2026-12-30"},{"field":"status","op":"eq","value":"open"}]}`
	_, _, _, _, _ = httpparser.MatchForWindowTest(ctx, "POST", "http://127.0.0.1:8097/own/find", hdrs, []byte(missBody), diskMM, diskMM, nil, false, true)
	missLoads := disk.DiskLoads() - missBefore
	t.Logf("HTTP_NEVER_START_CALL diskLoads=%d (max allowed <= %d, skipping %d pause mocks)", missLoads, 2*numStart+128, numPause)
	if missLoads > 2*numStart+128 {
		t.Fatalf("app-start miss decoded %d mocks (exceeds 2x %d start mocks; later-pause mocks were not skipped before decode)", missLoads, numStart)
	}
}
