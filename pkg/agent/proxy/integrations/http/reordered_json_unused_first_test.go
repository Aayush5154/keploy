package http_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

type reorderedJSONCase struct {
	name          string
	method        string
	rawURL        string
	recordedBody  string
	reorderedBody string
}

var reorderedJSONCases = []reorderedJSONCase{
	{
		name:          "GET_json_body",
		method:        http.MethodGet,
		rawURL:        "http://api.internal/v1/query",
		recordedBody:  `{"a":1,"b":2,"c":"x"}`,
		reorderedBody: `{"c":"x","b":2,"a":1}`,
	},
	{
		name:          "POST_json_body",
		method:        http.MethodPost,
		rawURL:        "http://api.internal/v1/items",
		recordedBody:  `{"a":1,"b":2,"c":"x"}`,
		reorderedBody: `{"c":"x","b":2,"a":1}`,
	},
	{
		name:          "POST_graphql",
		method:        http.MethodPost,
		rawURL:        "http://api.internal/graphql",
		recordedBody:  `{"operationName":"GetItem","query":"query($id:ID!){item(id:$id){id}}","variables":{"id":"42","lang":"en"}}`,
		reorderedBody: `{"variables":{"lang":"en","id":"42"},"query":"query($id:ID!){item(id:$id){id}}","operationName":"GetItem"}`,
	},
}

func makeReorderedJSONMock(
	name, method, rawURL, reqBody, respBody string,
	ts time.Time,
	lifetime models.Lifetime,
	consume models.ConsumeMode,
	statesLifetime bool,
) *models.Mock {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	meta := map[string]string{
		"name": "Http",
		"type": "mocks",
	}
	if statesLifetime {
		switch lifetime {
		case models.LifetimeSession:
			meta[models.MetadataLifetimeKey] = models.MetadataLifetimeSession
		case models.LifetimeConnection:
			meta[models.MetadataLifetimeKey] = models.MetadataLifetimeConnection
		default:
			meta[models.MetadataLifetimeKey] = models.MetadataLifetimePerTest
		}
	}
	m := &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.HTTP,
		Spec: models.MockSpec{
			Metadata: meta,
			HTTPReq: &models.HTTPReq{
				Method:     models.Method(method),
				ProtoMajor: 1,
				ProtoMinor: 1,
				URL:        rawURL,
				URLParams:  map[string]string{},
				Header: map[string]string{
					"Host":         u.Host,
					"Content-Type": "application/json",
					"Accept":       "application/json",
				},
				Body:      reqBody,
				Timestamp: ts,
			},
			HTTPResp: &models.HTTPResp{
				StatusCode: 200,
				Header: map[string]string{
					"Content-Type": "application/json",
				},
				Body:      respBody,
				Timestamp: ts.Add(time.Millisecond),
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
		},
		TestModeInfo: models.TestModeInfo{
			Lifetime: lifetime,
			Consume:  consume,
		},
	}
	return m
}

func callHTTPInTest(
	t *testing.T,
	mm *proxy.MockManager,
	method, rawURL, body string,
) (bool, string, string) {
	t.Helper()
	hdrs := http.Header{
		"Accept":       {"application/json"},
		"Content-Type": {"application/json"},
	}
	ok, got, _, _, err := httpparser.MatchForWindowTest(
		context.Background(), method, rawURL, hdrs, []byte(body), mm, mm, nil, true, true,
	)
	if err != nil {
		t.Fatalf("MatchForWindowTest(%s %s): %v", method, rawURL, err)
	}
	if !ok || got == nil {
		return false, "", ""
	}
	return true, got.Name, got.Spec.HTTPResp.Body
}

func mountReorderedDiskWindow(t *testing.T, pool []*models.Mock, testStart, testEnd time.Time, expectGiant bool) *proxy.MockManager {
	t.Helper()
	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 64<<10)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetSortByReqTime()
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	if expectGiant {
		// Saturate the 64KB resident budget with unrelated mocks (matching
		// boot_epoch_giant_test.go) so the >4,096 target cohort defers off-heap
		// onto streamLax.
		padBase := testStart.Add(-5 * time.Minute)
		padBody := strings.Repeat("x", 1024)
		for i := 0; i < 80; i++ {
			pad := makeReorderedJSONMock(
				fmt.Sprintf("budget-pad-%03d", i),
				http.MethodGet, fmt.Sprintf("http://api.internal/pad/%d", i),
				"", padBody,
				padBase.Add(time.Duration(i)*time.Millisecond),
				models.LifetimeSession, models.ConsumeReuse, true,
			)
			if err := disk.Add(pad); err != nil {
				t.Fatalf("disk.Add(pad): %v", err)
			}
		}
	}
	for _, m := range pool {
		if err := disk.Add(m.DeepCopy()); err != nil {
			t.Fatalf("disk.Add(%s): %v", m.Name, err)
		}
	}
	disk.Finalize()

	win, err := proxy.NewUnfilteredWindow(disk, 64<<10, nil, zap.NewNop())
	if err != nil {
		t.Fatalf("NewUnfilteredWindow: %v", err)
	}
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SeedRecordedWindows([]models.TestWindow{
		{TestCase: "test-0", Start: testStart.Add(-4 * time.Minute), End: testStart.Add(-2 * time.Minute)},
		{TestCase: "test-1", Start: testStart, End: testEnd},
	})
	mm.SetUnfilteredWindow(win)
	mm.SetMocksWithWindow(nil, nil, testStart, testEnd)
	if expectGiant && win.Stats().ResidentMocks >= 4096 {
		t.Fatalf("expected giant cohort deferred off-heap, got resident=%d", win.Stats().ResidentMocks)
	}
	return mm
}

// TestHTTPInTest_ReorderedJSON_UnusedFirst_MemoryAndDisk verifies that inside
// an open test, among recordings whose JSON request body is equal up to key
// order, unused recordings are served first in recorded order (calls 1..3 ->
// ans-1, ans-2, ans-3), and once all are used call 4 matches v3.13.23 across
// GET-with-JSON-body, POST, and POST /graphql in memory and on disk (both
// resident disk window and deferred giant >4,096 off-heap disk window) in both
// KEPLOY_PROVEN=0 and KEPLOY_PROVEN=1 modes.
func TestHTTPInTest_ReorderedJSON_UnusedFirst_MemoryAndDisk(t *testing.T) {
	t.Cleanup(func() {
		httpparser.SetURLRedaction(nil)
	})
	httpparser.SetURLRedaction(func(_ httpparser.URLRedactionSite, _ string) (string, bool) {
		return "", false
	})

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)

	wantFour := []string{`{"answer":"ans-1"}`, `{"answer":"ans-2"}`, `{"answer":"ans-3"}`, `{"answer":"ans-1"}`}

	for _, proven := range []string{"", "1"} {
		t.Run("proven="+proven, func(t *testing.T) {
			t.Setenv(provenswitch.Env, proven)

			for _, tc := range reorderedJSONCases {
				t.Run(tc.name, func(t *testing.T) {
					buildThree := func(ts0 time.Time, lt models.Lifetime, cs models.ConsumeMode, statesLT bool) []*models.Mock {
						out := make([]*models.Mock, 3)
						for i := 0; i < 3; i++ {
							out[i] = makeReorderedJSONMock(
								fmt.Sprintf("%s-rec-%d", tc.name, i+1),
								tc.method, tc.rawURL, tc.recordedBody,
								fmt.Sprintf(`{"answer":"ans-%d"}`, i+1),
								ts0.Add(time.Duration(i+1)*time.Second),
								lt, cs, statesLT,
							)
						}
						return out
					}

					// 1. Memory: ConsumeCursorSaturate unowned (MarkMockAsUsed retains
					//    recordings in place without bumping SortOrder).
					t.Run("memory_saturate_unowned", func(t *testing.T) {
						mm := proxy.NewMockManager(nil, nil, zap.NewNop())
						t.Cleanup(mm.Close)
						mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
						recs := buildThree(testStart.Add(time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mm.SetMocksWithWindow(nil, recs, testStart, testEnd)

						for c := 0; c < 4; c++ {
							ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("call %d: got ok=%v name=%q body=%q, want %q", c+1, ok, name, body, wantFour[c])
							}
						}
					})

					// 2. Memory: LifetimeSession ConsumeReuse (UpdateUnFilteredMock
					//    round-robin parity with v3.13.23 on call 4).
					t.Run("memory_session_reuse", func(t *testing.T) {
						mm := proxy.NewMockManager(nil, nil, zap.NewNop())
						t.Cleanup(mm.Close)
						mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
						recs := buildThree(testStart.Add(time.Second), models.LifetimeSession, models.ConsumeReuse, true)
						mm.SetMocksWithWindow(nil, recs, testStart, testEnd)

						for c := 0; c < 4; c++ {
							ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("call %d: got ok=%v name=%q body=%q, want %q", c+1, ok, name, body, wantFour[c])
							}
						}
					})

					// 3. Memory: LifetimePerTest owned (calls 1..3 serve
					//    distinct answers and consume; call 4 misses as v3.13.23).
					t.Run("memory_pertest_owned", func(t *testing.T) {
						mm := proxy.NewMockManager(nil, nil, zap.NewNop())
						t.Cleanup(mm.Close)
						mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
						recs := buildThree(testStart.Add(time.Second), models.LifetimePerTest, models.ConsumeReuse, true)
						mm.SetMocksWithWindow(recs, nil, testStart, testEnd)

						for c := 0; c < 3; c++ {
							ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("call %d: got ok=%v name=%q body=%q, want %q", c+1, ok, name, body, wantFour[c])
							}
						}
						if ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody); ok {
							t.Fatalf("call 4 (all per-test consumed): got ok=true name=%q body=%q, want miss", name, body)
						}
					})

					// 4. Disk (small UnfilteredWindow): ConsumeCursorSaturate unowned.
					t.Run("disk_small_saturate_unowned", func(t *testing.T) {
						recs := buildThree(testStart.Add(time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mm := mountReorderedDiskWindow(t, recs, testStart, testEnd, false)

						for c := 0; c < 4; c++ {
							ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("call %d: got ok=%v name=%q body=%q, want %q", c+1, ok, name, body, wantFour[c])
							}
						}
					})

					// 5. Disk (giant >4,096 off-heap UnfilteredWindow -> streamLax):
					//    LifetimeSession ConsumeReuse across off-heap disk chunks.
					t.Run("disk_giant_session_reuse", func(t *testing.T) {
						const fillerCount = 4120
						pool := make([]*models.Mock, 0, fillerCount+3)
						// Put 3 target recordings across different chunk positions (start,
						// middle, tail) so chunk boundaries and multi-chunk scanning are
						// both exercised.
						// Put the giant cohort in test-0's window (before test-1) so
						// UnfilteredWindow does not eagerly load all 4,123 mocks into RAM
						// and genuinely routes the in-test match through streamLax.
						giantBase := testStart.Add(-3 * time.Minute)
						targets := buildThree(giantBase, models.LifetimeSession, models.ConsumeReuse, true)
						for i, off := range []time.Duration{1 * time.Millisecond, 2200 * time.Millisecond, 4150 * time.Millisecond} {
							reqTS := giantBase.Add(off)
							resTS := reqTS.Add(time.Millisecond)
							targets[i].Spec.ReqTimestampMock = reqTS
							targets[i].Spec.ResTimestampMock = resTS
							targets[i].Spec.HTTPReq.Timestamp = reqTS
							targets[i].Spec.HTTPResp.Timestamp = resTS
						}
						pool = append(pool, targets...)
						for i := 0; i < fillerCount; i++ {
							ts := giantBase.Add(time.Duration(i+10) * time.Millisecond)
							f := makeReorderedJSONMock(
								fmt.Sprintf("%s-filler-%05d", tc.name, i),
								tc.method, tc.rawURL,
								fmt.Sprintf(`{"other":%d}`, i),
								fmt.Sprintf(`{"filler":%d}`, i),
								ts, models.LifetimeSession, models.ConsumeReuse, true,
							)
							pool = append(pool, f)
						}
						mm := mountReorderedDiskWindow(t, pool, testStart, testEnd, true)

						for c := 0; c < 4; c++ {
							ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("call %d: got ok=%v name=%q body=%q, want %q", c+1, ok, name, body, wantFour[c])
							}
						}
					})

					// 6. Disk (giant >4,096 off-heap UnfilteredWindow -> streamLax):
					//    ConsumeCursorSaturate unowned.
					t.Run("disk_giant_saturate_unowned", func(t *testing.T) {
						const fillerCount = 4120
						pool := make([]*models.Mock, 0, fillerCount+3)
						giantBase := testStart.Add(-3 * time.Minute)
						targets := buildThree(giantBase, models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						for i, off := range []time.Duration{1 * time.Millisecond, 2200 * time.Millisecond, 4150 * time.Millisecond} {
							reqTS := giantBase.Add(off)
							resTS := reqTS.Add(time.Millisecond)
							targets[i].Spec.ReqTimestampMock = reqTS
							targets[i].Spec.ResTimestampMock = resTS
							targets[i].Spec.HTTPReq.Timestamp = reqTS
							targets[i].Spec.HTTPResp.Timestamp = resTS
						}
						pool = append(pool, targets...)
						for i := 0; i < fillerCount; i++ {
							ts := giantBase.Add(time.Duration(i+10) * time.Millisecond)
							f := makeReorderedJSONMock(
								fmt.Sprintf("%s-satfill-%05d", tc.name, i),
								tc.method, tc.rawURL,
								fmt.Sprintf(`{"other":%d}`, i),
								fmt.Sprintf(`{"filler":%d}`, i),
								ts, models.LifetimePerTest, models.ConsumeCursorSaturate, true,
							)
							pool = append(pool, f)
						}
						mm := mountReorderedDiskWindow(t, pool, testStart, testEnd, true)

						for c := 0; c < 4; c++ {
							ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("call %d: got ok=%v name=%q body=%q, want %q", c+1, ok, name, body, wantFour[c])
							}
						}
					})

					// 7. Mixed exact + reordered: calls 1..2 exact byte order -> ans-1,
					//    ans-2; call 3 reordered JSON -> unused ans-3; call 4 reordered
					//    JSON -> all used -> ans-1 (as v3.13.23).
					t.Run("mixed_exact_then_reordered_memory", func(t *testing.T) {
						mm := proxy.NewMockManager(nil, nil, zap.NewNop())
						t.Cleanup(mm.Close)
						mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
						recs := buildThree(testStart.Add(time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mm.SetMocksWithWindow(nil, recs, testStart, testEnd)

						bodies := []string{tc.recordedBody, tc.recordedBody, tc.reorderedBody, tc.reorderedBody}
						for c := 0; c < 4; c++ {
							ok, name, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, bodies[c])
							if !ok || body != wantFour[c] {
								t.Fatalf("mixed call %d: got ok=%v name=%q body=%q, want %q", c+1, ok, name, body, wantFour[c])
							}
						}
					})

					// 8. Restage resets used tracking so a new staging epoch starts fresh.
					t.Run("restage_resets_used", func(t *testing.T) {
						mm := proxy.NewMockManager(nil, nil, zap.NewNop())
						t.Cleanup(mm.Close)
						mm.SeedRecordedWindows([]models.TestWindow{
							{TestCase: "test-1", Start: testStart, End: testEnd},
							{TestCase: "test-2", Start: testStart.Add(5 * time.Minute), End: testEnd.Add(5 * time.Minute)},
						})
						recs1 := buildThree(testStart.Add(time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mm.SetMocksWithWindow(nil, recs1, testStart, testEnd)
						for c := 0; c < 2; c++ {
							ok, _, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("epoch1 call %d: got ok=%v body=%q, want %q", c+1, ok, body, wantFour[c])
							}
						}
						recs2 := buildThree(testStart.Add(6*time.Minute), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mm.SetMocksWithWindow(nil, recs2, testStart.Add(5*time.Minute), testEnd.Add(5*time.Minute))
						for c := 0; c < 4; c++ {
							ok, _, body := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok || body != wantFour[c] {
								t.Fatalf("epoch2 call %d: got ok=%v body=%q, want %q", c+1, ok, body, wantFour[c])
							}
						}
					})
				})
			}

			// 9. Concurrent -race safety: parallel callers on reordered JSON body.
			t.Run("concurrent_race_safety", func(t *testing.T) {
				mm := proxy.NewMockManager(nil, nil, zap.NewNop())
				t.Cleanup(mm.Close)
				tc := reorderedJSONCases[2]
				recs := make([]*models.Mock, 3)
				for i := 0; i < 3; i++ {
					recs[i] = makeReorderedJSONMock(
						fmt.Sprintf("race-rec-%d", i+1),
						tc.method, tc.rawURL, tc.recordedBody,
						fmt.Sprintf(`{"answer":"ans-%d"}`, i+1),
						testStart.Add(time.Duration(i+1)*time.Second),
						models.LifetimePerTest, models.ConsumeCursorSaturate, true,
					)
				}
				mm.SetMocksWithWindow(nil, recs, testStart, testEnd)

				var wg sync.WaitGroup
				for g := 0; g < 8; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for k := 0; k < 4; k++ {
							ok, _, _ := callHTTPInTest(t, mm, tc.method, tc.rawURL, tc.reorderedBody)
							if !ok {
								t.Errorf("concurrent call failed")
							}
						}
					}()
				}
				wg.Wait()
			})
		})
	}
}
