package http_test

import (
	"context"
	"fmt"
	"math/rand"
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

func callHTTPInTestWithHeaders(
	t *testing.T,
	mm *proxy.MockManager,
	method, rawURL, body string,
	extraHdrs map[string]string,
) (bool, string, string, error) {
	t.Helper()
	hdrs := http.Header{
		"Accept":       {"application/json"},
		"Content-Type": {"application/json"},
	}
	for k, v := range extraHdrs {
		hdrs.Set(k, v)
	}
	ok, got, _, _, err := httpparser.MatchForWindowTest(
		context.Background(), method, rawURL, hdrs, []byte(body), mm, mm, nil, true, true,
	)
	if err != nil {
		return false, "", "", err
	}
	if !ok || got == nil {
		return false, "", "", nil
	}
	return true, got.Name, got.Spec.HTTPResp.Body, nil
}

func makeGiantFillerForURL(rawURL string, count int, ts0 time.Time) []*models.Mock {
	out := make([]*models.Mock, 0, count)
	for i := 0; i < count; i++ {
		out = append(out, makeReorderedJSONMock(
			fmt.Sprintf("filler-%05d", i),
			http.MethodPost, rawURL,
			fmt.Sprintf(`{"filler":%d,"kind":"noise"}`, i),
			fmt.Sprintf(`{"filler":%d}`, i),
			ts0.Add(time.Duration(i)*time.Millisecond),
			models.LifetimeSession, models.ConsumeReuse, true,
		))
	}
	return out
}

// TestHTTPInTest_ReorderedJSON_AAB_ByAPIKeyTenantHostAndNoise_MemDiskGiant
// verifies that inside an open test (exact matching off), unused-first on
// sameCallBodies only advances among recordings of the SAME call (same login /
// opaque API key / tenant header, same host/destination, same URL, and same
// un-noised body). A, A, B never steals B's recording on the second A across
// memory, small disk, and deferred giant (>4,096) disk windows.
func TestHTTPInTest_ReorderedJSON_AAB_ByAPIKeyTenantHostAndNoise_MemDiskGiant(t *testing.T) {
	t.Cleanup(func() { httpparser.SetURLRedaction(nil) })
	httpparser.SetURLRedaction(func(_ httpparser.URLRedactionSite, _ string) (string, bool) {
		return "", false
	})

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)

	const (
		recBody   = `{"a":1,"b":2,"c":"x"}`
		liveBody  = `{"c":"x","b":2,"a":1}`
		targetURL = "http://api.internal/graphql"
	)

	type storageMode struct {
		name  string
		stage func(t *testing.T, recs []*models.Mock) *proxy.MockManager
	}
	modes := []storageMode{
		{
			name: "memory",
			stage: func(t *testing.T, recs []*models.Mock) *proxy.MockManager {
				mm := proxy.NewMockManager(nil, nil, zap.NewNop())
				t.Cleanup(mm.Close)
				mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
				mm.SetMocksWithWindow(nil, recs, testStart, testEnd)
				return mm
			},
		},
		{
			name: "small_disk",
			stage: func(t *testing.T, recs []*models.Mock) *proxy.MockManager {
				return mountReorderedDiskWindow(t, recs, testStart, testEnd, false)
			},
		},
		{
			name: "giant_disk",
			stage: func(t *testing.T, recs []*models.Mock) *proxy.MockManager {
				pool := append(makeGiantFillerForURL(targetURL, 4200, testStart.Add(-3*time.Minute)), recs...)
				return mountReorderedDiskWindow(t, pool, testStart, testEnd, true)
			},
		},
	}

	for _, proven := range []string{"", "1"} {
		t.Run("proven="+proven, func(t *testing.T) {
			t.Setenv(provenswitch.Env, proven)

			for _, sm := range modes {
				t.Run(sm.name, func(t *testing.T) {
					// 1. A, A, B by opaque API key (X-API-Key).
					t.Run("aab_by_api_key", func(t *testing.T) {
						mA := makeReorderedJSONMock("rec-key-A", http.MethodPost, targetURL, recBody, `{"ans":"A"}`, testStart.Add(1*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mA.Spec.HTTPReq.Header["X-Api-Key"] = "opaque-secret-key-A"
						mB := makeReorderedJSONMock("rec-key-B", http.MethodPost, targetURL, recBody, `{"ans":"B"}`, testStart.Add(2*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mB.Spec.HTTPReq.Header["X-Api-Key"] = "opaque-secret-key-B"

						mm := sm.stage(t, []*models.Mock{mA, mB})
						hdrA := map[string]string{"X-Api-Key": "opaque-secret-key-A"}
						hdrB := map[string]string{"X-Api-Key": "opaque-secret-key-B"}

						ok1, n1, b1, e1 := callHTTPInTestWithHeaders(t, mm, http.MethodPost, targetURL, liveBody, hdrA)
						if e1 != nil || !ok1 || b1 != `{"ans":"A"}` {
							t.Fatalf("call 1 (A): got ok=%v name=%q body=%q err=%v, want A", ok1, n1, b1, e1)
						}
						ok2, n2, b2, e2 := callHTTPInTestWithHeaders(t, mm, http.MethodPost, targetURL, liveBody, hdrA)
						if e2 != nil || !ok2 || b2 != `{"ans":"A"}` {
							t.Fatalf("call 2 (second A must not steal B): got ok=%v name=%q body=%q err=%v, want A", ok2, n2, b2, e2)
						}
						ok3, n3, b3, e3 := callHTTPInTestWithHeaders(t, mm, http.MethodPost, targetURL, liveBody, hdrB)
						if e3 != nil || !ok3 || b3 != `{"ans":"B"}` {
							t.Fatalf("call 3 (B): got ok=%v name=%q body=%q err=%v, want B", ok3, n3, b3, e3)
						}
					})

					// 2. A, A, B by opaque Bearer + Tenant header.
					t.Run("aab_by_tenant_header", func(t *testing.T) {
						mA := makeReorderedJSONMock("rec-ten-A", http.MethodPost, targetURL, recBody, `{"tenant":"A"}`, testStart.Add(1*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mA.Spec.HTTPReq.Header["X-Tenant-Id"] = "tenant-alpha"
						mA.Spec.HTTPReq.Header["Authorization"] = "Bearer opaque-tok-alpha"
						mB := makeReorderedJSONMock("rec-ten-B", http.MethodPost, targetURL, recBody, `{"tenant":"B"}`, testStart.Add(2*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mB.Spec.HTTPReq.Header["X-Tenant-Id"] = "tenant-beta"
						mB.Spec.HTTPReq.Header["Authorization"] = "Bearer opaque-tok-beta"

						mm := sm.stage(t, []*models.Mock{mA, mB})
						hdrA := map[string]string{"X-Tenant-Id": "tenant-alpha", "Authorization": "Bearer opaque-tok-alpha"}
						hdrB := map[string]string{"X-Tenant-Id": "tenant-beta", "Authorization": "Bearer opaque-tok-beta"}

						for i, want := range []struct {
							hdr  map[string]string
							body string
						}{
							{hdrA, `{"tenant":"A"}`},
							{hdrA, `{"tenant":"A"}`},
							{hdrB, `{"tenant":"B"}`},
						} {
							ok, nm, b, err := callHTTPInTestWithHeaders(t, mm, http.MethodPost, targetURL, liveBody, want.hdr)
							if err != nil || !ok || b != want.body {
								t.Fatalf("call %d: got ok=%v name=%q body=%q err=%v, want %s", i+1, ok, nm, b, err, want.body)
							}
						}
					})

					// 3. A, A, B by Host header (two subgraph hosts on same path).
					t.Run("aab_by_host", func(t *testing.T) {
						mA := makeReorderedJSONMock("rec-host-A", http.MethodPost, "http://subgraph-a.internal/graphql", recBody, `{"host":"A"}`, testStart.Add(1*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mA.Spec.HTTPReq.Header["Host"] = "subgraph-a.internal"
						mB := makeReorderedJSONMock("rec-host-B", http.MethodPost, "http://subgraph-b.internal/graphql", recBody, `{"host":"B"}`, testStart.Add(2*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mB.Spec.HTTPReq.Header["Host"] = "subgraph-b.internal"

						mm := sm.stage(t, []*models.Mock{mA, mB})
						for i, want := range []struct {
							url  string
							host string
							body string
						}{
							{"http://subgraph-a.internal/graphql", "subgraph-a.internal", `{"host":"A"}`},
							{"http://subgraph-a.internal/graphql", "subgraph-a.internal", `{"host":"A"}`},
							{"http://subgraph-b.internal/graphql", "subgraph-b.internal", `{"host":"B"}`},
						} {
							ok, nm, b, err := callHTTPInTestWithHeaders(t, mm, http.MethodPost, want.url, liveBody, map[string]string{"Host": want.host})
							if err != nil || !ok || b != want.body {
								t.Fatalf("host call %d: got ok=%v name=%q body=%q err=%v, want %s", i+1, ok, nm, b, err, want.body)
							}
						}
					})

					// 4. Two recordings differing at a declared/learned noise field must not swap.
					t.Run("noise_diff_body_never_swaps", func(t *testing.T) {
						m1 := makeReorderedJSONMock("rec-noise-1", http.MethodPost, targetURL, `{"req_id":"id-1","a":1,"b":2}`, `{"ans":"noise-1"}`, testStart.Add(1*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						m1.Spec.ReqBodyNoise = map[string][]string{"body.req_id": {}}
						m2 := makeReorderedJSONMock("rec-noise-2", http.MethodPost, targetURL, `{"req_id":"id-2","a":1,"b":2}`, `{"ans":"noise-2"}`, testStart.Add(2*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						m2.Spec.ReqBodyNoise = map[string][]string{"body.req_id": {}}

						mm := sm.stage(t, []*models.Mock{m1, m2})
						for c := 1; c <= 2; c++ {
							ok, nm, b, err := callHTTPInTestWithHeaders(t, mm, http.MethodPost, targetURL, `{"b":2,"a":1,"req_id":"id-1"}`, nil)
							if err != nil || !ok || b != `{"ans":"noise-1"}` {
								t.Fatalf("noise call %d: got ok=%v name=%q body=%q err=%v, want noise-1", c, ok, nm, b, err)
							}
						}
					})

					// 5. Same API key with 2 recordings still serves unused-first (A1, A2, A1, B1).
					t.Run("same_api_key_still_unused_first_without_stealing_B", func(t *testing.T) {
						mA1 := makeReorderedJSONMock("rec-A1", http.MethodPost, targetURL, recBody, `{"ans":"A1"}`, testStart.Add(1*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mA1.Spec.HTTPReq.Header["X-Api-Key"] = "key-A"
						mA2 := makeReorderedJSONMock("rec-A2", http.MethodPost, targetURL, recBody, `{"ans":"A2"}`, testStart.Add(2*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mA2.Spec.HTTPReq.Header["X-Api-Key"] = "key-A"
						mB1 := makeReorderedJSONMock("rec-B1", http.MethodPost, targetURL, recBody, `{"ans":"B1"}`, testStart.Add(3*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mB1.Spec.HTTPReq.Header["X-Api-Key"] = "key-B"

						mm := sm.stage(t, []*models.Mock{mA1, mA2, mB1})
						hdrA := map[string]string{"X-Api-Key": "key-A"}
						hdrB := map[string]string{"X-Api-Key": "key-B"}
						seq := []struct {
							hdr  map[string]string
							want string
						}{
							{hdrA, `{"ans":"A1"}`},
							{hdrA, `{"ans":"A2"}`},
							{hdrA, `{"ans":"A1"}`},
							{hdrB, `{"ans":"B1"}`},
						}
						for i, step := range seq {
							ok, nm, b, err := callHTTPInTestWithHeaders(t, mm, http.MethodPost, targetURL, liveBody, step.hdr)
							if err != nil || !ok || b != step.want {
								t.Fatalf("step %d: got ok=%v name=%q body=%q err=%v, want %s", i+1, ok, nm, b, err, step.want)
							}
						}
					})
				})
			}
		})
	}
}

// TestHTTPInTest_ReorderedJSON_GiantMatchesMemory_RedactedSlotsAndSeededRandomParity
// proves that the giant off-heap streamLax path applies the exact same filter
// order as memory (latest boot -> fewest redacted URL slots -> anchor cohort
// -> unused-first):
//  1. A used literal URL recording (0 redacted slots) is never displaced by
//     unused redacted-URL recordings (>0 slots) and never triggers a new
//     errAmbiguousRedactedURL refusal.
//  2. Over a seeded random sequence across multiple API keys, hosts, boot
//     epochs, literal vs redacted URLs, and duplicate same-call recordings,
//     memory and giant (>4,096) agree 100% on match, mock name, error, and
//     used marks.
func TestHTTPInTest_ReorderedJSON_GiantMatchesMemory_RedactedSlotsAndSeededRandomParity(t *testing.T) {
	const (
		recBody  = `{"a":1,"b":2,"c":"x"}`
		liveBody = `{"c":"x","b":2,"a":1}`
		litSeg   = "11111111-1111-4111-8111-111111111111"
		redSeg   = "22222222-2222-4222-8222-222222222222"
		litURL   = "http://api.internal/v1/" + litSeg + "/graphql"
		redURL   = "http://api.internal/v1/" + redSeg + "/graphql"
	)

	t.Cleanup(func() { httpparser.SetURLRedaction(nil) })
	httpparser.SetURLRedaction(func(site httpparser.URLRedactionSite, v string) (string, bool) {
		if site.Kind == httpparser.URLRedactionPathSegment && v == litSeg {
			return redSeg, true
		}
		return "", false
	})

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)

	t.Run("used_literal_never_displaced_by_unused_redacted_giant_vs_memory", func(t *testing.T) {
		buildRecs := func() []*models.Mock {
			mLit := makeReorderedJSONMock("rec-literal", http.MethodPost, litURL, recBody, `{"ans":"literal"}`, testStart.Add(1*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			mRed1 := makeReorderedJSONMock("rec-red-1", http.MethodPost, redURL, recBody, `{"ans":"red-1"}`, testStart.Add(2*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			mRed1.Noise = []string{"^" + redSeg + "$"}
			mRed2 := makeReorderedJSONMock("rec-red-2", http.MethodPost, redURL, recBody, `{"ans":"red-2"}`, testStart.Add(3*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			mRed2.Noise = []string{"^" + redSeg + "$"}
			return []*models.Mock{mLit, mRed1, mRed2}
		}

		memMM := proxy.NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(memMM.Close)
		memMM.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
		memMM.SetMocksWithWindow(nil, buildRecs(), testStart, testEnd)

		giantPool := append(makeGiantFillerForURL(litURL, 4200, testStart.Add(-3*time.Minute)), buildRecs()...)
		giantMM := mountReorderedDiskWindow(t, giantPool, testStart, testEnd, true)

		for c := 1; c <= 3; c++ {
			okM, nM, bM, errM := callHTTPInTestWithHeaders(t, memMM, http.MethodPost, litURL, liveBody, nil)
			okG, nG, bG, errG := callHTTPInTestWithHeaders(t, giantMM, http.MethodPost, litURL, liveBody, nil)
			if errM != nil || errG != nil || !okM || !okG || nM != "rec-literal" || nG != "rec-literal" || bM != bG {
				t.Fatalf("call %d mismatch: mem=(ok=%v name=%q body=%q err=%v) giant=(ok=%v name=%q body=%q err=%v)",
					c, okM, nM, bM, errM, okG, nG, bG, errG)
			}
		}
	})

	t.Run("seeded_random_memory_equals_giant_parity", func(t *testing.T) {
		buildPool := func() []*models.Mock {
			var out []*models.Mock
			ts := testStart.Add(time.Second)
			add := func(name, rawURL, host, apiKey, resp string, redacted bool) {
				m := makeReorderedJSONMock(name, http.MethodPost, rawURL, recBody, resp, ts, models.LifetimePerTest, models.ConsumeCursorSaturate, true)
				m.Spec.HTTPReq.Header["Host"] = host
				if apiKey != "" {
					m.Spec.HTTPReq.Header["X-Api-Key"] = apiKey
				}
				if redacted {
					m.Noise = []string{"^" + redSeg + "$"}
				}
				ts = ts.Add(time.Second)
				out = append(out, m)
			}
			// Mix of keys, hosts, duplicate same-call pairs, and redacted URLs.
			add("kA-h1-1", litURL, "api.internal", "key-A", `{"r":"kA-h1-1"}`, false)
			add("kA-h1-2", litURL, "api.internal", "key-A", `{"r":"kA-h1-2"}`, false)
			add("kB-h1-1", litURL, "api.internal", "key-B", `{"r":"kB-h1-1"}`, false)
			add("kA-h2-1", "http://alt.internal/v1/"+litSeg+"/graphql", "alt.internal", "key-A", `{"r":"kA-h2-1"}`, false)
			add("kA-h2-2", "http://alt.internal/v1/"+litSeg+"/graphql", "alt.internal", "key-A", `{"r":"kA-h2-2"}`, false)
			add("kA-red-1", redURL, "api.internal", "key-A", `{"r":"kA-red-1"}`, true)
			add("kA-red-2", redURL, "api.internal", "key-A", `{"r":"kA-red-2"}`, true)
			return out
		}

		memRecs := buildPool()
		memMM := proxy.NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(memMM.Close)
		memMM.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
		memMM.SetMocksWithWindow(nil, memRecs, testStart, testEnd)

		giantPool := append(makeGiantFillerForURL(litURL, 4200, testStart.Add(-3*time.Minute)), buildPool()...)
		giantMM := mountReorderedDiskWindow(t, giantPool, testStart, testEnd, true)

		rng := rand.New(rand.NewSource(20261227))
		queries := []struct {
			url  string
			host string
			key  string
		}{
			{litURL, "api.internal", "key-A"},
			{litURL, "api.internal", "key-B"},
			{"http://alt.internal/v1/" + litSeg + "/graphql", "alt.internal", "key-A"},
			{litURL, "api.internal", "key-C-unknown"},
		}
		for step := 0; step < 30; step++ {
			q := queries[rng.Intn(len(queries))]
			hdr := map[string]string{"Host": q.host, "X-Api-Key": q.key}
			okM, nM, bM, errM := callHTTPInTestWithHeaders(t, memMM, http.MethodPost, q.url, liveBody, hdr)
			okG, nG, bG, errG := callHTTPInTestWithHeaders(t, giantMM, http.MethodPost, q.url, liveBody, hdr)
			if (errM == nil) != (errG == nil) || okM != okG || nM != nG || bM != bG {
				t.Fatalf("random step %d (%s host=%s key=%s): mem=(ok=%v name=%q body=%q err=%v) != giant=(ok=%v name=%q body=%q err=%v)",
					step, q.url, q.host, q.key, okM, nM, bM, errM, okG, nG, bG, errG)
			}
			for _, rm := range memRecs {
				uM := integrations.IsRecordingUsed(memMM, rm)
				uG := integrations.IsRecordingUsed(giantMM, rm)
				if uM != uG {
					t.Fatalf("random step %d used mark mismatch for %s: mem=%v giant=%v", step, rm.Name, uM, uG)
				}
			}
		}
		t.Logf("BUG4B_GIANT_MEM_RANDOM_PARITY steps=30 mismatches=0")
	})
}
