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

// buildOffHeapGiantPool places targets inside the pre-cutoff startup window
// interleaved among 4,200 fillers per target URL so every target (literal,
// redacted, or alternate host) is deferred off-heap into streamLax chunks
// across chunk boundaries (never resident in test-1).
func buildOffHeapGiantPool(fillerURLs []string, targets []*models.Mock, startupBase time.Time) []*models.Mock {
	pool := make([]*models.Mock, 0, len(fillerURLs)*4200+len(targets))
	seen := make(map[string]struct{}, len(fillerURLs))
	for idx, u := range fillerURLs {
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		fillers := makeGiantFillerForURL(u, 4200, startupBase)
		for _, f := range fillers {
			f.Name = fmt.Sprintf("u%d-%s", idx, f.Name)
		}
		pool = append(pool, fillers...)
	}
	for _, m := range targets {
		cp := m.DeepCopy()
		cp.TestModeInfo.Lifetime = models.LifetimePerTest
		cp.TestModeInfo.Consume = models.ConsumeCursorSaturate
		pool = append(pool, cp)
	}
	return pool
}

func assertTargetsOffHeap(t *testing.T, mm *proxy.MockManager, targets []*models.Mock) {
	t.Helper()
	res, err := mm.GetUnFilteredMocks()
	if err != nil {
		t.Fatalf("GetUnFilteredMocks: %v", err)
	}
	wantOff := make(map[string]struct{}, len(targets))
	for _, m := range targets {
		wantOff[m.Name] = struct{}{}
	}
	for _, rm := range res {
		if _, found := wantOff[rm.Name]; found {
			t.Fatalf("target mock %q was loaded resident instead of deferred off-heap onto streamLax", rm.Name)
		}
	}
}

func setBootEpoch(m *models.Mock, ep string) {
	if m.Spec.Metadata == nil {
		m.Spec.Metadata = map[string]string{}
	}
	m.Spec.Metadata[models.BootEpochMetadataKey] = ep
}

func newMemWindowForOffHeapParity(t *testing.T, recs []*models.Mock, testStart, testEnd time.Time) *proxy.MockManager {
	t.Helper()
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SeedRecordedWindows([]models.TestWindow{
		{TestCase: "test-0", Start: testStart.Add(-4 * time.Minute), End: testStart.Add(-2 * time.Minute)},
		{TestCase: "test-1", Start: testStart, End: testEnd},
	})
	copied := make([]*models.Mock, 0, len(recs))
	for _, m := range recs {
		copied = append(copied, m.DeepCopy())
	}
	mm.SetMocksWithWindow(nil, copied, testStart, testEnd)
	return mm
}

// TestHTTPInTest_ReorderedJSON_AAB_ByAPIKeyTenantHostAndNoise_MemDiskGiant
// verifies that inside an open test (exact matching off), unused-first on
// sameCallBodies only advances among recordings of the SAME call (same login /
// opaque API key / tenant header, same host/destination, same URL, and same
// un-noised body), and fails closed on masked credential headers such as
// Authorization: [REDACTED]. A, A, B never steals B's recording on the second
// A across memory, small disk, and deferred giant (>4,096) off-heap windows.
func TestHTTPInTest_ReorderedJSON_AAB_ByAPIKeyTenantHostAndNoise_MemDiskGiant(t *testing.T) {
	t.Cleanup(func() { httpparser.SetURLRedaction(nil) })
	httpparser.SetURLRedaction(func(_ httpparser.URLRedactionSite, _ string) (string, bool) {
		return "", false
	})

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)
	startupBase := testStart.Add(-4*time.Minute - 30*time.Second)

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
				return newMemWindowForOffHeapParity(t, recs, testStart, testEnd)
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
				off := make([]*models.Mock, 0, len(recs))
				fillerURLs := make([]string, 0, len(recs))
				for i, m := range recs {
					cp := m.DeepCopy()
					ts := startupBase.Add(time.Duration(10+i*1500) * time.Millisecond)
					cp.Spec.ReqTimestampMock = ts
					cp.Spec.ResTimestampMock = ts.Add(time.Millisecond)
					cp.TestModeInfo.Lifetime = models.LifetimePerTest
					cp.TestModeInfo.Consume = models.ConsumeCursorSaturate
					off = append(off, cp)
					if cp.Spec.HTTPReq != nil && cp.Spec.HTTPReq.URL != "" {
						fillerURLs = append(fillerURLs, cp.Spec.HTTPReq.URL)
					}
				}
				pool := buildOffHeapGiantPool(fillerURLs, off, startupBase)
				mm := mountReorderedDiskWindow(t, pool, testStart, testEnd, true)
				assertTargetsOffHeap(t, mm, off)
				return mm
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

					// 6. Masked credential headers (Authorization: [REDACTED]) fail closed
					// so caller A's repeat stays on r_A and never cross-serves r_B.
					t.Run("aab_masked_authorization_redacted_never_cross_serves", func(t *testing.T) {
						mA := makeReorderedJSONMock("rec-masked-A", http.MethodPost, targetURL, recBody, `{"caller":"masked-A"}`, testStart.Add(1*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mA.Spec.HTTPReq.Header["Authorization"] = "[REDACTED]"
						mB := makeReorderedJSONMock("rec-masked-B", http.MethodPost, targetURL, recBody, `{"caller":"masked-B"}`, testStart.Add(2*time.Second), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
						mB.Spec.HTTPReq.Header["Authorization"] = "[REDACTED]"

						mm := sm.stage(t, []*models.Mock{mA, mB})
						hdr := map[string]string{"Authorization": "Bearer live-secret-A"}
						for c := 1; c <= 2; c++ {
							ok, nm, b, err := callHTTPInTestWithHeaders(t, mm, http.MethodPost, targetURL, liveBody, hdr)
							if err != nil || !ok || nm != "rec-masked-A" || b != `{"caller":"masked-A"}` {
								t.Fatalf("masked call %d: got ok=%v name=%q body=%q err=%v, want rec-masked-A", c, ok, nm, b, err)
							}
						}
					})
				})
			}
		})
	}
}

// TestHTTPInTest_ReorderedJSON_GiantMatchesMemory_RedactedSlotsAndSeededRandomParity
// proves that the genuinely off-heap giant streamLax path applies the exact
// same total order as memory (fewest redacted URL slots -> best startup boot
// tier -> anchor login/dest rank + same-call identity cohort -> unused-first):
//  1. A used literal URL recording (0 redacted slots) is never displaced by
//     unused redacted-URL recordings (>0 slots) across off-heap chunks.
//  2. Chunk 1 boot_epoch=2 redacted (1 slot) vs Chunk 2 boot_epoch=1 literal
//     (0 slots): both memory and giant pick the boot_epoch=1 literal recording.
//  3. Used boot_epoch=2 vs unused boot_epoch=1 (both cross-chunk and
//     intra-chunk): both memory and giant stay on boot_epoch=2.
//  4. Over a 30-step seeded random sequence with all target recordings
//     deferred off-heap across distinct chunk boundaries (mixed boot_epoch 1/2,
//     literal vs redacted URLs, API keys, hosts, and duplicate same-call pairs),
//     memory and giant (>4,096) agree 100% on match, name, body, error, and
//     used marks.
func TestHTTPInTest_ReorderedJSON_GiantMatchesMemory_RedactedSlotsAndSeededRandomParity(t *testing.T) {
	const (
		recBody  = `{"a":1,"b":2,"c":"x"}`
		liveBody = `{"c":"x","b":2,"a":1}`
		litSeg   = "11111111-1111-4111-8111-111111111111"
		redSeg   = "22222222-2222-4222-8222-222222222222"
		litURL   = "http://api.internal/v1/graphql?tok=" + litSeg
		redURL   = "http://api.internal/v1/graphql?tok=" + redSeg
	)

	t.Cleanup(func() { httpparser.SetURLRedaction(nil) })
	httpparser.SetURLRedaction(func(site httpparser.URLRedactionSite, v string) (string, bool) {
		if site.Kind == httpparser.URLRedactionQueryParam && site.Name == "tok" && v == litSeg {
			return redSeg, true
		}
		return "", false
	})

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	testStart := base.Add(10 * time.Minute)
	testEnd := testStart.Add(2 * time.Minute)
	startupBase := testStart.Add(-4*time.Minute - 30*time.Second)

	t.Run("used_literal_never_displaced_by_unused_redacted_giant_vs_memory", func(t *testing.T) {
		buildRecs := func() []*models.Mock {
			mLit := makeReorderedJSONMock("rec-literal", http.MethodPost, litURL, recBody, `{"ans":"literal"}`, startupBase.Add(10*time.Millisecond), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			mLit.Spec.HTTPReq.URLParams = map[string]string{"tok": litSeg}
			mRed1 := makeReorderedJSONMock("rec-red-1", http.MethodPost, redURL, recBody, `{"ans":"red-1"}`, startupBase.Add(2000*time.Millisecond), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			mRed1.Spec.HTTPReq.URLParams = map[string]string{"tok": redSeg}
			mRed1.Noise = []string{"^" + redSeg + "$"}
			mRed2 := makeReorderedJSONMock("rec-red-2", http.MethodPost, redURL, recBody, `{"ans":"red-2"}`, startupBase.Add(3500*time.Millisecond), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			mRed2.Spec.HTTPReq.URLParams = map[string]string{"tok": redSeg}
			mRed2.Noise = []string{"^" + redSeg + "$"}
			return []*models.Mock{mLit, mRed1, mRed2}
		}

		recs := buildRecs()
		memMM := newMemWindowForOffHeapParity(t, recs, testStart, testEnd)
		giantMM := mountReorderedDiskWindow(t, buildOffHeapGiantPool([]string{litURL, redURL}, recs, startupBase), testStart, testEnd, true)
		assertTargetsOffHeap(t, giantMM, recs)

		for c := 1; c <= 3; c++ {
			okM, nM, bM, errM := callHTTPInTestWithHeaders(t, memMM, http.MethodPost, litURL, liveBody, nil)
			okG, nG, bG, errG := callHTTPInTestWithHeaders(t, giantMM, http.MethodPost, litURL, liveBody, nil)
			if errM != nil || errG != nil || !okM || !okG || nM != "rec-literal" || nG != "rec-literal" || bM != bG {
				t.Fatalf("call %d mismatch: mem=(ok=%v name=%q body=%q err=%v) giant=(ok=%v name=%q body=%q err=%v)",
					c, okM, nM, bM, errM, okG, nG, bG, errG)
			}
		}
	})

	t.Run("chunk1_boot2_redacted_vs_chunk2_boot1_literal", func(t *testing.T) {
		mRedBoot2 := makeReorderedJSONMock("rec-boot2-red", http.MethodPost, redURL, recBody, `{"ans":"boot2-red"}`, startupBase.Add(10*time.Millisecond), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
		mRedBoot2.Spec.HTTPReq.URLParams = map[string]string{"tok": redSeg}
		mRedBoot2.Noise = []string{"^" + redSeg + "$"}
		setBootEpoch(mRedBoot2, "2")

		mLitBoot1 := makeReorderedJSONMock("rec-boot1-lit", http.MethodPost, litURL, recBody, `{"ans":"boot1-lit"}`, startupBase.Add(3500*time.Millisecond), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
		mLitBoot1.Spec.HTTPReq.URLParams = map[string]string{"tok": litSeg}
		setBootEpoch(mLitBoot1, "1")

		recs := []*models.Mock{mRedBoot2, mLitBoot1}
		memMM := newMemWindowForOffHeapParity(t, recs, testStart, testEnd)
		giantMM := mountReorderedDiskWindow(t, buildOffHeapGiantPool([]string{litURL, redURL}, recs, startupBase), testStart, testEnd, true)
		assertTargetsOffHeap(t, giantMM, recs)

		for c := 1; c <= 2; c++ {
			okM, nM, bM, errM := callHTTPInTestWithHeaders(t, memMM, http.MethodPost, litURL, liveBody, nil)
			okG, nG, bG, errG := callHTTPInTestWithHeaders(t, giantMM, http.MethodPost, litURL, liveBody, nil)
			if errM != nil || errG != nil || !okM || !okG || nM != "rec-boot1-lit" || nG != "rec-boot1-lit" || bM != bG {
				t.Fatalf("call %d mismatch: mem=(ok=%v name=%q body=%q err=%v) giant=(ok=%v name=%q body=%q err=%v)",
					c, okM, nM, bM, errM, okG, nG, bG, errG)
			}
		}
	})

	for _, layout := range []struct {
		name  string
		ts2ms time.Duration
		ts1ms time.Duration
	}{
		{name: "cross_chunk", ts2ms: 10 * time.Millisecond, ts1ms: 3500 * time.Millisecond},
		{name: "intra_chunk", ts2ms: 10 * time.Millisecond, ts1ms: 11 * time.Millisecond},
	} {
		t.Run("multiboot_used_boot2_never_falls_back_to_unused_boot1_"+layout.name, func(t *testing.T) {
			mBoot2 := makeReorderedJSONMock("rec-boot2", http.MethodPost, litURL, recBody, `{"ans":"boot2"}`, startupBase.Add(layout.ts2ms), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			setBootEpoch(mBoot2, "2")
			mBoot1 := makeReorderedJSONMock("rec-boot1", http.MethodPost, litURL, recBody, `{"ans":"boot1"}`, startupBase.Add(layout.ts1ms), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
			setBootEpoch(mBoot1, "1")

			recs := []*models.Mock{mBoot2, mBoot1}
			memMM := newMemWindowForOffHeapParity(t, recs, testStart, testEnd)
			giantMM := mountReorderedDiskWindow(t, buildOffHeapGiantPool([]string{litURL}, recs, startupBase), testStart, testEnd, true)
			assertTargetsOffHeap(t, giantMM, recs)

			for c := 1; c <= 2; c++ {
				okM, nM, bM, errM := callHTTPInTestWithHeaders(t, memMM, http.MethodPost, litURL, liveBody, nil)
				okG, nG, bG, errG := callHTTPInTestWithHeaders(t, giantMM, http.MethodPost, litURL, liveBody, nil)
				if errM != nil || errG != nil || !okM || !okG || nM != "rec-boot2" || nG != "rec-boot2" || bM != bG {
					t.Fatalf("call %d (%s) mismatch: mem=(ok=%v name=%q body=%q err=%v) giant=(ok=%v name=%q body=%q err=%v)",
						c, layout.name, okM, nM, bM, errM, okG, nG, bG, errG)
				}
			}
		})
	}

	t.Run("seeded_random_memory_equals_giant_parity", func(t *testing.T) {
		altURL := "http://alt.internal/v1/graphql?tok=" + litSeg
		buildPool := func() []*models.Mock {
			var out []*models.Mock
			add := func(name, rawURL, host, apiKey, resp, boot string, offset time.Duration, redacted bool) {
				m := makeReorderedJSONMock(name, http.MethodPost, rawURL, recBody, resp, startupBase.Add(offset), models.LifetimePerTest, models.ConsumeCursorSaturate, true)
				m.Spec.HTTPReq.Header["Host"] = host
				if apiKey != "" {
					m.Spec.HTTPReq.Header["X-Api-Key"] = apiKey
				}
				if redacted {
					m.Spec.HTTPReq.URLParams = map[string]string{"tok": redSeg}
					m.Noise = []string{"^" + redSeg + "$"}
				} else {
					m.Spec.HTTPReq.URLParams = map[string]string{"tok": litSeg}
				}
				if boot != "" {
					setBootEpoch(m, boot)
				}
				out = append(out, m)
			}
			// Spread across 3+ distinct off-heap chunks with mixed boot_epoch (1/2),
			// literal vs redacted URLs, multiple API keys, hosts, and duplicates.
			add("kA-h1-b2-1", litURL, "api.internal", "key-A", `{"r":"kA-h1-b2-1"}`, "2", 10*time.Millisecond, false)
			add("kA-h1-b1-old", litURL, "api.internal", "key-A", `{"r":"kA-h1-b1-old"}`, "1", 15*time.Millisecond, false)
			add("kA-red-b2-1", redURL, "api.internal", "key-A", `{"r":"kA-red-b2-1"}`, "2", 20*time.Millisecond, true)
			add("kB-h1-b2-1", litURL, "api.internal", "key-B", `{"r":"kB-h1-b2-1"}`, "2", 1500*time.Millisecond, false)
			add("kA-h1-b2-2", litURL, "api.internal", "key-A", `{"r":"kA-h1-b2-2"}`, "2", 2000*time.Millisecond, false)
			add("kA-h2-b2-1", altURL, "alt.internal", "key-A", `{"r":"kA-h2-b2-1"}`, "2", 2500*time.Millisecond, false)
			add("kA-h2-b2-2", altURL, "alt.internal", "key-A", `{"r":"kA-h2-b2-2"}`, "2", 3500*time.Millisecond, false)
			add("kA-red-b2-2", redURL, "api.internal", "key-A", `{"r":"kA-red-b2-2"}`, "2", 3800*time.Millisecond, true)
			return out
		}

		memRecs := buildPool()
		memMM := newMemWindowForOffHeapParity(t, memRecs, testStart, testEnd)
		giantMM := mountReorderedDiskWindow(t, buildOffHeapGiantPool([]string{litURL, redURL, altURL}, memRecs, startupBase), testStart, testEnd, true)
		assertTargetsOffHeap(t, giantMM, memRecs)

		rng := rand.New(rand.NewSource(20261227))
		queries := []struct {
			url  string
			host string
			key  string
		}{
			{litURL, "api.internal", "key-A"},
			{litURL, "api.internal", "key-B"},
			{altURL, "alt.internal", "key-A"},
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
