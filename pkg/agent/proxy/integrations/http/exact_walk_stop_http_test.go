package http_test

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"slices"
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

func makeHTTPMockForExactWalk(name, method, rawURL, host, auth, body, respBody string, ts time.Time, order int, perTest bool, noise []string) *models.Mock {
	lifetimeMeta := models.MetadataLifetimeSession
	lifetime := models.LifetimeSession
	if perTest {
		lifetimeMeta = models.MetadataLifetimePerTest
		lifetime = models.LifetimePerTest
	}
	hdr := map[string]string{
		"Host":   host,
		"Accept": "application/json",
	}
	if auth != "" {
		hdr["Authorization"] = auth
	}
	if body != "" {
		hdr["Content-Type"] = "application/json"
	}
	var urlParams map[string]string
	if parsed, err := url.Parse(rawURL); err == nil && len(parsed.Query()) > 0 {
		urlParams = make(map[string]string, len(parsed.Query()))
		for k, vals := range parsed.Query() {
			if len(vals) > 0 {
				urlParams[k] = vals[0]
			}
		}
	}
	m := &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.HTTP,
		Noise:   noise,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"type":                     "HttpClient",
				models.MetadataLifetimeKey: lifetimeMeta,
			},
			HTTPReq: &models.HTTPReq{
				Method:     models.Method(method),
				ProtoMajor: 1,
				ProtoMinor: 1,
				URL:        rawURL,
				URLParams:  urlParams,
				Header:     hdr,
				Body:       body,
			},
			HTTPResp: &models.HTTPResp{
				StatusCode: 200,
				Body:       respBody,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(100 * time.Microsecond),
		},
	}
	m.TestModeInfo.Lifetime = lifetime
	m.TestModeInfo.SortOrder = int64(order)
	m.TestModeInfo.ID = order
	return m
}

// TestHTTP11Same6000_InTest200ConcurrentEarlyStop proves that 6,000 equal
// HTTP/1.1 GET recordings inside an open test served to 200 concurrent
// callers (plus 20 follow-up calls after 3,000 copies are consumed) answer
// all callers with distinct recordings in bounded strictVisits via
// integrations.CanStopExactWalk + ExactKeyCursor + WalkExactKey instead of
// scanning all 6,000 mocks on every concurrent retry.
func TestHTTP11Same6000_InTest200ConcurrentEarlyStop(t *testing.T) {
	prevV := integrations.ExactViewVerify.Swap(false)
	defer integrations.ExactViewVerify.Store(prevV)
	t.Setenv(provenswitch.Env, "")
	ctx := context.Background()
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)

	const (
		totalCopies = 6000
		conns       = 200
		rawURL      = "http://api.internal/v1/items?id=1500001"
	)

	ownMocks := make([]*models.Mock, 0, totalCopies+1)
	for i := 0; i < totalCopies; i++ {
		nm := fmt.Sprintf("http-same-%04d", i)
		ownMocks = append(ownMocks, makeHTTPMockForExactWalk(
			nm, "GET", rawURL, "api.internal", "Bearer tok-alpha", "", nm,
			base.Add(time.Duration(i+1)*time.Millisecond), i+1, true, nil,
		))
	}
	// One extra recording on the same path with a different query parameter
	// prevents uniformPlainBucket from collapsing the route, mirroring real
	// multi-query traffic on the same endpoint while keeping 6,000 equal copies.
	ownMocks = append(ownMocks, makeHTTPMockForExactWalk(
		"http-other-query", "GET", "http://api.internal/v1/items?id=9999999",
		"api.internal", "Bearer tok-alpha", "", "http-other-query",
		base.Add(time.Duration(totalCopies+2)*time.Millisecond), totalCopies+2, true, nil,
	))

	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactTest("test-1", ownMocks)

	h := httpparser.NewHTTPWithVerifyForWindowTest(false)
	visitsBefore := httpparser.StrictVisitsForWindowTest()

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]string, conns)
	errs := make([]error, conns)
	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			hdrs := http.Header{
				"Host":          {"api.internal"},
				"Accept":        {"application/json"},
				"Authorization": {"Bearer tok-alpha"},
			}
			<-startCh
			ok, got, err := h.MatchWithSharedForWindowTest(ctx, "GET", rawURL, hdrs, nil, mm, mm, nil, false, false)
			if err != nil {
				errs[slot] = err
				return
			}
			if !ok || got == nil {
				errs[slot] = fmt.Errorf("slot %d: unanswered", slot)
				return
			}
			results[slot] = got.Name
		}(i)
	}
	close(startCh)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent HTTP slot %d failed: %v", i, err)
		}
	}
	slices.Sort(results)
	for i := 0; i < conns; i++ {
		want := fmt.Sprintf("http-same-%04d", i)
		if results[i] != want {
			t.Fatalf("concurrent HTTP slot %d: got %q, want %q", i, results[i], want)
		}
	}

	visitsUsed := httpparser.StrictVisitsForWindowTest() - visitsBefore
	t.Logf("HTTP11 same6000 in-test 200 concurrent: strictVisits=%d (max budget=50000; full 200x6000 scan would be >=1200000)", visitsUsed)
	if visitsUsed > 50000 {
		t.Fatalf("HTTP11 same6000 in-test 200 concurrent visited %d candidates (> 50000 budget: missing early-stop + first-unused cursor)", visitsUsed)
	}

	// Pre-consume 3,000 copies and prove 20 follow-up calls skip the 3,000
	// used entries via ExactKeyCursor (visiting ~1 mock per call, not 3,000).
	for i := conns; i < 3000; i++ {
		if !mm.DeleteFilteredMock(*ownMocks[i]) {
			t.Fatalf("failed to pre-consume copy %d", i)
		}
	}
	// One call advances the cursor across the pre-spent prefix; the next 20
	// calls must visit O(1) candidates each.
	hdrs := http.Header{
		"Host":          {"api.internal"},
		"Accept":        {"application/json"},
		"Authorization": {"Bearer tok-alpha"},
	}
	ok, got, err := h.MatchWithSharedForWindowTest(ctx, "GET", rawURL, hdrs, nil, mm, mm, nil, false, false)
	if err != nil || !ok || got == nil || got.Name != "http-same-3000" {
		t.Fatalf("post-3000 primer call: ok=%v got=%v err=%v, want http-same-3000", ok, got, err)
	}
	followBefore := httpparser.StrictVisitsForWindowTest()
	for j := 0; j < 20; j++ {
		ok, got, err := h.MatchWithSharedForWindowTest(ctx, "GET", rawURL, hdrs, nil, mm, mm, nil, false, false)
		want := fmt.Sprintf("http-same-%04d", 3001+j)
		if err != nil || !ok || got == nil || got.Name != want {
			t.Fatalf("post-3000 follow-up %d: ok=%v got=%v err=%v, want %q", j, ok, got, err, want)
		}
	}
	followVisits := httpparser.StrictVisitsForWindowTest() - followBefore
	t.Logf("HTTP11 same6000 after-3000-spent 20 follow-ups: strictVisits=%d (max budget=40)", followVisits)
	if followVisits > 40 {
		t.Fatalf("HTTP11 post-3000 follow-up visited %d candidates (> 40: cursor failed to skip spent prefix)", followVisits)
	}
}

// TestHTTP11Same6000_FastVsFullEquivalence proves that real HTTP/1.1 matching
// with the shared early-stop + ExactKeyCursor fast path (verify=false) produces
// the exact same (matched, mock.Name, spent) result as the unaccelerated whole
// walk (verify=true) across bucket sizes {1, 2, 17, 64, 65, 300, 1000},
// unused/half-used/exhausted pools, all 4 lifecycle phases (start, inside_test,
// between_tests, next_test_open), multiple logins, hosts, queries, JSON bodies,
// noise marks, and Q20 A/A/B gap & startup isolation.
func TestHTTP11Same6000_FastVsFullEquivalence(t *testing.T) {
	t.Setenv(provenswitch.Env, "")
	ctx := context.Background()
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)

	type liveReq struct {
		method string
		rawURL string
		host   string
		auth   string
		body   []byte
	}

	cloneMocks := func(src []*models.Mock) []*models.Mock {
		out := make([]*models.Mock, len(src))
		for i, m := range src {
			cp := *m
			if m.Spec.HTTPReq != nil {
				rq := *m.Spec.HTTPReq
				cp.Spec.HTTPReq = &rq
			}
			if m.Spec.HTTPResp != nil {
				rs := *m.Spec.HTTPResp
				cp.Spec.HTTPResp = &rs
			}
			out[i] = &cp
		}
		return out
	}

	buildCalls := func(rng *rand.Rand, n int) []liveReq {
		urls := []string{
			"http://api.internal/v1/items?id=100",
			"http://api.internal/v1/items?id=200",
			"http://alt.internal/v1/items?id=100",
			"http://api.internal/v1/items?id=999",
		}
		auths := []string{"Bearer tok-alpha", "Bearer tok-beta"}
		bodies := [][]byte{
			nil,
			[]byte(`{"op":"write","item":1}`),
			[]byte(`{"op":"write","item":2}`),
		}
		out := make([]liveReq, 0, n)
		for i := 0; i < n; i++ {
			u := urls[rng.Intn(len(urls))]
			host := "api.internal"
			if u == "http://alt.internal/v1/items?id=100" {
				host = "alt.internal"
			}
			auth := auths[rng.Intn(len(auths))]
			method := "GET"
			var body []byte
			if rng.Intn(3) == 0 {
				method = "POST"
				body = bodies[1+rng.Intn(2)]
			}
			out = append(out, liveReq{
				method: method,
				rawURL: u,
				host:   host,
				auth:   auth,
				body:   body,
			})
		}
		return out
	}

	sizes := []int{1, 2, 17, 64, 65, 300, 1000}
	rng := rand.New(rand.NewSource(20261227))
	totalChecks := 0

	for _, sz := range sizes {
		t.Run(fmt.Sprintf("size_%d", sz), func(t *testing.T) {
			// Build startup/outside mocks (session lifetime) + gap mocks + test-1 mocks + test-2 mocks.
			startupMocks := []*models.Mock{
				makeHTTPMockForExactWalk("boot-get-a", "GET", "http://api.internal/v1/worker?who=a", "api.internal", "Bearer tok-alpha", "", "resp-a", base.Add(1*time.Millisecond), 1, false, nil),
				makeHTTPMockForExactWalk("boot-get-b", "GET", "http://api.internal/v1/worker?who=b", "api.internal", "Bearer tok-beta", "", "resp-b", base.Add(2*time.Millisecond), 2, false, nil),
				makeHTTPMockForExactWalk("boot-post-a", "POST", "http://api.internal/v1/worker", "api.internal", "Bearer tok-alpha", `{"worker":"a"}`, "post-a", base.Add(3*time.Millisecond), 3, false, nil),
				makeHTTPMockForExactWalk("boot-post-b", "POST", "http://api.internal/v1/worker", "api.internal", "Bearer tok-beta", `{"worker":"b"}`, "post-b", base.Add(4*time.Millisecond), 4, false, nil),
				makeHTTPMockForExactWalk("gap-get-a", "GET", "http://api.internal/v1/gap?who=a", "api.internal", "Bearer tok-alpha", "", "gap-resp-a", base.Add(5*time.Second+1*time.Millisecond), 4001, false, nil),
				makeHTTPMockForExactWalk("gap-get-b", "GET", "http://api.internal/v1/gap?who=b", "api.internal", "Bearer tok-beta", "", "gap-resp-b", base.Add(5*time.Second+2*time.Millisecond), 4002, false, nil),
				makeHTTPMockForExactWalk("gap-post-a", "POST", "http://api.internal/v1/gap", "api.internal", "Bearer tok-alpha", `{"worker":"a"}`, "gap-post-a", base.Add(5*time.Second+3*time.Millisecond), 4003, false, nil),
				makeHTTPMockForExactWalk("gap-post-b", "POST", "http://api.internal/v1/gap", "api.internal", "Bearer tok-beta", `{"worker":"b"}`, "gap-post-b", base.Add(5*time.Second+4*time.Millisecond), 4004, false, nil),
			}
			t1Mocks := make([]*models.Mock, 0, sz+4)
			for i := 0; i < sz; i++ {
				nm := fmt.Sprintf("t1-%04d", i)
				ts := base.Add(time.Duration(100+i) * time.Millisecond)
				switch i % 6 {
				case 0, 1, 2:
					t1Mocks = append(t1Mocks, makeHTTPMockForExactWalk(nm, "GET", "http://api.internal/v1/items?id=100", "api.internal", "Bearer tok-alpha", "", nm, ts, 100+i, true, nil))
				case 3:
					t1Mocks = append(t1Mocks, makeHTTPMockForExactWalk(nm, "GET", "http://api.internal/v1/items?id=100", "api.internal", "Bearer tok-beta", "", nm, ts, 100+i, true, nil))
				case 4:
					t1Mocks = append(t1Mocks, makeHTTPMockForExactWalk(nm, "GET", "http://alt.internal/v1/items?id=100", "alt.internal", "Bearer tok-alpha", "", nm, ts, 100+i, true, nil))
				case 5:
					t1Mocks = append(t1Mocks, makeHTTPMockForExactWalk(nm, "POST", "http://api.internal/v1/items?id=200", "api.internal", "Bearer tok-alpha", `{"op":"write","item":1}`, nm, ts, 100+i, true, nil))
				}
			}
			// Include one noise-marked candidate to verify the fast path never
			// bypasses marked-mock ranking.
			t1Mocks = append(t1Mocks, makeHTTPMockForExactWalk(
				"t1-noisy", "GET", "http://api.internal/v1/items?id=200", "api.internal", "Bearer tok-alpha", "", "t1-noisy",
				base.Add(time.Duration(2000+sz)*time.Millisecond), 2000+sz, true,
				[]string{"header.X-Trace"},
			))

			t2Mocks := []*models.Mock{
				makeHTTPMockForExactWalk("t2-0000", "GET", "http://api.internal/v1/items?id=100", "api.internal", "Bearer tok-alpha", "", "t2-0000", base.Add(10*time.Second), 5000, true, nil),
				makeHTTPMockForExactWalk("t2-0001", "GET", "http://api.internal/v1/items?id=100", "api.internal", "Bearer tok-alpha", "", "t2-0001", base.Add(10*time.Second+time.Millisecond), 5001, true, nil),
			}

			mmFast := proxy.NewMockManager(nil, nil, zap.NewNop())
			mmFull := proxy.NewMockManager(nil, nil, zap.NewNop())
			t.Cleanup(mmFast.Close)
			t.Cleanup(mmFull.Close)
			mmFast.SetExactMatching(true)
			mmFull.SetExactMatching(true)
			mmFast.SetMocksWithWindow(nil, cloneMocks(startupMocks), models.BaseTime, base.Add(time.Hour))
			mmFull.SetMocksWithWindow(nil, cloneMocks(startupMocks), models.BaseTime, base.Add(time.Hour))

			hFast := httpparser.NewHTTPWithVerifyForWindowTest(false)
			hFull := httpparser.NewHTTPWithVerifyForWindowTest(true)

			assertSame := func(phase string, step int, r liveReq) (bool, string) {
				t.Helper()
				hdrF := http.Header{"Host": {r.host}, "Accept": {"application/json"}, "Authorization": {r.auth}}
				hdrR := http.Header{"Host": {r.host}, "Accept": {"application/json"}, "Authorization": {r.auth}}
				if len(r.body) > 0 {
					hdrF.Set("Content-Type", "application/json")
					hdrR.Set("Content-Type", "application/json")
				}
				okF, gotF, errF := hFast.MatchWithSharedForWindowTest(ctx, r.method, r.rawURL, hdrF, r.body, mmFast, mmFast, nil, false, false)
				okR, gotR, errR := hFull.MatchWithSharedForWindowTest(ctx, r.method, r.rawURL, hdrR, r.body, mmFull, mmFull, nil, false, false)
				if (errF != nil) != (errR != nil) {
					t.Fatalf("size=%d phase=%s step=%d err mismatch: fast=%v full=%v", sz, phase, step, errF, errR)
				}
				nameF, nameR := "", ""
				if gotF != nil {
					nameF = gotF.Name
				}
				if gotR != nil {
					nameR = gotR.Name
				}
				if okF != okR || nameF != nameR {
					t.Fatalf("size=%d phase=%s step=%d (%s %s host=%s auth=%s): fast=(%v,%q) != full=(%v,%q)",
						sz, phase, step, r.method, r.rawURL, r.host, r.auth, okF, nameF, okR, nameR)
				}
				if nameF != "" && mmFast.MockSpent(nameF) != mmFull.MockSpent(nameR) {
					t.Fatalf("size=%d phase=%s step=%d spent mismatch for %q: fast=%v full=%v",
						sz, phase, step, nameF, mmFast.MockSpent(nameF), mmFull.MockSpent(nameR))
				}
				totalChecks++
				return okF, nameF
			}

			// Phase 1: start (app start, Q20 A/A/B read and write)
			q20Calls := []liveReq{
				{method: "GET", rawURL: "http://api.internal/v1/worker?who=a", host: "api.internal", auth: "Bearer tok-alpha"},
				{method: "GET", rawURL: "http://api.internal/v1/worker?who=a", host: "api.internal", auth: "Bearer tok-alpha"},
				{method: "GET", rawURL: "http://api.internal/v1/worker?who=b", host: "api.internal", auth: "Bearer tok-beta"},
				{method: "POST", rawURL: "http://api.internal/v1/worker", host: "api.internal", auth: "Bearer tok-alpha", body: []byte(`{"worker":"a"}`)},
				{method: "POST", rawURL: "http://api.internal/v1/worker", host: "api.internal", auth: "Bearer tok-alpha", body: []byte(`{"worker":"a"}`)},
				{method: "POST", rawURL: "http://api.internal/v1/worker", host: "api.internal", auth: "Bearer tok-beta", body: []byte(`{"worker":"b"}`)},
			}
			for i, r := range q20Calls {
				ok, got := assertSame("start", i, r)
				if i == 2 && (!ok || got != "boot-get-b") {
					t.Fatalf("Q20 start read B: got (%v,%q), want (true, boot-get-b)", ok, got)
				}
				if i == 5 && (!ok || got != "boot-post-b") {
					t.Fatalf("Q20 start write B: got (%v,%q), want (true, boot-post-b)", ok, got)
				}
				if (i == 0 || i == 1) && got == "boot-get-b" {
					t.Fatalf("Q20 start read A got B's recording %q", got)
				}
				if (i == 3 || i == 4) && got == "boot-post-b" {
					t.Fatalf("Q20 start write A got B's recording %q", got)
				}
			}

			// Phase 2: inside_test (unused -> half-used -> exhausted)
			mmFast.ServeExactTest("test-1", cloneMocks(t1Mocks))
			mmFull.ServeExactTest("test-1", cloneMocks(t1Mocks))
			nCalls := min(sz+10, 40)
			for i, r := range buildCalls(rng, nCalls) {
				assertSame("inside_test", i, r)
			}
			// Exhaust a small pool completely on size <= 65 to cover used-pool behavior.
			if sz <= 65 {
				for i := 0; i < sz+5; i++ {
					assertSame("inside_test_exhaust", i, liveReq{
						method: "GET",
						rawURL: "http://api.internal/v1/items?id=100",
						host:   "api.internal",
						auth:   "Bearer tok-alpha",
					})
				}
			}

			// Phase 3: between_tests (close test-1 and open gap pool, Q20 A/A/B in gap)
			mmFast.ServeExactPool(models.PoolKeyNone, []string{"gap-get-a", "gap-get-b", "gap-post-a", "gap-post-b"})
			mmFull.ServeExactPool(models.PoolKeyNone, []string{"gap-get-a", "gap-get-b", "gap-post-a", "gap-post-b"})
			q20GapCalls := []liveReq{
				{method: "GET", rawURL: "http://api.internal/v1/gap?who=a", host: "api.internal", auth: "Bearer tok-alpha"},
				{method: "GET", rawURL: "http://api.internal/v1/gap?who=a", host: "api.internal", auth: "Bearer tok-alpha"},
				{method: "GET", rawURL: "http://api.internal/v1/gap?who=b", host: "api.internal", auth: "Bearer tok-beta"},
				{method: "POST", rawURL: "http://api.internal/v1/gap", host: "api.internal", auth: "Bearer tok-alpha", body: []byte(`{"worker":"a"}`)},
				{method: "POST", rawURL: "http://api.internal/v1/gap", host: "api.internal", auth: "Bearer tok-alpha", body: []byte(`{"worker":"a"}`)},
				{method: "POST", rawURL: "http://api.internal/v1/gap", host: "api.internal", auth: "Bearer tok-beta", body: []byte(`{"worker":"b"}`)},
			}
			for i, r := range q20GapCalls {
				ok, got := assertSame("between_tests", i, r)
				if i == 2 && (!ok || got != "gap-get-b") {
					t.Fatalf("Q20 gap read B: got (%v,%q), want (true, gap-get-b)", ok, got)
				}
				if i == 5 && (!ok || got != "gap-post-b") {
					t.Fatalf("Q20 gap write B: got (%v,%q), want (true, gap-post-b)", ok, got)
				}
				if (i == 0 || i == 1) && got == "gap-get-b" {
					t.Fatalf("Q20 gap read A got B's recording %q", got)
				}
				if (i == 3 || i == 4) && got == "gap-post-b" {
					t.Fatalf("Q20 gap write A got B's recording %q", got)
				}
			}

			// Phase 4: next_test_open (test-2 opens with fresh per-test cursors)
			mmFast.ServeExactTest("test-2", cloneMocks(t2Mocks))
			mmFull.ServeExactTest("test-2", cloneMocks(t2Mocks))
			for i := 0; i < 4; i++ {
				assertSame("next_test_open", i, liveReq{
					method: "GET",
					rawURL: "http://api.internal/v1/items?id=100",
					host:   "api.internal",
					auth:   "Bearer tok-alpha",
				})
			}
		})
	}
	t.Logf("HTTP11 fast-vs-full equivalence: total_checks=%d divergences=0", totalChecks)
}

// TestHTTP11Same6000_RepeatableCursorSaturateOver16 proves that >16 repeatable
// ConsumeCursorSaturate recordings are never dropped from fits by
// dynPoolIx.consumed or ExactKeyCursor: all 24 are served once each in exact
// order (never skipping m[1]), and subsequent calls repeat/saturate identically
// to the unaccelerated full walk (verify=true).
func TestHTTP11Same6000_RepeatableCursorSaturateOver16(t *testing.T) {
	t.Setenv(provenswitch.Env, "")
	ctx := context.Background()
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)

	const (
		nMocks = 24
		rawURL = "http://api.internal/v1/counter?key=alpha"
	)
	buildMocks := func() []*models.Mock {
		out := make([]*models.Mock, 0, nMocks+1)
		for i := 0; i < nMocks; i++ {
			nm := fmt.Sprintf("sat-%02d", i)
			m := makeHTTPMockForExactWalk(
				nm, "GET", rawURL, "api.internal", "Bearer tok-alpha", "", nm,
				base.Add(time.Duration(i+1)*time.Millisecond), i+1, false, nil,
			)
			m.TestModeInfo.Consume = models.ConsumeCursorSaturate
			out = append(out, m)
		}
		// Add one extra query on the same path so strictFitsFast runs alongside
		// uniformPlainBucket across >16 repeatable entries.
		other := makeHTTPMockForExactWalk(
			"sat-other", "GET", "http://api.internal/v1/counter?key=other",
			"api.internal", "Bearer tok-alpha", "", "sat-other",
			base.Add(time.Duration(nMocks+2)*time.Millisecond), nMocks+2, false, nil,
		)
		other.TestModeInfo.Consume = models.ConsumeCursorSaturate
		out = append(out, other)
		return out
	}

	mmFast := proxy.NewMockManager(nil, nil, zap.NewNop())
	mmFull := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mmFast.Close)
	t.Cleanup(mmFull.Close)
	mmFast.SetExactMatching(true)
	mmFull.SetExactMatching(true)
	mmFast.SetMocksWithWindow(nil, buildMocks(), models.BaseTime, base.Add(time.Hour))
	mmFull.SetMocksWithWindow(nil, buildMocks(), models.BaseTime, base.Add(time.Hour))
	mmFast.ServeExactTest("test-1", nil)
	mmFull.ServeExactTest("test-1", nil)

	hFast := httpparser.NewHTTPWithVerifyForWindowTest(false)
	hFull := httpparser.NewHTTPWithVerifyForWindowTest(true)
	hdrs := http.Header{
		"Host":          {"api.internal"},
		"Accept":        {"application/json"},
		"Authorization": {"Bearer tok-alpha"},
	}

	// Serve all 24 once, then ask 6 more times (30 calls total).
	for call := 0; call < nMocks+6; call++ {
		okF, gotF, errF := hFast.MatchWithSharedForWindowTest(ctx, "GET", rawURL, hdrs, nil, mmFast, mmFast, nil, false, true)
		okR, gotR, errR := hFull.MatchWithSharedForWindowTest(ctx, "GET", rawURL, hdrs, nil, mmFull, mmFull, nil, false, true)
		if errF != nil || errR != nil {
			t.Fatalf("call %d: err fast=%v full=%v", call, errF, errR)
		}
		nameF, nameR := "", ""
		if gotF != nil {
			nameF = gotF.Name
		}
		if gotR != nil {
			nameR = gotR.Name
		}
		if okF != okR || nameF != nameR {
			t.Fatalf("call %d: repeatable ConsumeCursorSaturate diverged: fast=(%v,%q) full=(%v,%q)", call, okF, nameF, okR, nameR)
		}
		if call < nMocks {
			want := fmt.Sprintf("sat-%02d", call)
			if !okF || nameF != want {
				t.Fatalf("call %d: got (%v,%q), want (true,%q)", call, okF, nameF, want)
			}
		} else if !okF || nameF != fmt.Sprintf("sat-%02d", nMocks-1) {
			t.Fatalf("call %d (post-saturation): got (%v,%q), want (true,sat-%02d)", call, okF, nameF, nMocks-1)
		}
	}
}

// TestHTTP11Same6000_EarlierNoisyFitNotOvertaken proves that inside a >16
// own-test bucket, when the earliest fitting candidate cannot early-stop (e.g.
// carries m.Noise while still literally matching the live request), the
// strictIndexedAdmit shortcut ends immediately instead of skipping to a later
// plain candidate.
func TestHTTP11Same6000_EarlierNoisyFitNotOvertaken(t *testing.T) {
	t.Setenv(provenswitch.Env, "")
	ctx := context.Background()
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	const rawURL = "http://api.internal/v1/items?id=777"

	buildMocks := func() []*models.Mock {
		out := make([]*models.Mock, 0, 24)
		// First mock has Noise (cannot early-stop) yet literally matches.
		out = append(out, makeHTTPMockForExactWalk(
			"own-00-noisy", "GET", rawURL, "api.internal", "Bearer tok-alpha", "", "own-00-noisy",
			base.Add(1*time.Millisecond), 1, true, []string{"header.X-Trace"},
		))
		for i := 1; i < 24; i++ {
			nm := fmt.Sprintf("own-%02d-plain", i)
			out = append(out, makeHTTPMockForExactWalk(
				nm, "GET", rawURL, "api.internal", "Bearer tok-alpha", "", nm,
				base.Add(time.Duration(i+1)*time.Millisecond), i+1, true, nil,
			))
		}
		return out
	}

	mmFast := proxy.NewMockManager(nil, nil, zap.NewNop())
	mmFull := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mmFast.Close)
	t.Cleanup(mmFull.Close)
	mmFast.SetExactMatching(true)
	mmFull.SetExactMatching(true)
	mmFast.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mmFull.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mmFast.ServeExactTest("test-1", buildMocks())
	mmFull.ServeExactTest("test-1", buildMocks())

	hFast := httpparser.NewHTTPWithVerifyForWindowTest(false)
	hFull := httpparser.NewHTTPWithVerifyForWindowTest(true)
	hdrs := http.Header{
		"Host":          {"api.internal"},
		"Accept":        {"application/json"},
		"Authorization": {"Bearer tok-alpha"},
	}

	okF, gotF, errF := hFast.MatchWithSharedForWindowTest(ctx, "GET", rawURL, hdrs, nil, mmFast, mmFast, nil, false, false)
	okR, gotR, errR := hFull.MatchWithSharedForWindowTest(ctx, "GET", rawURL, hdrs, nil, mmFull, mmFull, nil, false, false)
	if errF != nil || errR != nil {
		t.Fatalf("err fast=%v full=%v", errF, errR)
	}
	nameF, nameR := "", ""
	if gotF != nil {
		nameF = gotF.Name
	}
	if gotR != nil {
		nameR = gotR.Name
	}
	if okF != okR || nameF != nameR {
		t.Fatalf("earlier noisy fit diverged: fast=(%v,%q) full=(%v,%q)", okF, nameF, okR, nameR)
	}
	if !okF || nameF != "own-00-noisy" {
		t.Fatalf("expected earliest literal fit own-00-noisy, got (%v,%q)", okF, nameF)
	}
}

// TestHTTP11Same6000_DistinctJSONBodiesO1Visits proves that >16 POST recordings
// on the same path with distinct JSON bodies stay O(1) via atBody hashing and
// do not degrade to O(N^2) linear body scans in strictIndexedAdmit.
func TestHTTP11Same6000_DistinctJSONBodiesO1Visits(t *testing.T) {
	prevV := integrations.ExactViewVerify.Swap(false)
	defer integrations.ExactViewVerify.Store(prevV)
	t.Setenv(provenswitch.Env, "")
	ctx := context.Background()
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	const (
		nBodies = 120
		rawURL  = "http://api.internal/v1/orders"
	)

	ownMocks := make([]*models.Mock, 0, nBodies)
	for i := 0; i < nBodies; i++ {
		nm := fmt.Sprintf("order-%03d", i)
		body := fmt.Sprintf(`{"order_id":%d,"sku":"sku-%03d","qty":1}`, i, i)
		ownMocks = append(ownMocks, makeHTTPMockForExactWalk(
			nm, "POST", rawURL, "api.internal", "Bearer tok-alpha", body, nm,
			base.Add(time.Duration(i+1)*time.Millisecond), i+1, true, nil,
		))
	}

	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactTest("test-1", ownMocks)

	h := httpparser.NewHTTPWithVerifyForWindowTest(false)
	visitsBefore := httpparser.StrictVisitsForWindowTest()

	for i := nBodies - 1; i >= 0; i-- {
		body := []byte(fmt.Sprintf(`{"order_id":%d,"sku":"sku-%03d","qty":1}`, i, i))
		hdrs := http.Header{
			"Host":          {"api.internal"},
			"Accept":        {"application/json"},
			"Authorization": {"Bearer tok-alpha"},
			"Content-Type":  {"application/json"},
		}
		ok, got, err := h.MatchWithSharedForWindowTest(ctx, "POST", rawURL, hdrs, body, mm, mm, nil, false, false)
		want := fmt.Sprintf("order-%03d", i)
		if err != nil || !ok || got == nil || got.Name != want {
			t.Fatalf("POST order %d: ok=%v got=%v err=%v, want %q", i, ok, got, err, want)
		}
	}

	visitsUsed := httpparser.StrictVisitsForWindowTest() - visitsBefore
	t.Logf("HTTP11 120 distinct POST JSON bodies: strictVisits=%d (max budget=400; O(N^2) would be ~7200)", visitsUsed)
	if visitsUsed > 400 {
		t.Fatalf("distinct POST JSON bodies visited %d candidates (> 400 budget: O(N^2) regression)", visitsUsed)
	}
}

// TestHTTP11Same6000_DatedStartupRepeatOver16 proves that in a pool of >16
// HTTP recordings, a start-up POST with a date in its path (such as AWS Lambda
// /2015-03-31/functions/demo/invocations) and a dated GET (/v1/rates/2026-12-20)
// are both answered repeatedly (3 calls each) inside an open test and without
// an exact view, matching the unaccelerated full walk identically.
func TestHTTP11Same6000_DatedStartupRepeatOver16(t *testing.T) {
	t.Setenv(provenswitch.Env, "")
	ctx := context.Background()
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)

	buildPool := func() []*models.Mock {
		out := make([]*models.Mock, 0, 24)
		out = append(out, makeHTTPMockForExactWalk(
			"startup-lambda", "POST", "http://lambda.internal/2015-03-31/functions/demo/invocations",
			"lambda.internal", "Bearer tok-alpha", `{"fn":"demo"}`, `{"ok":true}`,
			base.Add(1*time.Millisecond), 1, false, nil,
		))
		out = append(out, makeHTTPMockForExactWalk(
			"startup-rates", "GET", "http://rates.internal/v1/rates/2026-12-20",
			"rates.internal", "Bearer tok-alpha", "", `{"rate":1.23}`,
			base.Add(2*time.Millisecond), 2, false, nil,
		))
		for i := 0; i < 20; i++ {
			nm := fmt.Sprintf("pad-%02d", i)
			out = append(out, makeHTTPMockForExactWalk(
				nm, "GET", fmt.Sprintf("http://api.internal/v1/pad/%02d", i),
				"api.internal", "Bearer tok-alpha", "", nm,
				base.Add(time.Duration(10+i)*time.Millisecond), 10+i, false, nil,
			))
		}
		return out
	}

	for _, tc := range []struct {
		name     string
		openTest bool
	}{
		{name: "without_exact_view", openTest: false},
		{name: "inside_open_test", openTest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mmFast := proxy.NewMockManager(nil, nil, zap.NewNop())
			mmFull := proxy.NewMockManager(nil, nil, zap.NewNop())
			t.Cleanup(mmFast.Close)
			t.Cleanup(mmFull.Close)
			mmFast.SetExactMatching(true)
			mmFull.SetExactMatching(true)
			mmFast.SetMocksWithWindow(nil, buildPool(), models.BaseTime, base.Add(time.Hour))
			mmFull.SetMocksWithWindow(nil, buildPool(), models.BaseTime, base.Add(time.Hour))
			if tc.openTest {
				mmFast.ServeExactTest("test-1", nil)
				mmFull.ServeExactTest("test-1", nil)
			}

			hFast := httpparser.NewHTTPWithVerifyForWindowTest(false)
			hFull := httpparser.NewHTTPWithVerifyForWindowTest(true)

			calls := []struct {
				method string
				rawURL string
				host   string
				body   []byte
				want   string
			}{
				{method: "POST", rawURL: "http://lambda.internal/2015-03-31/functions/demo/invocations", host: "lambda.internal", body: []byte(`{"fn":"demo"}`), want: "startup-lambda"},
				{method: "GET", rawURL: "http://rates.internal/v1/rates/2026-12-20", host: "rates.internal", body: nil, want: "startup-rates"},
			}
			for _, c := range calls {
				for rep := 0; rep < 3; rep++ {
					hdrF := http.Header{"Host": {c.host}, "Accept": {"application/json"}, "Authorization": {"Bearer tok-alpha"}}
					hdrR := http.Header{"Host": {c.host}, "Accept": {"application/json"}, "Authorization": {"Bearer tok-alpha"}}
					if len(c.body) > 0 {
						hdrF.Set("Content-Type", "application/json")
						hdrR.Set("Content-Type", "application/json")
					}
					okF, gotF, errF := hFast.MatchWithSharedForWindowTest(ctx, c.method, c.rawURL, hdrF, c.body, mmFast, mmFast, nil, false, false)
					okR, gotR, errR := hFull.MatchWithSharedForWindowTest(ctx, c.method, c.rawURL, hdrR, c.body, mmFull, mmFull, nil, false, false)
					if errF != nil || errR != nil {
						t.Fatalf("%s rep=%d err fast=%v full=%v", c.want, rep, errF, errR)
					}
					nameF, nameR := "", ""
					if gotF != nil {
						nameF = gotF.Name
					}
					if gotR != nil {
						nameR = gotR.Name
					}
					if okF != okR || nameF != nameR {
						t.Fatalf("%s rep=%d diverged: fast=(%v,%q) full=(%v,%q)", c.want, rep, okF, nameF, okR, nameR)
					}
					if !okF || nameF != c.want {
						t.Fatalf("%s rep=%d got (%v,%q), want (true,%q)", c.want, rep, okF, nameF, c.want)
					}
				}
			}
		})
	}
}
