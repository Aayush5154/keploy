package http_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

// TestHTTP_R5_Poll40_PresentPauseFirst verifies the 40-equal-poll cell:
// 20 x A recorded in pauses 1-2 (10 each) and 20 x B recorded in pauses 3-4
// (10 each), first called 5 times in pause 3 (between tests) and with test 4
// open. Right = B five times in both states, across small set (<=256), scalar
// shape bucket (>256), and array/list shape bucket (>256), while preserving
// within-pause saturation (repeating the last pause-3 answer when pause 3 has
// fewer recordings than calls).
func TestHTTP_R5_Poll40_PresentPauseFirst(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	const (
		ansA = `{"value":"own-3000001"}`
		ansB = `{"value":"own-3000269"}`
	)

	makePoll40 := func(method, url, body string, extraCount int, makeExtra func(i int, ts time.Time) *models.Mock) []*models.Mock {
		outside := make([]*models.Mock, 0, 40+extraCount)
		for p := 1; p <= 4; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			ans := ansA
			if p >= 3 {
				ans = ansB
			}
			for j := 0; j < 10; j++ {
				ts := pStart.Add(time.Duration(j) * 10 * time.Millisecond)
				outside = append(outside, makeR5ProdMock(
					fmt.Sprintf("poll40-p%d-%02d", p, j),
					method, url, "", body, ans, ts, false,
				))
			}
		}
		for i := 0; i < extraCount; i++ {
			ts := base.Add(45*time.Second + 500*time.Millisecond + time.Duration(i)*2*time.Millisecond)
			outside = append(outside, makeExtra(i, ts))
		}
		return outside
	}

	runCase := func(t *testing.T, name string, method, url, body string, outside []*models.Mock) {
		t.Helper()
		for _, openTest := range []bool{false, true} {
			stateName := "gap_pause3"
			targetGap := 3
			if openTest {
				stateName = "open_test4"
				targetGap = 4
			}
			t.Run(name+"/"+stateName, func(t *testing.T) {
				mm := buildR5MultiPauseEnv(t, base, base.Add(time.Hour), 4, outside, nil, targetGap, openTest)
				h := httpparser.New(zap.NewNop())
				for call := 0; call < 5; call++ {
					code, mk, rb := sendR5HTTP(t, h, mm, method, url, "", body)
					if code != http.StatusOK || rb != ansB {
						t.Fatalf("[%s %s call %d] want 200 %s (pause 3), got code=%d mock=%q body=%q",
							name, stateName, call, ansB, code, mk, rb)
					}
				}
			})
		}
	}

	// 1. Small set (<=256 mocks total): 40 equal GET polls.
	runCase(t, "small_set_get_40", http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000001", "",
		makePoll40(http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000001", "", 0, nil))

	// 2. Small set (<=256 mocks total): 40 equal lookup POST polls.
	const scalarPollBody = `{"id":"550e8400-e29b-41d4-a716-446655440001","op":"poll"}`
	runCase(t, "small_set_post_lookup_40", http.MethodPost, "http://127.0.0.1:8097/v1/own/find", scalarPollBody,
		makePoll40(http.MethodPost, "http://127.0.0.1:8097/v1/own/find", scalarPollBody, 0, nil))

	// 3. Scalar shape bucket (>256 mocks on same shape): 40 equal GET polls + 300 distinct-id reads.
	runCase(t, "scalar_bucket_get_40", http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000001", "",
		makePoll40(http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000001", "", 300, func(i int, ts time.Time) *models.Mock {
			return makeR5ProdMock(
				fmt.Sprintf("extra-get-%03d", i),
				http.MethodGet, fmt.Sprintf("http://127.0.0.1:8097/v1/poll?id=%d", 4000000+i),
				"", "", fmt.Sprintf(`{"value":"extra-%03d"}`, i), ts, false,
			)
		}))

	// 4. Scalar shape bucket (>256 mocks on same shape): 40 equal lookup POST polls + 300 distinct-id lookups.
	runCase(t, "scalar_bucket_post_lookup_40", http.MethodPost, "http://127.0.0.1:8097/v1/own/find", scalarPollBody,
		makePoll40(http.MethodPost, "http://127.0.0.1:8097/v1/own/find", scalarPollBody, 300, func(i int, ts time.Time) *models.Mock {
			return makeR5ProdMock(
				fmt.Sprintf("extra-post-%03d", i),
				http.MethodPost, "http://127.0.0.1:8097/v1/own/find", "",
				fmt.Sprintf(`{"id":"550e8400-e29b-41d4-a716-44665545%04x","op":"poll"}`, i),
				fmt.Sprintf(`{"value":"extra-%03d"}`, i), ts, false,
			)
		}))

	// 5. Array/list shape bucket (>256 mocks on same route): 40 equal list lookup POST polls + 300 distinct-id list lookups.
	const listPollBody = `{"ids":["550e8400-e29b-41d4-a716-446655440001"],"op":"poll"}`
	runCase(t, "array_bucket_post_lookup_40", http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", listPollBody,
		makePoll40(http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", listPollBody, 300, func(i int, ts time.Time) *models.Mock {
			return makeR5ProdMock(
				fmt.Sprintf("extra-list-%03d", i),
				http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", "",
				fmt.Sprintf(`{"ids":["550e8400-e29b-41d4-a716-44665545%04x"],"op":"poll"}`, i),
				fmt.Sprintf(`{"value":"extra-%03d"}`, i), ts, false,
			)
		}))

	// 6. Within-pause saturation control: 20 x A in pauses 1-2, only 2 x (B1, B2)
	// in pause 3; 5 calls in pause 3 MUST return B1, B2, B2, B2, B2 (never fall
	// back to pause 1-2 A!).
	t.Run("within_pause_saturation_small_set", func(t *testing.T) {
		outside := make([]*models.Mock, 0, 22)
		for p := 1; p <= 2; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			for j := 0; j < 10; j++ {
				outside = append(outside, makeR5ProdMock(
					fmt.Sprintf("sat-p%d-%02d", p, j),
					http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000099", "", "",
					ansA, pStart.Add(time.Duration(j)*10*time.Millisecond), false,
				))
			}
		}
		p3Start := base.Add(time.Duration(2*60+45) * time.Second)
		outside = append(outside,
			makeR5ProdMock("sat-p3-00", http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000099", "", "", `{"value":"B1"}`, p3Start, false),
			makeR5ProdMock("sat-p3-01", http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000099", "", "", `{"value":"B2"}`, p3Start.Add(10*time.Millisecond), false),
		)
		mm := buildR5MultiPauseEnv(t, base, base.Add(time.Hour), 4, outside, nil, 3, false)
		h := httpparser.New(zap.NewNop())
		wants := []string{`{"value":"B1"}`, `{"value":"B2"}`, `{"value":"B2"}`, `{"value":"B2"}`, `{"value":"B2"}`}
		for i, want := range wants {
			code, mk, rb := sendR5HTTP(t, h, mm, http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000099", "", "")
			if code != http.StatusOK || rb != want {
				t.Fatalf("[within_pause_saturation call %d] want 200 %s, got code=%d mock=%q body=%q", i, want, code, mk, rb)
			}
		}
	})

	// 7. Byte-equal reads recorded ONLY in a later pause (pause 5) and ONLY in
	// an earlier pause (pause 1) MUST still be served in BOTH states (gap after
	// test 3 AND open test 2 / open test 4) across small set, scalar bucket
	// (>256), and array/list bucket (>256). "Present pause first" must never
	// become "present pause only".
	t.Run("byte_equal_only_in_later_or_earlier_pause_both_states", func(t *testing.T) {
		p1TS := base.Add(45 * time.Second)
		p5TS := base.Add(time.Duration(4*60+45) * time.Second)

		// (a) Small set GET
		smallMocks := []*models.Mock{
			makeR5ProdMock("only-early-get", http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000101", "", "", `{"value":"early-get"}`, p1TS, false),
			makeR5ProdMock("only-late-get", http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000501", "", "", `{"value":"late-get"}`, p5TS, false),
		}
		// (b) Array/list bucket (>256 mocks on same route, pauses 1..6) using
		// POST /own/find (exact lookup POST path used in gap & open checks).
		const (
			earlyListBody = `{"ids":["550e8400-e29b-41d4-a716-446655440101"],"date":"2026-12-27"}`
			lateListBody  = `{"ids":["550e8400-e29b-41d4-a716-446655440501"],"date":"2026-12-27"}`
		)
		arrMocks := make([]*models.Mock, 0, 302)
		arrMocks = append(arrMocks,
			makeR5ProdMock("only-early-list", http.MethodPost, "http://127.0.0.1:8097/own/find", "", earlyListBody, `{"value":"early-list"}`, p1TS, false),
			makeR5ProdMock("only-late-list", http.MethodPost, "http://127.0.0.1:8097/own/find", "", lateListBody, `{"value":"late-list"}`, p5TS, false),
		)
		for i := 0; i < 300; i++ {
			ts := base.Add(45*time.Second + 500*time.Millisecond + time.Duration(i)*2*time.Millisecond)
			arrMocks = append(arrMocks, makeR5ProdMock(
				fmt.Sprintf("arr-bg-%03d", i),
				http.MethodPost, "http://127.0.0.1:8097/own/find", "",
				fmt.Sprintf(`{"ids":["550e8400-e29b-41d4-a716-44665546%04x"],"date":"2026-12-27"}`, i),
				fmt.Sprintf(`{"value":"bg-%03d"}`, i), ts, false,
			))
		}
		// (c) Small set (<=256 mocks) POST /own/find byte-equal in pauses 1 & 5.
		const (
			earlySmallPost = `{"ids":["550e8400-e29b-41d4-a716-446655441101"],"date":"2026-12-27"}`
			lateSmallPost  = `{"ids":["550e8400-e29b-41d4-a716-446655441501"],"date":"2026-12-27"}`
		)
		smallPostMocks := []*models.Mock{
			makeR5ProdMock("small-early-find", http.MethodPost, "http://127.0.0.1:8097/small/find", "", earlySmallPost, `{"value":"small-early-find"}`, p1TS, false),
			makeR5ProdMock("small-late-find", http.MethodPost, "http://127.0.0.1:8097/small/find", "", lateSmallPost, `{"value":"small-late-find"}`, p5TS, false),
		}
		allMocks := append(append(smallMocks, smallPostMocks...), arrMocks...)

		for _, openTest := range []bool{false, true} {
			state := "gap_pause3"
			targetGap := 3
			if openTest {
				state = "open_test2"
				targetGap = 2
			}
			t.Run(state, func(t *testing.T) {
				mm := buildR5MultiPauseEnv(t, base, base.Add(24*time.Hour), 6, allMocks, nil, targetGap, openTest)
				h := httpparser.New(zap.NewNop())

				// Warm route index before probing later-pause byte-equal list read.
				c, _, rb := sendR5HTTP(t, h, mm, http.MethodPost, "http://127.0.0.1:8097/own/find", "", earlyListBody)
				if c != http.StatusOK || rb != `{"value":"early-list"}` {
					t.Fatalf("[%s early-list] want 200 early-list, got code=%d body=%q", state, c, rb)
				}
				c, _, rb = sendR5HTTP(t, h, mm, http.MethodPost, "http://127.0.0.1:8097/own/find", "", lateListBody)
				if c != http.StatusOK || rb != `{"value":"late-list"}` {
					t.Fatalf("[%s late-list] want 200 late-list, got code=%d body=%q", state, c, rb)
				}
				c, _, rb = sendR5HTTP(t, h, mm, http.MethodPost, "http://127.0.0.1:8097/small/find", "", earlySmallPost)
				if c != http.StatusOK || rb != `{"value":"small-early-find"}` {
					t.Fatalf("[%s small-early-find] want 200 small-early-find, got code=%d body=%q", state, c, rb)
				}
				c, _, rb = sendR5HTTP(t, h, mm, http.MethodPost, "http://127.0.0.1:8097/small/find", "", lateSmallPost)
				if c != http.StatusOK || rb != `{"value":"small-late-find"}` {
					t.Fatalf("[%s small-late-find] want 200 small-late-find, got code=%d body=%q", state, c, rb)
				}
				c, _, rb = sendR5HTTP(t, h, mm, http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000101", "", "")
				if c != http.StatusOK || rb != `{"value":"early-get"}` {
					t.Fatalf("[%s early-get] want 200 early-get, got code=%d body=%q", state, c, rb)
				}
				c, _, rb = sendR5HTTP(t, h, mm, http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000501", "", "")
				if c != http.StatusOK || rb != `{"value":"late-get"}` {
					t.Fatalf("[%s late-get] want 200 late-get, got code=%d body=%q", state, c, rb)
				}
			})
		}
	})

	// 8. Pause-1 marked recording on an array route MUST remain visible when an
	// open test has own rows on the same route, while unrelated never-recorded
	// tenants still do not leak the marked tenant's row.
	t.Run("open_with_own_rows_pause1_marked_tenant7_served_never_leaks", func(t *testing.T) {
		p1TS := base.Add(45 * time.Second)
		outside := make([]*models.Mock, 0, 270)
		marked := makeR5ProdMock(
			"mark-p1-tenant7", http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", "",
			`{"ids":["550e8400-e29b-41d4-a716-446655440707"],"tenant":"tenant-7"}`,
			`{"value":"tenant7-row"}`, p1TS, false,
		)
		marked.Spec.ReqBodyNoise = map[string][]string{"body.ids[]": {}}
		outside = append(outside, marked)
		for i := 0; i < 270; i++ {
			ts := p1TS.Add(time.Duration(i+1) * 5 * time.Millisecond)
			outside = append(outside, makeR5ProdMock(
				fmt.Sprintf("bg-arr-%03d", i), http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", "",
				fmt.Sprintf(`{"ids":["550e8400-e29b-41d4-a716-44665547%04x"],"tenant":"bg-%03d"}`, i, i),
				fmt.Sprintf(`{"value":"bg-%03d"}`, i), ts, false,
			))
		}
		openOwn := []*models.Mock{
			makeR5ProdMock(
				"own-tc2-0", http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", "",
				`{"ids":["550e8400-e29b-41d4-a716-446655480001"],"tenant":"own-tenant"}`,
				`{"value":"own-row"}`, base.Add(85*time.Second), true,
			),
		}
		mm := buildR5MultiPauseEnv(t, base, base.Add(time.Hour), 3, outside, openOwn, 2, true)
		h := httpparser.New(zap.NewNop())

		// Matching Pause-1 marked tenant-7 with a new UUID MUST be served.
		for call := 0; call < 3; call++ {
			body := fmt.Sprintf(`{"ids":["990e8400-e29b-41d4-a716-44665549%04x"],"tenant":"tenant-7"}`, call)
			c, mk, rb := sendR5HTTP(t, h, mm, http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", "", body)
			if c != http.StatusOK || rb != `{"value":"tenant7-row"}` || mk != "mark-p1-tenant7" {
				t.Fatalf("[open-with-own tenant-7 call %d] want 200 mark-p1-tenant7, got code=%d mock=%q body=%q", call, c, mk, rb)
			}
		}
		// Unrelated tenant-999 MUST NOT get mark-p1-tenant7.
		c, mk, rb := sendR5HTTP(t, h, mm, http.MethodPost, "http://127.0.0.1:8097/v1/own/find-list", "",
			`{"ids":["990e8400-e29b-41d4-a716-44665549ffff"],"tenant":"tenant-999"}`)
		if mk == "mark-p1-tenant7" || rb == `{"value":"tenant7-row"}` {
			t.Fatalf("[open-with-own tenant-999] leaked mark-p1-tenant7: code=%d mock=%q body=%q", c, mk, rb)
		}
	})
}

// TestHTTP_R5_Poll4500_PresentPauseFirst_BothStates verifies the giant (>4,096)
// 4,500-equal-poll cell: 2,250 x A recorded in pauses 1-2 (1,125 each) and
// 2,250 x B recorded in pauses 3-4 (1,125 each), first asked 5 times in pause 3
// (between tests) AND with test 4 open. Right = B five times in BOTH states,
// across scalar GET, scalar POST lookup, and array/list POST lookup.
func TestHTTP_R5_Poll4500_PresentPauseFirst_BothStates(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	const (
		ansA = `{"value":"own-3000001"}`
		ansB = `{"value":"own-3002225"}`
	)

	makePoll4500 := func(method, url, body string) []*models.Mock {
		outside := make([]*models.Mock, 0, 4500)
		for p := 1; p <= 4; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			ans := ansA
			if p >= 3 {
				ans = ansB
			}
			for j := 0; j < 1125; j++ {
				ts := pStart.Add(time.Duration(j) * 10 * time.Millisecond)
				outside = append(outside, makeR5ProdMock(
					fmt.Sprintf("poll4500-p%d-%04d", p, j),
					method, url, "", body, ans, ts, false,
				))
			}
		}
		return outside
	}

	cases := []struct {
		name   string
		method string
		url    string
		body   string
	}{
		{"giant_4500_get", http.MethodGet, "http://127.0.0.1:8097/v1/poll?id=3000001", ""},
		{"giant_4500_post_scalar", http.MethodPost, "http://127.0.0.1:8097/own/find", `{"id":"550e8400-e29b-41d4-a716-446655440001","op":"poll"}`},
		{"giant_4500_post_list", http.MethodPost, "http://127.0.0.1:8097/own/find", `{"ids":["550e8400-e29b-41d4-a716-446655440001"],"op":"poll"}`},
	}

	for _, tc := range cases {
		tc := tc
		outside := makePoll4500(tc.method, tc.url, tc.body)
		for _, openTest := range []bool{false, true} {
			stateName := "gap_pause3"
			targetGap := 3
			if openTest {
				stateName = "open_test4"
				targetGap = 4
			}
			t.Run(tc.name+"/"+stateName, func(t *testing.T) {
				mm := buildR5MultiPauseEnv(t, base, base.Add(time.Hour), 4, outside, nil, targetGap, openTest)
				h := httpparser.New(zap.NewNop())
				for call := 0; call < 5; call++ {
					code, mk, rb := sendR5HTTP(t, h, mm, tc.method, tc.url, "", tc.body)
					if code != http.StatusOK || rb != ansB {
						t.Fatalf("[%s %s call %d] want 200 %s (pause 3), got code=%d mock=%q body=%q",
							tc.name, stateName, call, ansB, code, mk, rb)
					}
				}
			})
		}
	}
}
