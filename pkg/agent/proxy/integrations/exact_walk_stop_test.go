package integrations_test

import (
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
)

func TestCanStopExactWalk(t *testing.T) {
	allOK := integrations.ExactWalkStopInput{
		ExactMatch:          true,
		Unused:              true,
		BestScope:           true,
		RecordedOrder:       true,
		LoginSatisfied:      true,
		ConnectionSatisfied: true,
	}

	cases := []struct {
		name string
		in   integrations.ExactWalkStopInput
		want bool
	}{
		{
			name: "zero_value_fails_closed",
			in:   integrations.ExactWalkStopInput{},
			want: false,
		},
		{
			name: "unused_all_invariants_satisfied_allows_stop",
			in:   allOK,
			want: true,
		},
		{
			name: "used_without_exhausted_keeps_walking",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.Unused = false
				v.AllUnusedExhausted = false
				return v
			}(),
			want: false,
		},
		{
			name: "used_with_all_unused_exhausted_allows_stop",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.Unused = false
				v.AllUnusedExhausted = true
				return v
			}(),
			want: true,
		},
		{
			name: "used_exhausted_with_later_tie_breaker_keeps_walking",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.Unused = false
				v.AllUnusedExhausted = true
				v.LaterTieBreakerActive = true
				return v
			}(),
			want: false,
		},
		{
			name: "not_exact_match_keeps_walking",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.ExactMatch = false
				return v
			}(),
			want: false,
		},
		{
			name: "non_best_scope_keeps_walking",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.BestScope = false
				return v
			}(),
			want: false,
		},
		{
			name: "not_recorded_order_keeps_walking",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.RecordedOrder = false
				return v
			}(),
			want: false,
		},
		{
			name: "login_not_satisfied_keeps_walking",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.LoginSatisfied = false
				return v
			}(),
			want: false,
		},
		{
			name: "connection_not_satisfied_keeps_walking",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.ConnectionSatisfied = false
				return v
			}(),
			want: false,
		},
		{
			name: "whole_walk_required_forbids_stop",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.WholeWalkRequired = true
				return v
			}(),
			want: false,
		},
		{
			name: "later_tie_breaker_active_forbids_stop",
			in: func() integrations.ExactWalkStopInput {
				v := allOK
				v.LaterTieBreakerActive = true
				return v
			}(),
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := integrations.CanStopExactWalk(tc.in); got != tc.want {
				t.Fatalf("CanStopExactWalk(%+v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestExactKeyCursor_FirstUnusedAndMarkUsedAt(t *testing.T) {
	var cur integrations.ExactKeyCursor
	used := make([]bool, 10)
	isUsed := func(i int) bool { return used[i] }

	if got := cur.FirstUnused(len(used), isUsed); got != 0 {
		t.Fatalf("initial FirstUnused = %d, want 0", got)
	}

	// Mark prefix 0..3 used; FirstUnused must jump directly to 4 and cache it.
	used[0], used[1], used[2], used[3] = true, true, true, true
	if got := cur.FirstUnused(len(used), isUsed); got != 4 || cur.Load() != 4 {
		t.Fatalf("after 0..3 used: FirstUnused=%d Load=%d, want 4/4", got, cur.Load())
	}

	// Out-of-order consume: index 4 was temporarily skipped (e.g. login
	// mismatch) and index 5 was claimed. MarkUsedAt(5) MUST NOT advance past 4.
	used[5] = true
	cur.MarkUsedAt(5)
	if got := cur.Load(); got != 4 {
		t.Fatalf("out-of-order MarkUsedAt(5) moved cursor to %d, want 4", got)
	}
	if got := cur.FirstUnused(len(used), isUsed); got != 4 {
		t.Fatalf("FirstUnused after out-of-order claim = %d, want 4", got)
	}

	// Now index 4 is consumed: MarkUsedAt(4) advances to 5, and the next
	// FirstUnused skips already-used 5 straight to 6.
	used[4] = true
	cur.MarkUsedAt(4)
	if got := cur.Load(); got != 5 {
		t.Fatalf("MarkUsedAt(4) cursor = %d, want 5", got)
	}
	if got := cur.FirstUnused(len(used), isUsed); got != 6 || cur.Load() != 6 {
		t.Fatalf("FirstUnused after 4+5 used = %d (Load=%d), want 6/6", got, cur.Load())
	}

	// Exhaust all items: FirstUnused returns len(used).
	for i := range used {
		used[i] = true
	}
	if got := cur.FirstUnused(len(used), isUsed); got != len(used) {
		t.Fatalf("exhausted FirstUnused = %d, want %d", got, len(used))
	}

	// Smaller slice length clamps cleanly without panicking.
	if got := cur.FirstUnused(3, isUsed); got != 3 {
		t.Fatalf("clamped FirstUnused(3) = %d, want 3", got)
	}

	// Reset restores cursor to 0 for a new staging generation.
	cur.Reset()
	if got := cur.Load(); got != 0 {
		t.Fatalf("after Reset Load = %d, want 0", got)
	}

	// Nil cursor degrades safely to scanning from 0.
	var nilCur *integrations.ExactKeyCursor
	used[0], used[1] = true, false
	if got := nilCur.FirstUnused(len(used), isUsed); got != 1 {
		t.Fatalf("nil cursor FirstUnused = %d, want 1", got)
	}
	nilCur.MarkUsedAt(1)
	nilCur.Reset()
}

type mockStoreLedger struct {
	mu    sync.RWMutex
	spent map[string]bool
}

func newMockStoreLedger(capHint int) *mockStoreLedger {
	return &mockStoreLedger{spent: make(map[string]bool, capHint)}
}

func (l *mockStoreLedger) isSpent(name string) bool {
	l.mu.RLock()
	v := l.spent[name]
	l.mu.RUnlock()
	return v
}

func (l *mockStoreLedger) claim(name string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.spent[name] {
		return false
	}
	l.spent[name] = true
	return true
}

func (l *mockStoreLedger) markSpent(name string) {
	l.mu.Lock()
	l.spent[name] = true
	l.mu.Unlock()
}

func makeHTTPInTestMock(name, path, auth string, ts time.Time) *models.Mock {
	m := &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.HTTP,
		Name:    name,
		Spec: models.MockSpec{
			Metadata: map[string]string{"name": name},
			HTTPReq: &models.HTTPReq{
				Method: models.Method("GET"),
				URL:    "http://api.local" + path,
				Header: map[string]string{"Authorization": auth},
			},
			HTTPResp: &models.HTTPResp{
				StatusCode: 200,
				Body:       name,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(100 * time.Microsecond),
		},
	}
	m.TestModeInfo.Lifetime = models.LifetimePerTest
	return m
}

func makeRedisInTestMock(name, cmd, key, reply string, ts time.Time) *models.Mock {
	m := &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.REDIS,
		Name:    name,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"cmd":   cmd,
				"key":   key,
				"reply": reply,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(100 * time.Microsecond),
		},
	}
	m.TestModeInfo.Lifetime = models.LifetimePerTest
	return m
}

// TestWalkExactKey_HTTP11InTest6000Copies200Concurrent proves the HTTP/1.1
// inside-a-test template: 6,000 equal GET recordings, 200 concurrent callers,
// plus half-used (3,000 already consumed) follow-up calls never walk past the
// used prefix and stop on the first unused match via CanStopExactWalk.
func TestWalkExactKey_HTTP11InTest6000Copies200Concurrent(t *testing.T) {
	const (
		totalCopies = 6000
		conns       = 200
		path        = "/api/v1/items?id=1500001"
		auth        = "Bearer tok-a"
	)
	recBase := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)
	items := make([]*models.Mock, totalCopies)
	for i := 0; i < totalCopies; i++ {
		nm := fmt.Sprintf("http-%04d", i)
		items[i] = makeHTTPInTestMock(nm, path, auth, recBase.Add(time.Duration(i+1)*time.Millisecond))
		items[i].TestModeInfo.SortOrder = int64(i + 1)
		items[i].TestModeInfo.ID = i + 1
	}

	ledger := newMockStoreLedger(totalCopies)
	var cur integrations.ExactKeyCursor
	var totalVisits atomic.Int64

	matchHTTP := func(liveAuth string) (*models.Mock, bool) {
		for {
			var picked *models.Mock
			var pickedIdx int
			integrations.WalkExactKey(
				&cur,
				items,
				func(m *models.Mock) bool { return ledger.isSpent(m.Name) },
				integrations.UsedNone,
				false,
				func(m *models.Mock, idx int, unused bool, allUnusedExhausted bool) bool {
					totalVisits.Add(1)
					if m.Spec.HTTPReq.Header["Authorization"] != liveAuth {
						return false
					}
					picked, pickedIdx = m, idx
					return integrations.CanStopExactWalk(integrations.ExactWalkStopInput{
						ExactMatch:          true,
						Unused:              unused,
						AllUnusedExhausted:  allUnusedExhausted,
						BestScope:           true,
						RecordedOrder:       true,
						LoginSatisfied:      true,
						ConnectionSatisfied: true,
					})
				},
			)
			if picked == nil {
				return nil, false
			}
			if ledger.claim(picked.Name) {
				cur.MarkUsedAt(pickedIdx)
				return picked, true
			}
		}
	}

	// Phase A: 200 concurrent callers arrive at once inside the open test.
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]string, conns)
	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			<-startCh
			m, ok := matchHTTP(auth)
			if !ok || m == nil {
				t.Errorf("conn %d: unanswered", slot)
				return
			}
			results[slot] = m.Name
		}(i)
	}
	close(startCh)
	wg.Wait()

	slices.Sort(results)
	for i := 0; i < conns; i++ {
		want := fmt.Sprintf("http-%04d", i)
		if results[i] != want {
			t.Fatalf("concurrent HTTP slot %d: got %q, want %q", i, results[i], want)
		}
	}

	// Phase B: simulate 3,000 consumed copies; next 20 sequential calls must
	// NEVER walk past the 3,000 used copies (1 visit per call).
	for i := 0; i < 3000; i++ {
		ledger.markSpent(items[i].Name)
	}
	// Prime cursor past 3,000 once, then verify every subsequent call visits 1.
	first, ok := matchHTTP(auth)
	if !ok || first.Name != "http-3000" {
		t.Fatalf("after 3000 spent: got ok=%v mock=%v, want http-3000", ok, first)
	}
	visitsBefore := totalVisits.Load()
	for i := 1; i <= 20; i++ {
		m, ok := matchHTTP(auth)
		want := fmt.Sprintf("http-%04d", 3000+i)
		if !ok || m.Name != want {
			t.Fatalf("follow-up %d: got ok=%v mock=%v, want %s", i, ok, m, want)
		}
	}
	followVisits := totalVisits.Load() - visitsBefore
	if followVisits != 20 {
		t.Fatalf("20 follow-up HTTP calls after 3000 used visited %d candidates, want 20 (1 per call)", followVisits)
	}
}

// TestWalkExactKey_RedisInTest6000Copies200Concurrent proves the Redis inside-a-test
// template: 6,000 equal GET recordings, 200 concurrent callers, plus an
// out-of-order skipped entry (+QUEUED ECHO outside MULTI) that the cursor must
// never skip past for a later in-MULTI caller.
func TestWalkExactKey_RedisInTest6000Copies200Concurrent(t *testing.T) {
	const (
		totalCopies = 6000
		conns       = 200
	)
	recBase := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)
	items := make([]*models.Mock, totalCopies)
	for i := 0; i < totalCopies; i++ {
		nm := fmt.Sprintf("redis-%04d", i)
		reply := "+OK\r\n"
		if i == 2500 {
			reply = "+QUEUED\r\n"
		}
		items[i] = makeRedisInTestMock(nm, "ECHO", "ping", reply, recBase.Add(time.Duration(i+1)*time.Millisecond))
		items[i].TestModeInfo.SortOrder = int64(i + 1)
		items[i].TestModeInfo.ID = i + 1
	}

	ledger := newMockStoreLedger(totalCopies)
	var cur integrations.ExactKeyCursor
	var visits atomic.Int64

	matchRedis := func(inMulti bool) (*models.Mock, bool) {
		for {
			var picked *models.Mock
			var pickedIdx int
			integrations.WalkExactKey(
				&cur,
				items,
				func(m *models.Mock) bool { return ledger.isSpent(m.Name) },
				integrations.UsedNone,
				false,
				func(m *models.Mock, idx int, unused bool, allUnusedExhausted bool) bool {
					visits.Add(1)
					if !inMulti && m.Spec.Metadata["reply"] == "+QUEUED\r\n" {
						return false
					}
					picked, pickedIdx = m, idx
					return integrations.CanStopExactWalk(integrations.ExactWalkStopInput{
						ExactMatch:          true,
						Unused:              unused,
						AllUnusedExhausted:  allUnusedExhausted,
						BestScope:           true,
						RecordedOrder:       true,
						LoginSatisfied:      true,
						ConnectionSatisfied: true,
					})
				},
			)
			if picked == nil {
				return nil, false
			}
			if ledger.claim(picked.Name) {
				cur.MarkUsedAt(pickedIdx)
				return picked, true
			}
		}
	}

	// 200 concurrent callers inside an open test.
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	got := make([]string, conns)
	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			<-startCh
			m, ok := matchRedis(false)
			if !ok || m == nil {
				t.Errorf("redis conn %d: unanswered", slot)
				return
			}
			got[slot] = m.Name
		}(i)
	}
	close(startCh)
	wg.Wait()

	slices.Sort(got)
	for i := 0; i < conns; i++ {
		want := fmt.Sprintf("redis-%04d", i)
		if got[i] != want {
			t.Fatalf("concurrent Redis slot %d: got %q, want %q", i, got[i], want)
		}
	}

	// Mark 0..2499 used so 2500 (+QUEUED) is at the front of the unused suffix.
	for i := 0; i < 2500; i++ {
		ledger.markSpent(items[i].Name)
	}
	// Non-MULTI caller skips 2500 (+QUEUED) and claims 2501; cursor must stay at 2500.
	m1, ok := matchRedis(false)
	if !ok || m1.Name != "redis-2501" {
		t.Fatalf("non-MULTI call: got ok=%v mock=%v, want redis-2501", ok, m1)
	}
	if cur.Load() != 2500 {
		t.Fatalf("cursor advanced past skipped +QUEUED entry: Load=%d, want 2500", cur.Load())
	}
	// Subsequent in-MULTI caller MUST still find redis-2500.
	m2, ok := matchRedis(true)
	if !ok || m2.Name != "redis-2500" {
		t.Fatalf("in-MULTI call: got ok=%v mock=%v, want redis-2500", ok, m2)
	}
	// Next call jumps past 2500 and already-spent 2501 directly to 2502 in 1 visit.
	vBefore := visits.Load()
	m3, ok := matchRedis(false)
	if !ok || m3.Name != "redis-2502" {
		t.Fatalf("after 2500+2501 spent: got ok=%v mock=%v, want redis-2502", ok, m3)
	}
	if delta := visits.Load() - vBefore; delta != 1 {
		t.Fatalf("post-recovery Redis call visited %d candidates, want 1", delta)
	}
}

// TestWalkExactKey_UsedRecordingsEarlyStop proves that when all 6,000 equal
// recordings are already used, WalkExactKey with UsedNewestFirst visits 1
// recording (the newest) and stops immediately via CanStopExactWalk, while a
// walk with LaterTieBreakerActive=true completes the walk to find the newest.
func TestWalkExactKey_UsedRecordingsEarlyStop(t *testing.T) {
	const totalCopies = 6000
	recBase := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)
	items := make([]*models.Mock, totalCopies)
	for i := 0; i < totalCopies; i++ {
		nm := fmt.Sprintf("used-%04d", i)
		items[i] = makeHTTPInTestMock(nm, "/health", "Bearer a", recBase.Add(time.Duration(i+1)*time.Millisecond))
		items[i].TestModeInfo.Lifetime = models.LifetimeSession
	}
	allUsed := func(*models.Mock) bool { return true }
	var cur integrations.ExactKeyCursor

	// Prime cursor to exhausted (6000).
	if first := cur.FirstUnused(len(items), func(int) bool { return true }); first != totalCopies {
		t.Fatalf("FirstUnused on all-used = %d, want %d", first, totalCopies)
	}

	// 20 repeat calls with UsedNewestFirst must each visit exactly 1 recording (used-5999).
	for c := 0; c < 20; c++ {
		visits := 0
		var picked *models.Mock
		integrations.WalkExactKey(
			&cur,
			items,
			allUsed,
			integrations.UsedNewestFirst,
			false,
			func(m *models.Mock, _ int, unused bool, allUnusedExhausted bool) bool {
				visits++
				if unused || !allUnusedExhausted {
					t.Fatalf("expected used item with allUnusedExhausted=true, got unused=%v exhausted=%v", unused, allUnusedExhausted)
				}
				picked = m
				return integrations.CanStopExactWalk(integrations.ExactWalkStopInput{
					ExactMatch:          true,
					Unused:              unused,
					AllUnusedExhausted:  allUnusedExhausted,
					BestScope:           true,
					RecordedOrder:       true,
					LoginSatisfied:      true,
					ConnectionSatisfied: true,
				})
			},
		)
		if picked == nil || picked.Name != "used-5999" || visits != 1 {
			t.Fatalf("call %d UsedNewestFirst: picked=%v visits=%d, want used-5999 visits=1", c, picked, visits)
		}
	}

	// Recorded-order walk with LaterTieBreakerActive=true (seeking newest in
	// forward order) MUST keep walking until the end and still pick used-5999.
	visitsFwd := 0
	var newest *models.Mock
	integrations.WalkExactKey(
		&cur,
		items,
		allUsed,
		integrations.UsedRecordedOrder,
		false,
		func(m *models.Mock, _ int, unused bool, allUnusedExhausted bool) bool {
			visitsFwd++
			if newest == nil || m.Spec.ReqTimestampMock.After(newest.Spec.ReqTimestampMock) {
				newest = m
			}
			return integrations.CanStopExactWalk(integrations.ExactWalkStopInput{
				ExactMatch:            true,
				Unused:                unused,
				AllUnusedExhausted:    allUnusedExhausted,
				BestScope:             true,
				RecordedOrder:         true,
				LoginSatisfied:        true,
				ConnectionSatisfied:   true,
				LaterTieBreakerActive: true,
			})
		},
	)
	if newest == nil || newest.Name != "used-5999" || visitsFwd != totalCopies {
		t.Fatalf("forward newest tie-breaker: picked=%v visits=%d, want used-5999 visits=%d", newest, visitsFwd, totalCopies)
	}
}

// TestWalkExactKey_FastVsFullEquivalence20000Calls proves exact equivalence
// (matched recording Name, Refused bit, and MarkedUsed set) between
// ExactKeyCursor + CanStopExactWalk and an unaccelerated full walk across
// 20,000 randomized calls spanning sizes {1, 2, 64, 65, 300, 5000}, unused /
// half-used / used initial states, all 4 replay phases, and 8 value shapes for
// both HTTP/1.1 and Redis recording shapes.
func TestWalkExactKey_FastVsFullEquivalence20000Calls(t *testing.T) {
	rng := rand.New(rand.NewSource(20261227))
	recBase := time.Date(2026, 4, 2, 10, 0, 0, 0, time.UTC)

	valueShapes := []string{
		"null",
		"",
		"\"null\"",
		"42",
		"3f2b8c1a-7d4e-4a9b-8c21-beefa1234567",
		"3f2b8c1a7d4e4a9b8c21beefa1234567",
		"2026-12-27T10:30:45Z",
		`{"b":2,"a":1}`,
	}
	logins := []string{"tok-a", "tok-b"}
	conns := []string{"c1", "c2"}

	type rec struct {
		name  string
		key   string
		login string
		conn  string
		owner string // "test-1", "test-2", "" (pool)
		ts    time.Time
		proto string // "http" or "redis"
	}

	type scenario struct {
		size  int
		usage string // "unused", "half", "used"
		phase string // "start", "inside_test", "between_tests", "next_test_open"
		proto string // "http", "redis"
		calls int
	}
	scenarios := []scenario{
		{size: 1, usage: "unused", phase: "start", proto: "http", calls: 1200},
		{size: 1, usage: "used", phase: "between_tests", proto: "redis", calls: 1200},
		{size: 2, usage: "half", phase: "inside_test", proto: "http", calls: 1500},
		{size: 2, usage: "unused", phase: "next_test_open", proto: "redis", calls: 1500},
		{size: 64, usage: "unused", phase: "inside_test", proto: "http", calls: 1800},
		{size: 64, usage: "half", phase: "between_tests", proto: "redis", calls: 1800},
		{size: 64, usage: "used", phase: "start", proto: "http", calls: 1800},
		{size: 65, usage: "unused", phase: "between_tests", proto: "redis", calls: 1800},
		{size: 65, usage: "half", phase: "inside_test", proto: "http", calls: 1800},
		{size: 65, usage: "used", phase: "next_test_open", proto: "redis", calls: 1800},
		{size: 300, usage: "unused", phase: "inside_test", proto: "http", calls: 1200},
		{size: 300, usage: "half", phase: "between_tests", proto: "redis", calls: 1200},
		{size: 300, usage: "used", phase: "between_tests", proto: "http", calls: 1200},
		{size: 5000, usage: "unused", phase: "inside_test", proto: "http", calls: 250},
		{size: 5000, usage: "half", phase: "inside_test", proto: "redis", calls: 250},
	}

	totalCalls, totalServed, totalRefused := 0, 0, 0
	for scIdx, sc := range scenarios {
		scName := fmt.Sprintf("s%02d_%s_n%d_%s_%s", scIdx, sc.proto, sc.size, sc.usage, sc.phase)
		t.Run(scName, func(t *testing.T) {
			buckets := make(map[string][]rec)
			allNames := make([]string, sc.size)
			nGroups := 4
			if sc.size >= 5000 {
				nGroups = 2
			}
			for i := 0; i < sc.size; i++ {
				nm := fmt.Sprintf("%s-%05d", sc.proto, i)
				allNames[i] = nm
				grp := i % nGroups
				vi := (i / nGroups) % len(valueShapes)
				login := logins[i%len(logins)]
				conn := conns[(i/2)%len(conns)]
				owner := ""
				switch {
				case i%4 == 0:
					owner = "test-1"
				case i%4 == 1:
					owner = "test-2"
				}
				if sc.size >= 5000 && i < 4500 {
					grp = 0
					vi = 3
					login = "tok-a"
					conn = "c1"
					owner = "test-1"
				}
				k := fmt.Sprintf("%s:g%d:%s", sc.proto, grp, valueShapes[vi])
				r := rec{
					name:  nm,
					key:   k,
					login: login,
					conn:  conn,
					owner: owner,
					ts:    recBase.Add(time.Duration(i+1) * time.Millisecond),
					proto: sc.proto,
				}
				buckets[k] = append(buckets[k], r)
			}

			initSpent := make(map[string]bool, sc.size)
			switch sc.usage {
			case "half":
				for i := 0; i < sc.size/2; i++ {
					initSpent[allNames[i]] = true
				}
			case "used":
				for i := 0; i < sc.size; i++ {
					initSpent[allNames[i]] = true
				}
			}
			cloneSpent := func() map[string]bool {
				cp := make(map[string]bool, len(initSpent))
				for k, v := range initSpent {
					cp[k] = v
				}
				return cp
			}

			fastSpent := cloneSpent()
			fullSpent := cloneSpent()
			cursors := make(map[string]*integrations.ExactKeyCursor, len(buckets))
			for k := range buckets {
				cursors[k] = &integrations.ExactKeyCursor{}
			}

			openTest := ""
			usedOrder := integrations.UsedNewestFirst
			switch sc.phase {
			case "inside_test":
				openTest = "test-1"
				usedOrder = integrations.UsedNone
			case "next_test_open":
				openTest = "test-2"
				usedOrder = integrations.UsedNone
			}

			runMatch := func(spent map[string]bool, wholeWalk bool, key, liveLogin, liveConn string) (string, bool) {
				items := buckets[key]
				var cur *integrations.ExactKeyCursor
				if !wholeWalk {
					cur = cursors[key]
				}
				var (
					bestRec    *rec
					bestIdx    int
					bestScope  int // 0 = own / best pool, 1 = other
					bestLogin  bool
					bestConn   bool
					bestUnused bool
				)
				integrations.WalkExactKey(
					cur,
					items,
					func(r rec) bool { return spent[r.name] },
					usedOrder,
					wholeWalk,
					func(r rec, idx int, unused bool, allUnusedExhausted bool) bool {
						// Inside an open test, skip other test's owned recordings.
						if openTest != "" && r.owner != "" && r.owner != openTest {
							return false
						}
						if openTest == "" && r.owner != "" {
							return false
						}
						scope := 1
						if openTest != "" {
							if r.owner == openTest {
								scope = 0
							}
						} else {
							scope = 0
						}
						loginOK := r.login == liveLogin
						connOK := r.conn == liveConn

						better := false
						if bestRec == nil {
							better = true
						} else if unused != bestUnused {
							better = unused
						} else if scope != bestScope {
							better = scope < bestScope
						} else if loginOK != bestLogin {
							better = loginOK
						} else if connOK != bestConn {
							better = connOK
						}
						if better {
							cp := r
							bestRec, bestIdx = &cp, idx
							bestScope, bestLogin, bestConn, bestUnused = scope, loginOK, connOK, unused
						}
						return integrations.CanStopExactWalk(integrations.ExactWalkStopInput{
							ExactMatch:          true,
							Unused:              unused,
							AllUnusedExhausted:  allUnusedExhausted,
							BestScope:           scope == 0,
							RecordedOrder:       true,
							LoginSatisfied:      loginOK,
							ConnectionSatisfied: connOK,
							WholeWalkRequired:   wholeWalk,
						})
					},
				)
				if bestRec == nil {
					return "", false
				}
				if !spent[bestRec.name] {
					spent[bestRec.name] = true
					if cur != nil {
						cur.MarkUsedAt(bestIdx)
					}
				}
				return bestRec.name, true
			}

			for c := 0; c < sc.calls; c++ {
				grp := rng.Intn(nGroups + 1)
				vi := rng.Intn(len(valueShapes))
				login := logins[rng.Intn(len(logins))]
				conn := conns[rng.Intn(len(conns))]
				if sc.size >= 5000 && c%3 != 0 {
					grp = 0
					vi = 3
					login = "tok-a"
					conn = "c1"
				}
				key := fmt.Sprintf("%s:g%d:%s", sc.proto, grp, valueShapes[vi])
				fName, fOK := runMatch(fastSpent, false, key, login, conn)
				wName, wOK := runMatch(fullSpent, true, key, login, conn)
				if fOK != wOK || fName != wName {
					t.Fatalf("call %d (key=%s login=%s conn=%s): fast=(%v,%q) != full=(%v,%q)",
						c, key, login, conn, fOK, fName, wOK, wName)
				}
				totalCalls++
				if fOK {
					totalServed++
				} else {
					totalRefused++
				}
			}
			for _, nm := range allNames {
				if fastSpent[nm] != fullSpent[nm] {
					t.Fatalf("final spent set diverged on %s: fast=%v full=%v", nm, fastSpent[nm], fullSpent[nm])
				}
			}
		})
	}
	if totalCalls < 20000 {
		t.Fatalf("expected >= 20000 calls, ran %d", totalCalls)
	}
	if totalServed == 0 || totalRefused == 0 {
		t.Fatalf("expected both served (%d) and refused (%d) calls", totalServed, totalRefused)
	}
	t.Logf("20000-call fast-vs-full equivalence PASS: total=%d served=%d refused=%d", totalCalls, totalServed, totalRefused)
}
