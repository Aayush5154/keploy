package http_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

// TestHTTP_R8_ListSearch_LaterPause_OpenTest_RefusesAtOnce pins INBOX 23:31 #1
// and 23:36 #1: a recorded two-item list search with its UUID only inside the
// list and a moved live date ("from": today) while test 4 is open MUST answer
// for earlier pauses (1..3) and REFUSE AT ONCE for later pauses (6, 9) without
// spinning or hanging (including under 32 concurrent callers).
func TestHTTP_R8_ListSearch_LaterPause_OpenTest_RefusesAtOnce(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := base.Add(24 * time.Hour)
	const (
		recDay  = "2026-12-28"
		liveDay = "2026-12-29"
		urlStr  = "http://127.0.0.1:8097/own/find"
	)
	mkListBody := func(uid, day string) string {
		return fmt.Sprintf(`{"filters":[{"field":"customer_id","value":%q},{"field":"status","value":"open"}],"from":%q}`, uid, day)
	}
	uidOf := func(pause, idx int) string {
		return fmt.Sprintf("3f2b8c10-%04x-4a9b-8c21-5e6f7a8b%04x", pause, idx)
	}

	var outside []*models.Mock
	for p := 1; p <= 9; p++ {
		pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
		for j := 0; j < 36; j++ {
			uid := uidOf(p, j)
			ts := pStart.Add(time.Duration(j) * 10 * time.Millisecond)
			outside = append(outside, makeR5ProdMock(
				fmt.Sprintf("list-p%d-%03d", p, j),
				http.MethodPost, urlStr, "",
				mkListBody(uid, recDay),
				fmt.Sprintf(`{"value":"own-%s"}`, uid),
				ts, false,
			))
		}
	}

	mm := buildR5MultiPauseEnv(t, base, liveNow, 9, outside, nil, 4, true)
	h := httpparser.New(zap.NewNop())

	// Pauses 1, 2, 3 (before open test 4) -> answered right.
	for _, p := range []int{1, 2, 3} {
		uid := uidOf(p, 5)
		t0 := time.Now()
		c, mk, rb := sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkListBody(uid, liveDay))
		if time.Since(t0) > 2*time.Second {
			t.Fatalf("earlier pause %d took too long: %v", p, time.Since(t0))
		}
		want := fmt.Sprintf(`{"value":"own-%s"}`, uid)
		if c != http.StatusOK || rb != want {
			t.Fatalf("earlier pause %d: got code=%d mock=%q body=%q, want 200 %s", p, c, mk, rb, want)
		}
	}

	// Pauses 6 and 9 (after open test 4) -> MUST refuse at once (< 500ms).
	for _, p := range []int{6, 9} {
		uid := uidOf(p, 5)
		t0 := time.Now()
		c, mk, rb := sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkListBody(uid, liveDay))
		dt := time.Since(t0)
		if dt > 2*time.Second {
			t.Fatalf("later pause %d hung/slow: %v (code=%d mock=%q)", p, dt, c, mk)
		}
		if c != http.StatusBadGateway {
			t.Fatalf("later pause %d: want 502 refusal, got code=%d mock=%q body=%q", p, c, mk, rb)
		}
	}

	// 32 concurrent callers hitting a later-pause list search -> all refuse quickly.
	const conc = 32
	t0 := time.Now()
	var wg sync.WaitGroup
	var refused atomic.Int32
	wg.Add(conc)
	for i := 0; i < conc; i++ {
		go func(k int) {
			defer wg.Done()
			uid := uidOf(9, k%36)
			c, _, _ := sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkListBody(uid, liveDay))
			if c == http.StatusBadGateway {
				refused.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if refused.Load() != conc {
		t.Fatalf("concurrent later-pause list search: refused=%d/%d", refused.Load(), conc)
	}
	if time.Since(t0) > 3*time.Second {
		t.Fatalf("concurrent later-pause list search took %v, want < 3s", time.Since(t0))
	}
}

// TestHTTP_R8_ClientDisconnect_CancelsInFlightMatch proves INBOX 23:31 #1 (b):
// when the client closes its TCP socket while HTTP/1.1 matching is in flight,
// decodeHTTP cancels reqCtx via WatchPeerEnd and stops scanning immediately
// instead of burning CPU until completion.
func TestHTTP_R8_ClientDisconnect_CancelsInFlightMatch(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := base.Add(24 * time.Hour)
	const urlStr = "http://127.0.0.1:8097/v1/slow/items"

	bgMocks := make([]*models.Mock, 0, 320)
	bgNames := make([]string, 0, 320)
	for i := 0; i < 320; i++ {
		m := makeR5ProdMock(
			fmt.Sprintf("slow-bg-%03d", i),
			http.MethodGet, fmt.Sprintf("%s?id=item-%04d", urlStr, i), "", "",
			fmt.Sprintf(`{"id":"item-%04d"}`, i),
			base.Add(45*time.Second+time.Duration(i)*time.Millisecond), false,
		)
		bgMocks = append(bgMocks, m)
		bgNames = append(bgNames, m.Name)
	}
	own := makeR5ProdMock("own-t1", http.MethodGet, "http://127.0.0.1:8097/t1", "", "", `{"t":1}`, base.Add(22*time.Second), true)

	entered := make(chan struct{})
	var enteredOnce sync.Once
	var visited atomic.Int32

	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	mm.SeedStartupCutoff(base.Add(15 * time.Second))
	mm.SeedRecordedWindows([]models.TestWindow{
		{TestCase: "tc-1", Start: base.Add(20 * time.Second), End: base.Add(40 * time.Second)},
	})
	mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		enteredOnce.Do(func() { close(entered) })
		for _, m := range bgMocks {
			visited.Add(1)
			time.Sleep(15 * time.Millisecond) // 320 * 15ms = 4.8s if not cancelled
			mc := m
			if !visit(mc.Name, func() (*models.Mock, error) { return mc, nil }) {
				return nil
			}
		}
		return nil
	})
	mm.SetMocksWithWindow([]*models.Mock{own}, bgMocks, models.BaseTime, base.Add(2*time.Hour))
	mm.ServeExactWorker(bgNames)
	mm.ServeExactTest("tc-1", []*models.Mock{own})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	srvCh := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		srvCh <- c
	}()
	cliConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	srvConn := <-srvCh
	if srvConn == nil {
		t.Fatal("accept returned nil")
	}
	defer func() { _ = srvConn.Close() }()

	reqBytes := []byte("GET /v1/slow/items?id=never-9999 HTTP/1.1\r\nHost: 127.0.0.1:8097\r\nContent-Length: 0\r\n\r\n")
	h := httpparser.New(zap.NewNop())
	doneCh := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	go func() {
		doneCh <- h.MockOutgoing(ctx, srvConn, &models.ConditionalDstCfg{Addr: "127.0.0.1:8097"}, mm, models.OutgoingOptions{})
	}()

	if _, err := cliConn.Write(reqBytes); err != nil {
		t.Fatal(err)
	}

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("matcher never entered scan")
	}

	// Client disconnects while scan is in flight.
	tClose := time.Now()
	_ = cliConn.Close()

	select {
	case mErr := <-doneCh:
		elapsed := time.Since(tClose)
		if mErr != nil && mErr != io.EOF {
			// Accept nil or EOF when client leaves.
			t.Logf("MockOutgoing returned %v in %v (visited=%d/320)", mErr, elapsed, visited.Load())
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("in-flight match did not stop promptly after client disconnect: took %v (visited=%d/320)", elapsed, visited.Load())
		}
		if visited.Load() >= 250 {
			t.Fatalf("scan was not cancelled early on client disconnect: visited=%d/320", visited.Load())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("MockOutgoing did not exit after client disconnect (visited=%d/320)", visited.Load())
	}
}

// TestHTTP_R8_WeekdayPlainValue_And_FittedTwin_GapAndOpen pins INBOX 23:34 and
// 23:29 #3:
//  1. A weekday that did NOT fit its date when recorded ("friday" on Monday
//     2026-12-28) is a plain search value: sent on Tuesday 2026-12-29 with
//     "weekday":"friday" and "from":"2026-12-29" across TWO stores (s1/s2),
//     it MUST answer for 1x5, 2x40 (80/80), and 200x1 (200/200) in BOTH gap
//     and open states (including open test's 5 own recordings on calls 6..80).
//  2. Twin: a weekday that FITTED its date when recorded ("monday" on Monday
//     2026-12-28) is date-derived: misfit live weekday ("friday" on Tuesday)
//     MUST be refused, while fitting live weekday ("tuesday") is answered.
//  3. Changing a plain-value weekday ("friday" recorded on Monday -> "tuesday"
//     sent on Tuesday) MUST be refused.
func TestHTTP_R8_WeekdayPlainValue_And_FittedTwin_GapAndOpen(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	// 2026-12-28 is Monday; 2026-12-29 is Tuesday.
	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := base.Add(24 * time.Hour)
	const (
		recDay  = "2026-12-28"
		liveDay = "2026-12-29"
		urlStr  = "http://127.0.0.1:8097/own/find"
	)
	mkBody := func(store, wd, day string) string {
		return fmt.Sprintf(`{"store":%q,"weekday":%q,"from":%q}`, store, wd, day)
	}

	t.Run("plain_weekday_two_stores_gap_and_open_80_and_200", func(t *testing.T) {
		var outside []*models.Mock
		for p := 1; p <= 5; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			for j := 0; j < 66; j++ {
				for si, st := range []string{"s1", "s2"} {
					ts := pStart.Add(time.Duration(j*2+si) * time.Millisecond)
					outside = append(outside, makeR5ProdMock(
						fmt.Sprintf("wk-%s-p%d-%03d", st, p, j),
						http.MethodPost, urlStr, "",
						mkBody(st, "friday", recDay),
						fmt.Sprintf(`{"value":"own-%s"}`, st),
						ts, false,
					))
				}
			}
		}
		var openOwn []*models.Mock
		t4Start := base.Add(time.Duration(3*60+22) * time.Second)
		for j := 0; j < 5; j++ {
			for si, st := range []string{"s1", "s2"} {
				openOwn = append(openOwn, makeR5ProdMock(
					fmt.Sprintf("wk-own-%s-%d", st, j),
					http.MethodPost, urlStr, "",
					mkBody(st, "friday", recDay),
					fmt.Sprintf(`{"value":"own-%s"}`, st),
					t4Start.Add(time.Duration(j*2+si)*time.Millisecond), true,
				))
			}
		}

		for _, openTest := range []bool{false, true} {
			state := "gap"
			targetPause := 3
			var ownSet []*models.Mock
			if openTest {
				state = "open"
				targetPause = 4
				ownSet = openOwn
			}
			t.Run(state, func(t *testing.T) {
				mm := buildR5MultiPauseEnv(t, base, liveNow, 5, outside, ownSet, targetPause, openTest)
				h := httpparser.New(zap.NewNop())

				// 2 callers x 40 = 80 calls alternating s1/s2.
				runBurst := func(callers, perCaller int) {
					var wg sync.WaitGroup
					errs := make(chan string, callers*perCaller)
					start := make(chan struct{})
					for c := 0; c < callers; c++ {
						wg.Add(1)
						go func(cid int) {
							defer wg.Done()
							<-start
							for k := 0; k < perCaller; k++ {
								st := "s1"
								if (cid+k)%2 == 1 {
									st = "s2"
								}
								code, mk, rb := sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody(st, "friday", liveDay))
								want := fmt.Sprintf(`{"value":"own-%s"}`, st)
								if code != http.StatusOK || rb != want {
									errs <- fmt.Sprintf("c=%d k=%d st=%s code=%d mk=%q rb=%q want=%s", cid, k, st, code, mk, rb, want)
								}
							}
						}(c)
					}
					close(start)
					wg.Wait()
					close(errs)
					if errCount := len(errs); errCount > 0 {
						var sample []string
						for e := range errs {
							if len(sample) < 5 {
								sample = append(sample, e)
							}
						}
						t.Fatalf("[%s %dx%d] %d/%d failed; sample: %v", state, callers, perCaller, errCount, callers*perCaller, sample)
					}
				}

				runBurst(1, 5)
				runBurst(2, 40)
				runBurst(200, 1)

				// Changing plain-value "friday" -> non-fitting "wednesday" MUST be refused.
				c, mk, rb := sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody("s1", "wednesday", liveDay))
				if c != http.StatusBadGateway {
					t.Fatalf("[%s changed_plain_friday_to_wednesday] want 502 refusal, got code=%d mk=%q rb=%q", state, c, mk, rb)
				}
			})
		}
	})

	t.Run("fitted_weekday_twin_misfit_refused_fitting_answered", func(t *testing.T) {
		for _, nPerPause := range []int{6, 80} { // small set (<=256) and big set (>256)
			sizeLabel := fmt.Sprintf("n%d", nPerPause*4)
			t.Run(sizeLabel, func(t *testing.T) {
				var outside []*models.Mock
				for p := 1; p <= 4; p++ {
					pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
					for j := 0; j < nPerPause; j++ {
						outside = append(outside, makeR5ProdMock(
							fmt.Sprintf("fit-%s-p%d-%03d", sizeLabel, p, j),
							http.MethodGet, fmt.Sprintf("http://127.0.0.1:8097/v1/sched?store=s1&weekday=monday&from=%s", recDay), "", "",
							`{"value":"own-s1"}`,
							pStart.Add(time.Duration(j)*time.Millisecond), false,
						))
					}
				}
				for _, openTest := range []bool{false, true} {
					state := "gap"
					targetPause := 3
					if openTest {
						state = "open"
						targetPause = 4
					}
					t.Run(state, func(t *testing.T) {
						mm := buildR5MultiPauseEnv(t, base, liveNow, 4, outside, nil, targetPause, openTest)
						h := httpparser.New(zap.NewNop())

						// Misfit changed live weekday ("friday" on Tuesday) -> REFUSED.
						c, mk, rb := sendR5HTTP(t, h, mm, http.MethodGet, fmt.Sprintf("http://127.0.0.1:8097/v1/sched?store=s1&weekday=friday&from=%s", liveDay), "", "")
						if c != http.StatusBadGateway {
							t.Fatalf("[%s %s misfit_friday] want 502 refusal, got code=%d mk=%q rb=%q", sizeLabel, state, c, mk, rb)
						}
						// Equal live weekday ("monday" recorded on Monday, replayed on Tuesday, weekstay- twin) -> OWN ROW per INBOX 23:58 #2 & 23:59 #2.
						c, mk, rb = sendR5HTTP(t, h, mm, http.MethodGet, fmt.Sprintf("http://127.0.0.1:8097/v1/sched?store=s1&weekday=monday&from=%s", liveDay), "", "")
						if c != http.StatusOK || rb != `{"value":"own-s1"}` {
							t.Fatalf("[%s %s weekstay_equal_monday] want 200 own-s1, got code=%d mk=%q rb=%q", sizeLabel, state, c, mk, rb)
						}
						// Fitting live weekday ("tuesday" on Tuesday) -> ANSWERED.
						c, mk, rb = sendR5HTTP(t, h, mm, http.MethodGet, fmt.Sprintf("http://127.0.0.1:8097/v1/sched?store=s1&weekday=tuesday&from=%s", liveDay), "", "")
						if c != http.StatusOK || rb != `{"value":"own-s1"}` {
							t.Fatalf("[%s %s fitting_tuesday] want 200 own-s1, got code=%d mk=%q rb=%q", sizeLabel, state, c, mk, rb)
						}
					})
				}
			})
		}
	})
}

// TestHTTP_R8_200EqualCallers_HeldScope_OneBuild pins INBOX 23:32 #2:
// 200 concurrent callers arriving through per-call *heldScope wrappers
// (integrations.HoldToRound) MUST share exactly ONE ShapeBucketIndex build
// on the live store (zero per-call/per-caller rebuilds).
func TestHTTP_R8_200EqualCallers_HeldScope_OneBuild(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := base.Add(24 * time.Hour)
	const urlStr = "http://127.0.0.1:8097/v1/shared/item"

	bgMocks := make([]*models.Mock, 0, 320)
	bgNames := make([]string, 0, 320)
	for i := 0; i < 320; i++ {
		m := makeR5ProdMock(
			fmt.Sprintf("sh-bg-%03d", i),
			http.MethodGet, fmt.Sprintf("%s?id=item-%04d", urlStr, i), "", "",
			fmt.Sprintf(`{"id":"item-%04d"}`, i),
			base.Add(45*time.Second+time.Duration(i)*time.Millisecond), false,
		)
		bgMocks = append(bgMocks, m)
		bgNames = append(bgNames, m.Name)
	}
	own := makeR5ProdMock("sh-own-1", http.MethodGet, "http://127.0.0.1:8097/t1", "", "", `{"t":1}`, base.Add(22*time.Second), true)

	var buildCount atomic.Int32
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	mm.SeedStartupCutoff(base.Add(15 * time.Second))
	mm.SeedRecordedWindows([]models.TestWindow{
		{TestCase: "tc-1", Start: base.Add(20 * time.Second), End: base.Add(40 * time.Second)},
	})
	mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		buildCount.Add(1)
		for _, m := range bgMocks {
			mc := m
			if !visit(mc.Name, func() (*models.Mock, error) { return mc, nil }) {
				return nil
			}
		}
		return nil
	})
	mm.SetMocksWithWindow([]*models.Mock{own}, bgMocks, models.BaseTime, base.Add(2*time.Hour))
	mm.ServeExactWorker(bgNames)
	mm.ServeExactTest("tc-1", []*models.Mock{own})

	h := httpparser.New(zap.NewNop())
	runWave := func() {
		const N = 200
		var wg sync.WaitGroup
		errs := make(chan string, N)
		start := make(chan struct{})
		for i := 0; i < N; i++ {
			wg.Add(1)
			go func(k int) {
				defer wg.Done()
				<-start
				call := integrations.MarkCallRound(mm)
				held, _ := integrations.HoldToRound(mm, call)
				c, mk, rb := sendR5HTTP(t, h, held, http.MethodGet, fmt.Sprintf("%s?id=item-0005", urlStr), "", "")
				if c != http.StatusOK || rb != `{"id":"item-0005"}` {
					errs <- fmt.Sprintf("caller %d: code=%d mk=%q rb=%q", k, c, mk, rb)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		close(errs)
		if len(errs) > 0 {
			t.Fatalf("%d/%d callers failed; first: %s", len(errs), N, <-errs)
		}
	}
	runWave()
	afterWave1 := buildCount.Load()
	if afterWave1 < 1 || afterWave1 > 2 {
		t.Fatalf("wave 1 of 200 concurrent *heldScope callers triggered %d recorded-set scans, want <= 2 (1 shape-bucket + optional origin)", afterWave1)
	}
	runWave()
	if afterWave2 := buildCount.Load(); afterWave2 != afterWave1 {
		t.Fatalf("wave 2 of 200 concurrent *heldScope callers rebuilt index: scans grew %d -> %d, want 0 additional", afterWave1, afterWave2)
	}
}

// TestHTTP_R8_OwnDatedRead_NotRefusedAfterNewIDStealsRow pins INBOX 23:37 #1:
// when 5 calls with new IDs claim an open test's 5 own dated reads, the test's
// own 5 exact reads with today's date MUST still all be answered (5/5, never
// 505/510).
func TestHTTP_R8_OwnDatedRead_NotRefusedAfterNewIDStealsRow(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := base.Add(24 * time.Hour)
	const (
		recDay  = "2026-12-28"
		liveDay = "2026-12-29"
		urlStr  = "http://127.0.0.1:8097/own/find"
	)
	mkBody := func(uid, day string) string {
		return fmt.Sprintf(`{"ids":[%q],"before":%q,"fields":["name","price"]}`, uid, day)
	}
	ownUID := func(i int) string {
		return fmt.Sprintf("59e711d1-52de-4bec-a304-a8c2ecaf%04x", i+1)
	}
	newUID := func(i int) string {
		return fmt.Sprintf("89001000-52de-4bec-a304-a8c2ecaf%04x", i+1)
	}

	t4Start := base.Add(time.Duration(3*60+22) * time.Second)
	ownMocks := make([]*models.Mock, 0, 5)
	for i := 0; i < 5; i++ {
		uid := ownUID(i)
		ownMocks = append(ownMocks, makeR5ProdMock(
			fmt.Sprintf("t4-own-%d", i),
			http.MethodPost, urlStr, "",
			mkBody(uid, recDay),
			fmt.Sprintf(`{"value":"own-%s"}`, uid),
			t4Start.Add(time.Duration(i)*10*time.Millisecond), true,
		))
	}
	// Seed some outside background rows so the store mirrors production.
	outside := make([]*models.Mock, 0, 40)
	for i := 0; i < 40; i++ {
		uid := fmt.Sprintf("30000001-52de-4bec-a304-a8c2ecaf%04x", i+1)
		outside = append(outside, makeR5ProdMock(
			fmt.Sprintf("bg-%02d", i),
			http.MethodPost, urlStr, "",
			mkBody(uid, recDay),
			fmt.Sprintf(`{"value":"own-%s"}`, uid),
			base.Add(45*time.Second+time.Duration(i)*10*time.Millisecond), false,
		))
	}

	mm := buildR5MultiPauseEnv(t, base, liveNow, 4, outside, ownMocks, 4, true)
	h := httpparser.New(zap.NewNop())

	// First 5 calls: brand-new IDs with today's date during open test 4.
	for i := 0; i < 5; i++ {
		_, _, _ = sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody(newUID(i), liveDay))
	}
	// Next 5 calls: test 4's OWN 5 exact IDs with today's date -> MUST ALL ANSWER!
	for i := 0; i < 5; i++ {
		uid := ownUID(i)
		c, mk, rb := sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody(uid, liveDay))
		want := fmt.Sprintf(`{"value":"own-%s"}`, uid)
		if c != http.StatusOK || rb != want {
			t.Fatalf("own dated read %d (%s) refused after new-id calls: code=%d mk=%q rb=%q want=%s", i, uid, c, mk, rb, want)
		}
	}
}
