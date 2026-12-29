package http_test

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

// TestHTTP_R8_OpenTest_MarkedOutsideAfterOwn_200c verifies that while a test
// is open and 200 concurrent callers arrive with never-recorded IDs alongside
// a noise-marked outside recording:
//   - the open test's 5 own unspent recordings are answered FIRST (once each,
//     0 duplicates),
//   - once the open test's own recordings are spent, the remaining 195 callers
//     all receive the noise-marked outside recording without consuming it
//     (0 refusals, 0 unmarked outside leaks), for reads/lookups AND writes with
//     a bare receipt,
//   - without a noise mark, callers 6..200 are refused 502 (unmarked control).
func TestHTTP_R8_OpenTest_MarkedOutsideAfterOwn_200c(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := base.Add(24 * time.Hour)
	const (
		recDay  = "2026-12-28"
		liveDay = "2026-12-29"
		numOwn  = 5
		numCall = 200
	)
	mkUID := func(prefix string, i int) string {
		return fmt.Sprintf("%s-4444-4444-8444-%012x", prefix, i)
	}

	assertOpenBurst := func(t *testing.T, label string,
		send func(cid int) (int, string, string),
		wantMarked int, wantRefused int,
	) {
		t.Helper()
		var wg sync.WaitGroup
		var mu sync.Mutex
		ownCounts := make(map[string]int, numOwn)
		var markedCnt, refCnt, leakCnt, otherCnt atomic.Int32
		firstBad := make(chan string, 1)
		noteBad := func(msg string) {
			select {
			case firstBad <- msg:
			default:
			}
		}

		start := make(chan struct{})
		t0 := time.Now()
		for i := 0; i < numCall; i++ {
			wg.Add(1)
			go func(cid int) {
				defer wg.Done()
				<-start
				code, mk, rb := send(cid)
				if code == http.StatusBadGateway {
					refCnt.Add(1)
					return
				}
				if code != http.StatusOK {
					otherCnt.Add(1)
					noteBad(fmt.Sprintf("cid=%d code=%d mk=%q rb=%q", cid, code, mk, rb))
					return
				}
				switch {
				case strings.HasPrefix(rb, `{"value":"own-`):
					mu.Lock()
					ownCounts[rb]++
					mu.Unlock()
				case rb == `{"value":"marked-startup"}` || rb == `{"value":"marked-p3"}` || rb == `{"ok":true}`:
					if strings.HasPrefix(mk, "own-") {
						mu.Lock()
						ownCounts[mk]++
						mu.Unlock()
					} else if strings.HasPrefix(mk, "marked-") {
						markedCnt.Add(1)
					} else {
						leakCnt.Add(1)
						noteBad(fmt.Sprintf("cid=%d LEAKED unmarked mock mk=%q rb=%q", cid, mk, rb))
					}
				default:
					leakCnt.Add(1)
					noteBad(fmt.Sprintf("cid=%d UNEXPECTED mk=%q rb=%q", cid, mk, rb))
				}
			}(i)
		}
		close(start)
		wg.Wait()
		wall := time.Since(t0)

		totalOwn := 0
		dupOwn := 0
		for k, cnt := range ownCounts {
			totalOwn += cnt
			if cnt > 1 {
				dupOwn += cnt - 1
				noteBad(fmt.Sprintf("DUPLICATE own %s served %dx", k, cnt))
			}
		}
		if totalOwn != numOwn || len(ownCounts) != numOwn || dupOwn > 0 ||
			int(markedCnt.Load()) != wantMarked || int(refCnt.Load()) != wantRefused ||
			leakCnt.Load() > 0 || otherCnt.Load() > 0 {
			detail := ""
			select {
			case detail = <-firstBad:
			default:
			}
			t.Fatalf("[%s] want own=%d (distinct=%d dup=0) marked=%d ref=%d leak=0; got own=%d (distinct=%d dup=%d) marked=%d ref=%d leak=%d other=%d wall=%v detail=%s",
				label, numOwn, numOwn, wantMarked, wantRefused,
				totalOwn, len(ownCounts), dupOwn, markedCnt.Load(), refCnt.Load(), leakCnt.Load(), otherCnt.Load(), wall, detail)
		}
		if !httpTestRaceOn && wall > 3*time.Second {
			t.Fatalf("[%s] too slow: wall=%v > 3s", label, wall)
		}
		t.Logf("[%s] PASS: own=%d marked=%d ref=%d wall=%v", label, len(ownCounts), markedCnt.Load(), refCnt.Load(), wall)
	}

	// 1. Array dated-list lookup POST (body.ids[] marked on startup + pause 3,
	//    300 unmarked outside mocks, 5 open-test own mocks).
	t.Run("array_dated_list_body_ids_marked", func(t *testing.T) {
		const urlStr = "http://127.0.0.1:8097/own/find"
		mkBody := func(uid, day string) string {
			return fmt.Sprintf(`{"ids":[%q],"before":%q,"tag":"orders"}`, uid, day)
		}
		outside := make([]*models.Mock, 0, 302)
		mStart := makeR5ProdMock("marked-startup", http.MethodPost, urlStr, "",
			mkBody(mkUID("19000001", 1), recDay), `{"value":"marked-startup"}`,
			base.Add(5*time.Second), false)
		mStart.Spec.ReqBodyNoise = map[string][]string{"body.ids[]": nil}
		outside = append(outside, mStart)

		for p := 1; p <= 5; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			for j := 0; j < 60; j++ {
				seq := (p-1)*60 + j + 1
				outside = append(outside, makeR5ProdMock(
					fmt.Sprintf("out-p%d-%03d", p, j), http.MethodPost, urlStr, "",
					mkBody(mkUID("30000001", seq), recDay), fmt.Sprintf(`{"value":"out-%d"}`, seq),
					pStart.Add(time.Duration(j)*2*time.Millisecond), false,
				))
			}
		}
		mP3 := makeR5ProdMock("marked-p3", http.MethodPost, urlStr, "",
			mkBody(mkUID("30003336", 1), recDay), `{"value":"marked-p3"}`,
			base.Add(time.Duration(2*60+46)*time.Second), false)
		mP3.Spec.ReqBodyNoise = map[string][]string{"body.ids[]": nil}
		outside = append(outside, mP3)

		t4Start := base.Add(time.Duration(3*60+22) * time.Second)
		own := make([]*models.Mock, 0, numOwn)
		for j := 0; j < numOwn; j++ {
			own = append(own, makeR5ProdMock(
				fmt.Sprintf("own-%d", j), http.MethodPost, urlStr, "",
				mkBody(mkUID("50000001", j+1), recDay), fmt.Sprintf(`{"value":"own-%d"}`, j),
				t4Start.Add(time.Duration(j)*2*time.Millisecond), true,
			))
		}
		mm := buildR5MultiPauseEnv(t, base, liveNow, 5, outside, own, 4, true)
		h := httpparser.New(zap.NewNop())
		assertOpenBurst(t, "array_dated_list_body_ids_marked", func(cid int) (int, string, string) {
			return sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody(mkUID("89000001", cid+1), liveDay))
		}, numCall-numOwn, 0)
	})

	// 2. Plannable GET read (url.query.id marked on startup, 300 outside, 5 own).
	t.Run("plannable_get_query_marked", func(t *testing.T) {
		mkURL := func(uid, day string) string {
			return fmt.Sprintf("http://127.0.0.1:8097/own/item?id=%s&day=%s", uid, day)
		}
		outside := make([]*models.Mock, 0, 301)
		mStart := makeR5ProdMock("marked-startup", http.MethodGet, mkURL(mkUID("19000002", 1), recDay), "", "",
			`{"value":"marked-startup"}`, base.Add(5*time.Second), false)
		mStart.Spec.ReqBodyNoise = map[string][]string{"url.query.id": nil}
		outside = append(outside, mStart)

		for p := 1; p <= 5; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			for j := 0; j < 60; j++ {
				seq := (p-1)*60 + j + 1
				outside = append(outside, makeR5ProdMock(
					fmt.Sprintf("get-out-p%d-%03d", p, j), http.MethodGet,
					mkURL(mkUID("30000002", seq), recDay), "", "", fmt.Sprintf(`{"value":"out-%d"}`, seq),
					pStart.Add(time.Duration(j)*2*time.Millisecond), false,
				))
			}
		}
		t4Start := base.Add(time.Duration(3*60+22) * time.Second)
		own := make([]*models.Mock, 0, numOwn)
		for j := 0; j < numOwn; j++ {
			own = append(own, makeR5ProdMock(
				fmt.Sprintf("own-%d", j), http.MethodGet,
				mkURL(mkUID("50000002", j+1), recDay), "", "", fmt.Sprintf(`{"value":"own-%d"}`, j),
				t4Start.Add(time.Duration(j)*2*time.Millisecond), true,
			))
		}
		mm := buildR5MultiPauseEnv(t, base, liveNow, 5, outside, own, 4, true)
		h := httpparser.New(zap.NewNop())
		assertOpenBurst(t, "plannable_get_query_marked", func(cid int) (int, string, string) {
			return sendR5HTTP(t, h, mm, http.MethodGet, mkURL(mkUID("89000002", cid+1), liveDay), "", "")
		}, numCall-numOwn, 0)
	})

	// 3. Plannable POST bare-receipt write ({"ok":true}, body.id marked on startup,
	//    300 outside, 5 own).
	t.Run("plannable_post_bare_receipt_marked", func(t *testing.T) {
		const urlStr = "http://127.0.0.1:8097/v1/events"
		mkBody := func(uid, day string) string {
			return fmt.Sprintf(`{"id":%q,"day":%q,"kind":"ping"}`, uid, day)
		}
		outside := make([]*models.Mock, 0, 301)
		mStart := makeR5ProdMock("marked-startup", http.MethodPost, urlStr, "",
			mkBody(mkUID("19000003", 1), recDay), `{"ok":true}`,
			base.Add(5*time.Second), false)
		mStart.Spec.ReqBodyNoise = map[string][]string{"body.id": nil}
		outside = append(outside, mStart)

		for p := 1; p <= 5; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			for j := 0; j < 60; j++ {
				seq := (p-1)*60 + j + 1
				outside = append(outside, makeR5ProdMock(
					fmt.Sprintf("wr-out-p%d-%03d", p, j), http.MethodPost, urlStr, "",
					mkBody(mkUID("30000003", seq), recDay), `{"ok":true}`,
					pStart.Add(time.Duration(j)*2*time.Millisecond), false,
				))
			}
		}
		t4Start := base.Add(time.Duration(3*60+22) * time.Second)
		own := make([]*models.Mock, 0, numOwn)
		for j := 0; j < numOwn; j++ {
			own = append(own, makeR5ProdMock(
				fmt.Sprintf("own-%d", j), http.MethodPost, urlStr, "",
				mkBody(mkUID("50000003", j+1), recDay), `{"ok":true}`,
				t4Start.Add(time.Duration(j)*2*time.Millisecond), true,
			))
		}
		mm := buildR5MultiPauseEnv(t, base, liveNow, 5, outside, own, 4, true)
		h := httpparser.New(zap.NewNop())
		assertOpenBurst(t, "plannable_post_bare_receipt_marked", func(cid int) (int, string, string) {
			return sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody(mkUID("89000003", cid+1), liveDay))
		}, numCall-numOwn, 0)
	})

	// 4. Small non-bucket (<=256 outside) POST lookup with 1 marked startup row.
	t.Run("small_non_bucket_post_marked", func(t *testing.T) {
		const urlStr = "http://127.0.0.1:8097/own/find"
		mkBody := func(uid, day string) string {
			return fmt.Sprintf(`{"ids":[%q],"before":%q,"tag":"small"}`, uid, day)
		}
		outside := make([]*models.Mock, 0, 11)
		mStart := makeR5ProdMock("marked-startup", http.MethodPost, urlStr, "",
			mkBody(mkUID("19000004", 1), recDay), `{"value":"marked-startup"}`,
			base.Add(5*time.Second), false)
		mStart.Spec.ReqBodyNoise = map[string][]string{"body.ids[]": nil}
		outside = append(outside, mStart)
		for j := 0; j < 10; j++ {
			outside = append(outside, makeR5ProdMock(
				fmt.Sprintf("sm-out-%02d", j), http.MethodPost, urlStr, "",
				mkBody(mkUID("30000004", j+1), recDay), fmt.Sprintf(`{"value":"out-%d"}`, j),
				base.Add(45*time.Second+time.Duration(j)*2*time.Millisecond), false,
			))
		}
		t4Start := base.Add(time.Duration(3*60+22) * time.Second)
		own := make([]*models.Mock, 0, numOwn)
		for j := 0; j < numOwn; j++ {
			own = append(own, makeR5ProdMock(
				fmt.Sprintf("own-%d", j), http.MethodPost, urlStr, "",
				mkBody(mkUID("50000004", j+1), recDay), fmt.Sprintf(`{"value":"own-%d"}`, j),
				t4Start.Add(time.Duration(j)*2*time.Millisecond), true,
			))
		}
		mm := buildR5MultiPauseEnv(t, base, liveNow, 5, outside, own, 4, true)
		h := httpparser.New(zap.NewNop())
		assertOpenBurst(t, "small_non_bucket_post_marked", func(cid int) (int, string, string) {
			return sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody(mkUID("89000004", cid+1), liveDay))
		}, numCall-numOwn, 0)
	})

	// 5. Unmarked control: 0 marked rows -> 5 distinct own + 195 REFUSED.
	t.Run("unmarked_control_refuses_195", func(t *testing.T) {
		const urlStr = "http://127.0.0.1:8097/own/find"
		mkBody := func(uid, day string) string {
			return fmt.Sprintf(`{"ids":[%q],"before":%q,"tag":"unmarked"}`, uid, day)
		}
		outside := make([]*models.Mock, 0, 300)
		for p := 1; p <= 5; p++ {
			pStart := base.Add(time.Duration((p-1)*60+45) * time.Second)
			for j := 0; j < 60; j++ {
				seq := (p-1)*60 + j + 1
				outside = append(outside, makeR5ProdMock(
					fmt.Sprintf("unm-p%d-%03d", p, j), http.MethodPost, urlStr, "",
					mkBody(mkUID("30000005", seq), recDay), fmt.Sprintf(`{"value":"out-%d"}`, seq),
					pStart.Add(time.Duration(j)*2*time.Millisecond), false,
				))
			}
		}
		t4Start := base.Add(time.Duration(3*60+22) * time.Second)
		own := make([]*models.Mock, 0, numOwn)
		for j := 0; j < numOwn; j++ {
			own = append(own, makeR5ProdMock(
				fmt.Sprintf("own-%d", j), http.MethodPost, urlStr, "",
				mkBody(mkUID("50000005", j+1), recDay), fmt.Sprintf(`{"value":"own-%d"}`, j),
				t4Start.Add(time.Duration(j)*2*time.Millisecond), true,
			))
		}
		mm := buildR5MultiPauseEnv(t, base, liveNow, 5, outside, own, 4, true)
		h := httpparser.New(zap.NewNop())
		assertOpenBurst(t, "unmarked_control_refuses_195", func(cid int) (int, string, string) {
			return sendR5HTTP(t, h, mm, http.MethodPost, urlStr, "", mkBody(mkUID("89000005", cid+1), liveDay))
		}, 0, numCall-numOwn)
	})
}
