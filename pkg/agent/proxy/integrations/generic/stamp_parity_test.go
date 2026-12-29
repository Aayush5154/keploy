package generic

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"math/rand"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// makeV4UUID produces deterministic, high-entropy RFC 4122 v4 UUIDs.
func makeV4UUID(salt uint64, idx int) string {
	mix := func(x uint64) uint64 {
		x += 0x9e3779b97f4a7c15
		x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
		x = (x ^ (x >> 27)) * 0x94d049bb133111eb
		return x ^ (x >> 31)
	}
	hi := mix(salt ^ uint64(idx+1)*0x517cb1b727220a95)
	lo := mix(hi ^ 0x6c62272e07bb0142 ^ uint64(idx+1))
	// Set version 4 and RFC 4122 variant bits.
	hi = (hi &^ 0x000000000000f000) | 0x0000000000004000
	lo = (lo &^ 0xc000000000000000) | 0x8000000000000000
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uint32(hi>>32),
		uint16((hi>>16)&0xffff),
		uint16(hi&0xffff),
		uint16(lo>>48),
		lo&0x0000ffffffffffff,
	)
}

// stampParityLiveMockDB wraps sharedWriteScanKeptMockDB so consumed own
// recordings are removed from GetFilteredMocks / GetSessionMocks (matching
// exact serving) while reporting the active open test window accurately.
type stampParityLiveMockDB struct {
	*sharedWriteScanKeptMockDB
	winStart time.Time
	winEnd   time.Time
}

func newStampParityLiveMockDB(
	filtered []*models.Mock,
	unfiltered []*models.Mock,
	bgNames map[string]bool,
	sched *models.WindowSchedule,
	curPause int,
	outside bool,
	liveNow time.Time,
	winStart, winEnd time.Time,
) *stampParityLiveMockDB {
	base := newSharedWriteScanKeptMockDB(filtered, unfiltered, bgNames, sched, curPause, outside)
	base.now = liveNow
	all := make([]*models.Mock, 0, len(filtered)+len(unfiltered))
	all = append(all, filtered...)
	all = append(all, unfiltered...)
	base.setRecordedSet(all)
	if outside {
		winStart = time.Time{}
		winEnd = time.Time{}
	}
	return &stampParityLiveMockDB{
		sharedWriteScanKeptMockDB: base,
		winStart:                  winStart,
		winEnd:                    winEnd,
	}
}

func (db *stampParityLiveMockDB) CurrentTestWindow() (time.Time, time.Time) {
	return db.winStart, db.winEnd
}

func (db *stampParityLiveMockDB) OwnedByOpenTest(m *models.Mock) bool {
	if m == nil || db.outsideView {
		return false
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.bgNames[m.Name] {
		return false
	}
	if !db.winStart.IsZero() && !db.winEnd.IsZero() {
		ts := m.Spec.ReqTimestampMock
		return !ts.Before(db.winStart) && !ts.After(db.winEnd)
	}
	return true
}

func (db *stampParityLiveMockDB) GetFilteredMocks() ([]*models.Mock, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*models.Mock, 0, len(db.filtered))
	for _, m := range db.filtered {
		if m != nil && !db.usedNames[m.Name] {
			out = append(out, m)
		}
	}
	return out, nil
}

func (db *stampParityLiveMockDB) GetFilteredMocksInWindow() ([]*models.Mock, error) {
	return db.GetFilteredMocks()
}

func (db *stampParityLiveMockDB) GetPerTestMocksInWindow() ([]*models.Mock, error) {
	return db.GetFilteredMocks()
}

func (db *stampParityLiveMockDB) GetUnFilteredMocks() ([]*models.Mock, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*models.Mock, 0, len(db.unfiltered))
	for _, m := range db.unfiltered {
		if m != nil && (db.bgNames[m.Name] || !db.usedNames[m.Name]) {
			out = append(out, m)
		}
	}
	return out, nil
}

func (db *stampParityLiveMockDB) GetSessionMocks() ([]*models.Mock, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*models.Mock, 0, len(db.filtered)+len(db.unfiltered))
	for _, m := range db.filtered {
		if m != nil && !db.usedNames[m.Name] {
			out = append(out, m)
		}
	}
	for _, m := range db.unfiltered {
		if m != nil && (db.bgNames[m.Name] || !db.usedNames[m.Name]) {
			out = append(out, m)
		}
	}
	return out, nil
}

func buildTDSAccountQueryPacket(reqUUID, acctUUID, dayStr string) []byte {
	sql := fmt.Sprintf(
		`SELECT a.balance FROM accounts a WHERE a.req_id = '%s' AND a.account_id = '%s' AND a.updated_day = '%s'`,
		reqUUID, acctUUID, dayStr,
	)
	return mk0937TDSBatch(sql)
}

func buildTDSWriteEventPacket(reqUUID, custID, dayStr string) []byte {
	sql := fmt.Sprintf(
		`INSERT INTO event_log(req_id, customer_id, day) VALUES ('%s', '%s', '%s')`,
		reqUUID, custID, dayStr,
	)
	return mk0937TDSBatch(sql)
}

func decodeStampParityPayload(isTDS bool, resp []models.Payload) []byte {
	if len(resp) == 0 || len(resp[0].Message) == 0 {
		return nil
	}
	data := resp[0].Message[0].Data
	if isTDS {
		if raw, err := base64.StdEncoding.DecodeString(data); err == nil {
			return raw
		}
	}
	return []byte(data)
}

// TestGenericAndTDS_StampParity_ReadsAndWrites proves that a recording pool
// stamped with a bare PII metadata stamp or an answer-only PII mask behaves
// identically to an unstamped pool across Generic text/JSON and SQL Server TDS
// reads and writes in both gap and open states for 1 caller and 200 concurrent
// callers: same verdicts and response payloads, never-recorded customers always
// refused, and the BodyKeyIndex fast path stays active without falling back.
func TestGenericAndTDS_StampParity_ReadsAndWrites(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recTS := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	winStart := recTS.Add(40 * time.Second)
	winEnd := recTS.Add(50 * time.Second)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: recTS.Add(10 * time.Second), End: recTS.Add(20 * time.Second)},
		{TestCase: "test-2", Start: winStart, End: winEnd},
		{TestCase: "test-3", Start: recTS.Add(70 * time.Second), End: recTS.Add(80 * time.Second)},
	})

	type stampMode int
	const (
		modeUnstamped stampMode = iota
		modeBareStamp
		modeAnswerOnlyMask
		modeSecretRedacted
	)
	modeNames := []string{"unstamped", "bare_stamp", "answer_only_mask", "secret_redacted"}

	const (
		distinctCustCount    = 280
		repeatCustCount      = 30
		writeRecCount        = 50
		distinctWriteCount   = 10
		ownRecCount          = 5
		recordedRepeatID     = "1500001"
		neverRecordedID      = "3000001"
		neverRecordedWriteID = "3000999"
	)

	applyStamp := func(m *models.Mock, mode stampMode, fakeEmail string) {
		if m.Spec.Metadata == nil {
			m.Spec.Metadata = map[string]string{}
		}
		switch mode {
		case modeUnstamped:
			m.Noise = nil
		case modeBareStamp:
			m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
			m.Noise = nil
		case modeAnswerOnlyMask:
			m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
			m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: generic.email"
			m.Spec.Metadata[mocknoise.PIINoiseMetadataKey] = "1"
			m.Noise = []string{"^" + regexp.QuoteMeta(fakeEmail) + "$"}
		case modeSecretRedacted:
			m.Spec.Metadata[mocknoise.RedactionMetadataKey] = "v1"
			m.Noise = []string{"^" + regexp.QuoteMeta(fakeEmail) + "$"}
		}
	}

	buildCustReadReq := func(isTDS bool, reqUID, custID, day string) []byte {
		if isTDS {
			return buildTDSCustQueryPacket(reqUID, custID, day)
		}
		return []byte(fmt.Sprintf(
			`READ own {"request_id":"%s","filters":[{"field":"customer_id","value":"%s"},{"field":"status","value":"open"}],"day":"%s"}`+"\n",
			reqUID, custID, day,
		))
	}

	buildWriteReq := func(isTDS bool, reqUID, custID, day string) []byte {
		if isTDS {
			return buildTDSWriteEventPacket(reqUID, custID, day)
		}
		return []byte(fmt.Sprintf(
			`WRITE event {"request_id":"%s","customer_id":"%s","day":"%s"}`+"\n",
			reqUID, custID, day,
		))
	}

	buildOwnReq := func(isTDS bool, reqUID, acctUID, day string) []byte {
		if isTDS {
			return buildTDSAccountQueryPacket(reqUID, acctUID, day)
		}
		return []byte(fmt.Sprintf(
			`READ account {"request_id":"%s","account_id":"%s","day":"%s"}`+"\n",
			reqUID, acctUID, day,
		))
	}

	buildMock := func(isTDS bool, name string, req []byte, ansText string, ts time.Time, isFiltered bool) *models.Mock {
		if isTDS {
			return makeTDSBodyKeyMock(name, req, buildTDSRowResp(ansText), ts, isFiltered)
		}
		return makePlainLineGenericMock(name, string(req), ansText+"\n", ts, isFiltered)
	}

	buildDB := func(isTDS bool, outside bool, mode stampMode) *stampParityLiveMockDB {
		bg := make([]*models.Mock, 0, distinctCustCount+repeatCustCount+writeRecCount+distinctWriteCount)
		bgNames := make(map[string]bool, distinctCustCount+repeatCustCount+writeRecCount+distinctWriteCount)

		// 1. 30 repeats of recorded customer 1500001 across earlier (pause 1)
		// and future (pause 3) pauses. All repeats share the same response body
		// so concurrent callers hitting customer 1500001 get deterministic output.
		repeatEmail := "fake-ans-1500@example.test"
		repeatAns := fmt.Sprintf("own-%s email=%s", recordedRepeatID, repeatEmail)
		for i := 0; i < repeatCustCount; i++ {
			nm := fmt.Sprintf("sp-rep-%02d", i)
			reqUID := makeV4UUID(0xa101, i)
			ts := recTS.Add(21*time.Second + time.Duration(i)*time.Millisecond)
			if i >= repeatCustCount/2 {
				ts = recTS.Add(81*time.Second + time.Duration(i)*time.Millisecond)
			}
			req := buildCustReadReq(isTDS, reqUID, recordedRepeatID, "2026-12-28")
			m := buildMock(isTDS, nm, req, repeatAns, ts, false)
			applyStamp(m, mode, repeatEmail)
			bg = append(bg, m)
			bgNames[nm] = true
		}

		// 2. 280 distinct customers across earlier (pause 1) and future (pause 3) pauses.
		for i := 0; i < distinctCustCount; i++ {
			nm := fmt.Sprintf("sp-cust-%04d", i)
			reqUID := makeV4UUID(0xa201, i)
			custID := fmt.Sprintf("%d", 2000001+i)
			fakeEmail := fmt.Sprintf("fake-ans-%04d@example.test", i)
			ans := fmt.Sprintf("cust-ans-%04d email=%s", i, fakeEmail)
			ts := recTS.Add(22*time.Second + time.Duration(i)*time.Millisecond)
			if i >= distinctCustCount/2 {
				ts = recTS.Add(82*time.Second + time.Duration(i)*time.Millisecond)
			}
			req := buildCustReadReq(isTDS, reqUID, custID, "2026-12-28")
			m := buildMock(isTDS, nm, req, ans, ts, false)
			applyStamp(m, mode, fakeEmail)
			bg = append(bg, m)
			bgNames[nm] = true
		}

		// 3. 50 background writes for recorded customer 1500001 plus 10 distinct
		// customer writes in pause 1 (enough for 200 concurrent callers without
		// nondeterministic write exhaustion).
		writeEmail := "fake-ans-9001@example.test"
		writeAns := fmt.Sprintf("write-ok-%s email=%s", recordedRepeatID, writeEmail)
		for i := 0; i < writeRecCount; i++ {
			nm := fmt.Sprintf("sp-write-%02d", i)
			reqUID := makeV4UUID(0xa301, i)
			ts := recTS.Add(26*time.Second + time.Duration(i)*time.Millisecond)
			req := buildWriteReq(isTDS, reqUID, recordedRepeatID, "2026-12-28")
			m := buildMock(isTDS, nm, req, writeAns, ts, false)
			applyStamp(m, mode, writeEmail)
			bg = append(bg, m)
			bgNames[nm] = true
		}
		for i := 0; i < distinctWriteCount; i++ {
			nm := fmt.Sprintf("sp-write-dist-%02d", i)
			reqUID := makeV4UUID(0xa351, i)
			custID := fmt.Sprintf("%d", 2000001+i)
			fakeEmail := fmt.Sprintf("fake-ans-91%02d@example.test", i)
			ans := fmt.Sprintf("write-ok-%s email=%s", custID, fakeEmail)
			ts := recTS.Add(27*time.Second + time.Duration(i)*time.Millisecond)
			req := buildWriteReq(isTDS, reqUID, custID, "2026-12-28")
			m := buildMock(isTDS, nm, req, ans, ts, false)
			applyStamp(m, mode, fakeEmail)
			bg = append(bg, m)
			bgNames[nm] = true
		}

		// 4. 5 open-test own recordings with distinct RFC 4122 v4 account IDs.
		var own []*models.Mock
		if !outside {
			own = make([]*models.Mock, 0, ownRecCount)
			for i := 0; i < ownRecCount; i++ {
				nm := fmt.Sprintf("sp-own-%02d", i)
				reqUID := makeV4UUID(0xa401, i)
				acctUID := makeV4UUID(0xa402, i)
				fakeEmail := fmt.Sprintf("fake-ans-95%02d@example.test", i)
				ans := fmt.Sprintf("open-own-%02d email=%s", i, fakeEmail)
				ts := winStart.Add(2*time.Second + time.Duration(i)*time.Millisecond)
				req := buildOwnReq(isTDS, reqUID, acctUID, "2026-12-28")
				m := buildMock(isTDS, nm, req, ans, ts, true)
				applyStamp(m, mode, fakeEmail)
				own = append(own, m)
			}
		}

		return newStampParityLiveMockDB(own, bg, bgNames, sched, 1, outside, liveNow, winStart, winEnd)
	}

	type callSpec struct {
		kind string
		req  []byte
	}
	type callOutcome struct {
		ok   bool
		resp []byte
	}

	buildCallMix := func(isTDS bool, outside bool, count int, seed int64) []callSpec {
		rng := rand.New(rand.NewSource(seed))
		calls := make([]callSpec, 0, count)
		ownIssued := 0
		recWriteIssued := 0
		for i := 0; i < count; i++ {
			reqUID := makeV4UUID(uint64(seed)^0xb100, i)
			var bucket int
			if i < 6 {
				bucket = i
			} else {
				bucket = rng.Intn(6)
			}
			// Keep open-test own calls bounded so all 5 own recordings plus 1
			// exhaustion call are exercised cleanly, and keep rec_write bounded
			// below writeRecCount so concurrent callers never race on exhaustion.
			if bucket == 5 && (outside || ownIssued >= ownRecCount+1) {
				bucket = i % 5
			}
			if bucket == 3 && recWriteIssued >= writeRecCount-5 {
				bucket = i % 3
			}
			switch bucket {
			case 0: // recorded earlier-pause customer (mix of 1500001 and distinct 0..139)
				custID := recordedRepeatID
				if i%2 == 1 {
					idx := rng.Intn(distinctCustCount / 2)
					custID = fmt.Sprintf("%d", 2000001+idx)
				}
				calls = append(calls, callSpec{
					kind: "rec_earlier",
					req:  buildCustReadReq(isTDS, reqUID, custID, "2026-12-29"),
				})
			case 1: // recorded future-pause customer (distinct 140..279)
				idx := distinctCustCount/2 + rng.Intn(distinctCustCount/2)
				custID := fmt.Sprintf("%d", 2000001+idx)
				calls = append(calls, callSpec{
					kind: "rec_future",
					req:  buildCustReadReq(isTDS, reqUID, custID, "2026-12-29"),
				})
			case 2: // never-recorded customer 3000001
				calls = append(calls, callSpec{
					kind: "never_rec_cust",
					req:  buildCustReadReq(isTDS, reqUID, neverRecordedID, "2026-12-29"),
				})
			case 3: // recorded write (customer 1500001)
				recWriteIssued++
				calls = append(calls, callSpec{
					kind: "rec_write",
					req:  buildWriteReq(isTDS, reqUID, recordedRepeatID, "2026-12-29"),
				})
			case 4: // never-recorded write (customer 3000999)
				calls = append(calls, callSpec{
					kind: "never_rec_write",
					req:  buildWriteReq(isTDS, reqUID, neverRecordedWriteID, "2026-12-29"),
				})
			default: // open-test own call with brand-new RFC 4122 v4 UUID
				ownIssued++
				acctUID := makeV4UUID(uint64(seed)^0xb200, ownIssued)
				calls = append(calls, callSpec{
					kind: "own_open",
					req:  buildOwnReq(isTDS, reqUID, acctUID, "2026-12-29"),
				})
			}
		}
		return calls
	}

	runMode := func(
		t *testing.T,
		isTDS bool,
		outside bool,
		mode stampMode,
		calls []callSpec,
		concurrent bool,
	) ([]callOutcome, GenericBodyKeyStatsSnapshot) {
		t.Helper()
		db := buildDB(isTDS, outside, mode)
		ResetGenericBodyKeyStats()
		before := GetGenericBodyKeyStatsSnapshot()

		out := make([]callOutcome, len(calls))
		if !concurrent {
			for i, c := range calls {
				ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{c.req}, db)
				if err != nil {
					t.Fatalf("%s step %d (%s): unexpected err=%v", modeNames[mode], i, c.kind, err)
				}
				out[i] = callOutcome{ok: ok, resp: decodeStampParityPayload(isTDS, resp)}
			}
		} else {
			var wg sync.WaitGroup
			errCh := make(chan error, len(calls))
			start := make(chan struct{})
			for i, c := range calls {
				wg.Add(1)
				go func(idx int, cs callSpec) {
					defer wg.Done()
					<-start
					ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{cs.req}, db)
					if err != nil {
						errCh <- fmt.Errorf("%s caller %d (%s): unexpected err=%v", modeNames[mode], idx, cs.kind, err)
						return
					}
					out[idx] = callOutcome{ok: ok, resp: decodeStampParityPayload(isTDS, resp)}
				}(i, c)
			}
			close(start)
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatal(err)
			}
		}

		after := GetGenericBodyKeyStatsSnapshot()
		delta := GenericBodyKeyStatsSnapshot{
			Builds:            after.Builds - before.Builds,
			CacheHits:         after.CacheHits - before.CacheHits,
			SingleflightWaits: after.SingleflightWaits - before.SingleflightWaits,
			OverCapBuilds:     after.OverCapBuilds - before.OverCapBuilds,
			KeyHits:           after.KeyHits - before.KeyHits,
			KeyMisses:         after.KeyMisses - before.KeyMisses,
			FallbackCalls:     after.FallbackCalls - before.FallbackCalls,
			CandidateLoads:    after.CandidateLoads - before.CandidateLoads,
		}
		return out, delta
	}

	// Verify BodyKeyIndex quick path stays active (1..2 builds, 0 fallbacks,
	// 0 over-cap builds, KeyHits > 0) for every mode on a customer-read sweep.
	runBodyKeyQuickPathCheck := func(t *testing.T, isTDS bool, outside bool, mode stampMode) {
		t.Helper()
		db := buildDB(isTDS, outside, mode)
		ResetGenericBodyKeyStats()
		before := GetGenericBodyKeyStatsSnapshot()

		for i := 0; i < 40; i++ {
			custID := fmt.Sprintf("%d", 2000001+i)
			req := buildCustReadReq(isTDS, makeV4UUID(0xc101, i), custID, "2026-12-29")
			ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{req}, db)
			if err != nil || !ok {
				t.Fatalf("mode=%s read %d refused: ok=%v err=%v", modeNames[mode], i, ok, err)
			}
			got := string(decodeStampParityPayload(isTDS, resp))
			wantSub := fmt.Sprintf("cust-ans-%04d", i)
			if !strings.Contains(got, wantSub) {
				t.Fatalf("mode=%s read %d wrong payload %q (want substring %q)", modeNames[mode], i, got, wantSub)
			}
		}

		after := GetGenericBodyKeyStatsSnapshot()
		builds := after.Builds - before.Builds
		fallbacks := after.FallbackCalls - before.FallbackCalls
		overCap := after.OverCapBuilds - before.OverCapBuilds
		keyHits := after.KeyHits - before.KeyHits
		if builds < 1 || builds > 2 {
			t.Fatalf("mode=%s BodyKeyIndex builds=%d, want 1..2 (fallbacks=%d overCap=%d keyHits=%d)",
				modeNames[mode], builds, fallbacks, overCap, keyHits)
		}
		if fallbacks != 0 || overCap != 0 || keyHits == 0 {
			t.Fatalf("mode=%s BodyKeyIndex fell back: builds=%d fallbacks=%d overCap=%d keyHits=%d",
				modeNames[mode], builds, fallbacks, overCap, keyHits)
		}
	}

	for _, isTDS := range []bool{false, true} {
		proto := "generic"
		if isTDS {
			proto = "tds"
		}
		for _, outside := range []bool{true, false} {
			state := "open"
			if outside {
				state = "gap"
			}
			t.Run(fmt.Sprintf("%s_%s_bodykey_quick_path", proto, state), func(t *testing.T) {
				for _, mode := range []stampMode{modeUnstamped, modeBareStamp, modeAnswerOnlyMask, modeSecretRedacted} {
					t.Run(modeNames[mode], func(t *testing.T) {
						runBodyKeyQuickPathCheck(t, isTDS, outside, mode)
					})
				}
			})

			for _, callers := range []int{1, 200} {
				concurrent := callers > 1
				callCount := 36
				if concurrent {
					callCount = callers
				}
				subName := fmt.Sprintf("%s_%s_%d_callers", proto, state, callers)
				if callers == 1 {
					subName = fmt.Sprintf("%s_%s_1_caller", proto, state)
				}
				t.Run(subName, func(t *testing.T) {
					seed := int64(20261229)
					if isTDS {
						seed += 100
					}
					if outside {
						seed += 10
					}
					seed += int64(callers)
					calls := buildCallMix(isTDS, outside, callCount, seed)

					results := make([][]callOutcome, 4)
					stats := make([]GenericBodyKeyStatsSnapshot, 4)
					for _, mode := range []stampMode{modeUnstamped, modeBareStamp, modeAnswerOnlyMask, modeSecretRedacted} {
						results[mode], stats[mode] = runMode(t, isTDS, outside, mode, calls, concurrent)
					}

					// 1. Never-recorded customer 3000001 MUST be refused in all 4 modes.
					for _, mode := range []stampMode{modeUnstamped, modeBareStamp, modeAnswerOnlyMask, modeSecretRedacted} {
						for i, c := range calls {
							if c.kind != "never_rec_cust" {
								continue
							}
							if results[mode][i].ok {
								t.Errorf("%s mode=%s step %d (never_rec_cust %s): MUST be refused, got payload %q",
									subName, modeNames[mode], i, neverRecordedID, string(results[mode][i].resp))
								break
							}
						}
					}

					// 2. Identical verdicts and response payloads across all 4 modes.
					base := results[modeUnstamped]
					for _, mode := range []stampMode{modeBareStamp, modeAnswerOnlyMask, modeSecretRedacted} {
						got := results[mode]
						var baseOwn, gotOwn []string
						var baseRecW, gotRecW []string
						mismatchReported := false
						for i, c := range calls {
							if concurrent && c.kind == "own_open" {
								baseOwn = append(baseOwn, fmt.Sprintf("%v:%s", base[i].ok, string(base[i].resp)))
								gotOwn = append(gotOwn, fmt.Sprintf("%v:%s", got[i].ok, string(got[i].resp)))
								continue
							}
							if concurrent && c.kind == "rec_write" {
								baseRecW = append(baseRecW, fmt.Sprintf("%v:%s", base[i].ok, string(base[i].resp)))
								gotRecW = append(gotRecW, fmt.Sprintf("%v:%s", got[i].ok, string(got[i].resp)))
								continue
							}
							if !mismatchReported && (got[i].ok != base[i].ok || !bytes.Equal(got[i].resp, base[i].resp)) {
								t.Errorf("%s step %d (%s): mode=%s (ok=%v resp=%q) != unstamped (ok=%v resp=%q)",
									subName, i, c.kind, modeNames[mode], got[i].ok, string(got[i].resp), base[i].ok, string(base[i].resp))
								mismatchReported = true
							}
						}
						for _, pair := range []struct {
							label    string
							exp, act []string
						}{
							{"own_open", baseOwn, gotOwn},
							{"rec_write", baseRecW, gotRecW},
						} {
							if len(pair.exp) == 0 {
								continue
							}
							sort.Strings(pair.exp)
							sort.Strings(pair.act)
							for i := range pair.exp {
								if pair.act[i] != pair.exp[i] {
									t.Errorf("%s %s multiset mismatch: mode=%s %v != unstamped %v",
										subName, pair.label, modeNames[mode], pair.act, pair.exp)
									break
								}
							}
						}
					}

					// 3. BodyKeyIndex quick path stays active across all 4 modes.
					for _, mode := range []stampMode{modeUnstamped, modeBareStamp, modeAnswerOnlyMask, modeSecretRedacted} {
						st := stats[mode]
						if st.Builds < 1 || st.FallbackCalls != 0 || st.OverCapBuilds != 0 || st.KeyHits == 0 {
							t.Errorf("%s mode=%s BodyKeyIndex degraded: builds=%d fallbacks=%d overCap=%d keyHits=%d (unstamped builds=%d keyHits=%d)",
								subName, modeNames[mode], st.Builds, st.FallbackCalls, st.OverCapBuilds, st.KeyHits,
								stats[modeUnstamped].Builds, stats[modeUnstamped].KeyHits)
						}
					}
				})
			}
		}
	}
}

// TestGeneric_OpenTest_AppMadeDistinctAccountID_OwnServedThenRefused verifies
// that when a pool holds >256 background recordings whose account_id values are
// all-distinct RFC 4122 v4 UUIDs plus 5 unused open-test own recordings, an
// open test sending 6 brand-new v4 account_id UUIDs receives its 5 own
// recordings once each in order and has the 6th call refused, including across
// a Hibernate-style SELECT+INSERT save cycle.
func TestGeneric_OpenTest_AppMadeDistinctAccountID_OwnServedThenRefused(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recTS := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	winStart := recTS.Add(40 * time.Second)
	winEnd := recTS.Add(50 * time.Second)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: recTS.Add(10 * time.Second), End: recTS.Add(20 * time.Second)},
		{TestCase: "test-2", Start: winStart, End: winEnd},
		{TestCase: "test-3", Start: recTS.Add(70 * time.Second), End: recTS.Add(80 * time.Second)},
	})

	respText := func(resp []models.Payload) string {
		if len(resp) == 0 || len(resp[0].Message) == 0 {
			return ""
		}
		return strings.TrimSpace(resp[0].Message[0].Data)
	}

	const (
		bgCount  = 280
		ownCount = 5
	)

	for _, withDay := range []bool{true, false} {
		dayTag := "no_day"
		if withDay {
			dayTag = "with_day"
		}
		t.Run("read_distinct_v4_account_id_"+dayTag, func(t *testing.T) {
			mkReq := func(reqUID, acctUID, day string) string {
				if withDay {
					return fmt.Sprintf(`READ account {"request_id":"%s","account_id":"%s","day":"%s"}`+"\n", reqUID, acctUID, day)
				}
				return fmt.Sprintf(`READ account {"request_id":"%s","account_id":"%s"}`+"\n", reqUID, acctUID)
			}

			pool := make([]*models.Mock, 0, bgCount)
			bgNames := make(map[string]bool, bgCount)
			for i := 0; i < bgCount; i++ {
				nm := fmt.Sprintf("acct-bg-%s-%03d", dayTag, i)
				req := mkReq(makeV4UUID(0xd001, i), makeV4UUID(0xd002, i), "2026-12-28")
				ts := recTS.Add(22*time.Second + time.Duration(i)*time.Millisecond)
				pool = append(pool, makePlainLineGenericMock(nm, req, fmt.Sprintf("bg-acct-%03d\n", i), ts, false))
				bgNames[nm] = true
			}

			own := make([]*models.Mock, 0, ownCount)
			for i := 0; i < ownCount; i++ {
				nm := fmt.Sprintf("acct-own-%s-%02d", dayTag, i)
				req := mkReq(makeV4UUID(0xd003, i), makeV4UUID(0xd004, i), "2026-12-28")
				ts := winStart.Add(2*time.Second + time.Duration(i)*time.Millisecond)
				own = append(own, makePlainLineGenericMock(nm, req, fmt.Sprintf("own-acct-%02d\n", i), ts, true))
			}

			db := newStampParityLiveMockDB(own, pool, bgNames, sched, 1, false, liveNow, winStart, winEnd)

			seen := make(map[string]bool, ownCount)
			for i := 0; i < ownCount; i++ {
				live := mkReq(makeV4UUID(0xd091, i), makeV4UUID(0xd092, i), "2026-12-29")
				ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{[]byte(live)}, db)
				if err != nil || !ok {
					t.Fatalf("%s call %d/%d refused: ok=%v err=%v", dayTag, i+1, ownCount, ok, err)
				}
				got := respText(resp)
				want := fmt.Sprintf("own-acct-%02d", i)
				if got != want {
					t.Fatalf("%s call %d/%d got=%q want=%q", dayTag, i+1, ownCount, got, want)
				}
				if seen[got] {
					t.Fatalf("%s call %d/%d repeated own recording %q", dayTag, i+1, ownCount, got)
				}
				seen[got] = true
			}

			extra := mkReq(makeV4UUID(0xd099, 1), makeV4UUID(0xd09a, 1), "2026-12-29")
			ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{[]byte(extra)}, db)
			if err != nil {
				t.Fatalf("%s call 6 unexpected err=%v", dayTag, err)
			}
			if ok {
				t.Fatalf("%s call 6 MUST be refused after 5 own recordings spent, got=%q", dayTag, respText(resp))
			}
		})
	}

	t.Run("hibernate_select_then_insert_cycle", func(t *testing.T) {
		mkSel := func(reqUID, acctUID, day string) string {
			return fmt.Sprintf(`READ account {"request_id":"%s","account_id":"%s","day":"%s"}`+"\n", reqUID, acctUID, day)
		}
		mkIns := func(reqUID, acctUID, day string) string {
			return fmt.Sprintf(`WRITE account {"request_id":"%s","account_id":"%s","day":"%s"}`+"\n", reqUID, acctUID, day)
		}

		pool := make([]*models.Mock, 0, bgCount*2)
		bgNames := make(map[string]bool, bgCount*2)
		for i := 0; i < bgCount; i++ {
			acctUID := makeV4UUID(0xe002, i)
			ts := recTS.Add(22*time.Second + time.Duration(i*2)*time.Millisecond)
			selNm := fmt.Sprintf("hib-bg-sel-%03d", i)
			insNm := fmt.Sprintf("hib-bg-ins-%03d", i)
			pool = append(pool, makePlainLineGenericMock(selNm, mkSel(makeV4UUID(0xe001, i), acctUID, "2026-12-28"), fmt.Sprintf("bg-sel-%03d\n", i), ts, false))
			pool = append(pool, makePlainLineGenericMock(insNm, mkIns(makeV4UUID(0xe003, i), acctUID, "2026-12-28"), "bg-ins-ok\n", ts.Add(time.Millisecond), false))
			bgNames[selNm] = true
			bgNames[insNm] = true
		}

		own := make([]*models.Mock, 0, ownCount*2)
		for i := 0; i < ownCount; i++ {
			acctUID := makeV4UUID(0xe005, i)
			ts := winStart.Add(2*time.Second + time.Duration(i*2)*time.Millisecond)
			own = append(own, makePlainLineGenericMock(fmt.Sprintf("hib-own-sel-%02d", i), mkSel(makeV4UUID(0xe004, i), acctUID, "2026-12-28"), fmt.Sprintf("own-sel-%02d\n", i), ts, true))
			own = append(own, makePlainLineGenericMock(fmt.Sprintf("hib-own-ins-%02d", i), mkIns(makeV4UUID(0xe006, i), acctUID, "2026-12-28"), fmt.Sprintf("own-ins-%02d\n", i), ts.Add(time.Millisecond), true))
		}

		db := newStampParityLiveMockDB(own, pool, bgNames, sched, 1, false, liveNow, winStart, winEnd)

		for i := 0; i < ownCount; i++ {
			liveAcct := makeV4UUID(0xe092, i)
			okS, respS, errS := fuzzyMatch(ctx, logger, [][]byte{[]byte(mkSel(makeV4UUID(0xe091, i), liveAcct, "2026-12-29"))}, db)
			if errS != nil || !okS || respText(respS) != fmt.Sprintf("own-sel-%02d", i) {
				t.Fatalf("cycle %d SELECT: ok=%v got=%q err=%v want own-sel-%02d", i+1, okS, respText(respS), errS, i)
			}
			okI, respI, errI := fuzzyMatch(ctx, logger, [][]byte{[]byte(mkIns(makeV4UUID(0xe093, i), liveAcct, "2026-12-29"))}, db)
			if errI != nil || !okI || respText(respI) != fmt.Sprintf("own-ins-%02d", i) {
				t.Fatalf("cycle %d INSERT: ok=%v got=%q err=%v want own-ins-%02d", i+1, okI, respText(respI), errI, i)
			}
		}

		extraAcct := makeV4UUID(0xe09a, 1)
		okS, respS, errS := fuzzyMatch(ctx, logger, [][]byte{[]byte(mkSel(makeV4UUID(0xe09b, 1), extraAcct, "2026-12-29"))}, db)
		if errS != nil || okS {
			t.Fatalf("cycle 6 SELECT MUST be refused: ok=%v got=%q err=%v", okS, respText(respS), errS)
		}
		okI, respI, errI := fuzzyMatch(ctx, logger, [][]byte{[]byte(mkIns(makeV4UUID(0xe09c, 1), extraAcct, "2026-12-29"))}, db)
		if errI != nil || okI {
			t.Fatalf("cycle 6 INSERT MUST be refused: ok=%v got=%q err=%v", okI, respText(respI), errI)
		}
	})
}

// TestGeneric_StampParity_UUIDCustomer_Modes1To4AndLegacyNoNoise verifies that
// for a 300-recording pool of one recorded UUID customer plus 5 open-test own
// recordings, sending never-recorded UUID customers produces identical
// verdicts and payloads across:
//
//	(i)   unstamped,
//	(ii)  bare keployPII stamp,
//	(iii) answer-only mask (keployPII + keployPIIFields + response-only Noise),
//	(iv)  secret redaction (keployRedaction + non-request Noise),
//
// and also verifies that a legacy keployPIIFields-without-Noise recording
// (where nc == nil) never hands out the recorded customer's row for a
// never-recorded UUID.
func TestGeneric_StampParity_UUIDCustomer_Modes1To4AndLegacyNoNoise(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recTS := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	winStart := recTS.Add(40 * time.Second)
	winEnd := recTS.Add(50 * time.Second)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: recTS.Add(10 * time.Second), End: recTS.Add(20 * time.Second)},
		{TestCase: "test-2", Start: winStart, End: winEnd},
		{TestCase: "test-3", Start: recTS.Add(70 * time.Second), End: recTS.Add(80 * time.Second)},
	})

	recCustUUID := makeV4UUID(0x1500001, 1)
	buildReq := func(isTDS bool, reqUID, custUID, day string) []byte {
		if isTDS {
			return buildTDSCustQueryPacket(reqUID, custUID, day)
		}
		return []byte(fmt.Sprintf(
			`READ own {"request_id":"%s","filters":[{"field":"customer_id","value":"%s"},{"field":"status","value":"open"}],"day":"%s"}`+"\n",
			reqUID, custUID, day,
		))
	}

	type modeKind int
	const (
		mUnstamped modeKind = iota
		mBareStamp
		mAnswerOnly
		mSecretRedacted
		mLegacyNoNoise
	)
	modeNames := []string{"unstamped", "bare_stamp", "answer_only_mask", "secret_redacted", "legacy_no_noise"}

	buildPool := func(isTDS bool, outside bool, mk modeKind) *stampParityLiveMockDB {
		const bgN = 300
		bg := make([]*models.Mock, 0, bgN)
		bgNames := make(map[string]bool, bgN)
		for i := 0; i < bgN; i++ {
			nm := fmt.Sprintf("u15-%04d", i)
			req := buildReq(isTDS, makeV4UUID(0xf101, i), recCustUUID, "2026-12-28")
			ans := fmt.Sprintf("own-1500001 fake=ans-%04d@example.test auth=REDACTED_BEARER_TOKEN", i)
			ts := recTS.Add(21*time.Second + time.Duration(i)*time.Millisecond)
			var m *models.Mock
			if isTDS {
				m = makeTDSBodyKeyMock(nm, req, buildTDSRowResp(ans), ts, false)
			} else {
				m = makePlainLineGenericMock(nm, string(req), ans+"\n", ts, false)
			}
			if m.Spec.Metadata == nil {
				m.Spec.Metadata = map[string]string{}
			}
			switch mk {
			case mUnstamped:
			case mBareStamp:
				m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
			case mAnswerOnly:
				m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
				m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: generic.email"
				m.Spec.Metadata[mocknoise.PIINoiseMetadataKey] = "1"
				m.Noise = []string{fmt.Sprintf("^ans-%04d@example\\.test$", i)}
			case mSecretRedacted:
				m.Spec.Metadata[mocknoise.RedactionMetadataKey] = "v1"
				m.Noise = []string{"^REDACTED_BEARER_TOKEN$"}
			case mLegacyNoNoise:
				m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
				m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: generic.email"
				m.Noise = nil
			}
			bg = append(bg, m)
			bgNames[nm] = true
		}
		var own []*models.Mock
		if !outside {
			own = make([]*models.Mock, 0, 5)
			for i := 0; i < 5; i++ {
				nm := fmt.Sprintf("u15-own-%02d", i)
				req := buildReq(isTDS, makeV4UUID(0xf201, i), makeV4UUID(0xf202, i), "2026-12-28")
				ans := fmt.Sprintf("open-own-%02d", i)
				var m *models.Mock
				if isTDS {
					m = makeTDSBodyKeyMock(nm, req, buildTDSRowResp(ans), winStart.Add(time.Duration(i+1)*time.Second), true)
				} else {
					m = makePlainLineGenericMock(nm, string(req), ans+"\n", winStart.Add(time.Duration(i+1)*time.Second), true)
				}
				own = append(own, m)
			}
		}
		return newStampParityLiveMockDB(own, bg, bgNames, sched, 1, outside, liveNow, winStart, winEnd)
	}

	for _, isTDS := range []bool{false, true} {
		proto := "generic"
		if isTDS {
			proto = "tds"
		}
		for _, outside := range []bool{true, false} {
			state := "open"
			if outside {
				state = "gap"
			}
			for _, callers := range []int{1, 200} {
				subName := fmt.Sprintf("%s_%s_%dc", proto, state, callers)
				t.Run(subName, func(t *testing.T) {
					callN := 12
					if callers > 1 {
						callN = callers
					}
					reqs := make([][]byte, callN)
					for i := 0; i < callN; i++ {
						reqs[i] = buildReq(isTDS, makeV4UUID(0xf301, i), makeV4UUID(0x3000001, i), "2026-12-29")
					}

					runOne := func(mk modeKind) (answered int, foreign int, ownServed int) {
						db := buildPool(isTDS, outside, mk)
						if callers == 1 {
							for i, r := range reqs {
								ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{r}, db)
								if err != nil {
									t.Fatalf("%s mode=%s call %d err=%v", subName, modeNames[mk], i, err)
								}
								if ok {
									answered++
									txt := string(decodeStampParityPayload(isTDS, resp))
									if strings.Contains(txt, "own-1500001") {
										foreign++
									} else if strings.Contains(txt, "open-own-") {
										ownServed++
									}
								}
							}
							return
						}
						var wg sync.WaitGroup
						var mu sync.Mutex
						start := make(chan struct{})
						for i, r := range reqs {
							wg.Add(1)
							go func(idx int, req []byte) {
								defer wg.Done()
								<-start
								ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{req}, db)
								mu.Lock()
								defer mu.Unlock()
								if err != nil {
									t.Errorf("%s mode=%s caller %d err=%v", subName, modeNames[mk], idx, err)
									return
								}
								if ok {
									answered++
									txt := string(decodeStampParityPayload(isTDS, resp))
									if strings.Contains(txt, "own-1500001") {
										foreign++
									} else if strings.Contains(txt, "open-own-") {
										ownServed++
									}
								}
							}(i, r)
						}
						close(start)
						wg.Wait()
						return
					}

					baseAns, baseFor, baseOwn := runOne(mUnstamped)
					if baseFor != 0 {
						t.Fatalf("%s unstamped leaked %d foreign own-1500001 rows", subName, baseFor)
					}
					for _, mk := range []modeKind{mBareStamp, mAnswerOnly, mSecretRedacted} {
						ans, forg, ownS := runOne(mk)
						if forg != 0 {
							t.Fatalf("%s mode=%s leaked %d foreign own-1500001 rows (answered=%d)", subName, modeNames[mk], forg, ans)
						}
						if ans != baseAns || ownS != baseOwn {
							t.Fatalf("%s mode=%s parity mismatch: got (ans=%d own=%d) != unstamped (ans=%d own=%d)",
								subName, modeNames[mk], ans, ownS, baseAns, baseOwn)
						}
					}
					// Legacy keployPIIFields-without-Noise (nc==nil) MUST NEVER hand
					// out own-1500001 for a never-recorded customer UUID (both Generic and TDS).
					_, legFor, _ := runOne(mLegacyNoNoise)
					if legFor != 0 {
						t.Fatalf("%s legacy_no_noise (nc==nil) leaked %d foreign own-1500001 rows", subName, legFor)
					}
				})
			}
		}
	}
}

// TestGenericAndTDS_Audit25_PerSlotMasking_One3kMailAndOneWHash verifies
// INBOX 05:24 #2 (AUDIT 25): a mask on one field (email or password_hash)
// excuses ONLY that slot while keeping unmasked sibling IDs (customer_id /
// ref_id) indexed and strictly enforced in both gap and open states across
// 1 caller and 200 concurrent callers.
func TestGenericAndTDS_Audit25_PerSlotMasking_One3kMailAndOneWHash(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recTS := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	recDay := recTS.Format("2006-01-02")
	liveDay := liveNow.Format("2006-01-02")
	winStart := recTS.Add(40 * time.Second)
	winEnd := recTS.Add(50 * time.Second)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: recTS.Add(10 * time.Second), End: recTS.Add(20 * time.Second)},
		{TestCase: "test-2", Start: winStart, End: winEnd},
		{TestCase: "test-3", Start: recTS.Add(70 * time.Second), End: recTS.Add(80 * time.Second)},
	})

	mkMasked := func(m *models.Mock, fieldMeta, maskedVal string) {
		if m.Spec.Metadata == nil {
			m.Spec.Metadata = map[string]string{}
		}
		m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
		m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = fieldMeta
		m.Spec.Metadata[mocknoise.PIINoiseMetadataKey] = "1"
		m.Noise = []string{"^" + regexp.QuoteMeta(maskedVal) + "$"}
	}

	buildMock := func(isTDS bool, name string, req []byte, ans string, ts time.Time, isFilt bool) *models.Mock {
		if isTDS {
			return makeTDSBodyKeyMock(name, req, buildTDSRowResp(ans), ts, isFilt)
		}
		return makePlainLineGenericMock(name, string(req), ans+"\n", ts, isFilt)
	}

	buildMailReadReq := func(isTDS bool, custID, email, day string) []byte {
		if isTDS {
			return mk0937TDSBatch(fmt.Sprintf(
				`SELECT row_val FROM customers WHERE customer_id='%s' AND email='%s' AND day='%s'`,
				custID, email, day,
			))
		}
		return []byte(fmt.Sprintf(
			`READ mail {"customer_id":"%s","email":"%s","day":"%s"}`+"\n",
			custID, email, day,
		))
	}

	buildHashWriteReq := func(isTDS bool, refID, pwHash, day string) []byte {
		if isTDS {
			return mk0937TDSBatch(fmt.Sprintf(
				`INSERT INTO user_audit(ref_id, password_hash, day) OUTPUT INSERTED.tag VALUES ('%s', '%s', '%s')`,
				refID, pwHash, day,
			))
		}
		return []byte(fmt.Sprintf(
			`WRITE hash {"ref_id":"%s","password_hash":"%s","day":"%s"}`+"\n",
			refID, pwHash, day,
		))
	}

	buildNewWHashReq := func(uid, pwHash, day string) []byte {
		return []byte(fmt.Sprintf(
			`WRITE signup {"id":"%s","password_hash":"%s","day":"%s"}`+"\n",
			uid, pwHash, day,
		))
	}

	// (1) one3kmail-: masked email + unmasked customer_id (Generic & TDS, gap & open, 1c & 200c).
	for _, isTDS := range []bool{false, true} {
		proto := "generic"
		if isTDS {
			proto = "tds"
		}
		for _, openTest := range []bool{false, true} {
			state := "gap"
			if openTest {
				state = "open"
			}
			for _, concurrent := range []bool{false, true} {
				conc := "1c"
				if concurrent {
					conc = "200c"
				}
				t.Run("one3kmail_"+proto+"_"+state+"_"+conc, func(t *testing.T) {
					const nRec = 300
					p1Time := recTS.Add(21 * time.Second)
					bg := make([]*models.Mock, 0, nRec)
					bgNames := make(map[string]bool, nRec)
					for i := 0; i < nRec; i++ {
						custID := fmt.Sprintf("150%04d", i+1)
						recEmail := fmt.Sprintf("rec-%d@example.test", i+1)
						req := buildMailReadReq(isTDS, custID, recEmail, recDay)
						nm := fmt.Sprintf("mail-%d", i)
						m := buildMock(isTDS, nm, req, fmt.Sprintf("mail-row-%s", custID), p1Time.Add(time.Duration(i)*time.Millisecond), false)
						mkMasked(m, "email: generic.email", recEmail)
						bg = append(bg, m)
						bgNames[nm] = true
					}
					db := newStampParityLiveMockDB(nil, bg, bgNames, sched, 1, !openTest, liveNow, winStart, winEnd)

					type probe struct {
						req      []byte
						wantCust string
						wantOK   bool
					}
					var probes []probe
					if !concurrent {
						probes = []probe{
							{buildMailReadReq(isTDS, "1500001", "live-new-a@other.test", liveDay), "mail-row-1500001", true},
							{buildMailReadReq(isTDS, "1500150", "live-new-b@other.test", liveDay), "mail-row-1500150", true},
							{buildMailReadReq(isTDS, "3000001", "live-new-c@other.test", liveDay), "", false},
							{buildMailReadReq(isTDS, "3000099", "live-new-d@other.test", liveDay), "", false},
						}
					} else {
						for i := 0; i < 200; i++ {
							liveEmail := fmt.Sprintf("live-%d@other.test", i)
							if i%5 == 0 {
								cid := fmt.Sprintf("150%04d", (i%nRec)+1)
								probes = append(probes, probe{
									req:      buildMailReadReq(isTDS, cid, liveEmail, liveDay),
									wantCust: "mail-row-" + cid,
									wantOK:   true,
								})
							} else {
								cid := fmt.Sprintf("300%04d", i+1)
								probes = append(probes, probe{
									req:    buildMailReadReq(isTDS, cid, liveEmail, liveDay),
									wantOK: false,
								})
							}
						}
					}
					runProbe := func(p probe) (bool, string, error) {
						ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{p.req}, db)
						if err != nil || !ok {
							return ok, "", err
						}
						return true, string(decodeStampParityPayload(isTDS, resp)), nil
					}
					if !concurrent {
						for i, p := range probes {
							ok, got, err := runProbe(p)
							if err != nil {
								t.Fatalf("probe %d err: %v", i, err)
							}
							if ok != p.wantOK {
								t.Fatalf("probe %d ok=%v want %v (got=%q)", i, ok, p.wantOK, got)
							}
							if p.wantOK && !strings.Contains(got, p.wantCust) {
								t.Fatalf("probe %d got %q want %q", i, got, p.wantCust)
							}
						}
						return
					}
					var wg sync.WaitGroup
					var mu sync.Mutex
					start := make(chan struct{})
					for i, p := range probes {
						wg.Add(1)
						go func(idx int, pr probe) {
							defer wg.Done()
							<-start
							ok, got, err := runProbe(pr)
							mu.Lock()
							defer mu.Unlock()
							if err != nil {
								t.Errorf("caller %d err: %v", idx, err)
								return
							}
							if ok != pr.wantOK {
								t.Errorf("caller %d ok=%v want %v (got=%q)", idx, ok, pr.wantOK, got)
								return
							}
							if pr.wantOK && !strings.Contains(got, pr.wantCust) {
								t.Errorf("caller %d got %q want %q", idx, got, pr.wantCust)
							}
						}(i, p)
					}
					close(start)
					wg.Wait()
				})
			}
		}
	}

	// (2) onewhash-: masked password_hash + single unmasked ref_id (Generic & TDS, gap & open).
	for _, isTDS := range []bool{false, true} {
		proto := "generic"
		if isTDS {
			proto = "tds"
		}
		for _, openTest := range []bool{false, true} {
			state := "gap"
			if openTest {
				state = "open"
			}
			t.Run("onewhash_"+proto+"_"+state, func(t *testing.T) {
				const nRec = 300
				p1Time := recTS.Add(21 * time.Second)
				bg := make([]*models.Mock, 0, nRec)
				bgNames := make(map[string]bool, nRec)
				for i := 0; i < nRec; i++ {
					pw := fmt.Sprintf("$2a$10$recHashValue%04dabcdef", i)
					req := buildHashWriteReq(isTDS, "ref-1500001", pw, recDay)
					nm := fmt.Sprintf("onewh-%d", i)
					m := buildMock(isTDS, nm, req, fmt.Sprintf("wrote-ref-1500001-%d", i), p1Time.Add(time.Duration(i)*time.Millisecond), false)
					mkMasked(m, "password_hash: generic.secret", pw)
					bg = append(bg, m)
					bgNames[nm] = true
				}
				db := newStampParityLiveMockDB(nil, bg, bgNames, sched, 1, !openTest, liveNow, winStart, winEnd)

				// Never-recorded ref_id with a new password_hash MUST be refused.
				for i := 0; i < 10; i++ {
					badReq := buildHashWriteReq(isTDS, fmt.Sprintf("ref-300%04d", i+1), fmt.Sprintf("$2a$10$liveHashBad%04d", i), liveDay)
					ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{badReq}, db)
					if err != nil {
						t.Fatalf("bad ref %d err: %v", i, err)
					}
					if ok {
						t.Fatalf("onewhash %s %s confirmed never-recorded ref_id %d: %q", proto, state, i, decodeStampParityPayload(isTDS, resp))
					}
				}
				// Recorded ref_id with a new password_hash MUST be confirmed.
				okReq := buildHashWriteReq(isTDS, "ref-1500001", "$2a$10$liveHashValid9999", liveDay)
				ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{okReq}, db)
				if err != nil || !ok || !strings.Contains(string(decodeStampParityPayload(isTDS, resp)), "wrote-ref-1500001") {
					t.Fatalf("onewhash %s %s recorded ref_id want confirmed, got ok=%v resp=%q err=%v", proto, state, ok, decodeStampParityPayload(isTDS, resp), err)
				}
			})
		}
	}

	// (3) newwhash-: masked password_hash + distinct app-made UUIDs on bare-receipt write.
	for _, openTest := range []bool{false, true} {
		state := "gap"
		if openTest {
			state = "open"
		}
		t.Run("newwhash_generic_"+state, func(t *testing.T) {
			const nRec = 300
			p1Time := recTS.Add(21 * time.Second)
			bg := make([]*models.Mock, 0, nRec)
			bgNames := make(map[string]bool, nRec)
			for i := 0; i < nRec; i++ {
				pw := fmt.Sprintf("$2a$10$recSignHash%04dabcdef", i)
				req := buildNewWHashReq(makeV4UUID(0x7001, i), pw, recDay)
				nm := fmt.Sprintf("newwh-%d", i)
				m := buildMock(false, nm, req, "OK", p1Time.Add(time.Duration(i)*time.Millisecond), false)
				mkMasked(m, "password_hash: generic.secret", pw)
				bg = append(bg, m)
				bgNames[nm] = true
			}
			db := newStampParityLiveMockDB(nil, bg, bgNames, sched, 1, !openTest, liveNow, winStart, winEnd)

			liveReq := buildNewWHashReq(makeV4UUID(0x8002, 1), "$2a$10$liveSignHashNew999", liveDay)
			ok, resp, err := fuzzyMatch(ctx, logger, [][]byte{liveReq}, db)
			if err != nil || !ok || !strings.Contains(string(decodeStampParityPayload(false, resp)), "OK") {
				t.Fatalf("newwhash generic %s want confirmed OK, got ok=%v resp=%q err=%v", state, ok, decodeStampParityPayload(false, resp), err)
			}
		})
	}
}
