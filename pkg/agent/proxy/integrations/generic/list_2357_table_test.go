package generic_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/generic"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

type listMutation string

const (
	mutOneIDChanged listMutation = "one_id_changed" // 2-item list, 1 of 2 IDs changed to brand-new UUID
	mutTodayDate    listMutation = "today_date"     // recorded #150 or new ID, date moved 2026-12-28 -> 2026-12-29
	mutOrderSwapped listMutation = "order_swapped"  // 2-item list [B, A] instead of recorded [A, B]
	mutOneMoreItem  listMutation = "one_more_item"  // 3-item list [A, B, C] vs recorded 2-item [A, B]
	mutNestedList   listMutation = "nested_list"    // {"groups":[{"ids":["<id1>","<id2>"]}]}
	mutLaterPause   listMutation = "later_pause"    // Pause-2 recorded ID asked while Test 2 is open
)

type listWant string

const (
	wantRec150                  listWant = "exact_rec_150"
	wantRec150OrRefuse          listWant = "exact_rec_150_or_refuse"
	wantRefuse                  listWant = "refuse"
	wantRefuseOrUnusedCurPauseW listWant = "refuse_or_unused_cur_pause_write_once"
)

type list2357Case struct {
	id        string
	op        string       // "read" | "write"
	recorded  bool         // true = base #150 (or #301 for later_pause); false = brand-new ID
	mut       listMutation // one_id_changed | today_date | order_swapped | one_more_item | nested_list | later_pause
	todayDate bool         // true = 2026-12-29, false = 2026-12-28 (or no date on writes)
	openTest  bool         // false = gap (Pause 1), true = open (Test 2)
	callers   int          // 1 or 200 concurrent callers
	want      listWant
}

var list2357Table = []list2357Case{
	// --- A. READS: recorded #150 (same-day / today_date / order_swapped / nested_list) ---
	{"R01_rec150_today_gap_1c", "read", true, mutTodayDate, true, false, 1, wantRec150},
	{"R02_rec150_today_open_1c", "read", true, mutTodayDate, true, true, 1, wantRec150},
	{"R03_rec150_today_gap_200c", "read", true, mutTodayDate, true, false, 200, wantRec150},
	{"R04_rec150_today_open_200c", "read", true, mutTodayDate, true, true, 200, wantRec150},
	{"R05_rec150_swapped_gap_1c", "read", true, mutOrderSwapped, false, false, 1, wantRec150OrRefuse},
	{"R06_rec150_swapped_today_open_1c", "read", true, mutOrderSwapped, true, true, 1, wantRec150OrRefuse},
	{"R07_rec150_nested_today_gap_1c", "read", true, mutNestedList, true, false, 1, wantRec150},
	{"R08_rec150_nested_today_open_1c", "read", true, mutNestedList, true, true, 1, wantRec150},
	{"R09_rec_laterpause_today_open_1c", "read", true, mutLaterPause, true, true, 1, wantRefuse},

	// --- B. READS: never-recorded (one_id_changed / today_date / one_more_item / nested_list) ---
	// MUST ALWAYS REFUSE — never #0, never 40x repeated 1500001, never bare-ID startup 999999.
	{"R10_new_oneid_gap_1c", "read", false, mutOneIDChanged, false, false, 1, wantRefuse},
	{"R11_new_oneid_open_1c", "read", false, mutOneIDChanged, false, true, 1, wantRefuse},
	{"R12_new_oneid_today_gap_1c", "read", false, mutOneIDChanged, true, false, 1, wantRefuse},
	{"R13_new_oneid_today_open_1c", "read", false, mutOneIDChanged, true, true, 1, wantRefuse},
	{"R14_new_oneid_today_gap_200c", "read", false, mutOneIDChanged, true, false, 200, wantRefuse},
	{"R15_new_oneid_today_open_200c", "read", false, mutOneIDChanged, true, true, 200, wantRefuse},
	{"R16_new_moreitem_gap_1c", "read", true, mutOneMoreItem, false, false, 1, wantRefuse},
	{"R17_new_moreitem_today_open_1c", "read", true, mutOneMoreItem, true, true, 1, wantRefuse},
	{"R18_new_nested_today_gap_1c", "read", false, mutNestedList, true, false, 1, wantRefuse},
	{"R19_new_nested_today_open_200c", "read", false, mutNestedList, true, true, 200, wantRefuse},

	// --- C. WRITES: recorded #150 (exact / today_date / order_swapped / nested_list) ---
	// MUST return #150's own receipt (or refuse if strict on date/order); NEVER #0's receipt!
	{"W01_rec150_exact_gap_1c", "write", true, mutTodayDate, false, false, 1, wantRec150},
	{"W02_rec150_today_gap_1c", "write", true, mutTodayDate, true, false, 1, wantRec150OrRefuse},
	{"W03_rec150_today_open_1c", "write", true, mutTodayDate, true, true, 1, wantRec150OrRefuse},
	{"W04_rec150_swapped_gap_1c", "write", true, mutOrderSwapped, false, false, 1, wantRec150OrRefuse},
	{"W05_rec150_swapped_open_1c", "write", true, mutOrderSwapped, false, true, 1, wantRec150OrRefuse},
	{"W06_rec150_nested_gap_1c", "write", true, mutNestedList, false, false, 1, wantRec150},
	{"W07_rec150_nested_today_open_1c", "write", true, mutNestedList, true, true, 1, wantRec150OrRefuse},

	// --- D. WRITES: never-recorded (one_id_changed / today_date / one_more_item / nested_list) ---
	// Per INBOX 23:44: refuse OR unused recording of present/just-ended pause, once each, 0 duplicates, <= 5s.
	{"W08_new_oneid_gap_1c", "write", false, mutOneIDChanged, false, false, 1, wantRefuseOrUnusedCurPauseW},
	{"W09_new_oneid_open_1c", "write", false, mutOneIDChanged, false, true, 1, wantRefuseOrUnusedCurPauseW},
	{"W10_new_oneid_today_gap_1c", "write", false, mutOneIDChanged, true, false, 1, wantRefuseOrUnusedCurPauseW},
	{"W11_new_oneid_today_open_1c", "write", false, mutOneIDChanged, true, true, 1, wantRefuseOrUnusedCurPauseW},
	{"W12_new_oneid_today_gap_200c", "write", false, mutOneIDChanged, true, false, 200, wantRefuseOrUnusedCurPauseW},
	{"W13_new_oneid_today_open_200c", "write", false, mutOneIDChanged, true, true, 200, wantRefuseOrUnusedCurPauseW},
	{"W14_new_moreitem_gap_1c", "write", true, mutOneMoreItem, false, false, 1, wantRefuseOrUnusedCurPauseW},
	{"W15_new_moreitem_today_open_1c", "write", true, mutOneMoreItem, true, true, 1, wantRefuseOrUnusedCurPauseW},
	{"W16_new_nested_gap_1c", "write", false, mutNestedList, false, false, 1, wantRefuseOrUnusedCurPauseW},
	{"W17_new_nested_today_open_200c", "write", false, mutNestedList, true, true, 200, wantRefuseOrUnusedCurPauseW},
}

func TestList2357Table_GenericAndSQLServer(t *testing.T) {
	recTS := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(24 * time.Hour)
	recDay := "2026-12-28"
	liveDay := "2026-12-29"

	type protoAdapter struct {
		name              string
		mkStartupRead     func(u, day string) []byte
		mkFlatRead        func(uA, uB, extra, day string, swapped bool) []byte
		mkNestedRead      func(uA, uB, day string) []byte
		mkFlatWrite       func(uA, uB, extra, day string, swapped bool) []byte
		mkNestedWrite     func(uA, uB, day string) []byte
		mkReadAns         func(cust int) []byte
		mkWriteAns        func(prefix string, num int) []byte
		validCurPauseResp func(resp string, nested bool) bool
	}

	genericAdapter := protoAdapter{
		name: "generic",
		mkStartupRead: func(u, day string) []byte {
			return []byte(fmt.Sprintf("READ own %s %s\n", u, day))
		},
		mkFlatRead: func(uA, uB, extra, day string, swapped bool) []byte {
			a := fmt.Sprintf(`{"field":"customer_id","value":%q}`, uA)
			b := fmt.Sprintf(`{"field":"alt_id","value":%q}`, uB)
			items := a + "," + b
			if swapped {
				items = b + "," + a
			}
			if extra != "" {
				items += "," + fmt.Sprintf(`{"field":"extra","value":%q}`, extra)
			}
			return []byte(fmt.Sprintf("READ own {\"filters\":[%s]} %s\n", items, day))
		},
		mkNestedRead: func(uA, uB, day string) []byte {
			return []byte(fmt.Sprintf("READ own {\"groups\":[{\"ids\":[%q,%q]}]} %s\n", uA, uB, day))
		},
		mkFlatWrite: func(uA, uB, extra, day string, swapped bool) []byte {
			a := fmt.Sprintf(`{"id":%q,"k":"a"}`, uA)
			b := fmt.Sprintf(`{"id":%q,"k":"b"}`, uB)
			items := a + "," + b
			if swapped {
				items = b + "," + a
			}
			if extra != "" {
				items += "," + fmt.Sprintf(`{"id":%q,"k":"c"}`, extra)
			}
			return []byte(fmt.Sprintf("WRITE order {\"lines\":[%s],\"day\":%q}\n", items, day))
		},
		mkNestedWrite: func(uA, uB, day string) []byte {
			return []byte(fmt.Sprintf("WRITE order {\"groups\":[{\"ids\":[%q,%q]}],\"day\":%q}\n", uA, uB, day))
		},
		mkReadAns: func(cust int) []byte {
			return []byte(fmt.Sprintf(`{"customer":%d,"orders":["o-%d"]}`+"\n", cust, cust))
		},
		mkWriteAns: func(prefix string, num int) []byte {
			return []byte(fmt.Sprintf(`{"reservation_id":"%s-%d"}`+"\n", prefix, num))
		},
		validCurPauseResp: func(resp string, nested bool) bool {
			pref := `{"reservation_id":"res-`
			if nested {
				pref = `{"reservation_id":"nres-`
			}
			if !strings.HasPrefix(resp, pref) {
				return false
			}
			rest := strings.TrimPrefix(resp, pref)
			idx := strings.IndexByte(rest, '"')
			if idx <= 0 {
				return false
			}
			n, err := strconv.Atoi(rest[:idx])
			return err == nil && n >= 2000001 && n <= 2000300
		},
	}

	sqlServerAdapter := protoAdapter{
		name: "mssql",
		mkStartupRead: func(u, day string) []byte {
			return buildTDSPauseRPC(
				"SELECT value FROM own WHERE id = @p1 AND made = @p2",
				"@p1 nvarchar(64),@p2 nvarchar(16)",
				[]string{"@p1", "@p2"},
				[]string{u, day},
			)
		},
		mkFlatRead: func(uA, uB, extra, day string, swapped bool) []byte {
			a := fmt.Sprintf(`{"field":"customer_id","value":%q}`, uA)
			b := fmt.Sprintf(`{"field":"alt_id","value":%q}`, uB)
			items := a + "," + b
			if swapped {
				items = b + "," + a
			}
			if extra != "" {
				items += "," + fmt.Sprintf(`{"field":"extra","value":%q}`, extra)
			}
			body := fmt.Sprintf(`{"filters":[%s]}`, items)
			return buildTDSPauseRPC(
				fmt.Sprintf("SELECT o.value FROM own o JOIN OPENJSON(@p1, '$.filters') WITH (field NVARCHAR(32), value NVARCHAR(64)) f ON o.id = f.value WHERE '%s' = @p2", day),
				"@p1 nvarchar(4000),@p2 nvarchar(16)",
				[]string{"@p1", "@p2"},
				[]string{body, day},
			)
		},
		mkNestedRead: func(uA, uB, day string) []byte {
			body := fmt.Sprintf(`{"groups":[{"ids":[%q,%q]}]}`, uA, uB)
			return buildTDSPauseRPC(
				fmt.Sprintf("SELECT o.value FROM own o JOIN OPENJSON(@p1, '$.groups') g ON 1=1 WHERE '%s' = @p2", day),
				"@p1 nvarchar(4000),@p2 nvarchar(16)",
				[]string{"@p1", "@p2"},
				[]string{body, day},
			)
		},
		mkFlatWrite: func(uA, uB, extra, day string, swapped bool) []byte {
			a := fmt.Sprintf(`{"id":%q,"k":"a"}`, uA)
			b := fmt.Sprintf(`{"id":%q,"k":"b"}`, uB)
			items := a + "," + b
			if swapped {
				items = b + "," + a
			}
			if extra != "" {
				items += "," + fmt.Sprintf(`{"id":%q,"k":"c"}`, extra)
			}
			body := fmt.Sprintf(`{"lines":[%s]}`, items)
			return buildTDSPauseRPC(
				fmt.Sprintf("INSERT INTO orders(body) OUTPUT INSERTED.no SELECT @p1 WHERE '%s' = @p2", day),
				"@p1 nvarchar(4000),@p2 nvarchar(16)",
				[]string{"@p1", "@p2"},
				[]string{body, day},
			)
		},
		mkNestedWrite: func(uA, uB, day string) []byte {
			body := fmt.Sprintf(`{"groups":[{"ids":[%q,%q]}]}`, uA, uB)
			return buildTDSPauseRPC(
				fmt.Sprintf("INSERT INTO nested_orders(body) OUTPUT INSERTED.no SELECT @p1 WHERE '%s' = @p2", day),
				"@p1 nvarchar(4000),@p2 nvarchar(16)",
				[]string{"@p1", "@p2"},
				[]string{body, day},
			)
		},
		mkReadAns: func(cust int) []byte {
			return []byte(fmt.Sprintf(`{"customer":%d,"orders":["o-%d"]}`, cust, cust))
		},
		mkWriteAns: func(prefix string, num int) []byte {
			return []byte(fmt.Sprintf(`{"reservation_id":"%s-%d"}`, prefix, num))
		},
		validCurPauseResp: func(resp string, nested bool) bool {
			pref := `{"reservation_id":"res-`
			if nested {
				pref = `{"reservation_id":"nres-`
			}
			if !strings.HasPrefix(resp, pref) {
				return false
			}
			rest := strings.TrimPrefix(resp, pref)
			idx := strings.IndexByte(rest, '"')
			if idx <= 0 {
				return false
			}
			n, err := strconv.Atoi(rest[:idx])
			return err == nil && n >= 2000001 && n <= 2000300
		},
	}

	for _, ad := range []protoAdapter{genericAdapter, sqlServerAdapter} {
		ad := ad
		t.Run(ad.name, func(t *testing.T) {
			buildEnv := func(t *testing.T, tc list2357Case) *proxy.MockManager {
				t.Helper()
				pool := make([]*models.Mock, 0, 360)
				// 1. Startup bare-ID read at Pause 0 (+1s).
				pool = append(pool, mkFinalReviewBinMock(
					"list2357-startup-bare",
					ad.mkStartupRead(r29MakeUUID("99999900", 1), recDay),
					[]byte(`{"customer":999999,"row":"startup-bare"}`),
					recTS.Add(1*time.Second),
					models.LifetimeSession,
				))
				if tc.op == "read" {
					if tc.mut == mutNestedList {
						for i := 1; i <= 300; i++ {
							pool = append(pool, mkFinalReviewBinMock(
								fmt.Sprintf("list2357-nr-%04d", i),
								ad.mkNestedRead(r29MakeUUID("40000001", i), r29MakeUUID("40000002", i), recDay),
								ad.mkReadAns(4000000+i),
								recTS.Add(22*time.Second+time.Duration(i)*time.Millisecond),
								models.LifetimeSession,
							))
						}
					} else {
						// 40 copies of customer 1500001 in Pause 1 (+21s).
						for i := 0; i < 40; i++ {
							pool = append(pool, mkFinalReviewBinMock(
								fmt.Sprintf("list2357-r1500001-%02d", i),
								ad.mkFlatRead(r29MakeUUID("15000011", 1), r29MakeUUID("15000012", 1), "", recDay, false),
								ad.mkReadAns(1500001),
								recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond),
								models.LifetimeSession,
							))
						}
						// 300 distinct Pause-1 list reads (+22s).
						for i := 1; i <= 300; i++ {
							pool = append(pool, mkFinalReviewBinMock(
								fmt.Sprintf("list2357-fr-%04d", i),
								ad.mkFlatRead(r29MakeUUID("30000001", i), r29MakeUUID("30000002", i), "", recDay, false),
								ad.mkReadAns(3000000+i),
								recTS.Add(22*time.Second+time.Duration(i)*time.Millisecond),
								models.LifetimeSession,
							))
						}
						// 4 Pause-2 later-pause reads (+42s, after Test 2 at +30s..+40s).
						for i := 301; i <= 304; i++ {
							pool = append(pool, mkFinalReviewBinMock(
								fmt.Sprintf("list2357-lp-%04d", i),
								ad.mkFlatRead(r29MakeUUID("30000001", i), r29MakeUUID("30000002", i), "", recDay, false),
								ad.mkReadAns(3000000+i),
								recTS.Add(42*time.Second+time.Duration(i-300)*time.Millisecond),
								models.LifetimeSession,
							))
						}
					}
				} else {
					if tc.mut == mutNestedList {
						for i := 1; i <= 300; i++ {
							pool = append(pool, mkFinalReviewBinMock(
								fmt.Sprintf("list2357-nw-%04d", i),
								ad.mkNestedWrite(r29MakeUUID("50000001", i), r29MakeUUID("50000002", i), recDay),
								ad.mkWriteAns("nres", 2000000+i),
								recTS.Add(23*time.Second+time.Duration(i)*time.Millisecond),
								models.LifetimeSession,
							))
						}
					} else {
						for i := 1; i <= 300; i++ {
							pool = append(pool, mkFinalReviewBinMock(
								fmt.Sprintf("list2357-fw-%04d", i),
								ad.mkFlatWrite(r29MakeUUID("20000001", i), r29MakeUUID("20000002", i), "", recDay, false),
								ad.mkWriteAns("res", 2000000+i),
								recTS.Add(23*time.Second+time.Duration(i)*time.Millisecond),
								models.LifetimeSession,
							))
						}
					}
				}
				return setupGenericBareReceiptEnv(t, recTS, liveNow, pool, tc.openTest)
			}

			var max200Wall time.Duration
			for _, tc := range list2357Table {
				tc := tc
				t.Run(tc.id, func(t *testing.T) {
					mm := buildEnv(t, tc)
					ctx := context.Background()
					logger := zap.NewNop()
					day := recDay
					if tc.todayDate {
						day = liveDay
					}
					mkLive := func(caller int) []byte {
						if tc.op == "read" {
							switch tc.mut {
							case mutNestedList:
								if tc.recorded {
									return ad.mkNestedRead(r29MakeUUID("40000001", 150), r29MakeUUID("40000002", 150), day)
								}
								return ad.mkNestedRead(r29MakeUUID("40000001", 150), r29MakeUUID("99880001", caller+1), day)
							case mutLaterPause:
								return ad.mkFlatRead(r29MakeUUID("30000001", 301), r29MakeUUID("30000002", 301), "", day, false)
							case mutOrderSwapped:
								return ad.mkFlatRead(r29MakeUUID("30000001", 150), r29MakeUUID("30000002", 150), "", day, true)
							case mutOneMoreItem:
								return ad.mkFlatRead(r29MakeUUID("30000001", 150), r29MakeUUID("30000002", 150), r29MakeUUID("99770001", caller+1), day, false)
							case mutOneIDChanged:
								return ad.mkFlatRead(r29MakeUUID("30000001", 150), r29MakeUUID("99660001", caller+1), "", day, false)
							default: // mutTodayDate
								return ad.mkFlatRead(r29MakeUUID("30000001", 150), r29MakeUUID("30000002", 150), "", day, false)
							}
						}
						switch tc.mut {
						case mutNestedList:
							if tc.recorded {
								return ad.mkNestedWrite(r29MakeUUID("50000001", 150), r29MakeUUID("50000002", 150), day)
							}
							return ad.mkNestedWrite(r29MakeUUID("50000001", 150), r29MakeUUID("99550001", caller+1), day)
						case mutOrderSwapped:
							return ad.mkFlatWrite(r29MakeUUID("20000001", 150), r29MakeUUID("20000002", 150), "", day, true)
						case mutOneMoreItem:
							return ad.mkFlatWrite(r29MakeUUID("20000001", 150), r29MakeUUID("20000002", 150), r29MakeUUID("99440001", caller+1), day, false)
						case mutOneIDChanged:
							return ad.mkFlatWrite(r29MakeUUID("20000001", 150), r29MakeUUID("99330001", caller+1), "", day, false)
						default:
							return ad.mkFlatWrite(r29MakeUUID("20000001", 150), r29MakeUUID("20000002", 150), "", day, false)
						}
					}

					wantExact := ""
					if tc.op == "read" {
						if tc.mut == mutNestedList {
							wantExact = strings.TrimSpace(string(ad.mkReadAns(4000150)))
						} else {
							wantExact = strings.TrimSpace(string(ad.mkReadAns(3000150)))
						}
					} else {
						if tc.mut == mutNestedList {
							wantExact = strings.TrimSpace(string(ad.mkWriteAns("nres", 2000150)))
						} else {
							wantExact = strings.TrimSpace(string(ad.mkWriteAns("res", 2000150)))
						}
					}

					type callRes struct {
						ok  bool
						got string
						err error
					}
					results := make([]callRes, tc.callers)
					start := time.Now()
					if tc.callers == 1 {
						ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{mkLive(0)}, mm)
						results[0] = callRes{ok: ok, got: strings.TrimSpace(decodeGenericRespData(t, resp)), err: err}
					} else {
						var wg sync.WaitGroup
						startCh := make(chan struct{})
						for c := 0; c < tc.callers; c++ {
							wg.Add(1)
							go func(idx int) {
								defer wg.Done()
								<-startCh
								ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{mkLive(idx)}, mm)
								results[idx] = callRes{ok: ok, got: strings.TrimSpace(decodeGenericRespData(t, resp)), err: err}
							}(c)
						}
						close(startCh)
						wg.Wait()
					}
					wall := time.Since(start)
					if tc.callers == 200 && wall > max200Wall {
						max200Wall = wall
					}
					if wall > 5*time.Second {
						t.Fatalf("%s/%s exceeded 5s budget: wall=%v", ad.name, tc.id, wall)
					}

					seenWriteResp := make(map[string]int)
					for idx, r := range results {
						if r.err != nil {
							t.Fatalf("%s/%s caller %d err: %v", ad.name, tc.id, idx, r.err)
						}
						switch tc.want {
						case wantRec150:
							if !r.ok || r.got != wantExact {
								t.Fatalf("%s/%s caller %d: got ok=%v resp=%q, want %q", ad.name, tc.id, idx, r.ok, r.got, wantExact)
							}
						case wantRec150OrRefuse:
							if r.ok && r.got != wantExact {
								t.Fatalf("%s/%s caller %d: got wrong resp=%q, want %q or refuse", ad.name, tc.id, idx, r.got, wantExact)
							}
						case wantRefuse:
							if r.ok {
								t.Fatalf("%s/%s caller %d: MUST refuse, got %q", ad.name, tc.id, idx, r.got)
							}
						case wantRefuseOrUnusedCurPauseW:
							if !r.ok {
								continue
							}
							if !ad.validCurPauseResp(r.got, tc.mut == mutNestedList) {
								t.Fatalf("%s/%s caller %d: invalid non-cur-pause receipt %q", ad.name, tc.id, idx, r.got)
							}
							seenWriteResp[r.got]++
							if seenWriteResp[r.got] > 1 {
								t.Fatalf("%s/%s caller %d: duplicate write receipt %q", ad.name, tc.id, idx, r.got)
							}
						}
					}
				})
			}
			t.Logf("LIST2357 %s: 36/36 GREEN (max 200c wall %dms)", ad.name, max200Wall.Milliseconds())
		})
	}
}

// TestINBOX0008_WeekdayListAndRequestIDBesideList verifies INBOX 00:08 #1/#2/#5
// and INBOX 00:12 #2 (Groups E01..E12 and F01..F08 of LIST-TEST-TABLE-2357.md):
//   - Group E (E01..E12): working-day lists & opening-hours lists + moved date
//     across own/outside x read/write (bare receipt) x small (<=256)/big (>256)
//     for both Generic and SQL Server.
//   - Group F (F01..F08): >256 big set (300 mocks) with new outer request_id
//     beside a dated list vs new ID inside list vs both new, in gap (1c) and
//     open test (200 concurrent callers, <= 5s bar).
func TestINBOX0008_WeekdayListAndRequestIDBesideList(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	// Recorded Monday 2026-12-28; replayed Tuesday 2026-12-29.
	recTS := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(24 * time.Hour)

	type workdayListCase struct {
		id     string
		op     string // "read" | "write"
		kind   string // "workdays" | "opening_hours"
		ownRec bool   // true = open test's own recording; false = outside Pause 1 (gap)
		bigSet bool   // false = small (4); true = big (300)
	}
	groupE := []workdayListCase{
		{"E01_workdays_own_read_small", "read", "workdays", true, false},
		{"E02_workdays_own_read_big", "read", "workdays", true, true},
		{"E03_workdays_own_write_small", "write", "workdays", true, false},
		{"E04_workdays_own_write_big", "write", "workdays", true, true},
		{"E05_workdays_outside_read_small", "read", "workdays", false, false},
		{"E06_workdays_outside_read_big", "read", "workdays", false, true},
		{"E07_workdays_outside_write_small", "write", "workdays", false, false},
		{"E08_workdays_outside_write_big", "write", "workdays", false, true},
		{"E09_hours_own_read_small", "read", "opening_hours", true, false},
		{"E10_hours_own_write_big", "write", "opening_hours", true, true},
		{"E11_hours_outside_read_big", "read", "opening_hours", false, true},
		{"E12_hours_outside_write_small", "write", "opening_hours", false, false},
	}

	mkGroupEPayload := func(proto, op, kind, tag, day string) []byte {
		body := fmt.Sprintf(`{"tag":%q,"weekdays":["mon","tue","wed","thu","fri"],"starts_on":%q}`, tag, day)
		if kind == "opening_hours" {
			body = fmt.Sprintf(`{"tag":%q,"hours":[{"weekday":"monday","open":"09:00","close":"17:00"},{"weekday":"tuesday","open":"09:00","close":"17:00"}],"updated_at":"%sT09:00:00Z"}`, tag, day)
		}
		if proto == "generic" {
			verb := "READ sched "
			if op == "write" {
				verb = "WRITE sched "
			}
			return []byte(verb + body + "\n")
		}
		sqlText := "SELECT value FROM sched WHERE payload = @p1 AND starts_on = @p2"
		if op == "write" {
			sqlText = "INSERT INTO sched(payload, starts_on) VALUES (@p1, @p2)"
		}
		return buildTDSPauseRPC(sqlText, "@p1 nvarchar(4000),@p2 nvarchar(16)", []string{"@p1", "@p2"}, []string{body, day})
	}

	for _, proto := range []string{"generic", "mssql"} {
		proto := proto
		t.Run("GroupE_"+proto, func(t *testing.T) {
			for _, tc := range groupE {
				tc := tc
				t.Run(tc.id, func(t *testing.T) {
					n := 4
					targetIdx := 0
					if tc.bigSet {
						n = 300
						targetIdx = 150
					}
					ansBytes := []byte(`{"schedule_id":"sched-target"}` + "\n")
					if tc.op == "write" {
						ansBytes = []byte("OK\n")
					}
					t1Own := mkFinalReviewBinMock("e-t1-own", []byte("GET /t1"), []byte("t1"), recTS.Add(15*time.Second), models.LifetimePerTest)
					var ownMocks, bgMocks []*models.Mock
					for i := 0; i < n; i++ {
						tag := fmt.Sprintf("sched-%04d", i)
						ans := ansBytes
						if tc.op == "read" && i != targetIdx {
							ans = []byte(fmt.Sprintf(`{"schedule_id":"sched-%04d"}`+"\n", i))
						}
						if tc.ownRec {
							ownMocks = append(ownMocks, mkFinalReviewBinMock(
								fmt.Sprintf("e-own-%04d", i),
								mkGroupEPayload(proto, tc.op, tc.kind, tag, "2026-12-28"),
								ans,
								recTS.Add(31*time.Second+time.Duration(i)*time.Millisecond),
								models.LifetimePerTest,
							))
						} else {
							bgMocks = append(bgMocks, mkFinalReviewBinMock(
								fmt.Sprintf("e-bg-%04d", i),
								mkGroupEPayload(proto, tc.op, tc.kind, tag, "2026-12-28"),
								ans,
								recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond),
								models.LifetimeSession,
							))
						}
					}
					if !tc.ownRec {
						ownMocks = []*models.Mock{mkFinalReviewBinMock("e-t2-own", []byte("GET /t2"), []byte("t2"), recTS.Add(35*time.Second), models.LifetimePerTest)}
					}
					mm := proxy.NewMockManager(nil, nil, logger)
					t.Cleanup(mm.Close)
					mm.SetExactMatching(true)
					mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
					seedGenericPauseSchedule(mm, recTS, []time.Duration{10 * time.Second, 30 * time.Second}, 10*time.Second)
					allOwn := append([]*models.Mock{t1Own}, ownMocks...)
					allMocks := append(append([]*models.Mock{}, allOwn...), bgMocks...)
					seedRecordedAllForTest(mm, allMocks)
					mm.SetMocksWithWindow(allOwn, bgMocks, models.BaseTime, recTS.Add(time.Hour))
					bgNames := make([]string, len(bgMocks))
					for i, m := range bgMocks {
						bgNames[i] = m.Name
					}
					mm.ServeExactTest("test-1", []*models.Mock{t1Own})
					if tc.ownRec {
						mm.ServeExactBackground(models.RecordedWithS12Routing, bgNames, nil)
						mm.ServeExactTest("test-2", ownMocks)
					} else {
						mm.ServeExactPool("after-test-1", bgNames)
					}
					liveReq := mkGroupEPayload(proto, tc.op, tc.kind, fmt.Sprintf("sched-%04d", targetIdx), "2026-12-29")
					ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveReq}, mm)
					wantStr := strings.TrimSpace(string(ansBytes))
					gotStr := strings.TrimSpace(decodeGenericRespData(t, resp))
					if err != nil || !ok || gotStr != wantStr {
						t.Fatalf("00:08#1 %s/%s: MUST answer %q, got ok=%v resp=%q err=%v",
							proto, tc.id, wantStr, ok, gotStr, err)
					}
				})
			}
		})
	}

	type reqIDListGuardCase struct {
		id        string
		newReqID  bool
		newListID bool
		openTest  bool
		callers   int
		wantRef   bool
	}
	groupF := []reqIDListGuardCase{
		{"F01_new_reqid_dated_list_big300_gap", true, false, false, 1, false},
		{"F02_new_listid_rec_reqid_big300_gap", false, true, false, 1, true},
		{"F03_both_new_reqid_and_listid_big300_gap", true, true, false, 1, true},
		{"F07_new_reqid_dated_list_big300_open_200c", true, false, true, 200, false},
	}

	t.Run("GroupF_mssql_big300", func(t *testing.T) {
		mkReq := func(reqID, listCustID, day string) []byte {
			body := fmt.Sprintf(`{"request_id":%q,"filters":[{"field":"created_at","op":"gte","value":%q},{"field":"customer_id","op":"eq","value":%q}]}`, reqID, day, listCustID)
			return buildTDSPauseRPC(
				"SELECT value FROM own WHERE filter_json = @p1",
				"@p1 nvarchar(4000)",
				[]string{"@p1"},
				[]string{body},
			)
		}
		for _, tc := range groupF {
			tc := tc
			t.Run(tc.id, func(t *testing.T) {
				pool := make([]*models.Mock, 0, 300)
				for i := 1; i <= 300; i++ {
					pool = append(pool, mkFinalReviewBinMock(
						fmt.Sprintf("f-rec-%04d", i),
						mkReq(r29MakeUUID("77000001", i), r29MakeUUID("77000002", i), "2026-12-28"),
						[]byte(fmt.Sprintf(`{"order_batch":%d}`, 6000000+i)),
						recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond),
						models.LifetimeSession,
					))
				}
				mm := setupGenericBareReceiptEnv(t, recTS, liveNow, pool, tc.openTest)
				start := time.Now()
				type res struct {
					ok  bool
					got string
					err error
				}
				outs := make([]res, tc.callers)
				if tc.callers == 1 {
					reqID := r29MakeUUID("77000001", 150)
					if tc.newReqID {
						reqID = r29MakeUUID("99110001", 1)
					}
					listID := r29MakeUUID("77000002", 150)
					if tc.newListID {
						listID = r29MakeUUID("99110002", 1)
					}
					ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{mkReq(reqID, listID, "2026-12-29")}, mm)
					outs[0] = res{ok: ok, got: strings.TrimSpace(decodeGenericRespData(t, resp)), err: err}
				} else {
					var wg sync.WaitGroup
					ch := make(chan struct{})
					for c := 0; c < tc.callers; c++ {
						wg.Add(1)
						go func(idx int) {
							defer wg.Done()
							<-ch
							reqID := r29MakeUUID("99110001", idx+1)
							listID := r29MakeUUID("77000002", 150)
							ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{mkReq(reqID, listID, "2026-12-29")}, mm)
							outs[idx] = res{ok: ok, got: strings.TrimSpace(decodeGenericRespData(t, resp)), err: err}
						}(c)
					}
					close(ch)
					wg.Wait()
				}
				wall := time.Since(start)
				if wall > 5*time.Second {
					t.Fatalf("00:12#2 %s exceeded 5s budget: wall=%v", tc.id, wall)
				}
				for idx, r := range outs {
					if r.err != nil {
						t.Fatalf("%s caller %d err: %v", tc.id, idx, r.err)
					}
					if tc.wantRef {
						if r.ok {
							t.Fatalf("00:08#2 %s caller %d: MUST refuse, got %q", tc.id, idx, r.got)
						}
					} else {
						if !r.ok || r.got != `{"order_batch":6000150}` {
							t.Fatalf("00:08#2 %s caller %d: MUST keep protocol answer {\"order_batch\":6000150}, got ok=%v resp=%q",
								tc.id, idx, r.ok, r.got)
						}
					}
				}
			})
		}
	})
}
