package replayer_test

import (
	"context"
	"crypto/md5"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

const audit21BarePIIStamp = "v1:pii"

func audit21UUID(seed int) string {
	h := fmt.Sprintf("%x", md5.Sum([]byte(fmt.Sprintf("audit21-%d", seed))))
	return fmt.Sprintf("%s-%s-4%s-a%s-%s", h[:8], h[8:12], h[13:16], h[17:20], h[20:32])
}

func audit21Windows(t0 time.Time) ([]models.TestWindow, []time.Time) {
	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}
	pauseAt := []time.Time{
		t0.Add(20 * time.Second),
		t0.Add(50 * time.Second),
		t0.Add(80 * time.Second),
	}
	return windows, pauseAt
}

func audit21ExecMock(name, prepSQL string, params []mysql.Parameter, rowCols []mysql.ColumnEntry, ts time.Time, sortOrd int64) *models.Mock {
	var resp mysql.Response
	if len(rowCols) > 0 {
		cols := make([]*mysql.ColumnDefinition41, len(rowCols))
		for i, c := range rowCols {
			cols[i] = &mysql.ColumnDefinition41{Name: c.Name, Type: byte(mysql.FieldTypeVarString)}
		}
		payload := fmt.Sprint(rowCols[0].Value)
		resp = mysql.Response{
			PacketBundle: mysql.PacketBundle{
				Header: &mysql.PacketInfo{
					Header: &mysql.Header{PayloadLength: uint32(len(payload) + 16), SequenceID: 1},
					Type:   "TextResultSet",
				},
				Message: &mysql.TextResultSet{
					ColumnCount: uint64(len(rowCols)),
					Columns:     cols,
					Rows:        []*mysql.TextRow{{Values: rowCols}},
				},
			},
			Payload: payload,
		}
	} else {
		resp = mysql.Response{
			PacketBundle: mysql.PacketBundle{
				Header:  &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 7, SequenceID: 1}, Type: "OK"},
				Message: &mysql.OKPacket{AffectedRows: 1, LastInsertID: 0, StatusFlags: 0x0002},
			},
		}
	}
	req := mysql.Request{
		PacketBundle: mysql.PacketBundle{
			Header:  &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
			Message: &mysql.StmtExecutePacket{StatementID: 1, Parameters: params},
		},
	}
	req.SetStoredQuery(prepSQL)
	return &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.MySQL,
		Name:    name,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"type":     "mocks",
				"database": "shop",
				"user":     "app",
				"connID":   "c1",
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			MySQLRequests:    []mysql.Request{req},
			MySQLResponses:   []mysql.Response{resp},
		},
		TestModeInfo: models.TestModeInfo{
			ID:        int(sortOrd),
			SortOrder: sortOrd,
			Lifetime:  models.LifetimeSession,
		},
	}
}

func audit21ExecLive(prepSQL string, params []mysql.Parameter) (mysql.Request, *wire.DecodeContext) {
	req := mysql.Request{
		PacketBundle: mysql.PacketBundle{
			Header:  &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
			Message: &mysql.StmtExecutePacket{StatementID: 1, Parameters: params},
		},
	}
	req.SetStoredQuery(prepSQL)
	dc := &wire.DecodeContext{
		Database: "shop",
		Username: "app",
		PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{
			1: {StatementID: 1, NumParams: uint16(len(params))},
		},
		StmtIDToQuery: map[uint32]string{
			1: prepSQL,
		},
		NextStmtID: 1,
	}
	return req, dc
}

func audit21RowCol0(resp *mysql.Response) string {
	if resp == nil {
		return ""
	}
	if trs, ok := resp.Message.(*mysql.TextResultSet); ok && trs != nil && len(trs.Rows) > 0 && len(trs.Rows[0].Values) > 0 {
		return fmt.Sprint(trs.Rows[0].Values[0].Value)
	}
	return resp.Payload
}

func setupAudit21Env(
	t *testing.T,
	allMocks []*models.Mock,
	windows []models.TestWindow,
	t0, liveNow time.Time,
	openTest bool,
	budgetBytes int64,
) (
	mm *proxy.MockManager,
	diskLoads *atomic.Int64,
	shapeIndexScans *atomic.Int64,
) {
	t.Helper()
	poolNames := make([]string, 0, len(allMocks))
	for _, m := range allMocks {
		poolNames = append(poolNames, m.Name)
	}

	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), budgetBytes)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(64 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range allMocks {
		if err := disk.Add(m); err != nil {
			t.Fatalf("disk.Add(%s): %v", m.Name, err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	diskLoads = &atomic.Int64{}
	disk.SetOnLoad(func(*models.Mock) {
		diskLoads.Add(1)
	})
	shapeIndexScans = &atomic.Int64{}
	countedRangeKeys := func(kind models.Kind, keys []string, visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, k := range keys {
			if strings.HasPrefix(k, "my:s:") || strings.HasPrefix(k, "my:c:") {
				shapeIndexScans.Add(1)
				break
			}
		}
		return disk.RangeKeys(kind, keys, visit)
	}

	pw, err := proxy.NewExactPoolWindow(disk, budgetBytes, poolNames, false, t0, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	mm = proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	mm.SeedRecordedWindows(windows)
	mm.SetExactPoolWindow(pw)
	mm.SetRecordedAll(disk.RangeAll)
	mm.SetRecordingSource(countedRangeKeys)
	mm.SetAppStartRecordingSource(countedRangeKeys)
	mm.SetRecordedOfKind(disk.RangeKind)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(4*time.Hour))
	ks := dynamicval.NewKnownSet()
	ks.Freeze()
	mm.SetInboundOrigin(ks, false)
	for _, tc := range windows[:3] {
		mm.ServeExactTest(tc.TestCase, nil)
		mm.ReleaseExactTest(tc.TestCase, tc.End)
	}
	if openTest {
		mm.ServeExactWorker(poolNames)
		mm.ServeExactTest(windows[3].TestCase, nil)
	} else {
		mm.ServeExactPool("gap3", poolNames)
	}
	return mm, diskLoads, shapeIndexScans
}

// TestMySQL_Audit21_BareKeployPIIStamp_QuickPathsStayOn verifies AUDIT 21:
// a bare Spec.Metadata["keployPII"] stamp (empty Noise, empty ReqBodyNoise,
// empty keployPIIFields) MUST NOT disable MySQL ShapeBucketIndex, BodyKeyIndex,
// or writeUUIDRepeatBuilder, while genuinely request-masked mocks (Noise or
// keployPIIFields) remain Undecided / Marked.
func TestMySQL_Audit21_BareKeployPIIStamp_QuickPathsStayOn(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows, pauseAt := audit21Windows(t0)

	// 1. shape_bucket_300_bare_pii
	t.Run("shape_bucket_300_bare_pii", func(t *testing.T) {
		const prepSQL = "SELECT val FROM audit21_orders WHERE cust = ? AND reqid = ?"
		const nRecs = 300
		const nCust = 10

		buildRecs := func(bareStamp bool) []*models.Mock {
			out := make([]*models.Mock, 0, nRecs)
			for i := 0; i < nRecs; i++ {
				cust := fmt.Sprintf("cust-%02d", i%nCust)
				reqID := audit21UUID(200000 + i)
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				m := audit21ExecMock(
					fmt.Sprintf("sb-%03d", i),
					prepSQL,
					[]mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: cust},
						{Type: uint16(mysql.FieldTypeVarString), Value: reqID},
					},
					[]mysql.ColumnEntry{{Name: "val", Value: fmt.Sprintf("row-%s", cust)}},
					ts,
					int64(i+1),
				)
				if bareStamp {
					m.Spec.Metadata[mocknoise.PIIMetadataKey] = audit21BarePIIStamp
				}
				out = append(out, m)
			}
			return out
		}

		type outcome struct {
			recOK   bool
			recVal  string
			unrecOK bool
		}
		runMode := func(t *testing.T, openTest, bareStamp bool) outcome {
			t.Helper()
			recs := buildRecs(bareStamp)
			// budgetBytes=1 forces off-heap disk cohort so undecided fallback walks
			// are immediately caught by diskLoads and ShapeBucketSlowPathCalls.
			mm, diskLoads, shapeIndexScans := setupAudit21Env(t, recs, windows, t0, liveNow, openTest, 1)

			primeReq, primeDC := audit21ExecLive(prepSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: "cust-prime-unrec"},
				{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(990000)},
			})
			unrecReq, unrecDC := audit21ExecLive(prepSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: "cust-999"},
				{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(999999)},
			})
			recReq, recDC := audit21ExecLive(prepSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: "cust-00"},
				{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(200000)},
			})

			qBefore := replayer.MySQLShapeBucketQueryCallsForTest()
			slowBefore := replayer.MySQLShapeBucketSlowPathCallsForTest()

			// Call 1 primes the ShapeBucketIndex once on an unrecorded customer.
			// When !Undecided, ShapeBucketIndex streams the 300 recordings once and
			// returns NeverRecorded with 0 candidate hydrations (total loads <= nRecs).
			// When bare keployPII wrongly sets Undecided=true, it hydrates undecided
			// candidates on top of the 300-mock build scan (loads > nRecs).
			loadsBeforePrime := diskLoads.Load()
			if resp, ok, _, err := replayer.MatchForTest(ctx, logger, primeReq, mm, primeDC); err != nil || ok {
				t.Fatalf("open=%v bareStamp=%v prime unrecorded want refused, got ok=%v row=%q err=%v",
					openTest, bareStamp, ok, audit21RowCol0(resp), err)
			}
			loadsPrime := diskLoads.Load() - loadsBeforePrime

			// Call 2: unrecorded customer after prime must refuse via ShapeBucketIndex
			// in 0 disk reads and 0 slow-path calls.
			loadsBeforeUnrec := diskLoads.Load()
			_, okUnrec, _, errUnrec := replayer.MatchForTest(ctx, logger, unrecReq, mm, unrecDC)
			readsUnrec := diskLoads.Load() - loadsBeforeUnrec
			if errUnrec != nil {
				t.Fatalf("open=%v bareStamp=%v unrecorded err: %v", openTest, bareStamp, errUnrec)
			}

			// Call 3: recorded customer must be served identically.
			loadsBeforeRec := diskLoads.Load()
			respRec, okRec, missRec, errRec := replayer.MatchForTest(ctx, logger, recReq, mm, recDC)
			readsRec := diskLoads.Load() - loadsBeforeRec
			if errRec != nil {
				t.Fatalf("open=%v bareStamp=%v recorded err: %v", openTest, bareStamp, errRec)
			}

			qDelta := replayer.MySQLShapeBucketQueryCallsForTest() - qBefore
			slowDelta := replayer.MySQLShapeBucketSlowPathCallsForTest() - slowBefore
			scans := shapeIndexScans.Load()
			if scans > 1 {
				t.Fatalf("open=%v bareStamp=%v: shapeIndexScans=%d, want <= 1", openTest, bareStamp, scans)
			}
			if qDelta == 0 {
				t.Fatalf("open=%v bareStamp=%v: ShapeBucketQueryCalls delta=0, want > 0 (miss=%s)", openTest, bareStamp, missRec)
			}
			if slowDelta != 0 {
				t.Fatalf("open=%v bareStamp=%v: ShapeBucketSlowPathCalls delta=%d, want 0", openTest, bareStamp, slowDelta)
			}
			if loadsPrime > nRecs {
				t.Fatalf("open=%v bareStamp=%v: prime unrecorded customer loaded %d recordings (want <= %d build-only with 0 undecided hydrations; bare keployPII stamp set Undecided=true)",
					openTest, bareStamp, loadsPrime, nRecs)
			}
			if readsUnrec != 0 {
				t.Fatalf("open=%v bareStamp=%v: unrecorded customer read %d recordings from disk after index build, want 0 (bare stamp forced Undecided/walk)",
					openTest, bareStamp, readsUnrec)
			}
			if readsRec > 64 {
				t.Fatalf("open=%v bareStamp=%v: recorded customer read %d recordings from disk, want <= 64",
					openTest, bareStamp, readsRec)
			}
			return outcome{
				recOK:   okRec,
				recVal:  audit21RowCol0(respRec),
				unrecOK: okUnrec,
			}
		}

		for _, openTest := range []bool{false, true} {
			mode := "between"
			if openTest {
				mode = "open"
			}
			t.Run(mode, func(t *testing.T) {
				clean := runMode(t, openTest, false)
				if !clean.recOK || clean.recVal != "row-cust-00" {
					t.Fatalf("%s unstamped baseline: recorded customer want ok=true val=row-cust-00, got %+v", mode, clean)
				}
				if clean.unrecOK {
					t.Fatalf("%s unstamped baseline: unrecorded customer must be refused, got %+v", mode, clean)
				}
				stamped := runMode(t, openTest, true)
				if stamped != clean {
					t.Fatalf("%s bare-stamp vs unstamped mismatch: stamped=%+v clean=%+v", mode, stamped, clean)
				}
			})
		}
	})

	// 2. body_key_300_bare_pii
	t.Run("body_key_300_bare_pii", func(t *testing.T) {
		const prepSQL = "SELECT value FROM audit21_json_reads WHERE JSON_CONTAINS(?, tag) LIMIT 1"
		const nRecs = 300
		const recDay = "2026-12-28"
		const liveDay = "2026-12-29"

		buildRecs := func(bareStamp bool) []*models.Mock {
			out := make([]*models.Mock, 0, nRecs)
			for i := 0; i < nRecs; i++ {
				body := fmt.Sprintf(
					`{"request_id":"%s","filters":[{"field":"created_at","op":"gte","value":"%s"},{"field":"status","op":"eq","value":"open"}]}`,
					audit21UUID(300000+i), recDay,
				)
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				m := audit21ExecMock(
					fmt.Sprintf("bk-%03d", i),
					prepSQL,
					[]mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: body}},
					[]mysql.ColumnEntry{{Name: "value", Value: "own-open"}},
					ts,
					int64(i+1),
				)
				if bareStamp {
					m.Spec.Metadata[mocknoise.PIIMetadataKey] = audit21BarePIIStamp
				}
				out = append(out, m)
			}
			return out
		}

		type outcome struct {
			recOK   bool
			recVal  string
			unrecOK bool
		}
		runMode := func(t *testing.T, openTest, bareStamp bool) outcome {
			t.Helper()
			recs := buildRecs(bareStamp)
			mm, diskLoads, shapeIndexScans := setupAudit21Env(t, recs, windows, t0, liveNow, openTest, 1)

			primeBody := fmt.Sprintf(
				`{"request_id":"%s","filters":[{"field":"created_at","op":"gte","value":"%s"},{"field":"status","op":"eq","value":"open"}]}`,
				audit21UUID(910000), liveDay,
			)
			recBody := fmt.Sprintf(
				`{"request_id":"%s","filters":[{"field":"created_at","op":"gte","value":"%s"},{"field":"status","op":"eq","value":"open"}]}`,
				audit21UUID(910001), liveDay,
			)
			unrecBody := fmt.Sprintf(
				`{"request_id":"%s","filters":[{"field":"created_at","op":"gte","value":"%s"},{"field":"status","op":"eq","value":"closed"}]}`,
				audit21UUID(920000), liveDay,
			)
			primeReq, primeDC := audit21ExecLive(prepSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: primeBody}})
			recReq, recDC := audit21ExecLive(prepSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: recBody}})
			unrecReq, unrecDC := audit21ExecLive(prepSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: unrecBody}})

			b0, h0, _, fb0, _ := replayer.MySQLBodyKeyStatsForTest()
			if resp, ok, miss, err := replayer.MatchForTest(ctx, logger, primeReq, mm, primeDC); err != nil || !ok || audit21RowCol0(resp) != "own-open" {
				t.Fatalf("open=%v bareStamp=%v prime JSON call failed: ok=%v row=%q err=%v miss=%s",
					openTest, bareStamp, ok, audit21RowCol0(resp), err, miss)
			}

			loadsBeforeRec := diskLoads.Load()
			respRec, okRec, _, errRec := replayer.MatchForTest(ctx, logger, recReq, mm, recDC)
			readsRec := diskLoads.Load() - loadsBeforeRec
			if errRec != nil {
				t.Fatalf("open=%v bareStamp=%v recorded JSON err: %v", openTest, bareStamp, errRec)
			}

			loadsBeforeUnrec := diskLoads.Load()
			_, okUnrec, _, errUnrec := replayer.MatchForTest(ctx, logger, unrecReq, mm, unrecDC)
			readsUnrec := diskLoads.Load() - loadsBeforeUnrec
			if errUnrec != nil {
				t.Fatalf("open=%v bareStamp=%v unrecorded JSON err: %v", openTest, bareStamp, errUnrec)
			}

			b1, h1, _, fb1, _ := replayer.MySQLBodyKeyStatsForTest()
			if b1-b0 != 1 {
				t.Fatalf("open=%v bareStamp=%v: BodyKey builds delta=%d, want 1", openTest, bareStamp, b1-b0)
			}
			if h1-h0 <= 0 {
				t.Fatalf("open=%v bareStamp=%v: BodyKey KeyHits delta=%d, want > 0 (bare stamp forced Marked overflow/fallback)", openTest, bareStamp, h1-h0)
			}
			if fb1-fb0 != 0 {
				t.Fatalf("open=%v bareStamp=%v: BodyKey FallbackCalls delta=%d, want 0 (bare stamp forced Marked fallback)", openTest, bareStamp, fb1-fb0)
			}
			if scans := shapeIndexScans.Load(); scans > 1 {
				t.Fatalf("open=%v bareStamp=%v: shapeIndexScans=%d, want <= 1", openTest, bareStamp, scans)
			}
			if readsRec > 64 {
				t.Fatalf("open=%v bareStamp=%v: recorded JSON read %d recordings from disk after prime, want <= 64", openTest, bareStamp, readsRec)
			}
			if readsUnrec > 64 {
				t.Fatalf("open=%v bareStamp=%v: unrecorded JSON read %d recordings from disk after prime, want <= 64", openTest, bareStamp, readsUnrec)
			}
			return outcome{
				recOK:   okRec,
				recVal:  audit21RowCol0(respRec),
				unrecOK: okUnrec,
			}
		}

		for _, openTest := range []bool{false, true} {
			mode := "between"
			if openTest {
				mode = "open"
			}
			t.Run(mode, func(t *testing.T) {
				clean := runMode(t, openTest, false)
				if !clean.recOK || clean.recVal != "own-open" {
					t.Fatalf("%s unstamped baseline: recorded JSON want ok=true val=own-open, got %+v", mode, clean)
				}
				if clean.unrecOK {
					t.Fatalf("%s unstamped baseline: unrecorded JSON filter must be refused, got %+v", mode, clean)
				}
				stamped := runMode(t, openTest, true)
				if stamped != clean {
					t.Fatalf("%s bare-stamp vs unstamped mismatch: stamped=%+v clean=%+v", mode, stamped, clean)
				}
			})
		}
	})

	// 3. write_uuid_repeat_300_bare_pii
	t.Run("write_uuid_repeat_300_bare_pii", func(t *testing.T) {
		const prepSQL = "INSERT INTO audit21_orders_log(cust, reqid) VALUES (?, ?)"
		const nRecs = 300
		recCust := audit21UUID(400001)

		buildRecs := func(bareStamp bool) []*models.Mock {
			out := make([]*models.Mock, 0, nRecs)
			for i := 0; i < nRecs; i++ {
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				m := audit21ExecMock(
					fmt.Sprintf("wr-%03d", i),
					prepSQL,
					[]mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: recCust},
						{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(500000 + i)},
					},
					nil, // bare OK packet
					ts,
					int64(i+1),
				)
				if bareStamp {
					m.Spec.Metadata[mocknoise.PIIMetadataKey] = audit21BarePIIStamp
				}
				out = append(out, m)
			}
			return out
		}

		type outcome struct {
			newCustOK bool
			recCustOK bool
		}
		runMode := func(t *testing.T, openTest, bareStamp bool) outcome {
			t.Helper()
			recs := buildRecs(bareStamp)
			mm, _, _ := setupAudit21Env(t, recs, windows, t0, liveNow, openTest, 64<<20)

			newCustReq, newCustDC := audit21ExecLive(prepSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(980001)},
				{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(980002)},
			})
			recCustReq, recCustDC := audit21ExecLive(prepSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: recCust},
				{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(990001)},
			})

			respNew, okNew, _, errNew := replayer.MatchForTest(ctx, logger, newCustReq, mm, newCustDC)
			if errNew != nil {
				t.Fatalf("open=%v bareStamp=%v brand-new cust write err: %v", openTest, bareStamp, errNew)
			}
			respRec, okRec, missRec, errRec := replayer.MatchForTest(ctx, logger, recCustReq, mm, recCustDC)
			if errRec != nil {
				t.Fatalf("open=%v bareStamp=%v recorded cust write err: %v", openTest, bareStamp, errRec)
			}
			if !okRec || respRec == nil {
				t.Fatalf("open=%v bareStamp=%v: recorded cust + new reqid must be confirmed, got ok=%v miss=%s",
					openTest, bareStamp, okRec, missRec)
			}
			return outcome{
				newCustOK: okNew && respNew != nil,
				recCustOK: okRec && respRec != nil,
			}
		}

		for _, openTest := range []bool{false, true} {
			mode := "between"
			if openTest {
				mode = "open"
			}
			t.Run(mode, func(t *testing.T) {
				clean := runMode(t, openTest, false)
				if clean.newCustOK {
					t.Fatalf("%s unstamped baseline: brand-new cust UUID write must be refused", mode)
				}
				if !clean.recCustOK {
					t.Fatalf("%s unstamped baseline: recorded cust + new reqid write must be confirmed", mode)
				}
				stamped := runMode(t, openTest, true)
				if stamped.newCustOK {
					t.Fatalf("%s bare-stamp: brand-new cust UUID write was CONFIRMED (writeUUIDRepeatBuilder disabled by bare keployPII stamp!), want refused", mode)
				}
				if stamped != clean {
					t.Fatalf("%s bare-stamp vs unstamped mismatch: stamped=%+v clean=%+v", mode, stamped, clean)
				}
			})
		}
	})

	// 4. real_masked_fields_still_undecided (negative control — must PASS both
	//    on unmodified fd00bdea44 AND after switching to HasMaskedValues /
	//    request-side masking).
	t.Run("real_masked_fields_still_undecided", func(t *testing.T) {
		const jsonSQL = "SELECT val FROM audit21_neg_json WHERE JSON_CONTAINS(payload, ?) LIMIT 1"
		const writeSQL = "INSERT INTO audit21_neg_write(customer_id, note) VALUES (?, ?)"
		const fakeEmail = "redacted@example.invalid"

		cases := []struct {
			name         string
			apply        func(m *models.Mock)
			checkWriteOk bool // true when Noise regex allows live replacement without external remasker
		}{
			{
				name: "request_noise_pattern",
				apply: func(m *models.Mock) {
					m.Noise = []string{"^redacted@example\\.invalid$"}
				},
				checkWriteOk: true,
			},
			{
				name: "keployPII_with_request_keployPIIFields",
				apply: func(m *models.Mock) {
					m.Spec.Metadata[mocknoise.PIIMetadataKey] = audit21BarePIIStamp
					m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: body.email"
				},
			},
			{
				name: "keployPIIFields_without_stamp",
				apply: func(m *models.Mock) {
					m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: body.email"
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				// (a) 300 compound JSON reads with real request-side mask -> BodyKey
				//     MUST still mark them Marked=true (overflowing 256 -> FallbackCalls > 0, KeyHits == 0).
				recs := make([]*models.Mock, 0, 300)
				for i := 0; i < 300; i++ {
					body := fmt.Sprintf(
						`{"request_id":"%s","email":"%s","filters":[{"field":"status","op":"eq","value":"open"}]}`,
						audit21UUID(600000+i), fakeEmail,
					)
					m := audit21ExecMock(
						fmt.Sprintf("neg-bk-%03d", i),
						jsonSQL,
						[]mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: body}},
						[]mysql.ColumnEntry{{Name: "val", Value: "neg-row"}},
						pauseAt[i%len(pauseAt)].Add(time.Duration(i)*time.Millisecond),
						int64(i+1),
					)
					tc.apply(m)
					recs = append(recs, m)
				}
				mm, diskLoads, _ := setupAudit21Env(t, recs, windows, t0, liveNow, false, 1)

				liveBody := fmt.Sprintf(
					`{"request_id":"%s","email":"%s","filters":[{"field":"status","op":"eq","value":"open"}]}`,
					audit21UUID(950000), fakeEmail,
				)
				liveReq, liveDC := audit21ExecLive(jsonSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: liveBody}})
				b0, h0, _, _, _ := replayer.MySQLBodyKeyStatsForTest()
				loadsBefore := diskLoads.Load()
				_, _, _, err := replayer.MatchForTest(ctx, logger, liveReq, mm, liveDC)
				if err != nil {
					t.Fatalf("%s JSON match err: %v", tc.name, err)
				}
				loadsCall1 := diskLoads.Load() - loadsBefore
				b1, h1, _, _, _ := replayer.MySQLBodyKeyStatsForTest()
				if b1-b0 != 1 {
					t.Fatalf("%s: expected BodyKey build=1, got %d", tc.name, b1-b0)
				}
				if h1-h0 != 0 {
					t.Fatalf("%s: real request-masked mocks must stay Marked=true (want KeyHits==0, got hits=%d)",
						tc.name, h1-h0)
				}

				// (b) ShapeBucket undecided check: real request-masked mocks must hydrate
				//     undecided candidates on top of the 300-mock build scan (loads > 300),
				//     proving Undecided=true (never 0-hydration NeverRecorded).
				if loadsCall1 <= 300 {
					t.Fatalf("%s: real request-masked mocks must stay Undecided=true (got %d total disk loads on call 1, want > 300)",
						tc.name, loadsCall1)
				}

				// (c) Masked write peer check (Noise): cust2 recorded with request-side fake
				//     must still be answered when live sends an unmasked value.
				if tc.checkWriteOk {
					cust1 := audit21UUID(650001)
					cust2 := audit21UUID(650002)
					wMocks := make([]*models.Mock, 0, 21)
					for i := 0; i < 20; i++ {
						wMocks = append(wMocks, audit21ExecMock(
							fmt.Sprintf("neg-w-%02d", i),
							writeSQL,
							[]mysql.Parameter{
								{Type: uint16(mysql.FieldTypeVarString), Value: cust1},
								{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("plain-%02d", i)},
							},
							nil,
							pauseAt[0].Add(time.Duration(i)*time.Millisecond),
							int64(i+1),
						))
					}
					mPeer := audit21ExecMock(
						"neg-w-cust2",
						writeSQL,
						[]mysql.Parameter{
							{Type: uint16(mysql.FieldTypeVarString), Value: cust2},
							{Type: uint16(mysql.FieldTypeVarString), Value: fakeEmail},
						},
						nil,
						pauseAt[0].Add(25*time.Millisecond),
						21,
					)
					tc.apply(mPeer)
					wMocks = append(wMocks, mPeer)

					wMM, _, _ := setupAudit21Env(t, wMocks, windows, t0, liveNow, false, 64<<20)
					wReq, wDC := audit21ExecLive(writeSQL, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: cust2},
						{Type: uint16(mysql.FieldTypeVarString), Value: "alice@real-customer.org"},
					})
					resp, ok, miss, err := replayer.MatchForTest(ctx, logger, wReq, wMM, wDC)
					if err != nil || !ok || resp == nil {
						t.Fatalf("%s: masked write peer cust2 must be answered, got ok=%v err=%v miss=%s", tc.name, ok, err, miss)
					}
				}
			})
		}
	})
}

// TestMySQL_Q17_StampParity_RandomCalls verifies INBOX 05:03 #3 (AUDIT 22 —
// Q17 STAMP PARITY): the exact same seeded random calls (reads, writes,
// heartbeats, recorded customer, never-recorded customer, moved date, new
// pod/host name, app-made key, shape recorded once) against the same >256
// recording pool under THREE metadata modes:
//
//	(i)   without stamp (clean recordings),
//	(ii)  with the bare keployPII stamp only,
//	(iii) with a masked field ONLY in the answer (fake email in response packet,
//	      keployPII + keployPIIFields="email: mysql.email" + anchored Noise on
//	      the response fake, while request bytes contain zero masked values),
//
// across BOTH between-tests and open-test states AND BOTH 1 caller and 200
// concurrent callers:
//   - verdict AND served recording name are IDENTICAL across (i), (ii), (iii),
//   - never-recorded customer is REFUSED in all three modes,
//   - quick path stays ON (builds == 1, KeyHits > 0, 0 BodyKey fallbacks, 0 slow-path walks).
func TestMySQL_Q17_StampParity_RandomCalls(t *testing.T) {
	withoutViewVerify(t)
	ctx := context.Background()
	logger := zap.NewNop()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows, pauseAt := audit21Windows(t0)

	const (
		sqlReadPlain  = "SELECT rec, email FROM q17_orders WHERE cust = ? AND reqid = ?"
		sqlReadJSON   = "SELECT rec, email FROM q17_json_reads WHERE JSON_CONTAINS(?, tag) LIMIT 1"
		sqlReadOnce   = "SELECT rec, email FROM q17_once_read WHERE cust = ? AND made < ?"
		sqlWriteRep   = "INSERT INTO q17_write_rep(customer_id, order_id, made) VALUES (?, ?, ?)"
		sqlWriteAppID = "INSERT INTO q17_write_appid(event_id, made) VALUES (?, ?)"
		sqlWritePod   = "UPDATE q17_heartbeats SET pod_name = ?, updated_at = ? WHERE service = ?"
		sqlWriteOnce  = "INSERT INTO q17_once_write(id, made) VALUES (?, ?)"

		recDay          = "2026-12-28"
		liveDay         = "2026-12-29"
		cleanEmail      = "alice@example.com"
		maskedRespEmail = "redacted@example.invalid"
		// 6 customers x 50 recs = 300: 50 > 32 (GiantBucket -> BodyKeyIndex) and
		// 50 <= 64 (bodyKeySmallBucketCap -> inline bucket, 0 non-uniform fallback).
		nCust = 6
	)

	recWriteCust := audit21UUID(610001)
	onceReadCust := audit21UUID(610002)

	type stampMode int
	const (
		modeUnstamped stampMode = iota
		modeBareStamp
		modeAnswerOnlyMask
		modeSecretNoiseNonRequest
	)
	modeNames := [...]string{"unstamped", "bare_pii_stamp", "answer_only_masked", "secret_noise_non_request"}

	buildPool := func(sm stampMode) []*models.Mock {
		var mocks []*models.Mock
		seq := int64(1)
		applyMode := func(m *models.Mock, isRead bool) {
			switch sm {
			case modeUnstamped:
			case modeBareStamp:
				m.Spec.Metadata[mocknoise.PIIMetadataKey] = audit21BarePIIStamp
			case modeAnswerOnlyMask:
				m.Spec.Metadata[mocknoise.PIIMetadataKey] = audit21BarePIIStamp
				if isRead {
					m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: mysql.email"
					m.Spec.Metadata[mocknoise.PIINoiseMetadataKey] = "1"
					m.Noise = []string{"^redacted@example\\.invalid$"}
				}
			case modeSecretNoiseNonRequest:
				// Default secret redactor (INBOX 05:08 #5 / 05:12 #1): anchored
				// Noise pattern only (no keployPII / keployRedaction), where the
				// redacted secret is in the answer and not in the SQL request.
				if isRead {
					m.Noise = []string{"^Bearer REDACTED_SECRET_TOKEN_0001$"}
				}
			}
		}
		emailVal := cleanEmail
		switch sm {
		case modeAnswerOnlyMask:
			emailVal = maskedRespEmail
		case modeSecretNoiseNonRequest:
			emailVal = "Bearer REDACTED_SECRET_TOKEN_0001"
		}

		// 300 plain ShapeBucket reads (3 repeating customers x 100)
		for i := 0; i < 300; i++ {
			ci := i % nCust
			name := fmt.Sprintf("q17-plain-c%d-%03d", ci, i)
			ts := pauseAt[i%len(pauseAt)].Add(time.Duration(seq) * time.Millisecond)
			m := audit21ExecMock(
				name, sqlReadPlain,
				[]mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("cust-%02d", ci)},
					{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(710000 + i)},
				},
				[]mysql.ColumnEntry{
					{Name: "rec", Value: name},
					{Name: "email", Value: emailVal},
				},
				ts, seq,
			)
			applyMode(m, true)
			mocks = append(mocks, m)
			seq++
		}

		// 300 compound JSON BodyKey reads (6 repeating customers x 50)
		for i := 0; i < 300; i++ {
			ci := i % nCust
			name := fmt.Sprintf("q17-json-c%d-%03d", ci, i)
			ts := pauseAt[i%len(pauseAt)].Add(time.Duration(seq) * time.Millisecond)
			body := fmt.Sprintf(
				`{"request_id":"%s","filters":[{"field":"created_at","op":"gte","value":"%s"},{"field":"tenant","op":"eq","value":"t-%02d"}]}`,
				audit21UUID(720000+i), recDay, ci,
			)
			m := audit21ExecMock(
				name, sqlReadJSON,
				[]mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: body},
				},
				[]mysql.ColumnEntry{
					{Name: "rec", Value: fmt.Sprintf("q17-json-c%d", ci)},
					{Name: "email", Value: emailVal},
				},
				ts, seq,
			)
			applyMode(m, true)
			mocks = append(mocks, m)
			seq++
		}

		// Shape recorded ONCE (read)
		{
			name := "q17-read-once"
			m := audit21ExecMock(
				name, sqlReadOnce,
				[]mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: onceReadCust},
					{Type: uint16(mysql.FieldTypeVarString), Value: recDay},
				},
				[]mysql.ColumnEntry{
					{Name: "rec", Value: name},
					{Name: "email", Value: emailVal},
				},
				pauseAt[0].Add(time.Duration(seq)*time.Millisecond), seq,
			)
			applyMode(m, true)
			mocks = append(mocks, m)
			seq++
		}

		// 300 bare-OK repeating-customer writes (writeUUIDRepeat > 256)
		for i := 0; i < 300; i++ {
			name := fmt.Sprintf("q17-wrep-%03d", i)
			ts := pauseAt[i%len(pauseAt)].Add(time.Duration(seq) * time.Millisecond)
			m := audit21ExecMock(
				name, sqlWriteRep,
				[]mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: recWriteCust},
					{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(740000 + i)},
					{Type: uint16(mysql.FieldTypeVarString), Value: recDay},
				},
				nil, ts, seq,
			)
			applyMode(m, false)
			mocks = append(mocks, m)
			seq++
		}

		// 40 app-made distinct-UUID writes
		for i := 0; i < 40; i++ {
			name := fmt.Sprintf("q17-wapp-%02d", i)
			ts := pauseAt[i%len(pauseAt)].Add(time.Duration(seq) * time.Millisecond)
			m := audit21ExecMock(
				name, sqlWriteAppID,
				[]mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(750000 + i)},
					{Type: uint16(mysql.FieldTypeVarString), Value: recDay},
				},
				nil, ts, seq,
			)
			applyMode(m, false)
			mocks = append(mocks, m)
			seq++
		}

		// 4 heartbeat writes with distinct pod/host names
		for i := 0; i < 4; i++ {
			name := fmt.Sprintf("q17-pod-%d", i)
			ts := pauseAt[i%len(pauseAt)].Add(time.Duration(seq) * time.Millisecond)
			m := audit21ExecMock(
				name, sqlWritePod,
				[]mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("api-pod-rec-%d", i)},
					{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-28 12:00:00"},
					{Type: uint16(mysql.FieldTypeVarString), Value: "checkout"},
				},
				nil, ts, seq,
			)
			applyMode(m, false)
			mocks = append(mocks, m)
			seq++
		}

		// Shape recorded ONCE (write)
		{
			name := "q17-write-once"
			m := audit21ExecMock(
				name, sqlWriteOnce,
				[]mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(760001)},
					{Type: uint16(mysql.FieldTypeVarString), Value: recDay},
				},
				nil, pauseAt[0].Add(time.Duration(seq)*time.Millisecond), seq,
			)
			applyMode(m, false)
			mocks = append(mocks, m)
		}
		return mocks
	}

	type callSpec struct {
		desc       string
		sql        string
		params     []mysql.Parameter
		isRead     bool
		isUnrec    bool
		wantPrefix string // non-empty for recorded reads to verify no cross-customer row
	}

	makeCalls := func(seed int64, count int, concurrent bool) []callSpec {
		rng := rand.New(rand.NewSource(seed))
		calls := make([]callSpec, 0, count)
		emittedReadOnce := false
		emittedWriteOnce := false
		for step := 0; step < count; step++ {
			kind := rng.Intn(9)
			// In a concurrent 200-caller open-test burst, shapes recorded ONCE
			// are single-use: multiple concurrent callers racing for the same
			// single mock would produce schedule-dependent winners. Emit each
			// once per concurrent burst so parity across modes is deterministic.
			if concurrent && kind == 4 && emittedReadOnce {
				kind = 0
			}
			if concurrent && kind == 8 && step%2 != 0 && emittedWriteOnce {
				kind = 0
			}
			switch kind {
			case 0: // Plain read: recorded customer
				ci := rng.Intn(nCust)
				recIdx := ci + nCust*(rng.Intn(10))
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_plain_read_rec_c%d", step, ci),
					sql:  sqlReadPlain,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("cust-%02d", ci)},
						{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(710000 + recIdx)},
					},
					isRead:     true,
					wantPrefix: fmt.Sprintf("q17-plain-c%d-", ci),
				})
			case 1: // Plain read: never-recorded customer -> refused
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_plain_read_unrec", step),
					sql:  sqlReadPlain,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("cust-never-%03d", step)},
						{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(810000 + step)},
					},
					isRead:  true,
					isUnrec: true,
				})
			case 2: // JSON read: recorded tenant with fresh request_id + moved date
				ci := rng.Intn(nCust)
				body := fmt.Sprintf(
					`{"request_id":"%s","filters":[{"field":"created_at","op":"gte","value":"%s"},{"field":"tenant","op":"eq","value":"t-%02d"}]}`,
					audit21UUID(820000+step), liveDay, ci,
				)
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_json_read_rec_c%d", step, ci),
					sql:  sqlReadJSON,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: body},
					},
					isRead:     true,
					wantPrefix: fmt.Sprintf("q17-json-c%d", ci),
				})
			case 3: // JSON read: never-recorded tenant -> refused
				body := fmt.Sprintf(
					`{"request_id":"%s","filters":[{"field":"created_at","op":"gte","value":"%s"},{"field":"tenant","op":"eq","value":"t-never-%03d"}]}`,
					audit21UUID(840000+step), liveDay, step,
				)
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_json_read_unrec", step),
					sql:  sqlReadJSON,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: body},
					},
					isRead:  true,
					isUnrec: true,
				})
			case 4: // Shape recorded ONCE (read with moved date)
				emittedReadOnce = true
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_read_once", step),
					sql:  sqlReadOnce,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: onceReadCust},
						{Type: uint16(mysql.FieldTypeVarString), Value: liveDay},
					},
					isRead:     true,
					wantPrefix: "q17-read-once",
				})
			case 5: // Repeating-customer write: recorded customer + fresh order_id + moved date
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_write_rep_rec", step),
					sql:  sqlWriteRep,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: recWriteCust},
						{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(860000 + step)},
						{Type: uint16(mysql.FieldTypeVarString), Value: liveDay},
					},
				})
			case 6: // Repeating-customer write: never-recorded customer -> refused
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_write_rep_unrec", step),
					sql:  sqlWriteRep,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(870000 + step)},
						{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(880000 + step)},
						{Type: uint16(mysql.FieldTypeVarString), Value: liveDay},
					},
					isUnrec: true,
				})
			case 7: // App-made key write (distinct UUID + moved date)
				calls = append(calls, callSpec{
					desc: fmt.Sprintf("step%d_write_appid", step),
					sql:  sqlWriteAppID,
					params: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(890000 + step)},
						{Type: uint16(mysql.FieldTypeVarString), Value: liveDay},
					},
				})
			case 8: // Heartbeat new pod/host name + moved date, or shape recorded ONCE write
				if step%2 == 0 {
					calls = append(calls, callSpec{
						desc: fmt.Sprintf("step%d_heartbeat_new_pod", step),
						sql:  sqlWritePod,
						params: []mysql.Parameter{
							{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("api-pod-live-%03d", step)},
							{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-29 12:00:00"},
							{Type: uint16(mysql.FieldTypeVarString), Value: "checkout"},
						},
					})
				} else {
					emittedWriteOnce = true
					calls = append(calls, callSpec{
						desc: fmt.Sprintf("step%d_write_once", step),
						sql:  sqlWriteOnce,
						params: []mysql.Parameter{
							{Type: uint16(mysql.FieldTypeVarString), Value: audit21UUID(900000 + step)},
							{Type: uint16(mysql.FieldTypeVarString), Value: liveDay},
						},
					})
				}
			}
		}
		return calls
	}

	type callResult struct {
		ok      bool
		recName string
		miss    string
	}
	type runStats struct {
		slowDelta int64
		bkBuilds  int64
		bkHits    int64
		bkFB      int64
	}

	runSeq := func(t *testing.T, openTest bool, sm stampMode, calls []callSpec) ([]callResult, map[string]bool, runStats) {
		t.Helper()
		mocks := buildPool(sm)
		mm, _, _ := setupAudit21Env(t, mocks, windows, t0, liveNow, openTest, 1)
		slowBefore := replayer.MySQLShapeBucketSlowPathCallsForTest()
		bkB0, bkH0, _, bkFB0, _ := replayer.MySQLBodyKeyStatsForTest()

		out := make([]callResult, len(calls))
		for i, cs := range calls {
			req, dc := audit21ExecLive(cs.sql, cs.params)
			resp, ok, miss, err := replayer.MatchForTest(ctx, logger, req, mm, dc)
			if err != nil {
				t.Fatalf("mode=%s open=%v %s err: %v", modeNames[sm], openTest, cs.desc, err)
			}
			recName := ""
			if ok && cs.isRead {
				recName = audit21RowCol0(resp)
			}
			if cs.isUnrec && ok {
				t.Errorf("mode=%s open=%v %s: never-recorded customer was ANSWERED (rec=%q), want REFUSED",
					modeNames[sm], openTest, cs.desc, recName)
			}
			if ok && cs.wantPrefix != "" && !strings.HasPrefix(recName, cs.wantPrefix) {
				t.Errorf("mode=%s open=%v %s: wrong-customer row %q (want prefix %q)",
					modeNames[sm], openTest, cs.desc, recName, cs.wantPrefix)
			}
			out[i] = callResult{ok: ok, recName: recName, miss: miss}
		}
		spent := make(map[string]bool, len(mocks))
		for _, m := range mocks {
			spent[m.Name] = mm.MockSpent(m.Name)
		}
		bkB1, bkH1, _, bkFB1, _ := replayer.MySQLBodyKeyStatsForTest()
		return out, spent, runStats{
			slowDelta: replayer.MySQLShapeBucketSlowPathCallsForTest() - slowBefore,
			bkBuilds:  bkB1 - bkB0,
			bkHits:    bkH1 - bkH0,
			bkFB:      bkFB1 - bkFB0,
		}
	}

	runConcurrent200 := func(t *testing.T, openTest bool, sm stampMode, calls []callSpec) ([]callResult, runStats) {
		t.Helper()
		mocks := buildPool(sm)
		mm, _, _ := setupAudit21Env(t, mocks, windows, t0, liveNow, openTest, 64<<20)
		slowBefore := replayer.MySQLShapeBucketSlowPathCallsForTest()
		bkB0, bkH0, _, bkFB0, _ := replayer.MySQLBodyKeyStatsForTest()

		out := make([]callResult, len(calls))
		errs := make([]error, len(calls))
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i, cs := range calls {
			wg.Add(1)
			go func(idx int, c callSpec) {
				defer wg.Done()
				<-start
				req, dc := audit21ExecLive(c.sql, c.params)
				resp, ok, miss, err := replayer.MatchForTest(ctx, logger, req, mm, dc)
				if err != nil {
					errs[idx] = err
					return
				}
				recName := ""
				if ok && c.isRead {
					recName = audit21RowCol0(resp)
				}
				out[idx] = callResult{ok: ok, recName: recName, miss: miss}
			}(i, cs)
		}
		close(start)
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("200c mode=%s open=%v %s err: %v", modeNames[sm], openTest, calls[i].desc, err)
			}
			cs := calls[i]
			if cs.isUnrec && out[i].ok {
				t.Errorf("200c mode=%s open=%v %s: never-recorded customer was ANSWERED (rec=%q), want REFUSED",
					modeNames[sm], openTest, cs.desc, out[i].recName)
			}
			if out[i].ok && cs.wantPrefix != "" && !strings.HasPrefix(out[i].recName, cs.wantPrefix) {
				t.Errorf("200c mode=%s open=%v %s: wrong-customer row %q (want prefix %q)",
					modeNames[sm], openTest, cs.desc, out[i].recName, cs.wantPrefix)
			}
		}
		bkB1, bkH1, _, bkFB1, _ := replayer.MySQLBodyKeyStatsForTest()
		return out, runStats{
			slowDelta: replayer.MySQLShapeBucketSlowPathCallsForTest() - slowBefore,
			bkBuilds:  bkB1 - bkB0,
			bkHits:    bkH1 - bkH0,
			bkFB:      bkFB1 - bkFB0,
		}
	}

	seqCalls := makeCalls(20261229, 64, false)
	concCalls := makeCalls(20261230, 200, true)

	for _, openTest := range []bool{false, true} {
		state := "between"
		if openTest {
			state = "open"
		}

		t.Run(state+"_1_caller", func(t *testing.T) {
			var results [4][]callResult
			var spents [4]map[string]bool
			for _, sm := range []stampMode{modeUnstamped, modeBareStamp, modeAnswerOnlyMask, modeSecretNoiseNonRequest} {
				res, spent, st := runSeq(t, openTest, sm, seqCalls)
				results[sm] = res
				spents[sm] = spent
				if st.slowDelta != 0 {
					t.Errorf("%s 1c mode=%s: ShapeBucket slowPath=%d, want 0", state, modeNames[sm], st.slowDelta)
				}
				if st.bkBuilds != 1 {
					t.Errorf("%s 1c mode=%s: BodyKey builds=%d, want 1", state, modeNames[sm], st.bkBuilds)
				}
				if st.bkHits <= 0 {
					t.Errorf("%s 1c mode=%s: BodyKey hits=%d, want > 0", state, modeNames[sm], st.bkHits)
				}
				if st.bkFB != 0 {
					t.Errorf("%s 1c mode=%s: BodyKey fallbacks=%d, want 0", state, modeNames[sm], st.bkFB)
				}
			}
			for _, sm := range []stampMode{modeBareStamp, modeAnswerOnlyMask, modeSecretNoiseNonRequest} {
				for i, cs := range seqCalls {
					if results[sm][i].ok != results[modeUnstamped][i].ok || results[sm][i].recName != results[modeUnstamped][i].recName {
						t.Errorf("%s 1c %s parity mismatch (%s vs unstamped): got={ok:%v rec:%q} want={ok:%v rec:%q}",
							state, cs.desc, modeNames[sm], results[sm][i].ok, results[sm][i].recName, results[modeUnstamped][i].ok, results[modeUnstamped][i].recName)
					}
				}
				for name, wantSpent := range spents[modeUnstamped] {
					if spents[sm][name] != wantSpent {
						t.Errorf("%s 1c spent mismatch on %s (%s vs unstamped): got=%v want=%v",
							state, name, modeNames[sm], spents[sm][name], wantSpent)
						break
					}
				}
			}
		})

		t.Run(state+"_200_callers", func(t *testing.T) {
			var results [4][]callResult
			for _, sm := range []stampMode{modeUnstamped, modeBareStamp, modeAnswerOnlyMask, modeSecretNoiseNonRequest} {
				res, st := runConcurrent200(t, openTest, sm, concCalls)
				results[sm] = res
				if st.slowDelta != 0 {
					t.Errorf("%s 200c mode=%s: ShapeBucket slowPath=%d, want 0", state, modeNames[sm], st.slowDelta)
				}
				if st.bkBuilds != 1 {
					t.Errorf("%s 200c mode=%s: BodyKey builds=%d, want 1", state, modeNames[sm], st.bkBuilds)
				}
				if st.bkHits <= 0 {
					t.Errorf("%s 200c mode=%s: BodyKey hits=%d, want > 0", state, modeNames[sm], st.bkHits)
				}
				if st.bkFB != 0 {
					t.Errorf("%s 200c mode=%s: BodyKey fallbacks=%d, want 0", state, modeNames[sm], st.bkFB)
				}
			}
			for _, sm := range []stampMode{modeBareStamp, modeAnswerOnlyMask, modeSecretNoiseNonRequest} {
				for i, cs := range concCalls {
					if results[sm][i].ok != results[modeUnstamped][i].ok {
						t.Errorf("%s 200c %s verdict mismatch (%s vs unstamped): got ok=%v(miss=%q) want ok=%v(miss=%q)",
							state, cs.desc, modeNames[sm], results[sm][i].ok, results[sm][i].miss, results[modeUnstamped][i].ok, results[modeUnstamped][i].miss)
					}
				}
			}
		})
	}
}
