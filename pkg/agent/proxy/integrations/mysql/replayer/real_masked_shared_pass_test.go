package replayer_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

func mkRealMaskedExecSelectMock(name, query, custUUID, maskedEmail, rowVal string, ts time.Time, sortOrd int64) *models.Mock {
	req := mysql.Request{
		PacketBundle: mysql.PacketBundle{
			Header: &mysql.PacketInfo{
				Header: &mysql.Header{PayloadLength: 64, SequenceID: 0},
				Type:   "COM_STMT_EXECUTE",
			},
			Message: &mysql.StmtExecutePacket{
				StatementID: 1,
				Parameters: []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: custUUID},
					{Type: uint16(mysql.FieldTypeVarString), Value: maskedEmail},
				},
			},
		},
	}
	req.SetStoredQuery(query)
	m := &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.MySQL,
		Name:    name,
		Noise:   []string{`^redacted@example\.invalid$`},
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"database":                     "shop",
				"connID":                       "c1",
				mocknoise.PIIMetadataKey:       "v1:deadbeef",
				mocknoise.PIIFieldsMetadataKey: "email: mysql.email",
			},
			MySQLRequests: []mysql.Request{req},
			MySQLResponses: []mysql.Response{
				{
					PacketBundle: mysql.PacketBundle{
						Header: &mysql.PacketInfo{
							Header: &mysql.Header{PayloadLength: uint32(len(rowVal) + 8), SequenceID: 1},
							Type:   "TextResultSet",
						},
						Message: &mysql.TextResultSet{
							Columns: []*mysql.ColumnDefinition41{
								{Name: "value", Type: byte(mysql.FieldTypeVarString)},
							},
							Rows: []*mysql.TextRow{
								{Values: []mysql.ColumnEntry{{Name: "value", Value: rowVal}}},
							},
						},
					},
				},
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
		},
		TestModeInfo: models.TestModeInfo{
			ID:        int(sortOrd),
			SortOrder: sortOrd,
			Lifetime:  models.LifetimeSession,
		},
	}
	return m
}

func mkRealMaskedExecSelectLive(query, custUUID, liveEmail string) (mysql.Request, *wire.DecodeContext) {
	req := mysql.Request{
		PacketBundle: mysql.PacketBundle{
			Header: &mysql.PacketInfo{
				Header: &mysql.Header{PayloadLength: 64, SequenceID: 0},
				Type:   "COM_STMT_EXECUTE",
			},
			Message: &mysql.StmtExecutePacket{
				StatementID: 1,
				Parameters: []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: custUUID},
					{Type: uint16(mysql.FieldTypeVarString), Value: liveEmail},
				},
			},
		},
	}
	req.SetStoredQuery(query)
	dc := &wire.DecodeContext{
		Database:      "shop",
		StmtIDToQuery: map[uint32]string{1: query},
	}
	return req, dc
}

// TestMySQL_0501_RealMaskedRequest_200CallersOneSharedPass verifies that when
// every recording in a >256 off-heap shape carries a REAL masked request value
// (e.g. a masked email in WHERE cust = ? AND email = ? so HasMaskedRequestValues
// is true and ShapeBucketIndex records every mock as Undecided), 200 concurrent
// callers with distinct never-recorded customer UUIDs share ONE batched pass
// (bounded disk loads, zero per-caller slow-path walks, 200/200 refused with 0
// foreign rows), while a recorded customer with a different live email still
// receives its exact recorded row.
func TestMySQL_0501_RealMaskedRequest_200CallersOneSharedPass(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "tc-1", Start: t0, End: t0.Add(2 * time.Second)},
		{TestCase: "tc-2", Start: t0.Add(5 * time.Second), End: t0.Add(7 * time.Second)},
		{TestCase: "tc-3", Start: t0.Add(10 * time.Second), End: t0.Add(12 * time.Second)},
		{TestCase: "tc-4", Start: t0.Add(20 * time.Second), End: t0.Add(25 * time.Second)},
	}

	const (
		numRecs     = 300
		numCallers  = 200
		maskedEmail = "redacted@example.invalid"
		execQuery   = "SELECT value FROM accounts WHERE cust = ? AND email = ?"
	)

	for _, openTest := range []bool{false, true} {
		stateName := "between"
		if openTest {
			stateName = "open"
		}
		for _, isQuery := range []bool{false, true} {
			protoName := "exec"
			if isQuery {
				protoName = "query"
			}
			t.Run(stateName+"/"+protoName, func(t *testing.T) {
				var allMocks []*models.Mock
				var poolNames []string
				for i := 0; i < numRecs; i++ {
					custUUID := fmt.Sprintf("11111111-2222-4333-8444-%012d", i+1)
					name := fmt.Sprintf("real-mask-%04d", i)
					ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
					rowVal := fmt.Sprintf("row-cust-%04d", i+1)
					var m *models.Mock
					if isQuery {
						sqlText := fmt.Sprintf("SELECT value FROM accounts WHERE cust = '%s' AND email = '%s'", custUUID, maskedEmail)
						m = mkBodyKeyTextSelectMock(name, sqlText, rowVal, ts, int64(i+1))
						m.Noise = []string{`^redacted@example\.invalid$`}
						m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
						m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: mysql.email"
					} else {
						m = mkRealMaskedExecSelectMock(name, execQuery, custUUID, maskedEmail, rowVal, ts, int64(i+1))
					}
					if !mocknoise.HasMaskedRequestValues(m) {
						t.Fatalf("setup bug: expected HasMaskedRequestValues=true for %s", name)
					}
					allMocks = append(allMocks, m)
					poolNames = append(poolNames, name)
				}

				mm, _, diskLoads, shapeScans := setupMySQLBodyKeyDiskEnv(
					t, allMocks, poolNames, windows, t0, liveNow, openTest, 1<<20,
				)

				// Launch 200 concurrent callers with 200 distinct never-recorded
				// customer UUIDs and live emails.
				start := make(chan struct{})
				var wg sync.WaitGroup
				var wrongCount atomic.Int64
				for c := 0; c < numCallers; c++ {
					wg.Add(1)
					go func(ci int) {
						defer wg.Done()
						<-start
						unrecCust := fmt.Sprintf("99999999-8888-4777-8666-%012d", ci+1)
						liveEmail := fmt.Sprintf("live-%03d@corp.example", ci+1)
						var req mysql.Request
						var dc *wire.DecodeContext
						if isQuery {
							sqlText := fmt.Sprintf("SELECT value FROM accounts WHERE cust = '%s' AND email = '%s'", unrecCust, liveEmail)
							req, dc = mkBodyKeyTextSelectLive(sqlText)
						} else {
							req, dc = mkRealMaskedExecSelectLive(execQuery, unrecCust, liveEmail)
						}
						resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
						if err != nil {
							t.Errorf("caller %d err: %v", ci, err)
							return
						}
						if ok && resp != nil {
							wrongCount.Add(1)
						}
					}(c)
				}
				close(start)
				wg.Wait()

				if got := wrongCount.Load(); got != 0 {
					t.Fatalf("expected 0 foreign rows for 200 unrecorded customers, got %d", got)
				}
				loads := diskLoads.Load()
				scans := shapeScans.Load()
				// 1 index build (300) + at most a few shared batched waves (never 200x300 = 60,000).
				const maxLoads = numRecs * 8
				if loads > maxLoads {
					t.Fatalf("200 concurrent callers did per-caller disk walks: diskLoads=%d (limit %d), shapeScans=%d", loads, maxLoads, scans)
				}

				// Now verify a recorded customer with a DIFFERENT live email still
				// gets its own exact row (masked email excused, unmasked cust matched).
				recCust := fmt.Sprintf("11111111-2222-4333-8444-%012d", 1)
				var req mysql.Request
				var dc *wire.DecodeContext
				if isQuery {
					sqlText := fmt.Sprintf("SELECT value FROM accounts WHERE cust = '%s' AND email = 'fresh-alice@corp.example'", recCust)
					req, dc = mkBodyKeyTextSelectLive(sqlText)
				} else {
					req, dc = mkRealMaskedExecSelectLive(execQuery, recCust, "fresh-alice@corp.example")
				}
				resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
				if err != nil {
					t.Fatalf("recorded customer call err: %v", err)
				}
				if !ok || resp == nil {
					t.Fatalf("expected recorded customer with different live email to be served, got refused")
				}
				var gotVal string
				if rs, okRS := resp.Message.(*mysql.TextResultSet); okRS && len(rs.Rows) > 0 && len(rs.Rows[0].Values) > 0 {
					gotVal, _ = rs.Rows[0].Values[0].Value.(string)
				}
				if gotVal != "row-cust-0001" {
					t.Fatalf("recorded customer got wrong row %q, want %q", gotVal, "row-cust-0001")
				}
			})
		}
	}
}

// TestMySQL_Audit25_OneWHashAndNewWHash_AndOne3kMail verifies:
//   - onewhash-: repeating reference UUID + masked bcrypt password_hash in
//     another column: never-recorded UUID is REFUSED (between and open) while
//     recorded UUID + new live password_hash is CONFIRMED, with bounded disk
//     loads (no 200x per-caller scan in mysqlSetExactRecordedMatchForDB).
//   - newwhash-: distinct app-made UUIDs + masked bcrypt password_hash: 200
//     concurrent callers with new UUIDs + live hashes are CONFIRMED with O(1)
//     bounded disk loads.
//   - one3kmail-: JSON payload with unmasked "customer" UUID + masked "email":
//     200 concurrent callers with never-recorded customer UUIDs are REFUSED
//     via O(1) ShapeBucketIndex (zero slow-path walks), while a recorded
//     customer with a different live email receives its exact row.
func TestMySQL_Audit25_OneWHashAndNewWHash_AndOne3kMail(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "tc-1", Start: t0, End: t0.Add(2 * time.Second)},
		{TestCase: "tc-2", Start: t0.Add(5 * time.Second), End: t0.Add(7 * time.Second)},
		{TestCase: "tc-3", Start: t0.Add(10 * time.Second), End: t0.Add(12 * time.Second)},
		{TestCase: "tc-4", Start: t0.Add(20 * time.Second), End: t0.Add(25 * time.Second)},
	}
	const (
		numRecs    = 300
		numCallers = 200
		writeSQL   = "INSERT INTO pw_log(id, password_hash) VALUES (?, ?)"
		maskedHash = "$2b$10$REDACTEDBCRYPTHASHVALUE000000000000000000000000000000"
		jsonSQL    = "SELECT value FROM json_accounts WHERE payload = ?"
		maskedMail = "redacted@example.invalid"
	)

	mkMaskedWrite := func(name, idVal string, ts time.Time, ord int64) *models.Mock {
		req := mysql.Request{
			PacketBundle: mysql.PacketBundle{
				Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
				Message: &mysql.StmtExecutePacket{
					StatementID: 1,
					Parameters: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: idVal},
						{Type: uint16(mysql.FieldTypeVarString), Value: maskedHash},
					},
				},
			},
		}
		req.SetStoredQuery(writeSQL)
		return &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.MySQL,
			Name:    name,
			Noise:   []string{`^\$2b\$10\$REDACTEDBCRYPTHASHVALUE000000000000000000000000000000$`},
			Spec: models.MockSpec{
				Metadata: map[string]string{
					"database":                     "shop",
					"connID":                       "c1",
					mocknoise.PIIMetadataKey:       "v1:deadbeef",
					mocknoise.PIINoiseMetadataKey:  "1",
					mocknoise.PIIFieldsMetadataKey: "password: mysql.password",
				},
				MySQLRequests: []mysql.Request{req},
				MySQLResponses: []mysql.Response{{
					PacketBundle: mysql.PacketBundle{
						Header:  &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 7, SequenceID: 1}, Type: "OK"},
						Message: &mysql.OKPacket{AffectedRows: 1, StatusFlags: 0x0002},
					},
				}},
				ReqTimestampMock: ts,
				ResTimestampMock: ts.Add(time.Millisecond),
			},
			TestModeInfo: models.TestModeInfo{ID: int(ord), SortOrder: ord, Lifetime: models.LifetimeSession},
		}
	}

	mkLiveWrite := func(idVal, liveHash string) (mysql.Request, *wire.DecodeContext) {
		req := mysql.Request{
			PacketBundle: mysql.PacketBundle{
				Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
				Message: &mysql.StmtExecutePacket{
					StatementID: 1,
					Parameters: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: idVal},
						{Type: uint16(mysql.FieldTypeVarString), Value: liveHash},
					},
				},
			},
		}
		req.SetStoredQuery(writeSQL)
		dc := &wire.DecodeContext{
			Database:           "shop",
			StmtIDToQuery:      map[uint32]string{1: writeSQL},
			PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 2}},
		}
		return req, dc
	}

	for _, openTest := range []bool{false, true} {
		state := "between"
		if openTest {
			state = "open"
		}

		t.Run("onewhash/"+state, func(t *testing.T) {
			recRefID := "11111111-2222-4333-8444-000000000001"
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				name := fmt.Sprintf("onewhash-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				allMocks = append(allMocks, mkMaskedWrite(name, recRefID, ts, int64(i+1)))
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1<<20,
			)

			// 200 concurrent callers with never-recorded reference IDs MUST be refused.
			start := make(chan struct{})
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					unrecID := fmt.Sprintf("99999999-8888-4777-8666-%012d", ci+1)
					liveHash := fmt.Sprintf("$2b$10$LIVEHASH%044d", ci+1)
					req, dc := mkLiveWrite(unrecID, liveHash)
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := confirmed.Load(); got != 0 {
				t.Fatalf("onewhash %s: expected 0 confirmed for never-recorded reference IDs, got %d", state, got)
			}
			if loads := diskLoads.Load(); loads > numRecs*4 {
				t.Fatalf("onewhash %s: excessive diskLoads=%d (limit %d)", state, loads, numRecs*4)
			}

			// Recorded reference ID + brand-new live bcrypt hash MUST be confirmed.
			req, dc := mkLiveWrite(recRefID, "$2b$10$FRESHREALBCRYPTHASH0000000000000000000000000000000")
			resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
			if err != nil || !ok || resp == nil {
				t.Fatalf("onewhash %s: recorded reference ID with new password_hash must be confirmed, got ok=%v err=%v miss=%s", state, ok, err, miss)
			}
		})

		t.Run("newwhash/"+state, func(t *testing.T) {
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				appID := fmt.Sprintf("22222222-3333-4444-8555-%012d", i+1)
				name := fmt.Sprintf("newwhash-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				allMocks = append(allMocks, mkMaskedWrite(name, appID, ts, int64(i+1)))
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1<<20,
			)

			// 200 concurrent callers with distinct app-made IDs + live hashes MUST be confirmed with bounded disk loads.
			start := make(chan struct{})
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					newID := fmt.Sprintf("77777777-8888-4999-8aaa-%012d", ci+1)
					liveHash := fmt.Sprintf("$2b$10$NEWLIVEHASH%041d", ci+1)
					req, dc := mkLiveWrite(newID, liveHash)
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := confirmed.Load(); got != numCallers {
				t.Fatalf("newwhash %s: expected %d confirmed for distinct app-made IDs, got %d", state, numCallers, got)
			}
			if loads := diskLoads.Load(); loads > numRecs*4 {
				t.Fatalf("newwhash %s: excessive diskLoads=%d (limit %d) -- per-caller scan in exact check!", state, loads, numRecs*4)
			}
		})

		t.Run("one3kmail/"+state, func(t *testing.T) {
			recCust := "33333333-4444-4555-8666-000000000001"
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				reqID := fmt.Sprintf("44444444-5555-4666-8777-%012d", i+1)
				payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"%s"}`, reqID, recCust, maskedMail)
				name := fmt.Sprintf("one3kmail-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				req := mysql.Request{
					PacketBundle: mysql.PacketBundle{
						Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
						Message: &mysql.StmtExecutePacket{
							StatementID: 1,
							Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
						},
					},
				}
				req.SetStoredQuery(jsonSQL)
				m := &models.Mock{
					Version: models.GetVersion(),
					Kind:    models.MySQL,
					Name:    name,
					Noise:   []string{`^redacted@example\.invalid$`},
					Spec: models.MockSpec{
						Metadata: map[string]string{
							"database":                     "shop",
							"connID":                       "c1",
							mocknoise.PIIMetadataKey:       "v1:deadbeef",
							mocknoise.PIINoiseMetadataKey:  "1",
							mocknoise.PIIFieldsMetadataKey: "email: mysql.email",
						},
						MySQLRequests: []mysql.Request{req},
						MySQLResponses: []mysql.Response{{
							PacketBundle: mysql.PacketBundle{
								Header: &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 32, SequenceID: 1}, Type: "TextResultSet"},
								Message: &mysql.TextResultSet{
									Columns: []*mysql.ColumnDefinition41{{Name: "value", Type: byte(mysql.FieldTypeVarString)}},
									Rows:    []*mysql.TextRow{{Values: []mysql.ColumnEntry{{Name: "value", Value: "row-rec-cust"}}}},
								},
							},
						}},
						ReqTimestampMock: ts,
						ResTimestampMock: ts.Add(time.Millisecond),
					},
					TestModeInfo: models.TestModeInfo{ID: int(i + 1), SortOrder: int64(i + 1), Lifetime: models.LifetimeSession},
				}
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1<<20,
			)

			slowBefore := replayer.MySQLShapeBucketSlowPathCallsForTest()
			start := make(chan struct{})
			var wg sync.WaitGroup
			var wrongCount atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					reqID := fmt.Sprintf("55555555-6666-4777-8888-%012d", ci+1)
					unrecCust := fmt.Sprintf("88888888-7777-4666-8555-%012d", ci+1)
					payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"live-%03d@corp.example"}`, reqID, unrecCust, ci+1)
					req := mysql.Request{
						PacketBundle: mysql.PacketBundle{
							Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
							Message: &mysql.StmtExecutePacket{
								StatementID: 1,
								Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
							},
						},
					}
					req.SetStoredQuery(jsonSQL)
					dc := &wire.DecodeContext{
						Database:           "shop",
						StmtIDToQuery:      map[uint32]string{1: jsonSQL},
						PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
					}
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						wrongCount.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := wrongCount.Load(); got != 0 {
				t.Fatalf("one3kmail %s: expected 0 foreign rows, got %d", state, got)
			}
			if slowDelta := replayer.MySQLShapeBucketSlowPathCallsForTest() - slowBefore; slowDelta != 0 {
				t.Fatalf("one3kmail %s: expected 0 slow-path calls (O(1) ShapeBucket JSON customer index), got %d", state, slowDelta)
			}
			if loads := diskLoads.Load(); loads > numRecs*2 {
				t.Fatalf("one3kmail %s: excessive diskLoads=%d (limit %d)", state, loads, numRecs*2)
			}
		})
	}
}

// TestMySQL_0531_LegacyInDoubt_300Recs_200CallersOneSharedPass verifies INBOX
// 05:31 #4: legacy v3.13.23 recordings with keployPIIFields and NO Mock.Noise
// (so HasMaskedRequestValues is true / "in doubt" for every recording and
// per-slot Noise indexing cannot run) still handle 200 concurrent callers with
// distinct never-recorded customer UUIDs (both scalar and JSON payloads) in ONE
// shared batched pass with 0 foreign rows and bounded disk loads.
func TestMySQL_0531_LegacyInDoubt_300Recs_200CallersOneSharedPass(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "tc-1", Start: t0, End: t0.Add(2 * time.Second)},
		{TestCase: "tc-2", Start: t0.Add(5 * time.Second), End: t0.Add(7 * time.Second)},
		{TestCase: "tc-3", Start: t0.Add(10 * time.Second), End: t0.Add(12 * time.Second)},
		{TestCase: "tc-4", Start: t0.Add(20 * time.Second), End: t0.Add(25 * time.Second)},
	}
	const (
		numRecs    = 300
		numCallers = 200
		jsonSQL    = "SELECT value FROM legacy_json_accounts WHERE payload = ?"
	)

	for _, openTest := range []bool{false, true} {
		state := "between"
		if openTest {
			state = "open"
		}
		t.Run("legacy_v31323_json/"+state, func(t *testing.T) {
			recCust := "33333333-4444-4555-8666-000000000001"
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				reqID := fmt.Sprintf("44444444-5555-4666-8777-%012d", i+1)
				payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"masked-%03d@example.invalid"}`, reqID, recCust, i)
				name := fmt.Sprintf("legacy-indoubt-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				req := mysql.Request{
					PacketBundle: mysql.PacketBundle{
						Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
						Message: &mysql.StmtExecutePacket{
							StatementID: 1,
							Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
						},
					},
				}
				req.SetStoredQuery(jsonSQL)
				m := &models.Mock{
					Version: models.GetVersion(),
					Kind:    models.MySQL,
					Name:    name,
					// Empty Noise + keployPIIFields = v3.13.23 "in doubt" recording.
					Spec: models.MockSpec{
						Metadata: map[string]string{
							"database":                     "shop",
							"connID":                       "c1",
							mocknoise.PIIMetadataKey:       "v1:deadbeef",
							mocknoise.PIIFieldsMetadataKey: "email: mysql.email",
						},
						MySQLRequests: []mysql.Request{req},
						MySQLResponses: []mysql.Response{{
							PacketBundle: mysql.PacketBundle{
								Header: &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 32, SequenceID: 1}, Type: "TextResultSet"},
								Message: &mysql.TextResultSet{
									Columns: []*mysql.ColumnDefinition41{{Name: "value", Type: byte(mysql.FieldTypeVarString)}},
									Rows:    []*mysql.TextRow{{Values: []mysql.ColumnEntry{{Name: "value", Value: "row-legacy-cust"}}}},
								},
							},
						}},
						ReqTimestampMock: ts,
						ResTimestampMock: ts.Add(time.Millisecond),
					},
					TestModeInfo: models.TestModeInfo{ID: int(i + 1), SortOrder: int64(i + 1), Lifetime: models.LifetimeSession},
				}
				if !mocknoise.HasMaskedRequestValues(m) {
					t.Fatalf("setup bug: expected legacy v3.13.23 mock to be in-doubt (HasMaskedRequestValues=true)")
				}
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1<<20,
			)

			start := make(chan struct{})
			var wg sync.WaitGroup
			var wrongCount atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					reqID := fmt.Sprintf("55555555-6666-4777-8888-%012d", ci+1)
					unrecCust := fmt.Sprintf("88888888-7777-4666-8555-%012d", ci+1)
					payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"live-%03d@corp.example"}`, reqID, unrecCust, ci+1)
					req := mysql.Request{
						PacketBundle: mysql.PacketBundle{
							Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
							Message: &mysql.StmtExecutePacket{
								StatementID: 1,
								Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
							},
						},
					}
					req.SetStoredQuery(jsonSQL)
					dc := &wire.DecodeContext{
						Database:           "shop",
						StmtIDToQuery:      map[uint32]string{1: jsonSQL},
						PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
					}
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						wrongCount.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := wrongCount.Load(); got != 0 {
				t.Fatalf("legacy in-doubt %s: expected 0 foreign rows, got %d", state, got)
			}
			if loads := diskLoads.Load(); loads > numRecs*8 {
				t.Fatalf("legacy in-doubt %s: 200 callers did per-caller walks: diskLoads=%d (limit %d)", state, loads, numRecs*8)
			}
		})
	}
}
