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
