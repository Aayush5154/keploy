package proxy

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	mysqlparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql"
	connphase "go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire/phase/conn"
	"go.keploy.io/server/v3/pkg/models"
	mysqlmodels "go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

// TestMySQLProxyDispatch_AutoLearnThroughWithNoiseEngine verifies that MySQL
// automatic noise learning and strict refusal work end-to-end through the
// proxy's real dispatch path (Proxy.mockMySQLOutgoing -> withNoiseEngine ->
// mysql.MockNoise() -> mysql.MockOutgoing -> replayer.Replay) with NO manual
// mocknoise.WithEngine injection.
func TestMySQLProxyDispatch_AutoLearnThroughWithNoiseEngine(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	winStart, winEnd := t0.Add(-time.Minute), t0.Add(time.Minute)

	mkQueryMock := func(name, sqlText string, rows uint64, at time.Time) *models.Mock {
		m := &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.MySQL,
			Name:    name,
			Spec: models.MockSpec{
				Metadata: map[string]string{"type": "mocks", "connID": "0", "user": "app"},
				MySQLRequests: []mysqlmodels.Request{{PacketBundle: mysqlmodels.PacketBundle{
					Header:  &mysqlmodels.PacketInfo{Header: &mysqlmodels.Header{PayloadLength: uint32(len(sqlText) + 1)}, Type: "COM_QUERY"},
					Message: &mysqlmodels.QueryPacket{Command: 0x03, Query: sqlText},
				}}},
				MySQLResponses: []mysqlmodels.Response{{PacketBundle: mysqlmodels.PacketBundle{
					Header:  &mysqlmodels.PacketInfo{Header: &mysqlmodels.Header{PayloadLength: 7, SequenceID: 1}, Type: "OK"},
					Message: &mysqlmodels.OKPacket{Header: mysqlmodels.OK, AffectedRows: rows, StatusFlags: 2},
				}}},
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(time.Millisecond),
			},
		}
		m.TestModeInfo.Lifetime = models.LifetimePerTest
		m.TestModeInfo.IsFiltered = true
		return m
	}

	runQueryThroughProxy := func(t *testing.T, mm *MockManager, opts models.OutgoingOptions, liveSQL string) (pkt []byte, misses []models.UnmatchedCall) {
		t.Helper()
		p := &Proxy{logger: zap.NewNop(), errChannel: make(chan error, 16)}
		p.Integrations = map[integrations.IntegrationType]integrations.Integrations{
			integrations.MYSQL: mysqlparser.New(zap.NewNop()),
		}
		p.BeginTestErrorCapture()

		appEnd, agentEnd := net.Pipe()
		t.Cleanup(func() { _ = appEnd.Close() })
		ctx := context.WithValue(context.WithValue(context.Background(), models.ClientConnectionIDKey, "1"), models.DestConnectionIDKey, "2")
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = p.mockMySQLOutgoing(ctx, agentEnd, "10.0.0.5:3306", mm, opts)
			_ = agentEnd.Close()
		}()

		// 1. Server greeting + client HandshakeResponse41 + OK.
		if _, err := readOneMySQLPacket(appEnd); err != nil {
			t.Fatalf("read greeting: %v", err)
		}
		hrPayload, err := connphase.EncodeHandshakeResponse41(context.Background(), zap.NewNop(), mysqlTestHR41("app", mysqlmodels.Native))
		if err != nil {
			t.Fatalf("encode HR41: %v", err)
		}
		if err := writeMySQLPacket(appEnd, 1, hrPayload); err != nil {
			t.Fatalf("write HR41: %v", err)
		}
		authResp, err := readOneMySQLPacket(appEnd)
		if err != nil || len(authResp) < 5 || authResp[4] != mysqlmodels.OK {
			t.Fatalf("auth handshake expected OK, got pkt=%x err=%v", authResp, err)
		}

		// 2. Send live COM_QUERY and read answer packet.
		qPayload := append([]byte{mysqlmodels.COM_QUERY}, []byte(liveSQL)...)
		if err := writeMySQLPacket(appEnd, 0, qPayload); err != nil {
			t.Fatalf("write COM_QUERY: %v", err)
		}
		ans, err := readOneMySQLPacket(appEnd)
		if err != nil {
			t.Fatalf("read COM_QUERY answer: %v", err)
		}
		_ = appEnd.Close()
		<-done

		gotMisses, err := p.GetMockErrors(context.Background())
		if err != nil {
			t.Fatalf("GetMockErrors: %v", err)
		}
		return ans, gotMisses
	}

	setupMM := func(t *testing.T, own []*models.Mock) *MockManager {
		t.Helper()
		hs := mysqlTestNative("mock-hs", t0.Add(-5*time.Second), false)
		all := append([]*models.Mock{hs}, own...)
		mm := NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(mm.Close)
		mm.SetExactMatching(true)
		mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
			for _, mk := range all {
				m := mk
				if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
					return nil
				}
			}
			return nil
		})
		mm.SetRecordedOfKind(func(kind models.Kind, visit func(name string, load func() (*models.Mock, error)) bool) error {
			if kind != models.MySQL {
				return nil
			}
			for _, mk := range all {
				m := mk
				if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
					return nil
				}
			}
			return nil
		})
		mm.SetMocksWithWindow(own, []*models.Mock{hs}, models.BaseTime, winEnd)
		mm.SetMocksWithWindow(own, []*models.Mock{hs}, winStart, winEnd)
		mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "tc-proxy-learn", Start: winStart, End: winEnd}})
		mm.ServeExactTest("tc-proxy-learn", own)
		ks := dynamicval.NewKnownSet()
		ks.Freeze()
		mm.SetInboundOrigin(ks, false)
		return mm
	}

	// Pass 1: MockNoiseDetection=true through proxy.mockMySQLOutgoing learns and stamps region.
	t.Run("detection_on_learns_and_stamps_through_proxy_dispatch", func(t *testing.T) {
		m := mkQueryMock("m-proxy-region", "INSERT INTO proxy_lw (region, note) VALUES ('eu', 'keep')", 17, t0)
		mm := setupMM(t, []*models.Mock{m})
		ans, misses := runQueryThroughProxy(t, mm, models.OutgoingOptions{MockNoiseDetection: true},
			"INSERT INTO proxy_lw (region, note) VALUES ('us', 'keep')")
		if len(ans) < 6 || ans[4] != mysqlmodels.OK || ans[5] != 17 {
			t.Fatalf("expected OK with affectedRows=17 via proxy dispatch learning, got pkt=%x misses=%v", ans, misses)
		}
		if len(misses) != 0 {
			t.Fatalf("expected zero misses on learned serve, got %v", misses)
		}
		var learned map[string][]string
		var stamp string
		for _, st := range mm.GetConsumedMocks() {
			if st.Name == m.Name {
				learned = st.ReqBodyNoise
				stamp = st.AutoLearnedNoise
			}
		}
		if _, ok := learned["body.query.literals.0"]; !ok {
			t.Fatalf("proxy dispatch must learn body.query.literals.0, got %v", learned)
		}
		if !strings.Contains(stamp, "body.query.literals.0") {
			t.Fatalf("proxy dispatch must persist AutoLearnedNoise stamp, got %q", stamp)
		}

		// Pass 2: MockNoiseDetection=false replays stamped mock cleanly on 'ap'.
		m2 := mkQueryMock("m-proxy-region-r2", "INSERT INTO proxy_lw (region, note) VALUES ('eu', 'keep')", 17, t0)
		m2.Spec.ReqBodyNoise = learned
		m2.Spec.Metadata[mocknoise.AutoLearnedNoiseMetaKey] = stamp
		mm2 := setupMM(t, []*models.Mock{m2})
		ans2, misses2 := runQueryThroughProxy(t, mm2, models.OutgoingOptions{MockNoiseDetection: false},
			"INSERT INTO proxy_lw (region, note) VALUES ('ap', 'keep')")
		if len(ans2) < 6 || ans2[4] != mysqlmodels.OK || ans2[5] != 17 {
			t.Fatalf("Replay2 with detection OFF expected OK(17) on stamped mock, got pkt=%x misses=%v", ans2, misses2)
		}
		if len(misses2) != 0 {
			t.Fatalf("Replay2 expected zero misses, got %v", misses2)
		}
	})

	// Negative control: WHO column (partner) refused through proxy dispatch even with MockNoiseDetection=true.
	t.Run("who_column_refused_through_proxy_dispatch", func(t *testing.T) {
		m := mkQueryMock("m-proxy-who", "INSERT INTO proxy_who (partner, note) VALUES ('acme', 'keep')", 19, t0)
		mm := setupMM(t, []*models.Mock{m})
		ans, misses := runQueryThroughProxy(t, mm, models.OutgoingOptions{MockNoiseDetection: true},
			"INSERT INTO proxy_who (partner, note) VALUES ('globex', 'keep')")
		if len(ans) < 5 || ans[4] != mysqlmodels.ERR {
			t.Fatalf("WHO column drift through proxy dispatch MUST refuse with ERR packet, got pkt=%x", ans)
		}
		if len(misses) == 0 {
			t.Fatalf("WHO column drift refusal must queue a mock miss")
		}
		for _, st := range mm.GetConsumedMocks() {
			if len(st.ReqBodyNoise) > 0 {
				t.Fatalf("WHO column refusal must learn zero noise, got %v", st.ReqBodyNoise)
			}
		}
	})
}
