package replayer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.keploy.io/server/v3/pkg/provenswitch"
)

type appStartFirstCallMockDB struct {
	integrations.MockMemDb
	mu               sync.Mutex
	keep             map[any]any
	recGen           uint64
	stageEpoch       uint64
	beforeFirst      atomic.Bool
	mocks            []*models.Mock
	rangeByKeysCalls atomic.Int32
	rangeAllKeyCalls atomic.Int32
	rangeAllReqCalls atomic.Int32
	rangeAllKindCall atomic.Int32
	slowAllKeyGate   chan struct{}
}

func (d *appStartFirstCallMockDB) RecordedSetGen() uint64   { return d.recGen }
func (d *appStartFirstCallMockDB) StagingEpoch() uint64     { return d.stageEpoch }
func (d *appStartFirstCallMockDB) BeforeFirstTest() bool    { return d.beforeFirst.Load() }
func (d *appStartFirstCallMockDB) ExactMatchingArmed() bool { return true }
func (d *appStartFirstCallMockDB) ExactServing() bool       { return true }
func (d *appStartFirstCallMockDB) Keep(slot any, init func() any) (any, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keep == nil {
		d.keep = make(map[any]any)
	}
	if v, ok := d.keep[slot]; ok {
		return v, true
	}
	v := init()
	d.keep[slot] = v
	return v, true
}
func (d *appStartFirstCallMockDB) GetFilteredMocks() ([]*models.Mock, error)   { return nil, nil }
func (d *appStartFirstCallMockDB) GetUnFilteredMocks() ([]*models.Mock, error) { return d.mocks, nil }
func (d *appStartFirstCallMockDB) GetStartupMocks() ([]*models.Mock, error)    { return d.mocks, nil }
func (d *appStartFirstCallMockDB) GetPerTestMocksInWindow() ([]*models.Mock, error) {
	return nil, nil
}
func (d *appStartFirstCallMockDB) UpdateUnFilteredMock(_, _ *models.Mock) bool { return true }
func (d *appStartFirstCallMockDB) DeleteFilteredMock(_ models.Mock) bool       { return false }
func (d *appStartFirstCallMockDB) MarkMockAsUsed(_ models.Mock) bool           { return true }
func (d *appStartFirstCallMockDB) FlagMockAsUsed(_ models.Mock) error          { return nil }

// Simulate app_start_disk.go: RangeRecordedSetByKeys returns usedIdx=false at
// app start whenever later-pause mocks are skipped.
func (d *appStartFirstCallMockDB) RangeRecordedSetByKeys(_ integrations.MockMemDb, _ models.Kind, _ []string, _ func(string, func() (*models.Mock, error)) bool) (bool, error) {
	d.rangeByKeysCalls.Add(1)
	return false, nil
}

func (d *appStartFirstCallMockDB) RangeAllRecordedSetByKeys(_ integrations.MockMemDb, kind models.Kind, keys []string, visit func(string, func() (*models.Mock, error)) bool) (bool, error) {
	d.rangeAllKeyCalls.Add(1)
	if d.slowAllKeyGate != nil {
		<-d.slowAllKeyGate
	}
	if kind != models.MySQL {
		return true, nil
	}
	wantNoise := false
	for _, k := range keys {
		if k == mysqlReqBodyNoiseKey {
			wantNoise = true
		}
	}
	for _, m := range d.mocks {
		if wantNoise && len(m.Spec.ReqBodyNoise) == 0 {
			continue
		}
		mk := m
		if !visit(mk.Name, func() (*models.Mock, error) { return mk, nil }) {
			break
		}
	}
	return true, nil
}

func (d *appStartFirstCallMockDB) RangeAllRecordedSetRequestsOnly(_ integrations.MockMemDb, visit func(string, func() (*models.Mock, error)) bool) (bool, error) {
	d.rangeAllReqCalls.Add(1)
	for _, m := range d.mocks {
		mk := m
		if !visit(mk.Name, func() (*models.Mock, error) { return mk, nil }) {
			break
		}
	}
	return true, nil
}

func (d *appStartFirstCallMockDB) RangeAllRecordedSetOfKind(kind models.Kind, visit func(string, func() (*models.Mock, error)) bool) (bool, error) {
	d.rangeAllKindCall.Add(1)
	if kind != models.MySQL {
		return true, nil
	}
	for _, m := range d.mocks {
		mk := m
		if !visit(mk.Name, func() (*models.Mock, error) { return mk, nil }) {
			break
		}
	}
	return true, nil
}

func makeAppStartSelectMock(name, query string, ts time.Time) *models.Mock {
	return &models.Mock{
		Name: name,
		Kind: models.MySQL,
		TestModeInfo: models.TestModeInfo{
			Lifetime: models.LifetimeSession,
		},
		Spec: models.MockSpec{
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			MySQLRequests: []mysql.Request{
				{
					PacketBundle: mysql.PacketBundle{
						Header:  &mysql.PacketInfo{Type: comQuery},
						Message: &mysql.QueryPacket{Query: query},
					},
				},
			},
			MySQLResponses: []mysql.Response{
				{
					PacketBundle: mysql.PacketBundle{
						Header:  &mysql.PacketInfo{Type: string(mysql.Text)},
						Message: &mysql.TextResultSet{Rows: []*mysql.TextRow{{Values: []mysql.ColumnEntry{{Value: "ok"}}}}},
					},
				},
			},
		},
	}
}

func TestMySQLAppStartFirstCall_ZeroExactScanFallbackAndSingleflightNoise(t *testing.T) {
	t.Setenv(provenswitch.Env, "1")
	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	db := &appStartFirstCallMockDB{
		recGen:     901,
		stageEpoch: 901,
		mocks: []*models.Mock{
			makeAppStartSelectMock("q-1", "SELECT val FROM cfg WHERE id = 101", base),
			makeAppStartSelectMock("q-2", "SELECT val FROM cfg WHERE id = 102", base.Add(time.Second)),
			makeAppStartSelectMock("q-3", "SELECT val FROM cfg WHERE id = 103", base.Add(2*time.Second)),
		},
		slowAllKeyGate: make(chan struct{}),
	}
	db.beforeFirst.Store(true)

	// 7 concurrent app-start callers querying lookupMySQLShapeReqBodyNoise must
	// coalesce into a single RangeAllRecordedSetByKeys call and perform ZERO
	// full-set RangeAllRecordedSetRequestsOnly fallback scans.
	var wg sync.WaitGroup
	for i := 0; i < 7; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = lookupMySQLShapeReqBodyNoise(db, comQuery, maskSQLLiterals("SELECT val FROM cfg WHERE id = 101"), nil)
		}()
	}
	time.Sleep(25 * time.Millisecond)
	close(db.slowAllKeyGate)
	wg.Wait()

	if got := db.rangeAllReqCalls.Load(); got != 0 {
		t.Fatalf("expected 0 full-set RangeAllRecordedSetRequestsOnly fallback scans at app start, got %d", got)
	}
	if got := db.rangeAllKeyCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 coalesced RangeAllRecordedSetByKeys call across 7 concurrent callers, got %d", got)
	}
}

func TestMySQLAppStartFirstCall_WarmPrebuildsShapeBucketForZeroDiskDecodeOnCall1(t *testing.T) {
	t.Setenv(provenswitch.Env, "1")
	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	db := &appStartFirstCallMockDB{
		recGen:     902,
		stageEpoch: 902,
		mocks: []*models.Mock{
			makeAppStartSelectMock("q-1", "SELECT val FROM cfg WHERE id = 101", base),
			makeAppStartSelectMock("q-2", "SELECT val FROM cfg WHERE id = 102", base.Add(time.Second)),
			makeAppStartSelectMock("q-3", "SELECT val FROM cfg WHERE id = 103", base.Add(2*time.Second)),
		},
	}
	db.beforeFirst.Store(true)

	// Warm once during startup staging (before app starts).
	integrations.WarmAppStartShapeBuckets(context.Background(), db)
	if got := db.rangeAllKindCall.Load(); got != 1 {
		t.Fatalf("expected 1 staging warm scan, got %d", got)
	}
	// Repeating WarmAppStartShapeBuckets for the same staging is an O(1) no-op.
	integrations.WarmAppStartShapeBuckets(context.Background(), db)
	if got := db.rangeAllKindCall.Load(); got != 1 {
		t.Fatalf("expected repeated WarmAppStartShapeBuckets to be no-op, got %d scans", got)
	}

	// Call #1 after app start must hit the prebuilt ShapeBucketIndex with 0
	// extra RangeAllRecordedSetByKeys / RangeAllRecordedSetRequestsOnly calls.
	beforeKeyCalls := db.rangeAllKeyCalls.Load()
	req := db.mocks[0].Spec.MySQLRequests[0]
	liveSQL := "SELECT val FROM cfg WHERE id = 101"
	shapeKey, ok := mysqlShapeBucketKeyForLive(req, liveSQL, 0, false, false)
	if !ok || shapeKey == "" {
		t.Fatal("expected valid MySQL shape key")
	}
	var lazyStreamCalls atomic.Int32
	idx, hit, err := integrations.GetOrBuildShapeBucketIndex(context.Background(), db, integrations.ShapeBucketConfig{
		Kind:           models.MySQL,
		SubKind:        0,
		IsWrite:        false,
		UUIDSafeInView: false,
		Shape:          shapeKey,
		ViewTag:        "out|start",
		Stream: func(_ context.Context, _ func(m *models.Mock) bool) error {
			lazyStreamCalls.Add(1)
			return nil
		},
		Extract: func(m *models.Mock) integrations.ShapeBucketExtracted {
			return extractMySQLShapeBucketRec(m, mysqlShapeBucketScope{atAppStart: true})
		},
	})
	if err != nil {
		t.Fatalf("GetOrBuildShapeBucketIndex err=%v", err)
	}
	if !hit || idx == nil || !idx.Complete || idx.NumRecs != 3 {
		t.Fatalf("expected warm app-start ShapeBucketIndex cache hit with NumRecs=3; got hit=%v idx=%+v", hit, idx)
	}
	if got := lazyStreamCalls.Load(); got != 0 {
		t.Fatalf("expected 0 lazy stream builds on call #1 after app start, got %d", got)
	}
	if got := db.rangeAllKeyCalls.Load() - beforeKeyCalls; got != 0 {
		t.Fatalf("expected 0 extra keyed disk scans on call #1, got %d", got)
	}
	if got := db.rangeAllReqCalls.Load(); got != 0 {
		t.Fatalf("expected 0 full-set request scans on call #1, got %d", got)
	}
}
