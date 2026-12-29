package generic

import (
	"context"
	"encoding/base64"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

type sharedWriteScanKeptMockDB struct {
	integrations.MockMemDb
	mu           sync.RWMutex
	filtered     []*models.Mock
	unfiltered   []*models.Mock
	bgNames      map[string]bool
	usedNames    map[string]bool
	claimedOnce  map[string]bool
	spentBg      []*models.Mock
	sched        *models.WindowSchedule
	curPause     int
	outsideView  bool
	beforeFirst  bool
	recGen       uint64
	stageEpoch   uint64
	stageGen     uint64
	outsideRev   uint64
	structOutRev uint64
	kept         sync.Map
	restageMu    sync.Mutex
	restageHooks map[any]func()
	exactServing bool
	testName     string
	windowActive bool
}

var (
	_ integrations.MockMemDb          = (*sharedWriteScanKeptMockDB)(nil)
	_ integrations.RunPlacer          = (*sharedWriteScanKeptMockDB)(nil)
	_ integrations.StagingGenerations = (*sharedWriteScanKeptMockDB)(nil)
	_ integrations.ParserKeep         = (*sharedWriteScanKeptMockDB)(nil)
)

func newSharedWriteScanKeptMockDB(
	filtered []*models.Mock,
	unfiltered []*models.Mock,
	bgNames map[string]bool,
	sched *models.WindowSchedule,
	curPause int,
	outsideView bool,
) *sharedWriteScanKeptMockDB {
	return &sharedWriteScanKeptMockDB{
		filtered:     filtered,
		unfiltered:   unfiltered,
		bgNames:      bgNames,
		usedNames:    make(map[string]bool),
		claimedOnce:  make(map[string]bool),
		sched:        sched,
		curPause:     curPause,
		outsideView:  outsideView,
		recGen:       1,
		stageEpoch:   1,
		stageGen:     1,
		outsideRev:   1,
		structOutRev: 1,
		restageHooks: make(map[any]func()),
		exactServing: true,
		testName:     "test-2",
		windowActive: !outsideView,
	}
}

func (db *sharedWriteScanKeptMockDB) DynamicValKnownValue(string) bool    { return false }
func (db *sharedWriteScanKeptMockDB) DynamicValRecordedValue(string) bool { return false }

func (db *sharedWriteScanKeptMockDB) OwnedByTest(m *models.Mock) (bool, bool) {
	if m == nil || db.sched == nil {
		return false, false
	}
	if db.bgNames[m.Name] {
		return false, true
	}
	if db.sched.Contains(m.Spec.ReqTimestampMock) {
		return true, true
	}
	return false, true
}

func (db *sharedWriteScanKeptMockDB) GetFilteredMocks() ([]*models.Mock, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*models.Mock, len(db.filtered))
	copy(out, db.filtered)
	return out, nil
}

func (db *sharedWriteScanKeptMockDB) GetUnFilteredMocks() ([]*models.Mock, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*models.Mock, len(db.unfiltered))
	copy(out, db.unfiltered)
	return out, nil
}

func (db *sharedWriteScanKeptMockDB) GetSessionMocks() ([]*models.Mock, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*models.Mock, 0, len(db.filtered)+len(db.unfiltered))
	out = append(out, db.filtered...)
	out = append(out, db.unfiltered...)
	return out, nil
}

func (db *sharedWriteScanKeptMockDB) UpdateUnFilteredMock(old, new *models.Mock) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	if old == nil {
		return false
	}
	if db.usedNames[old.Name] {
		return false
	}
	db.usedNames[old.Name] = true
	db.stageGen++
	db.outsideRev++
	if db.bgNames[old.Name] {
		db.spentBg = append(db.spentBg, old)
	}
	return true
}

func (db *sharedWriteScanKeptMockDB) DeleteFilteredMock(mock models.Mock) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.usedNames[mock.Name] {
		return false
	}
	db.usedNames[mock.Name] = true
	db.stageGen++
	return true
}

func (db *sharedWriteScanKeptMockDB) DeleteUnFilteredMock(mock models.Mock) bool {
	return db.UpdateUnFilteredMock(&mock, &mock)
}
func (db *sharedWriteScanKeptMockDB) MarkMockAsUsed(mock models.Mock) bool {
	return db.UpdateUnFilteredMock(&mock, &mock)
}
func (db *sharedWriteScanKeptMockDB) GetPerTestMocksInWindow() ([]*models.Mock, error) {
	return db.GetFilteredMocks()
}
func (db *sharedWriteScanKeptMockDB) GetFilteredMocksInWindow() ([]*models.Mock, error) {
	return db.GetFilteredMocks()
}
func (db *sharedWriteScanKeptMockDB) CurrentTestWindow() (time.Time, time.Time) {
	return time.Time{}, time.Time{}
}
func (db *sharedWriteScanKeptMockDB) SetCurrentTestWindow(start, end time.Time) {}
func (db *sharedWriteScanKeptMockDB) HasFirstTestFired() bool {
	return !db.beforeFirst
}
func (db *sharedWriteScanKeptMockDB) FirstTestWindowStart() time.Time {
	if db.beforeFirst || db.sched == nil || db.sched.Len() == 0 {
		return time.Time{}
	}
	return db.sched.Window(0).Start
}
func (db *sharedWriteScanKeptMockDB) WindowSnapshot() models.WindowSnapshot {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return models.WindowSnapshot{
		Active:         db.windowActive,
		FirstTestFired: !db.beforeFirst,
	}
}

func (db *sharedWriteScanKeptMockDB) GetMySQLCountsTotal() (int, int, int) { return 0, 0, 0 }
func (db *sharedWriteScanKeptMockDB) ClaimOnce(key string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.claimedOnce[key] {
		return false
	}
	db.claimedOnce[key] = true
	return true
}
func (db *sharedWriteScanKeptMockDB) IsTestWindowActive() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.windowActive
}
func (db *sharedWriteScanKeptMockDB) ExactServing() bool                  { return db.exactServing }
func (db *sharedWriteScanKeptMockDB) OutsideTestView() (bool, bool)       { return db.outsideView, true }
func (db *sharedWriteScanKeptMockDB) BeforeFirstTest() bool               { return db.beforeFirst }
func (db *sharedWriteScanKeptMockDB) RecordedSetGen() uint64              { return db.recGen }
func (db *sharedWriteScanKeptMockDB) StagingEpoch() uint64                { return db.stageEpoch }
func (db *sharedWriteScanKeptMockDB) StructuralStagingGeneration() uint64 { return db.stageEpoch }
func (db *sharedWriteScanKeptMockDB) StagingGeneration() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.stageGen
}
func (db *sharedWriteScanKeptMockDB) StagingGenerationByKind(models.Kind) uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.stageGen
}
func (db *sharedWriteScanKeptMockDB) MockSpent(name string) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.usedNames[name]
}
func (db *sharedWriteScanKeptMockDB) RunPlace() models.RunPlace {
	db.mu.RLock()
	defer db.mu.RUnlock()
	var reached int
	setEnd := false
	if db.sched != nil && db.sched.Len() > 0 {
		if db.curPause <= 0 {
			reached = 0
		} else if db.curPause >= db.sched.Len() && db.outsideView {
			setEnd = true
			reached = models.RunEnd(db.sched.Len() - 1)
		} else if db.outsideView {
			reached = models.RunEnd(db.curPause - 1)
		} else {
			reached = models.RunOpen(db.curPause)
		}
	}
	return models.RunPlace{
		Windows: db.sched,
		Reached: reached,
		SetEnd:  setEnd,
		Staging: db.stageEpoch,
	}
}
func (db *sharedWriteScanKeptMockDB) RunPlaceChanged() <-chan struct{} { return nil }
func (db *sharedWriteScanKeptMockDB) IdleUntilRunPlaceChanges(_ <-chan struct{}, mark func() (release func())) (func(), bool) {
	if mark != nil {
		return mark(), true
	}
	return func() {}, true
}
func (db *sharedWriteScanKeptMockDB) OpenTestRecordings() []*models.Mock { return nil }
func (db *sharedWriteScanKeptMockDB) ClaimHold(string) bool              { return true }
func (db *sharedWriteScanKeptMockDB) OutsidePoolRevision(models.Kind) uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.outsideRev
}
func (db *sharedWriteScanKeptMockDB) OutsidePoolStructuralRevision(models.Kind) uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.structOutRev
}
func (db *sharedWriteScanKeptMockDB) InBackground(name string) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.bgNames[name]
}
func (db *sharedWriteScanKeptMockDB) IsOutsideEveryTestRecording(mk *models.Mock) bool {
	if mk == nil {
		return false
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.bgNames[mk.Name]
}
func (db *sharedWriteScanKeptMockDB) IsOutsidePoolUsed(name string) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.usedNames[name]
}
func (db *sharedWriteScanKeptMockDB) SpentBackground(models.Kind) []*models.Mock {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if len(db.spentBg) == 0 {
		return nil
	}
	out := make([]*models.Mock, len(db.spentBg))
	copy(out, db.spentBg)
	return out
}
func (db *sharedWriteScanKeptMockDB) CurrentPauseIndex() (int, *models.WindowSchedule) {
	return db.curPause, db.sched
}
func (db *sharedWriteScanKeptMockDB) RecordedWindowSchedule() *models.WindowSchedule {
	return db.sched
}
func (db *sharedWriteScanKeptMockDB) Keep(slot any, init func() any) (any, bool) {
	if v, ok := db.kept.Load(slot); ok {
		return v, true
	}
	val := init()
	actual, _ := db.kept.LoadOrStore(slot, val)
	return actual, true
}
func (db *sharedWriteScanKeptMockDB) WhenRestaged(slot any, fn func()) {
	db.restageMu.Lock()
	db.restageHooks[slot] = fn
	db.restageMu.Unlock()
}
func (db *sharedWriteScanKeptMockDB) triggerRestage() {
	db.mu.Lock()
	db.stageEpoch++
	db.stageGen++
	db.mu.Unlock()
	db.restageMu.Lock()
	hooks := make([]func(), 0, len(db.restageHooks))
	for _, fn := range db.restageHooks {
		hooks = append(hooks, fn)
	}
	db.restageMu.Unlock()
	for _, fn := range hooks {
		fn()
	}
}
func (db *sharedWriteScanKeptMockDB) SequenceView() (string, int) {
	return db.testName, 1
}

func makePlainLineGenericMock(name string, req, resp string, at time.Time, filtered bool) *models.Mock {
	lifetime := models.MetadataLifetimeSession
	if filtered {
		lifetime = models.MetadataLifetimePerTest
	}
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.GENERIC,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				models.MetadataLifetimeKey: lifetime,
			},
			GenericRequests: []models.Payload{
				{
					Origin: models.FromClient,
					Message: []models.OutputBinary{
						{Type: models.String, Data: req},
					},
				},
			},
			GenericResponses: []models.Payload{
				{
					Origin: models.FromServer,
					Message: []models.OutputBinary{
						{Type: models.String, Data: resp},
					},
				},
			},
			ReqTimestampMock: at,
			ResTimestampMock: at.Add(time.Millisecond),
		},
		TestModeInfo: models.TestModeInfo{
			IsFiltered: filtered,
		},
	}
}

func makeBinaryGenericMock(name string, req, resp []byte, at time.Time) *models.Mock {
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.GENERIC,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				models.MetadataLifetimeKey: models.MetadataLifetimeSession,
			},
			GenericRequests: []models.Payload{
				{
					Origin: models.FromClient,
					Message: []models.OutputBinary{
						{Type: "binary", Data: base64.StdEncoding.EncodeToString(req)},
					},
				},
			},
			GenericResponses: []models.Payload{
				{
					Origin: models.FromServer,
					Message: []models.OutputBinary{
						{Type: "binary", Data: base64.StdEncoding.EncodeToString(resp)},
					},
				},
			},
			ReqTimestampMock: at,
			ResTimestampMock: at.Add(time.Millisecond),
		},
	}
}

func buildSharedScanTDSBatch(sql string) []byte {
	// TDS 0x01 SQL_BATCH packet with UTF-16LE SQL text (no ALL_HEADERS).
	body := make([]byte, 0, len(sql)*2)
	for i := 0; i < len(sql); i++ {
		body = append(body, sql[i], 0x00)
	}
	pktLen := 8 + len(body)
	pkt := make([]byte, pktLen)
	pkt[0] = 0x01
	pkt[1] = 0x01
	pkt[2] = byte(pktLen >> 8)
	pkt[3] = byte(pktLen)
	pkt[6] = 0x01
	copy(pkt[8:], body)
	return pkt
}

func buildSharedScanTDSTabularData(payload string) []byte {
	// TDS 0x04 Tabular Result packet carrying a COLMETADATA (0x81) + ROW (0xD1)
	// data payload (not receipt-only).
	body := append([]byte{0x81, 0x01, 0x00, 0xD1}, []byte(payload)...)
	pktLen := 8 + len(body)
	pkt := make([]byte, pktLen)
	pkt[0] = 0x04
	pkt[1] = 0x01
	pkt[2] = byte(pktLen >> 8)
	pkt[3] = byte(pktLen)
	pkt[4] = 0x00
	pkt[5] = 0x35
	pkt[6] = 0x01
	pkt[7] = 0x00
	copy(pkt[8:], body)
	return pkt
}

func buildTDSReceiptDoneOnlyResp() []byte {
	// TDS 0x04 Tabular Result packet carrying only a single DONE (0xFD) token
	// with status=0x0010 (DONE_COUNT), curCmd=0x00C3 (INSERT), rowCount=1.
	body := []byte{
		0xFD,
		0x10, 0x00,
		0xC3, 0x00,
		0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	}
	pktLen := 8 + len(body)
	pkt := make([]byte, pktLen)
	pkt[0] = 0x04
	pkt[1] = 0x01
	pkt[2] = byte(pktLen >> 8)
	pkt[3] = byte(pktLen)
	pkt[4] = 0x00
	pkt[5] = 0x35
	pkt[6] = 0x01
	pkt[7] = 0x00
	copy(pkt[8:], body)
	return pkt
}

func TestOpenTestGenericWriteRefusal_200ConcurrentCallers_SharedShapeScanOnce(t *testing.T) {
	// Bypass only the ShapeBucketIndex fast path so this test exercises the
	// RunSharedPreparedShapeScan fallback path directly.
	shapeBucketBypassForTest.Store(true)
	defer shapeBucketBypassForTest.Store(false)

	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: t0, End: t0.Add(10 * time.Second)},
		{TestCase: "test-2", Start: t0.Add(30 * time.Second), End: t0.Add(40 * time.Second)},
	})

	ownMocks := make([]*models.Mock, 0, 5)
	for i := 0; i < 5; i++ {
		m := makePlainLineGenericMock(
			fmt.Sprintf("own-t2-%d", i),
			fmt.Sprintf("READ own %d\n", 1000001+i),
			fmt.Sprintf("own-%d\n", 1000001+i),
			t0.Add(31*time.Second+time.Duration(i)*time.Millisecond),
			true,
		)
		ownMocks = append(ownMocks, m)
	}

	const nPerKind = 6003
	bgMocks := make([]*models.Mock, 0, nPerKind*2)
	bgNames := make(map[string]bool, nPerKind*2)
	for i := 0; i < nPerKind; i++ {
		at := t0.Add(12*time.Second + time.Duration(i)*time.Microsecond)
		rm := makePlainLineGenericMock(fmt.Sprintf("gap-read-%d", i), "READ own 1500001\n", "own-1500001\n", at, false)
		wm := makePlainLineGenericMock(fmt.Sprintf("gap-write-%d", i), "WRITE log 1600001\n", "wrote-1600001\n", at.Add(500*time.Nanosecond), false)
		bgMocks = append(bgMocks, rm, wm)
		bgNames[rm.Name] = true
		bgNames[wm.Name] = true
	}

	db := newSharedWriteScanKeptMockDB(ownMocks, bgMocks, bgNames, sched, 1, false)
	logger := zap.NewNop()
	mode := resolveGenericCallMode(db)

	resetGenericSharedOutsideWriteScanStats()
	beforeMismatchScans := genericMismatchReportScanCount()
	beforeMismatchHits := genericMismatchReportCacheHitCount()

	const callers = 200
	var answered atomic.Int64
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	tStart := time.Now()
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startGate
			req := [][]byte{[]byte(fmt.Sprintf("WRITE log %d\n", 8900100+id))}
			pt := newPrefixTrackerFromMode(db, mode)
			_ = pt.hasShorterMatchingFirstByte(len(req[0]), req[0][0])
			ok, _, err := fuzzyMatchWithMode(context.Background(), logger, req, db, mode)
			if err != nil {
				t.Errorf("caller %d unexpected err: %v", id, err)
				return
			}
			if ok {
				answered.Add(1)
				return
			}
			_ = buildGenericMismatchReportWithMode(context.Background(), req, db, nil, mode)
		}(i)
	}
	close(startGate)
	wg.Wait()
	elapsed := time.Since(tStart)

	if got := answered.Load(); got != 0 {
		t.Fatalf("answered = %d, want 0/200 (never-recorded open-test writes must be refused)", got)
	}
	for _, om := range ownMocks {
		if db.IsOutsidePoolUsed(om.Name) {
			t.Fatalf("open test own recording %q was consumed by refused write", om.Name)
		}
	}
	builds, hits := genericSharedOutsideWriteScanStats()
	if builds != 1 {
		t.Fatalf("RunSharedPreparedShapeScan builds = %d, want exactly 1 across 200 concurrent callers", builds)
	}
	if hits < callers-1 {
		t.Fatalf("RunSharedPreparedShapeScan hits = %d, want >= %d", hits, callers-1)
	}
	mismatchScans := genericMismatchReportScanCount() - beforeMismatchScans
	mismatchHits := genericMismatchReportCacheHitCount() - beforeMismatchHits
	if mismatchScans != 1 || mismatchHits < callers-1 {
		t.Fatalf("mismatch report scans=%d hits=%d, want scans=1 hits>=%d", mismatchScans, mismatchHits, callers-1)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("200 concurrent open-test write refusals over 12006 bg mocks took %v, want <5s", elapsed)
	}
	t.Logf("OPEN_WRITE_200_SHARED_SCAN: wall=%v builds=%d hits=%d mismatch_scans=%d mismatch_hits=%d answered=0/200",
		elapsed, builds, hits, mismatchScans, mismatchHits)
}

func TestOpenTestSharedWriteScan_FullPathParity_FastEqualsFull(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: t0, End: t0.Add(10 * time.Second)},
		{TestCase: "test-2", Start: t0.Add(30 * time.Second), End: t0.Add(40 * time.Second)},
	})
	logger := zap.NewNop()

	runBoth := func(t *testing.T, name string, buildDB func() *sharedWriteScanKeptMockDB, req []byte) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			dbFast := buildDB()
			dbFull := buildDB()

			resetGenericSharedOutsideWriteScanStats()
			okFast, respFast, errFast := fuzzyMatchWithMode(context.Background(), logger, [][]byte{req}, dbFast, resolveGenericCallMode(dbFast))
			buildsFast, _ := genericSharedOutsideWriteScanStats()

			restore := withGenericDisableSharedWriteScan(true)
			okFull, respFull, errFull := fuzzyMatchWithMode(context.Background(), logger, [][]byte{req}, dbFull, resolveGenericCallMode(dbFull))
			restore()

			if (errFast != nil) != (errFull != nil) {
				t.Fatalf("err mismatch: fast=%v full=%v", errFast, errFull)
			}
			if okFast != okFull {
				t.Fatalf("matched mismatch: fast=%v full=%v", okFast, okFull)
			}
			if okFast {
				if len(respFast) != len(respFull) || len(respFast[0].Message) != len(respFull[0].Message) ||
					respFast[0].Message[0].Data != respFull[0].Message[0].Data {
					t.Fatalf("response mismatch: fast=%+v full=%+v", respFast, respFull)
				}
			}
			if buildsFast < 1 {
				t.Fatalf("expected shared scan build >= 1 on fast path, got %d", buildsFast)
			}
			dbFast.mu.RLock()
			dbFull.mu.RLock()
			if len(dbFast.usedNames) != len(dbFull.usedNames) {
				t.Fatalf("usedNames len mismatch: fast=%v full=%v", dbFast.usedNames, dbFull.usedNames)
			}
			for k, v := range dbFast.usedNames {
				if dbFull.usedNames[k] != v {
					t.Fatalf("usedNames[%q] mismatch: fast=%v full=%v", k, v, dbFull.usedNames[k])
				}
			}
			dbFull.mu.RUnlock()
			dbFast.mu.RUnlock()
		})
	}

	runBoth(t, "open_test_refused_plaintext_write_with_own_unused", func() *sharedWriteScanKeptMockDB {
		own := []*models.Mock{
			makePlainLineGenericMock("own-1", "READ own 1000001\n", "own-1000001\n", t0.Add(31*time.Second), true),
			makePlainLineGenericMock("own-2", "READ own 1000002\n", "own-1000002\n", t0.Add(32*time.Second), true),
		}
		bg := []*models.Mock{
			makePlainLineGenericMock("bg-r1", "READ own 1500001\n", "own-1500001\n", t0.Add(12*time.Second), false),
			makePlainLineGenericMock("bg-w1", "WRITE log 1600001\n", "wrote-1600001\n", t0.Add(13*time.Second), false),
			makePlainLineGenericMock("bg-w2", "WRITE log 1600001\n", "wrote-1600001\n", t0.Add(14*time.Second), false),
		}
		return newSharedWriteScanKeptMockDB(own, bg, map[string]bool{"bg-r1": true, "bg-w1": true, "bg-w2": true}, sched, 1, false)
	}, []byte("WRITE log 8900101\n"))

	tdsInsert := buildSharedScanTDSBatch("INSERT INTO events (id, payload) VALUES (1600001, 'a')")
	tdsLive := buildSharedScanTDSBatch("INSERT INTO events (id, payload) VALUES (8900101, 'b')")
	tdsReceipt := buildTDSReceiptDoneOnlyResp()
	runBoth(t, "open_test_mssql_receipt_write_served", func() *sharedWriteScanKeptMockDB {
		own := []*models.Mock{
			makePlainLineGenericMock("own-1", "READ own 1000001\n", "own-1000001\n", t0.Add(31*time.Second), true),
		}
		bg := []*models.Mock{
			makeBinaryGenericMock("tds-ins-1", tdsInsert, tdsReceipt, t0.Add(12*time.Second)),
			makeBinaryGenericMock("tds-ins-2", tdsInsert, tdsReceipt, t0.Add(13*time.Second)),
		}
		return newSharedWriteScanKeptMockDB(own, bg, map[string]bool{"tds-ins-1": true, "tds-ins-2": true}, sched, 1, false)
	}, tdsLive)

	runBoth(t, "between_tests_multi_group_worker_isolation", func() *sharedWriteScanKeptMockDB {
		bg := []*models.Mock{
			makePlainLineGenericMock("bg-a", `{"op":"write","tenant":"alpha","id":101}`, `{"ok":true,"id":101}`, t0.Add(12*time.Second), false),
			makePlainLineGenericMock("bg-b", `{"op":"write","tenant":"beta","id":202}`, `{"ok":true,"id":202}`, t0.Add(13*time.Second), false),
		}
		return newSharedWriteScanKeptMockDB(nil, bg, map[string]bool{"bg-a": true, "bg-b": true}, sched, 1, true)
	}, []byte(`{"op":"write","tenant":"gamma","id":999}`))
}

func TestOpenTestMSSQLReceipt_200ConcurrentCallers_SingleSharedScanSurvivesServedMarks(t *testing.T) {
	prevBypass := shapeBucketBypassForTest.Swap(true)
	t.Cleanup(func() { shapeBucketBypassForTest.Store(prevBypass) })
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: t0, End: t0.Add(10 * time.Second)},
		{TestCase: "test-2", Start: t0.Add(30 * time.Second), End: t0.Add(40 * time.Second)},
	})
	tdsInsert := buildSharedScanTDSBatch("INSERT INTO events (id) VALUES (N'550e8400-e29b-41d4-a716-446655440000')")
	tdsReceipt := buildTDSReceiptDoneOnlyResp()

	own := []*models.Mock{
		makePlainLineGenericMock("own-1", "READ own 1000001\n", "own-1000001\n", t0.Add(31*time.Second), true),
	}
	const nBg = 600
	bg := make([]*models.Mock, 0, nBg)
	bgNames := make(map[string]bool, nBg)
	for i := 0; i < nBg; i++ {
		m := makeBinaryGenericMock(fmt.Sprintf("tds-ins-%d", i), tdsInsert, tdsReceipt, t0.Add(12*time.Second+time.Duration(i)*time.Microsecond))
		bg = append(bg, m)
		bgNames[m.Name] = true
	}
	db := newSharedWriteScanKeptMockDB(own, bg, bgNames, sched, 1, false)
	logger := zap.NewNop()
	mode := resolveGenericCallMode(db)

	resetGenericSharedOutsideWriteScanStats()
	const callers = 200
	var answered atomic.Int64
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startGate
			req := buildSharedScanTDSBatch(fmt.Sprintf("INSERT INTO events (id) VALUES (N'7c9e6679-7425-40de-944b-a1b2c3d4%04x')", 1+id))
			ok, _, err := fuzzyMatchWithMode(context.Background(), logger, [][]byte{req}, db, mode)
			if err != nil {
				t.Errorf("caller %d err: %v", id, err)
				return
			}
			if ok {
				answered.Add(1)
			}
		}(i)
	}
	close(startGate)
	wg.Wait()

	if got := answered.Load(); got != callers {
		t.Fatalf("answered = %d, want %d/%d SQL Server receipt writes", got, callers, callers)
	}
	builds, hits := genericSharedOutsideWriteScanStats()
	if builds != 1 {
		t.Fatalf("RunSharedPreparedShapeScan builds = %d, want 1 (UseStructuralOutsideRevision must survive served marks)", builds)
	}
	if hits < callers-1 {
		t.Fatalf("RunSharedPreparedShapeScan hits = %d, want >= %d", hits, callers-1)
	}
	t.Logf("MSSQL_RECEIPT_200_SHARED_SCAN: answered=%d/200 builds=%d hits=%d", answered.Load(), builds, hits)
}

func TestBetweenTestsSingleDataAnswer_NeverRepeated_PlainTextAndAMQP(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: t0, End: t0.Add(10 * time.Second)},
		{TestCase: "test-2", Start: t0.Add(30 * time.Second), End: t0.Add(40 * time.Second)},
	})
	logger := zap.NewNop()

	t.Run("plain_text_single_data_write_served_once_then_refused", func(t *testing.T) {
		m := makePlainLineGenericMock("gap-w1", "WRITE log 11111111-1111-4111-8111-111111111101\n", "wrote-1600001\n", t0.Add(15*time.Second), false)
		db := newSharedWriteScanKeptMockDB(nil, []*models.Mock{m}, map[string]bool{m.Name: true}, sched, 1, true)
		mode := resolveGenericCallMode(db)

		ok1, resp1, err1 := fuzzyMatchWithMode(context.Background(), logger, [][]byte{[]byte("WRITE log 22222222-2222-4222-8222-222222222202\n")}, db, mode)
		if err1 != nil || !ok1 || len(resp1) == 0 {
			t.Fatalf("first between-tests write should use unused recording: ok=%v err=%v", ok1, err1)
		}
		ok2, resp2, err2 := fuzzyMatchWithMode(context.Background(), logger, [][]byte{[]byte("WRITE log 33333333-3333-4333-8333-333333333303\n")}, db, mode)
		if err2 != nil {
			t.Fatalf("second write err: %v", err2)
		}
		if ok2 {
			t.Fatalf("second between-tests data write must be refused (never repeat data), got resp=%+v", resp2)
		}
	})

	t.Run("plain_text_concurrent_exact_and_changed_served_exactly_once", func(t *testing.T) {
		m := makePlainLineGenericMock("gap-w1", "WRITE log 11111111-1111-4111-8111-111111111101\n", "wrote-1600001\n", t0.Add(15*time.Second), false)
		db := newSharedWriteScanKeptMockDB(nil, []*models.Mock{m}, map[string]bool{m.Name: true}, sched, 1, true)
		mode := resolveGenericCallMode(db)

		const workers = 16
		var served atomic.Int64
		var wg sync.WaitGroup
		gate := make(chan struct{})
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-gate
				var req []byte
				if id == 0 {
					req = []byte("WRITE log 11111111-1111-4111-8111-111111111101\n")
				} else {
					req = []byte(fmt.Sprintf("WRITE log 22222222-2222-4222-8222-%012d\n", id))
				}
				ok, _, err := fuzzyMatchWithMode(context.Background(), logger, [][]byte{req}, db, mode)
				if err != nil {
					t.Errorf("worker %d err: %v", id, err)
					return
				}
				if ok {
					served.Add(1)
				}
			}(i)
		}
		close(gate)
		wg.Wait()
		if got := served.Load(); got != 1 {
			t.Fatalf("concurrent 1-exact + 15-changed between-tests data write served %d times, want 1", got)
		}
	})

	t.Run("amqp_data_answer_between_tests_never_repeated", func(t *testing.T) {
		// Non-receipt JSON/AMQP-style write response carrying application data
		// with app-minted changing timestamp field.
		m := makePlainLineGenericMock("gap-j1", `{"op":"publish","topic":"orders","ts":"2026-12-28T10:00:01Z"}`, `{"status":"accepted","order_id":"ord-1600001"}`, t0.Add(15*time.Second), false)
		db := newSharedWriteScanKeptMockDB(nil, []*models.Mock{m}, map[string]bool{m.Name: true}, sched, 1, true)
		mode := resolveGenericCallMode(db)

		ok1, _, err1 := fuzzyMatchWithMode(context.Background(), logger, [][]byte{[]byte(`{"op":"publish","topic":"orders","ts":"2026-12-28T10:00:02Z"}`)}, db, mode)
		if err1 != nil || !ok1 {
			t.Fatalf("first json data write should serve unused recording: ok=%v err=%v", ok1, err1)
		}
		ok2, resp2, err2 := fuzzyMatchWithMode(context.Background(), logger, [][]byte{[]byte(`{"op":"publish","topic":"orders","ts":"2026-12-28T10:00:03Z"}`)}, db, mode)
		if err2 != nil {
			t.Fatalf("second json write err: %v", err2)
		}
		if ok2 {
			t.Fatalf("second between-tests data answer must be refused, got %+v", resp2)
		}
	})

	t.Run("app_start_single_write_still_repeats", func(t *testing.T) {
		m := makePlainLineGenericMock("start-w1", `{"op":"publish","ts":"2026-12-28T10:00:01Z"}`, `{"status":"ready","boot_id":"b-1"}`, t0.Add(-5*time.Second), false)
		db := newSharedWriteScanKeptMockDB(nil, []*models.Mock{m}, map[string]bool{m.Name: true}, sched, 0, true)
		db.beforeFirst = true
		mode := resolveGenericCallMode(db)

		ok1, _, err1 := fuzzyMatchWithMode(context.Background(), logger, [][]byte{[]byte(`{"op":"publish","ts":"2026-12-28T10:00:02Z"}`)}, db, mode)
		if err1 != nil || !ok1 {
			t.Fatalf("first app-start write failed: ok=%v err=%v", ok1, err1)
		}
		ok2, _, err2 := fuzzyMatchWithMode(context.Background(), logger, [][]byte{[]byte(`{"op":"publish","ts":"2026-12-28T10:00:03Z"}`)}, db, mode)
		if err2 != nil || !ok2 {
			t.Fatalf("app-start repeat must remain allowed: ok=%v err=%v", ok2, err2)
		}
	})
}

func TestReceiptCacheKey_MiddleMockNonReceiptInvalidates(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	tdsInsert := buildSharedScanTDSBatch("INSERT INTO events (id) VALUES (1600001)")
	tdsReceipt := buildTDSReceiptDoneOnlyResp()
	tdsDataResp := buildSharedScanTDSTabularData("row-data-payload")

	r1 := makeBinaryGenericMock("r1", tdsInsert, tdsReceipt, t0)
	r2 := makeBinaryGenericMock("r2", tdsInsert, tdsReceipt, t0.Add(time.Second))
	r3 := makeBinaryGenericMock("r3", tdsInsert, tdsReceipt, t0.Add(2*time.Second))
	dataMid := makeBinaryGenericMock("data-mid", tdsInsert, tdsDataResp, t0.Add(time.Second))

	echo := &genericDynamicEchoState{epoch: 1}
	if !genericShapeIsReceiptOnly(echo, 1, "generic:tds:test", []*models.Mock{r1, r2, r3}) {
		t.Fatalf("expected all-receipt cohort to be receipt-only")
	}
	if genericShapeIsReceiptOnly(echo, 1, "generic:tds:test", []*models.Mock{r1, dataMid, r3}) {
		t.Fatalf("expected cohort with data-bearing middle recording (same first/last/count) NOT to hit stale receipt-only cache")
	}
}

func TestOutsideWriteClaim_RestageResetAndEpochOwnedRelease(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: t0, End: t0.Add(10 * time.Second)},
	})
	m := makePlainLineGenericMock("w1", "WRITE log 1\n", "ok\n", t0.Add(15*time.Second), false)
	db := newSharedWriteScanKeptMockDB(nil, []*models.Mock{m}, map[string]bool{m.Name: true}, sched, 1, true)

	echo, echoEp1, _, _ := getGenericDynamicEcho(db)
	if echo == nil {
		t.Fatalf("expected echo state")
	}
	ep1 := outsideWriteClaimEpoch(db, echoEp1)
	if !echo.tryClaimOutsideWrite(ep1, m.Name) {
		t.Fatalf("first claim at ep1 should succeed")
	}
	if echo.tryClaimOutsideWrite(ep1, m.Name) {
		t.Fatalf("duplicate claim at ep1 should fail")
	}
	// Restage bumps StagingEpoch without bumping RecordedSetGen: claim must clear.
	db.triggerRestage()
	echo2, echoEp2, _, _ := getGenericDynamicEcho(db)
	ep2 := outsideWriteClaimEpoch(db, echoEp2)
	if ep2 == ep1 {
		t.Fatalf("expected new epoch after restage, got %d == %d", ep2, ep1)
	}
	if echo2.isOutsideWriteClaimed(ep2, m.Name) {
		t.Fatalf("claim from ep1 leaked across restage into ep2")
	}
	if !echo2.tryClaimOutsideWrite(ep2, m.Name) {
		t.Fatalf("claim at ep2 should succeed after restage")
	}
	// Stale release with ep1 must NOT delete ep2's active claim.
	echo2.releaseOutsideWriteClaim(ep1, m.Name)
	if !echo2.isOutsideWriteClaimed(ep2, m.Name) {
		t.Fatalf("stale release with ep1 deleted active claim owned by ep2")
	}
	echo2.releaseOutsideWriteClaim(ep2, m.Name)
	if echo2.isOutsideWriteClaimed(ep2, m.Name) {
		t.Fatalf("owner release with ep2 did not clear claim")
	}
}

func TestSharedOutsideReadBucketCanFastRefuse_MeasuredFieldAsksJudge(t *testing.T) {
	// Verify sharedOutsideReadBucketCanFastRefuse never calls a measured field
	// (such as "took" / "responseMs") DIFFERENT without asking dynamicval.
	b := &sharedOutsideReadBucket{
		exactByRawDigest:   map[[32]byte]struct{}{},
		slotKeys:           []string{"tds_took"},
		consistentSlotKeys: true,
		slotDistinctVals: []map[string]struct{}{
			{"12": {}, "15": {}},
		},
		slotAnyUUID:        []bool{false},
		slotAnyDateOrEpoch: []bool{false},
		allSameTargets:     true,
		commonTargets:      []string{"metrics"},
		sameAnswerAllOK:    false,
	}
	liveT := outsideTarget{kind: "sql", targets: []string{"metrics"}}
	baseOpts := dynamicval.Options{}

	for _, field := range []string{"took", "responseMs", "latency_ms", "duration"} {
		liveSlots := []outsideReadFilterSlot{{key: "tds_took", field: field, val: "18"}}
		if sharedOutsideReadBucketCanFastRefuse(b, []byte("SELECT * FROM metrics WHERE took = 18"), liveT, liveSlots, baseOpts) {
			t.Fatalf("sharedOutsideReadBucketCanFastRefuse must NOT fast-refuse measured field %q without shared judge", field)
		}
	}

	// Non-measured entity code judged VerdictDifferent by MatchFieldValueVerdict still fast-refuses.
	bEnt := &sharedOutsideReadBucket{
		exactByRawDigest:   map[[32]byte]struct{}{},
		slotKeys:           []string{"tds_tenant"},
		consistentSlotKeys: true,
		slotDistinctVals: []map[string]struct{}{
			{"alpha": {}, "beta": {}},
		},
		slotAnyUUID:        []bool{false},
		slotAnyDateOrEpoch: []bool{false},
		allSameTargets:     true,
		commonTargets:      []string{"orders"},
		sameAnswerAllOK:    false,
	}
	entT := outsideTarget{kind: "sql", targets: []string{"orders"}}
	entSlots := []outsideReadFilterSlot{{key: "tds_tenant", field: "tenant", val: "gamma"}}
	if !sharedOutsideReadBucketCanFastRefuse(bEnt, []byte("SELECT * FROM orders WHERE tenant = 'gamma'"), entT, entSlots, baseOpts) {
		t.Fatalf("expected VerdictDifferent entity field tenant=gamma to still fast-refuse")
	}
}

func TestSharedOutsideReadBucketCanFastRefuse_JSONCanonicalPassThrough(t *testing.T) {
	mkBucket := func(recJSONs ...string) *sharedOutsideReadBucket {
		distinct := make(map[string]struct{}, len(recJSONs))
		digests := make(map[[32]byte]struct{}, len(recJSONs))
		anyDate := false
		for _, j := range recJSONs {
			distinct[j] = struct{}{}
			hasDate, dig, valid := inspectJSONContainer(j)
			if hasDate {
				anyDate = true
			} else if valid {
				digests[dig] = struct{}{}
			}
		}
		return &sharedOutsideReadBucket{
			exactByRawDigest:       map[[32]byte]struct{}{},
			slotKeys:               []string{"tds_p1"},
			consistentSlotKeys:     true,
			slotDistinctVals:       []map[string]struct{}{distinct},
			slotAnyUUID:            []bool{false},
			slotAnyDateOrEpoch:     []bool{false},
			slotAnyJSONDateOrEpoch: []bool{anyDate},
			slotJSONCanonDigests:   []map[[32]byte]struct{}{digests},
			allSameTargets:         true,
			commonTargets:          []string{"jobs"},
			sameAnswerAllOK:        false,
		}
	}
	liveT := outsideTarget{kind: "sql", targets: []string{"jobs"}}
	baseOpts := dynamicval.Options{}

	t.Run("numeric_1_vs_1_0_undated", func(t *testing.T) {
		rec17 := `{"customer":"c-17","qty":1}`
		rec18 := `{"customer":"c-18","qty":1}`
		live10 := `{"customer":"c-17","qty":1.0}`
		liveDiff := `{"customer":"c-17","qty":2}`

		dRec, digRec, okRec := inspectJSONContainer(rec17)
		dLive, digLive, okLive := inspectJSONContainer(live10)
		if dRec || dLive || !okRec || !okLive || digRec != digLive {
			t.Fatalf("expected 1 and 1.0 to share canonical digest without date flag: rec=(%v,%v) live=(%v,%v) eq=%v",
				dRec, okRec, dLive, okLive, digRec == digLive)
		}

		b := mkBucket(rec17, rec18)
		refused, jsonRefused := sharedOutsideReadBucketCanFastRefuseKind(
			b, []byte("live-1.0"), liveT,
			[]outsideReadFilterSlot{{key: "tds_p1", field: "@p1", val: live10}},
			baseOpts,
		)
		if refused || jsonRefused {
			t.Fatalf("numeric 1 vs 1.0 must pass through to full matcher, got refused=%v jsonRefused=%v", refused, jsonRefused)
		}

		refusedDiff, jsonRefusedDiff := sharedOutsideReadBucketCanFastRefuseKind(
			b, []byte("live-qty-2"), liveT,
			[]outsideReadFilterSlot{{key: "tds_p1", field: "@p1", val: liveDiff}},
			baseOpts,
		)
		if !refusedDiff || !jsonRefusedDiff {
			t.Fatalf("unknown undated qty=2 must still fast-refuse, got refused=%v jsonRefused=%v", refusedDiff, jsonRefusedDiff)
		}
	})

	t.Run("nested_json_string_jackson_date", func(t *testing.T) {
		rec17 := `{"customer":"c-17","meta":"{\"since\":[2026,12,27,10,0,21]}"}`
		rec18 := `{"customer":"c-18","meta":"{\"since\":[2026,12,27,10,0,21]}"}`
		live17 := `{"customer":"c-17","meta":"{\"since\":[2026,12,28,10,0,21]}"}`

		if hasDate, _, _ := inspectJSONContainer(rec17); !hasDate {
			t.Fatalf("expected nested JSON-in-string Jackson date in recorded payload to set hasDate=true")
		}
		if hasDate, _, _ := inspectJSONContainer(live17); !hasDate {
			t.Fatalf("expected nested JSON-in-string Jackson date in live payload to set hasDate=true")
		}

		b := mkBucket(rec17, rec18)
		_, jsonRefused := sharedOutsideReadBucketCanFastRefuseKind(
			b, []byte("live-nested-jackson"), liveT,
			[]outsideReadFilterSlot{{key: "tds_p1", field: "@p1", val: live17}},
			baseOpts,
		)
		if jsonRefused {
			t.Fatalf("nested JSON-in-string Jackson date must NOT skip full matcher (jsonContainerRefused=true)")
		}

		// Control: undated nested JSON string with differing static tag still fast-refuses.
		bUndated := mkBucket(
			`{"customer":"c-17","meta":"{\"tag\":\"alpha\"}"}`,
			`{"customer":"c-18","meta":"{\"tag\":\"alpha\"}"}`,
		)
		refU, jsonRefU := sharedOutsideReadBucketCanFastRefuseKind(
			bUndated, []byte("live-nested-undated"), liveT,
			[]outsideReadFilterSlot{{key: "tds_p1", field: "@p1", val: `{"customer":"c-17","meta":"{\"tag\":\"beta\"}"}`}},
			baseOpts,
		)
		if !refU || !jsonRefU {
			t.Fatalf("undated nested JSON string diff must still fast-refuse, got refused=%v jsonRefused=%v", refU, jsonRefU)
		}
	})

	t.Run("depth_and_node_limit_fails_safe", func(t *testing.T) {
		deep := strings.Repeat("[", 36) + `"x"` + strings.Repeat("]", 36)
		if hasDate, _, valid := inspectJSONContainer(deep); !hasDate || valid {
			t.Fatalf("deep JSON (>32 levels) must fail safe to hasDate=true, valid=false, got (%v,%v)", hasDate, valid)
		}
		var wide strings.Builder
		wide.WriteByte('[')
		for i := 0; i < 2100; i++ {
			if i > 0 {
				wide.WriteByte(',')
			}
			wide.WriteString(`"v"`)
		}
		wide.WriteByte(']')
		if hasDate, _, valid := inspectJSONContainer(wide.String()); !hasDate || valid {
			t.Fatalf("wide JSON (>2048 nodes) must fail safe to hasDate=true, valid=false, got (%v,%v)", hasDate, valid)
		}
	})
}

func buildTDSSpExecuteSQLListWriteRPC(sqlText, paramDecl string, params []string) []byte {
	encUTF16 := func(s string) []byte {
		out := make([]byte, len(s)*2)
		for i := 0; i < len(s); i++ {
			out[2*i] = s[i]
		}
		return out
	}
	appendNVarchar := func(dst []byte, val string) []byte {
		u16 := encUTF16(val)
		dst = append(dst, 0x00, 0x00) // empty name, status flags
		dst = append(dst, 0xe7)       // NVARCHARTYPE
		maxLen := len(u16)
		if maxLen < 2 {
			maxLen = 2
		}
		if maxLen > 8000 {
			maxLen = 8000
		}
		dst = append(dst, byte(maxLen), byte(maxLen>>8))
		dst = append(dst, 0x09, 0x04, 0xd0, 0x00, 0x34) // collation
		dst = append(dst, byte(len(u16)), byte(len(u16)>>8))
		dst = append(dst, u16...)
		return dst
	}
	// ALL_HEADERS (totalLen=22, headerLen=18, type=0x0002, txDesc=0, outstanding=1)
	var body []byte
	body = append(body,
		0x16, 0x00, 0x00, 0x00,
		0x12, 0x00, 0x00, 0x00,
		0x02, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x01, 0x00, 0x00, 0x00,
	)
	// ProcIDSwitch 0xFFFF + sp_executesql (procID=10) + optionFlags=0
	body = append(body, 0xff, 0xff, 0x0a, 0x00, 0x00, 0x00)
	body = appendNVarchar(body, sqlText)
	body = appendNVarchar(body, paramDecl)
	for _, p := range params {
		body = appendNVarchar(body, p)
	}
	pktLen := 8 + len(body)
	pkt := make([]byte, pktLen)
	pkt[0] = 0x03 // RPC
	pkt[1] = 0x01 // EOM
	pkt[2] = byte(pktLen >> 8)
	pkt[3] = byte(pktLen)
	pkt[6] = 0x01
	copy(pkt[8:], body)
	return pkt
}

func TestSQLServer_ListWriteBetweenTests_200Callers_SingleSharedPass(t *testing.T) {
	ctx := context.Background()
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(24 * time.Hour)
	sqlStmt := "INSERT INTO log_tbl(id, payload) VALUES (@p1, @p2)"
	paramDecl := "@p1 nvarchar(64),@p2 nvarchar(4000)"
	bareReceiptResp := []byte{0x04, 0x01, 0x00, 0x15, 0x00, 0x33, 0x01, 0x00, 0xfd, 0x10, 0x00, 0xc3, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
	pad := strings.Repeat("x", 500)

	mkUUID := func(prefix string, seq int) string {
		// Real-entropy 36-char v4 UUIDs (48-bit node masked to 12 hex chars).
		node := (uint64(seq)*0x9e3779b1 + 0x123456789abc) & 0xffffffffffff
		return fmt.Sprintf("%s-%04x-4%03x-9%03x-%012x",
			prefix, (seq*37+0x1a2b)&0xffff, (seq*13+0x3c4)&0xfff, (seq*29+0x5e6)&0xfff, node)
	}
	mkListWrite := func(i int, day string, flipped bool, changedStatic bool) []byte {
		id := mkUUID("e3a19c20", i)
		nameA, nameB := "laptop", "mouse"
		if changedStatic {
			nameA, nameB = "changed-desk-a", "changed-chair-b"
		}
		itemA := fmt.Sprintf(`{"id":%q,"name":%q,"pad":%q}`, mkUUID("c94f82e1", i*2+1), nameA, pad)
		itemB := fmt.Sprintf(`{"id":%q,"name":%q,"pad":%q}`, mkUUID("7d2e61b4", i*2+2), nameB, pad)
		var payload string
		if flipped {
			payload = fmt.Sprintf(`{"day":%q,"items":[%s,%s]}`, day, itemB, itemA)
		} else {
			payload = fmt.Sprintf(`{"day":%q,"items":[%s,%s]}`, day, itemA, itemB)
		}
		return buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{id, payload})
	}

	buildPool := func(numWrites int) ([]*models.Mock, map[string]bool) {
		mocks := make([]*models.Mock, 0, numWrites+300)
		bgNames := make(map[string]bool, numWrites+300)
		for i := 0; i < numWrites; i++ {
			raw := mkListWrite(i+1, "2026-12-27", false, false)
			nm := fmt.Sprintf("mssql-listw-%04d", i)
			mocks = append(mocks, makeBinaryGenericMock(nm, raw, bareReceiptResp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
			bgNames[nm] = true
		}
		readSQL := "SELECT value FROM own WHERE id = @p1"
		for i := 0; i < 300; i++ {
			raw := buildTDSSpExecuteSQLListWriteRPC(readSQL, "@p1 nvarchar(64)", []string{mkUUID("4b8d1f72", i+1)})
			nm := fmt.Sprintf("mssql-read-%04d", i)
			mocks = append(mocks, makeBinaryGenericMock(nm, raw, bareReceiptResp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
			bgNames[nm] = true
		}
		return mocks, bgNames
	}

	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: recTS.Add(10 * time.Second), End: recTS.Add(20 * time.Second)},
		{TestCase: "test-2", Start: recTS.Add(30 * time.Second), End: recTS.Add(40 * time.Second)},
	})
	baseOpts := dynamicval.Options{
		RecordedAt: recTS.Add(21 * time.Second),
		Now:        liveNow,
		AppZone:    time.UTC,
	}

	runBurst := func(t *testing.T, mocks []*models.Mock, bgNames map[string]bool, outsideView bool, callers int, flipped bool, changedStatic bool, extraTag string) (int, int, int64) {
		t.Helper()
		db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, outsideView)
		resetGenericSharedOutsideWriteScanStats()
		var wg sync.WaitGroup
		gate := make(chan struct{})
		var answered atomic.Int32
		claimedNames := make(chan string, callers)
		for c := 0; c < callers; c++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				liveRaw := mkListWrite(900000+id, "2026-12-28", flipped, changedStatic)
				reqBuff := [][]byte{liveRaw}
				writeCtx, sbeClaim := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
					db.mu.Lock()
					defer db.mu.Unlock()
					if db.usedNames[cand.Name] {
						return false
					}
					db.usedNames[cand.Name] = true
					return true
				})
				<-gate
				matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
					writeCtx, zap.NewNop(), db, reqBuff, mocks, false, "direct", extraTag, nil, nil, baseOpts,
				)
				if refusePause || matched == nil {
					return
				}
				if sbeClaim != nil && sbeClaim.claimed == matched {
					answered.Add(1)
					claimedNames <- matched.Name
					return
				}
				db.mu.Lock()
				if !db.usedNames[matched.Name] {
					db.usedNames[matched.Name] = true
					db.mu.Unlock()
					answered.Add(1)
					claimedNames <- matched.Name
					return
				}
				db.mu.Unlock()
			}(c)
		}
		close(gate)
		wg.Wait()
		close(claimedNames)
		distinct := make(map[string]struct{}, callers)
		for nm := range claimedNames {
			distinct[nm] = struct{}{}
		}
		return int(answered.Load()), len(distinct), genericOutsideWriteFallbackPasses.Load()
	}

	t.Run("index_o1_200c_between_tests", func(t *testing.T) {
		mocks, bgNames := buildPool(1200)
		ans, dist, passes := runBurst(t, mocks, bgNames, true, 200, true, false, "listw-idx")
		t.Logf("index O(1) 200c between tests: answered=%d/200 distinct=%d fallback_passes=%d", ans, dist, passes)
		if passes != 0 {
			t.Fatalf("expected 0 fallback passes via ShapeBucketIndex, got %d", passes)
		}
		if ans != 200 || dist != 200 {
			t.Fatalf("expected 200/200 distinct receipts, got answered=%d distinct=%d", ans, dist)
		}
	})

	t.Run("batched_fallback_single_pass_200c", func(t *testing.T) {
		mocks, bgNames := buildPool(1200)
		prevBypass := shapeBucketBypassForTest.Swap(true)
		defer shapeBucketBypassForTest.Store(prevBypass)
		ans, dist, passes := runBurst(t, mocks, bgNames, true, 200, true, false, "listw-fb")
		t.Logf("batched fallback 200c between tests: answered=%d/200 distinct=%d passes=%d", ans, dist, passes)
		if passes > 6 {
			t.Fatalf("expected <= 6 shared fallback passes for 200 callers, got %d", passes)
		}
		if ans != 200 || dist != 200 {
			t.Fatalf("expected 200/200 distinct receipts, got answered=%d distinct=%d", ans, dist)
		}
	})

	t.Run("class_n_kept_and_flipped_300_between_and_open", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			outsideView bool
			flipped     bool
			callers     int
		}{
			{"row_i_kept_between_1c", true, false, 1},
			{"row_i_kept_between_200c", true, false, 200},
			{"row_i_kept_open_200c", false, false, 200},
			{"row_ii_flipped_between_1c", true, true, 1},
			{"row_ii_flipped_between_200c", true, true, 200},
			{"row_ii_flipped_open_200c", false, true, 200},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mocks, bgNames := buildPool(300)
				ans, dist, passes := runBurst(t, mocks, bgNames, tc.outsideView, tc.callers, tc.flipped, false, "cn-"+tc.name)
				if passes != 0 {
					t.Fatalf("%s: expected 0 fallback passes, got %d", tc.name, passes)
				}
				if ans != tc.callers || dist != tc.callers {
					t.Fatalf("%s: expected %d/%d distinct receipts, got answered=%d distinct=%d", tc.name, tc.callers, tc.callers, ans, dist)
				}
			})
		}
	})

	t.Run("class_n_part2_1x300_by_visit_count", func(t *testing.T) {
		resetGenericCandidateVisitsForTest(true)
		defer resetGenericCandidateVisitsForTest(false)

		mkRowIII := func(i int, day string, epoch int64, flipped bool) []byte {
			id := mkUUID("e3a19c20", i)
			oid1 := fmt.Sprintf("%08x9f3a%04x2b1c%04x", uint32(epoch), (i*31+0x5678)&0xffff, (i*43+0x9abc)&0xffff)
			oid2 := fmt.Sprintf("%08x4c2d%04x8e7f%04x", uint32(epoch), (i*37+0x6789)&0xffff, (i*53+0xabcd)&0xffff)
			itemA := fmt.Sprintf(`{"ts":%d,"oid":%q,"name":"laptop"}`, epoch, oid1)
			itemB := fmt.Sprintf(`{"ts":%d,"oid":%q,"name":"mouse"}`, epoch, oid2)
			payload := fmt.Sprintf(`{"day":%q,"items":[%s,%s]}`, day, itemA, itemB)
			if flipped {
				payload = fmt.Sprintf(`{"day":%q,"items":[%s,%s]}`, day, itemB, itemA)
			}
			return buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{id, payload})
		}

		// Verify embedded /orders/<uuid> and urn:uuid:<uuid> inside a TDS write
		// JSON list stay ShapeBucketSlotUnsafe (never sorted/indexed as plain).
		uPath := mkUUID("c94f82e1", 77)
		pathPkt := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{
			mkUUID("e3a19c20", 77),
			fmt.Sprintf(`{"items":[{"path":"/orders/%s","urn":"urn:uuid:%s","name":"laptop"}]}`, uPath, uPath),
		})
		if lv, ok := ExtractGenericShapeBucketLive([][]byte{pathPkt}, pathPkt, prepareGenericPayload(pathPkt, false), 0); !ok || len(lv.Slots) != 2 || lv.Slots[1].Class != integrations.ShapeBucketSlotUnsafe {
			t.Fatalf("TDS JSON list with /orders/<uuid> and urn:uuid:<uuid> must stay ShapeBucketSlotUnsafe, got ok=%v slots=%+v", ok, lv.Slots)
		}

		for _, tc := range []struct {
			name    string
			rowIII  bool
			flipped bool
		}{
			{"row_i_kept_1x300", false, false},
			{"row_ii_flipped_1x300", false, true},
			{"row_iii_epoch_oid_1x300", true, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				const n = 300
				mocks := make([]*models.Mock, 0, n)
				bgNames := make(map[string]bool, n)
				for i := 0; i < n; i++ {
					var raw []byte
					if tc.rowIII {
						raw = mkRowIII(i+1, "2026-12-27", recTS.Add(21*time.Second).Unix(), false)
					} else {
						raw = mkListWrite(i+1, "2026-12-27", false, false)
					}
					nm := fmt.Sprintf("cn2-%s-%04d", tc.name, i)
					mocks = append(mocks, makeBinaryGenericMock(nm, raw, bareReceiptResp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
					bgNames[nm] = true
				}
				db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
				resetGenericSharedOutsideWriteScanStats()
				resetGenericCandidateVisitsForTest(true)
				distinct := make(map[string]struct{}, n)
				for i := 0; i < n; i++ {
					var liveRaw []byte
					if tc.rowIII {
						liveRaw = mkRowIII(900000+i, "2026-12-28", liveNow.Unix(), tc.flipped)
					} else {
						liveRaw = mkListWrite(900000+i, "2026-12-28", tc.flipped, false)
					}
					writeCtx, sbeClaim := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
						db.mu.Lock()
						defer db.mu.Unlock()
						if db.usedNames[cand.Name] {
							return false
						}
						db.usedNames[cand.Name] = true
						return true
					})
					matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
						writeCtx, zap.NewNop(), db, [][]byte{liveRaw}, mocks, false, "direct", "cn2-"+tc.name, nil, nil, baseOpts,
					)
					if refusePause || matched == nil || sbeClaim == nil || sbeClaim.claimed != matched {
						t.Fatalf("%s call %d failed: matched=%v refuse=%v", tc.name, i, matched != nil, refusePause)
					}
					distinct[matched.Name] = struct{}{}
				}
				visits := genericCandidateVisitsForTest.Load()
				passes := genericOutsideWriteFallbackPasses.Load()
				t.Logf("%s: distinct=%d/%d visits=%d (%.2f/call) passes=%d",
					tc.name, len(distinct), n, visits, float64(visits)/float64(n), passes)
				if len(distinct) != n {
					t.Fatalf("%s: expected %d distinct receipts, got %d", tc.name, n, len(distinct))
				}
				if passes != 0 {
					t.Fatalf("%s: expected 0 fallback passes, got %d", tc.name, passes)
				}
				if visits > int64(n*2) {
					t.Fatalf("%s: expected <= %d candidate visits (<=2/call), got %d", tc.name, n*2, visits)
				}
			})
		}
	})

	t.Run("generic_json_write_list_only_slot_unsafe_1x300", func(t *testing.T) {
		resetGenericCandidateVisitsForTest(true)
		defer resetGenericCandidateVisitsForTest(false)
		const n = 300
		mkGen := func(i int, customer, day string, flipped bool) string {
			u1 := mkUUID("c94f82e1", i*2+1)
			u2 := mkUUID("7d2e61b4", i*2+2)
			a := fmt.Sprintf(`{"id":%q,"name":"laptop"}`, u1)
			b := fmt.Sprintf(`{"id":%q,"name":"mouse"}`, u2)
			if flipped {
				return fmt.Sprintf("WRITE log {\"customer\":%q,\"day\":%q,\"items\":[%s,%s]}\n", customer, day, b, a)
			}
			return fmt.Sprintf("WRITE log {\"customer\":%q,\"day\":%q,\"items\":[%s,%s]}\n", customer, day, a, b)
		}
		mocks := make([]*models.Mock, 0, n*2)
		bgNames := make(map[string]bool, n*2)
		for i := 0; i < n; i++ {
			nmA := fmt.Sprintf("gen-c17-%04d", i)
			mocks = append(mocks, makePlainLineGenericMock(nmA, mkGen(i+1, "c-17", "2026-12-27", false), "OK\n", recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond), false))
			bgNames[nmA] = true
			nmB := fmt.Sprintf("gen-c18-%04d", i)
			mocks = append(mocks, makePlainLineGenericMock(nmB, mkGen(i+1, "c-18", "2026-12-27", false), "OK\n", recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond), false))
			bgNames[nmB] = true
		}
		db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
		resetGenericSharedOutsideWriteScanStats()
		resetGenericCandidateVisitsForTest(true)
		distinct := make(map[string]struct{}, n)
		for i := 0; i < n; i++ {
			liveRaw := []byte(mkGen(900000+i, "c-17", "2026-12-28", true))
			writeCtx, sbeClaim := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
				db.mu.Lock()
				defer db.mu.Unlock()
				if db.usedNames[cand.Name] {
					return false
				}
				db.usedNames[cand.Name] = true
				return true
			})
			matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
				writeCtx, zap.NewNop(), db, [][]byte{liveRaw}, mocks, false, "direct", "gen-listw", nil, nil, baseOpts,
			)
			if refusePause || matched == nil || sbeClaim == nil || sbeClaim.claimed != matched {
				t.Fatalf("generic list write %d failed: matched=%v refuse=%v", i, matched != nil, refusePause)
			}
			if !strings.HasPrefix(matched.Name, "gen-c17-") {
				t.Fatalf("customer c-17 must narrow via index, got %s", matched.Name)
			}
			distinct[matched.Name] = struct{}{}
		}
		visits := genericCandidateVisitsForTest.Load()
		passes := genericOutsideWriteFallbackPasses.Load()
		t.Logf("generic JSON list write 1x300: distinct=%d/%d visits=%d (%.2f/call) passes=%d",
			len(distinct), n, visits, float64(visits)/float64(n), passes)
		if len(distinct) != n || passes != 0 || visits > int64(n*2) {
			t.Fatalf("expected 300/300 distinct, passes=0, visits<=%d; got distinct=%d passes=%d visits=%d",
				n*2, len(distinct), passes, visits)
		}
	})

	t.Run("batched_fallback_b1_b2_b3_regressions", func(t *testing.T) {
		prevBypass := shapeBucketBypassForTest.Swap(true)
		defer shapeBucketBypassForTest.Store(prevBypass)
		prevDisable := genericDisableSharedWriteScanForTest.Swap(true)
		defer genericDisableSharedWriteScanForTest.Store(prevDisable)

		// B1: recording #150 (past 64 non-matching siblings) must be found and
		// served by the single shared pass, never refused at #64.
		t.Run("b1_finds_recording_at_150_past_64", func(t *testing.T) {
			resetGenericSharedOutsideWriteScanStats()
			const total = 300
			mocks := make([]*models.Mock, 0, total)
			bgNames := make(map[string]bool, total)
			for i := 0; i < total; i++ {
				changed := i != 150
				raw := mkListWrite(i+1, "2026-12-27", false, changed)
				nm := fmt.Sprintf("b1-rec-%04d", i)
				mocks = append(mocks, makeBinaryGenericMock(nm, raw, bareReceiptResp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
				bgNames[nm] = true
			}
			db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
			liveRaw := mkListWrite(900150, "2026-12-28", true, false)
			writeCtx, sbeClaim := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
				db.mu.Lock()
				defer db.mu.Unlock()
				if db.usedNames[cand.Name] {
					return false
				}
				db.usedNames[cand.Name] = true
				return true
			})
			matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
				writeCtx, zap.NewNop(), db, [][]byte{liveRaw}, mocks, false, "direct", "b1-150", nil, nil, baseOpts,
			)
			if refusePause || matched == nil || matched.Name != "b1-rec-0150" || sbeClaim == nil || sbeClaim.claimed != matched {
				t.Fatalf("expected recording b1-rec-0150 past #64, got matched=%v refuse=%v", matched, refusePause)
			}
			if passes := genericOutsideWriteFallbackPasses.Load(); passes != 1 {
				t.Fatalf("expected 1 batched fallback pass for b1, got %d", passes)
			}
		})

		// B2: 8 concurrent waves on 8 distinct shapes must never evict each
		// other's ephemeral prep slots or abort prematurely, and leave 0
		// retained entries after waves complete.
		t.Run("b2_8_concurrent_waves_no_eviction", func(t *testing.T) {
			const waves = 8
			const perWave = 40
			mocks := make([]*models.Mock, 0, waves*perWave)
			bgNames := make(map[string]bool, waves*perWave)
			mkShape := func(w, seq int, day string) []byte {
				stmt := fmt.Sprintf("INSERT INTO log_tbl_%d(id, payload) VALUES (@p1, @p2)", w)
				id := mkUUID("e3a19c20", w*1000+seq)
				itemA := fmt.Sprintf(`{"id":%q,"name":"laptop","pad":%q}`, mkUUID("c94f82e1", w*2000+seq*2+1), pad)
				itemB := fmt.Sprintf(`{"id":%q,"name":"mouse","pad":%q}`, mkUUID("7d2e61b4", w*2000+seq*2+2), pad)
				payload := fmt.Sprintf(`{"day":%q,"items":[%s,%s]}`, day, itemA, itemB)
				return buildTDSSpExecuteSQLListWriteRPC(stmt, paramDecl, []string{id, payload})
			}
			for w := 0; w < waves; w++ {
				for i := 0; i < perWave; i++ {
					nm := fmt.Sprintf("b2-w%d-%03d", w, i)
					mocks = append(mocks, makeBinaryGenericMock(nm, mkShape(w, i+1, "2026-12-27"), bareReceiptResp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
					bgNames[nm] = true
				}
			}
			db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
			var wg sync.WaitGroup
			gate := make(chan struct{})
			var answered atomic.Int32
			const callersPerWave = 10
			for w := 0; w < waves; w++ {
				for c := 0; c < callersPerWave; c++ {
					wg.Add(1)
					go func(wi, ci int) {
						defer wg.Done()
						liveRaw := mkShape(wi, 9000+ci, "2026-12-28")
						writeCtx, sbeClaim := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
							db.mu.Lock()
							defer db.mu.Unlock()
							if db.usedNames[cand.Name] {
								return false
							}
							db.usedNames[cand.Name] = true
							return true
						})
						<-gate
						matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
							writeCtx, zap.NewNop(), db, [][]byte{liveRaw}, mocks, false, "direct", fmt.Sprintf("b2-w%d", wi), nil, nil, baseOpts,
						)
						if !refusePause && matched != nil && sbeClaim != nil && sbeClaim.claimed == matched {
							answered.Add(1)
						}
					}(w, c)
				}
			}
			close(gate)
			wg.Wait()
			if got := answered.Load(); got != waves*callersPerWave {
				t.Fatalf("expected %d/%d distinct answers across 8 concurrent waves, got %d", waves*callersPerWave, waves*callersPerWave, got)
			}
			echo, _, _, _ := getGenericDynamicEcho(db)
			echo.ephemeralPrepMu.Lock()
			rem := len(echo.ephemeralPreps)
			echo.ephemeralPrepMu.Unlock()
			if rem != 0 {
				t.Fatalf("expected 0 retained ephemeralPreps after waves finish, got %d", rem)
			}
		})

		// B3: 50 concurrent writers sending byte-identical request payloads
		// must claim 50 distinct unused recordings, not coalesce onto 1.
		t.Run("b3_identical_writers_claim_distinct_recordings", func(t *testing.T) {
			mocks, bgNames := buildPool(400)
			db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
			identicalRaw := mkListWrite(999999, "2026-12-28", true, false)
			const callers = 50
			var wg sync.WaitGroup
			gate := make(chan struct{})
			claimed := make(chan string, callers)
			for c := 0; c < callers; c++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					writeCtx, sbeClaim := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
						db.mu.Lock()
						defer db.mu.Unlock()
						if db.usedNames[cand.Name] {
							return false
						}
						db.usedNames[cand.Name] = true
						return true
					})
					<-gate
					matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
						writeCtx, zap.NewNop(), db, [][]byte{identicalRaw}, mocks, false, "direct", "b3-ident", nil, nil, baseOpts,
					)
					if !refusePause && matched != nil && sbeClaim != nil && sbeClaim.claimed == matched {
						claimed <- matched.Name
					}
				}()
			}
			close(gate)
			wg.Wait()
			close(claimed)
			distinct := make(map[string]struct{}, callers)
			for nm := range claimed {
				distinct[nm] = struct{}{}
			}
			if len(distinct) != callers {
				t.Fatalf("expected %d distinct claimed recordings for identical concurrent writers, got %d", callers, len(distinct))
			}
		})
	})

	t.Run("index_b1_finds_recording_past_64_tds_and_generic", func(t *testing.T) {
		// Index ON (no bypass): matching recordings sit at #150..#349 behind
		// 150 non-fitting siblings of the same shape (> 256 total). Both 1 and
		// 200 concurrent callers must find and serve them (never refuse at #64).
		t.Run("tds_1c_and_200c", func(t *testing.T) {
			for _, callers := range []int{1, 200} {
				t.Run(fmt.Sprintf("%dc", callers), func(t *testing.T) {
					const total = 400
					mocks := make([]*models.Mock, 0, total)
					bgNames := make(map[string]bool, total)
					for i := 0; i < total; i++ {
						changed := i < 150
						raw := mkListWrite(i+1, "2026-12-27", false, changed)
						nm := fmt.Sprintf("idx-b1-tds-%d-%04d", callers, i)
						mocks = append(mocks, makeBinaryGenericMock(nm, raw, bareReceiptResp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
						bgNames[nm] = true
					}
					ans, dist, _ := runBurst(t, mocks, bgNames, true, callers, true, false, fmt.Sprintf("idx-b1-tds-%d", callers))
					if ans != callers || dist != callers {
						t.Fatalf("TDS index-ON past #64 (%dc): expected %d/%d distinct, got ans=%d dist=%d", callers, callers, callers, ans, dist)
					}
				})
			}
		})

		t.Run("generic_json_1c_and_200c", func(t *testing.T) {
			mkGenList := func(i int, day string, flipped, changed bool) string {
				u1 := mkUUID("c94f82e1", i*2+1)
				u2 := mkUUID("7d2e61b4", i*2+2)
				nA, nB := "laptop", "mouse"
				if changed {
					nA, nB = "changed-desk-a", "changed-chair-b"
				}
				a := fmt.Sprintf(`{"id":%q,"name":%q}`, u1, nA)
				b := fmt.Sprintf(`{"id":%q,"name":%q}`, u2, nB)
				if flipped {
					return fmt.Sprintf("WRITE log {\"id\":%q,\"day\":%q,\"items\":[%s,%s]}\n", mkUUID("e3a19c20", i), day, b, a)
				}
				return fmt.Sprintf("WRITE log {\"id\":%q,\"day\":%q,\"items\":[%s,%s]}\n", mkUUID("e3a19c20", i), day, a, b)
			}
			for _, callers := range []int{1, 200} {
				t.Run(fmt.Sprintf("%dc", callers), func(t *testing.T) {
					const total = 400
					mocks := make([]*models.Mock, 0, total)
					bgNames := make(map[string]bool, total)
					for i := 0; i < total; i++ {
						changed := i < 150
						nm := fmt.Sprintf("idx-b1-gen-%d-%04d", callers, i)
						mocks = append(mocks, makePlainLineGenericMock(nm, mkGenList(i+1, "2026-12-27", false, changed), "OK\n", recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond), false))
						bgNames[nm] = true
					}
					db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
					var wg sync.WaitGroup
					gate := make(chan struct{})
					claimed := make(chan string, callers)
					for c := 0; c < callers; c++ {
						wg.Add(1)
						go func(id int) {
							defer wg.Done()
							liveRaw := []byte(mkGenList(900000+id, "2026-12-28", true, false))
							writeCtx, sbeClaim := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
								db.mu.Lock()
								defer db.mu.Unlock()
								if db.usedNames[cand.Name] {
									return false
								}
								db.usedNames[cand.Name] = true
								return true
							})
							<-gate
							matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
								writeCtx, zap.NewNop(), db, [][]byte{liveRaw}, mocks, false, "direct", fmt.Sprintf("idx-b1-gen-%d", callers), nil, nil, baseOpts,
							)
							if !refusePause && matched != nil && sbeClaim != nil && sbeClaim.claimed == matched {
								claimed <- matched.Name
							}
						}(c)
					}
					close(gate)
					wg.Wait()
					close(claimed)
					distinct := make(map[string]struct{}, callers)
					for nm := range claimed {
						distinct[nm] = struct{}{}
					}
					if len(distinct) != callers {
						t.Fatalf("Generic JSON index-ON past #64 (%dc): expected %d distinct, got %d", callers, callers, len(distinct))
					}
				})
			}
		})
	})

	t.Run("index_honors_noise_marks_on_json_write", func(t *testing.T) {
		for _, poolSize := range []int{20, 300} {
			t.Run(fmt.Sprintf("pool_%d", poolSize), func(t *testing.T) {
				mocks := make([]*models.Mock, 0, poolSize)
				bgNames := make(map[string]bool, poolSize)
				for i := 0; i < poolSize; i++ {
					id := mkUUID("e3a19c20", i+1)
					recSecret := fmt.Sprintf("sec-rec-%04d", i)
					req := fmt.Sprintf("WRITE log {\"id\":%q,\"secret\":%q,\"items\":[{\"id\":%q,\"name\":\"laptop\"}]}\n", id, recSecret, mkUUID("c94f82e1", i+1))
					nm := fmt.Sprintf("noise-gen-%d-%04d", poolSize, i)
					m := makePlainLineGenericMock(nm, req, "OK\n", recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond), false)
					if i == poolSize-1 {
						m.Noise = []string{"^" + recSecret + "$"}
					}
					mocks = append(mocks, m)
					bgNames[nm] = true
				}
				db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
				liveReq := []byte(fmt.Sprintf("WRITE log {\"id\":%q,\"secret\":\"sec-live-xyz\",\"items\":[{\"id\":%q,\"name\":\"laptop\"}]}\n", mkUUID("e3a19c20", 9999), mkUUID("c94f82e1", 9999)))
				writeCtx, _ := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
					db.mu.Lock()
					defer db.mu.Unlock()
					if db.usedNames[cand.Name] {
						return false
					}
					db.usedNames[cand.Name] = true
					return true
				})
				matched, _, refusePause, _, _, _, _ := matchOutsideChangedWritePool(
					writeCtx, zap.NewNop(), db, [][]byte{liveReq}, mocks, false, "direct", fmt.Sprintf("noise-%d", poolSize), nil, nil, baseOpts,
				)
				wantName := fmt.Sprintf("noise-gen-%d-%04d", poolSize, poolSize-1)
				if refusePause || matched == nil || matched.Name != wantName {
					t.Fatalf("pool %d: expected noise-marked recording %s, got matched=%v refuse=%v", poolSize, wantName, matched, refusePause)
				}
			})
		}
	})

	t.Run("refused_changed_static_200c_fast", func(t *testing.T) {
		mocks, bgNames := buildPool(400)
		ans, _, passes := runBurst(t, mocks, bgNames, true, 200, false, true, "listw-ref")
		if ans != 0 {
			t.Fatalf("expected 0/200 answered for changed static list items, got %d", ans)
		}
		if passes > 6 {
			t.Fatalf("expected <= 6 shared fallback passes on refused list write, got %d", passes)
		}
	})
}

func TestOutsideWrite_Q17_FastPathEqualsFallbackEqualsFullPath(t *testing.T) {
	ctx := context.Background()
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(24 * time.Hour)
	sqlStmt := "INSERT INTO log_tbl(id, payload) VALUES (@p1, @p2)"
	paramDecl := "@p1 nvarchar(64),@p2 nvarchar(4000)"
	bareReceiptResp := []byte{0x04, 0x01, 0x00, 0x15, 0x00, 0x33, 0x01, 0x00, 0xfd, 0x10, 0x00, 0xc3, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: recTS.Add(10 * time.Second), End: recTS.Add(20 * time.Second)},
		{TestCase: "test-2", Start: recTS.Add(30 * time.Second), End: recTS.Add(40 * time.Second)},
	})
	baseOpts := dynamicval.Options{
		RecordedAt: recTS.Add(21 * time.Second),
		Now:        liveNow,
		AppZone:    time.UTC,
	}
	mkUUID := func(prefix string, seq int) string {
		node := (uint64(seq)*0x9e3779b1 + 0x123456789abc) & 0xffffffffffff
		return fmt.Sprintf("%s-%04x-4%03x-9%03x-%012x",
			prefix, (seq*37+0x1a2b)&0xffff, (seq*13+0x3c4)&0xfff, (seq*29+0x5e6)&0xfff, node)
	}
	mkTDS := func(seq int, day, tagA, tagB string, flipped, extraItem bool) []byte {
		id := mkUUID("e3a19c20", seq)
		a := fmt.Sprintf(`{"id":%q,"name":%q}`, mkUUID("c94f82e1", seq*3+1), tagA)
		b := fmt.Sprintf(`{"id":%q,"name":%q}`, mkUUID("7d2e61b4", seq*3+2), tagB)
		items := a + "," + b
		if flipped {
			items = b + "," + a
		}
		if extraItem {
			c := fmt.Sprintf(`{"id":%q,"name":"extra"}`, mkUUID("5a1e90c3", seq*3+3))
			items = items + "," + c
		}
		return buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{id, fmt.Sprintf(`{"day":%q,"items":[%s]}`, day, items)})
	}
	mkGen := func(seq int, cust, day, tagA, tagB string, flipped, extraItem bool) []byte {
		a := fmt.Sprintf(`{"id":%q,"name":%q}`, mkUUID("c94f82e1", seq*3+1), tagA)
		b := fmt.Sprintf(`{"id":%q,"name":%q}`, mkUUID("7d2e61b4", seq*3+2), tagB)
		items := a + "," + b
		if flipped {
			items = b + "," + a
		}
		if extraItem {
			c := fmt.Sprintf(`{"id":%q,"name":"extra"}`, mkUUID("5a1e90c3", seq*3+3))
			items = items + "," + c
		}
		return []byte(fmt.Sprintf("WRITE log {\"customer\":%q,\"id\":%q,\"day\":%q,\"items\":[%s]}\n", cust, mkUUID("e3a19c20", seq), day, items))
	}

	type q17Case struct {
		name string
		raw  []byte
	}
	runParity := func(t *testing.T, label string, pool []*models.Mock, bgNames map[string]bool, cases []q17Case) {
		t.Helper()
		type outcome struct {
			served  bool
			refused bool
		}
		evalMode := func(mode string) []outcome {
			prevSB := shapeBucketBypassForTest.Load()
			prevDis := genericDisableSharedWriteScanForTest.Load()
			prevFull := outsideRuleABypassFastPathForTest.Load()
			defer func() {
				shapeBucketBypassForTest.Store(prevSB)
				genericDisableSharedWriteScanForTest.Store(prevDis)
				outsideRuleABypassFastPathForTest.Store(prevFull)
			}()
			switch mode {
			case "index":
				shapeBucketBypassForTest.Store(false)
				genericDisableSharedWriteScanForTest.Store(false)
				outsideRuleABypassFastPathForTest.Store(false)
			case "fallback":
				shapeBucketBypassForTest.Store(true)
				genericDisableSharedWriteScanForTest.Store(true)
				outsideRuleABypassFastPathForTest.Store(false)
			case "full":
				shapeBucketBypassForTest.Store(true)
				genericDisableSharedWriteScanForTest.Store(true)
				outsideRuleABypassFastPathForTest.Store(true)
			}
			db := newSharedWriteScanKeptMockDB(nil, pool, bgNames, sched, 1, true)
			res := make([]outcome, len(cases))
			for i, tc := range cases {
				writeCtx, _ := withGenericShapeBucketStoreClaim(ctx, func(cand *models.Mock) bool {
					db.mu.Lock()
					defer db.mu.Unlock()
					if db.usedNames[cand.Name] {
						return false
					}
					db.usedNames[cand.Name] = true
					return true
				})
				m, _, ref, _, _, _, _ := matchOutsideChangedWritePool(
					writeCtx, zap.NewNop(), db, [][]byte{tc.raw}, pool, false, "direct", label+"-"+mode, nil, nil, baseOpts,
				)
				if !ref && m != nil {
					db.mu.Lock()
					db.usedNames[m.Name] = true
					db.mu.Unlock()
					res[i] = outcome{served: true}
				} else {
					res[i] = outcome{refused: true}
				}
			}
			return res
		}
		idxOut := evalMode("index")
		fbOut := evalMode("fallback")
		fullOut := evalMode("full")
		for i, tc := range cases {
			if idxOut[i] != fullOut[i] || fbOut[i] != fullOut[i] {
				t.Fatalf("%s case %d (%s): parity mismatch: index=%+v fallback=%+v full=%+v",
					label, i, tc.name, idxOut[i], fbOut[i], fullOut[i])
			}
		}
	}

	// Build a 300-mock TDS pool where #0..#149 are group-A, #150..#299 are group-B
	// (testing past-#64 matching, reordered lists, A/A/B, length mismatch,
	// off-clock 2019 date, and changed static items).
	tdsPool := make([]*models.Mock, 0, 300)
	tdsBG := make(map[string]bool, 300)
	for i := 0; i < 300; i++ {
		tA, tB := "alpha", "beta"
		if i >= 150 {
			tA, tB = "laptop", "mouse"
		}
		nm := fmt.Sprintf("q17-tds-%04d", i)
		tdsPool = append(tdsPool, makeBinaryGenericMock(nm, mkTDS(i+1, "2026-12-27", tA, tB, false, false), bareReceiptResp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
		tdsBG[nm] = true
	}
	tdsCases := []q17Case{
		{"tds_front_kept", mkTDS(9001, "2026-12-28", "alpha", "beta", false, false)},
		{"tds_front_flipped", mkTDS(9002, "2026-12-28", "alpha", "beta", true, false)},
		{"tds_past64_at150_flipped", mkTDS(9003, "2026-12-28", "laptop", "mouse", true, false)},
		{"tds_past64_repeat_A_A_B", mkTDS(9004, "2026-12-28", "laptop", "mouse", false, false)},
		{"tds_changed_static_refuse", mkTDS(9005, "2026-12-28", "unknownA", "unknownB", false, false)},
		{"tds_extra_item_len_refuse", mkTDS(9006, "2026-12-28", "alpha", "beta", false, true)},
		{"tds_offclock_2019_refuse", mkTDS(9007, "2019-01-02", "alpha", "beta", false, false)},
	}
	runParity(t, "tds-300", tdsPool, tdsBG, tdsCases)

	// Build a 300-mock Generic JSON pool covering sibling customer narrowing,
	// past-#64 bucket match, flipped lists, extra item length, and 2019 date.
	genPool := make([]*models.Mock, 0, 300)
	genBG := make(map[string]bool, 300)
	for i := 0; i < 300; i++ {
		cust, tA, tB := "c-17", "alpha", "beta"
		if i >= 150 {
			tA, tB = "laptop", "mouse"
		}
		if i >= 260 {
			cust = "c-18"
		}
		nm := fmt.Sprintf("q17-gen-%04d", i)
		genPool = append(genPool, makePlainLineGenericMock(nm, string(mkGen(i+1, cust, "2026-12-27", tA, tB, false, false)), "OK\n", recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond), false))
		genBG[nm] = true
	}
	genCases := []q17Case{
		{"gen_c17_front_flipped", mkGen(9101, "c-17", "2026-12-28", "alpha", "beta", true, false)},
		{"gen_c17_past64_at150_flipped", mkGen(9102, "c-17", "2026-12-28", "laptop", "mouse", true, false)},
		{"gen_c18_narrowed_flipped", mkGen(9103, "c-18", "2026-12-28", "laptop", "mouse", true, false)},
		{"gen_unknown_cust_refuse", mkGen(9104, "c-99", "2026-12-28", "alpha", "beta", false, false)},
		{"gen_changed_static_refuse", mkGen(9105, "c-17", "2026-12-28", "unknownA", "unknownB", false, false)},
		{"gen_extra_item_len_refuse", mkGen(9106, "c-17", "2026-12-28", "alpha", "beta", false, true)},
		{"gen_offclock_2019_refuse", mkGen(9107, "c-17", "2019-01-02", "alpha", "beta", false, false)},
	}
	runParity(t, "gen-300", genPool, genBG, genCases)
}

func TestShapeBucket_M1_M2_NoiseMarkedReads(t *testing.T) {
	ctx := context.Background()
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC) // Sunday (dow=0)
	liveNow := recTS.Add(24 * time.Hour)                    // Monday (dow=1)
	sched := models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: recTS.Add(10 * time.Second), End: recTS.Add(20 * time.Second)},
		{TestCase: "test-2", Start: recTS.Add(30 * time.Second), End: recTS.Add(40 * time.Second)},
	})
	baseOpts := dynamicval.Options{
		RecordedAt: recTS.Add(21 * time.Second),
		Now:        liveNow,
		AppZone:    time.UTC,
	}

	// M1: 16 recordings of another weekday (Sunday dow=0, 2026-12-27), one of
	// them of another id with a learned noise mark on the date field. Index ON,
	// 1 and 200 callers polling Monday (dow=1, 2026-12-28) for id=100 must NOT
	// let the 1 marked recording hide weekday retry.
	t.Run("m1_weekday_retry_not_hidden_by_marked_recording", func(t *testing.T) {
		sqlStmt := "SELECT val FROM dow_tbl WHERE id = @p1 AND dt = @p2 AND DATEPART(dw, dt) = @p3"
		paramDecl := "@p1 nvarchar(32),@p2 nvarchar(32),@p3 nvarchar(8)"
		mocks := make([]*models.Mock, 0, 17)
		bgNames := make(map[string]bool, 17)
		for i := 0; i < 16; i++ {
			id := fmt.Sprintf("rec-%03d", 100+i)
			dt, dow := "2026-12-27", "0"
			at := recTS.Add(21*time.Second + time.Duration(i)*time.Millisecond)
			if i >= 8 {
				dt, dow = "2026-12-26", "6"
				at = recTS.Add(-24*time.Hour + 21*time.Second + time.Duration(i)*time.Millisecond)
			}
			raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{id, dt, dow})
			resp := buildSharedScanTDSTabularData("own-" + id)
			nm := fmt.Sprintf("m1-dow-%02d", i)
			mocks = append(mocks, makeBinaryGenericMock(nm, raw, resp, at))
			bgNames[nm] = true
		}
		// 17th recording: another id with a learned noise mark on the date field.
		markedRaw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{"rec-999", "2026-12-27", "0"})
		markedMock := makeBinaryGenericMock("m1-marked-999", markedRaw, buildSharedScanTDSTabularData("own-rec-999"), recTS.Add(22*time.Second))
		markedMock.Noise = []string{"^2026-12-27$"}
		mocks = append(mocks, markedMock)
		bgNames[markedMock.Name] = true

		for _, callers := range []int{1, 200} {
			t.Run(fmt.Sprintf("%dc", callers), func(t *testing.T) {
				db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
				liveRaw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{"rec-100", "2026-12-28", "1"})
				var wg sync.WaitGroup
				gate := make(chan struct{})
				errs := make(chan string, callers)
				for c := 0; c < callers; c++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-gate
						handled, won := tryGenericShapeBucketGapRead(
							ctx, db, [][]byte{liveRaw}, mocks, nil, nil, nil, time.Time{}, false, baseOpts, "m1-test",
						)
						if !handled || won == nil || won.Name != "m1-dow-00" {
							got := "<nil>"
							if won != nil {
								got = won.Name
							}
							errs <- fmt.Sprintf("handled=%v won=%s want=m1-dow-00", handled, got)
						}
					}()
				}
				close(gate)
				wg.Wait()
				close(errs)
				for e := range errs {
					t.Fatalf("M1 (%dc) failed: %s", callers, e)
				}
			})
		}
	})

	// M2: 40 noise-marked recordings (> 32 giant bucket) of several tenants
	// (tenant-1..tenant-10), poll for tenant-7 with index ON (1 and 200 callers).
	// The index must NEVER hand out a marked recording without full comparison;
	// it must skip marked recordings and delegate to the slow path / shared
	// read scan so tenant-7 gets tenant-7's own recording.
	t.Run("m2_40_marked_multitenant_poll_tenant_7", func(t *testing.T) {
		mocks := make([]*models.Mock, 0, 40)
		bgNames := make(map[string]bool, 40)
		for i := 0; i < 40; i++ {
			tenant := fmt.Sprintf("tenant-%d", (i%10)+1)
			req := fmt.Sprintf("READ own {\"tenant\":%q,\"day\":\"2026-12-27\",\"nonce\":\"n-%02d\"}\n", tenant, i)
			resp := fmt.Sprintf("VAL %s-ok\n", tenant)
			nm := fmt.Sprintf("m2-%s-%02d", tenant, i)
			m := makePlainLineGenericMock(nm, req, resp, recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond), false)
			m.Noise = []string{fmt.Sprintf("^n-%02d$", i)}
			mocks = append(mocks, m)
			bgNames[nm] = true
		}
		for _, callers := range []int{1, 200} {
			t.Run(fmt.Sprintf("%dc", callers), func(t *testing.T) {
				db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
				liveRaw := []byte("READ own {\"tenant\":\"tenant-7\",\"day\":\"2026-12-28\",\"nonce\":\"n-live\"}\n")
				var wg sync.WaitGroup
				gate := make(chan struct{})
				errs := make(chan string, callers)
				for c := 0; c < callers; c++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-gate
						handled, won := tryGenericShapeBucketGapRead(
							ctx, db, [][]byte{liveRaw}, mocks, nil, nil, nil, time.Time{}, false, baseOpts, "m2-test",
						)
						if handled && won != nil && !strings.HasPrefix(won.Name, "m2-tenant-7-") {
							errs <- fmt.Sprintf("index handed out wrong tenant without full compare: %s", won.Name)
							return
						}
						if handled && won == nil {
							errs <- "index wrongly refused 40-marked multitenant bucket instead of deferring to slow path"
						}
					}()
				}
				close(gate)
				wg.Wait()
				close(errs)
				for e := range errs {
					t.Fatalf("M2 (%dc) failed: %s", callers, e)
				}
			})
		}
	})

	// INBOX 19:28 #1-#5 + FA1: 40 AND 300 marked recordings, 200 callers with
	// never-recorded IDs + 200 callers with tenant-7, BOTH states (gap & open),
	// BOTH Generic JSON and SQL Server TDS. Never-recorded IDs must return
	// handled=true, won=nil (NO slow path, NO second pass); >256 marked uses
	// ONE shared batched pass via RunShapeBucketBatchedFallback; marked
	// recordings owned by another test must NEVER answer while a test is open.
	t.Run("r24_1928_40_and_300_marked_gap_and_open_gen_and_tds", func(t *testing.T) {
		sqlStmt := "SELECT val FROM tenant_tbl WHERE tenant = @p1 AND dt = @p2 AND nonce = @p3"
		paramDecl := "@p1 nvarchar(32),@p2 nvarchar(32),@p3 nvarchar(32)"
		for _, proto := range []string{"generic", "tds"} {
			for _, numMarked := range []int{40, 300} {
				for _, openState := range []bool{false, true} {
					stateName := "gap"
					if openState {
						stateName = "open"
					}
					t.Run(fmt.Sprintf("%s_marked%d_%s", proto, numMarked, stateName), func(t *testing.T) {
						const numUnmarked = 300
						mocks := make([]*models.Mock, 0, numUnmarked+numMarked+1)
						bgNames := make(map[string]bool, numUnmarked+numMarked+1)
						alphaTag := func(prefix string, idx int) string {
							a := byte('a' + (idx/26)%26)
							b := byte('a' + idx%26)
							return fmt.Sprintf("%s_%c%c", prefix, a, b)
						}
						for i := 0; i < numUnmarked; i++ {
							tn := alphaTag("unmarked", i)
							nm := fmt.Sprintf("r24-unm-%s-%d-%04d", proto, numMarked, i)
							at := recTS.Add(21*time.Second + time.Duration(i)*time.Millisecond)
							var m *models.Mock
							if proto == "tds" {
								raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{tn, "2026-12-27", "fixed"})
								m = makeBinaryGenericMock(nm, raw, buildSharedScanTDSTabularData("own-"+tn), at)
							} else {
								req := fmt.Sprintf("READ own {\"tenant\":%q,\"day\":\"2026-12-27\",\"nonce\":\"fixed\"}\n", tn)
								m = makePlainLineGenericMock(nm, req, fmt.Sprintf("VAL %s\n", tn), at, false)
							}
							mocks = append(mocks, m)
							bgNames[nm] = true
						}
						// Add an earlier marked recording of tenant-7 OWNED by test-1
						// (reqTS + 15s inside test-1 window 10s..20s): while test-2 is
						// open, this recording MUST NEVER answer (17:38 + 17:48).
						otherTestName := fmt.Sprintf("r24-other-test1-%s-%d", proto, numMarked)
						var otherMock *models.Mock
						if proto == "tds" {
							raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{"tenant_seven", "2026-12-27", "n-other"})
							otherMock = makeBinaryGenericMock(otherTestName, raw, buildSharedScanTDSTabularData("WRONG-OTHER-TEST"), recTS.Add(15*time.Second))
						} else {
							req := "READ own {\"tenant\":\"tenant_seven\",\"day\":\"2026-12-27\",\"nonce\":\"n-other\"}\n"
							otherMock = makePlainLineGenericMock(otherTestName, req, "VAL WRONG-OTHER-TEST\n", recTS.Add(15*time.Second), false)
						}
						otherMock.Spec.Metadata = map[string]string{models.MetadataLifetimeKey: models.MetadataLifetimePerTest}
						otherMock.TestModeInfo.IsFiltered = true
						otherMock.Noise = []string{"^n-other$"}
						mocks = append(mocks, otherMock)

						tenantNames := []string{
							"tenant_one", "tenant_two", "tenant_three", "tenant_four", "tenant_five",
							"tenant_six", "tenant_seven", "tenant_eight", "tenant_nine", "tenant_ten",
						}
						for i := 0; i < numMarked; i++ {
							tenant := tenantNames[i%len(tenantNames)]
							nonce := fmt.Sprintf("n-%04d", i)
							nm := fmt.Sprintf("r24-mk-%s-%s-%04d", proto, tenant, i)
							at := recTS.Add(22*time.Second + time.Duration(i)*time.Millisecond)
							var m *models.Mock
							if proto == "tds" {
								raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{tenant, "2026-12-27", nonce})
								m = makeBinaryGenericMock(nm, raw, buildSharedScanTDSTabularData("own-"+tenant), at)
							} else {
								req := fmt.Sprintf("READ own {\"tenant\":%q,\"day\":\"2026-12-27\",\"nonce\":%q}\n", tenant, nonce)
								m = makePlainLineGenericMock(nm, req, fmt.Sprintf("VAL %s\n", tenant), at, false)
							}
							m.Noise = []string{"^" + nonce + "$"}
							mocks = append(mocks, m)
							bgNames[nm] = true
						}

						db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, !openState)
						mkLive := func(tenant string) []byte {
							if proto == "tds" {
								return buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{tenant, "2026-12-28", "n-live"})
							}
							return []byte(fmt.Sprintf("READ own {\"tenant\":%q,\"day\":\"2026-12-28\",\"nonce\":\"n-live\"}\n", tenant))
						}
						callOne := func(liveRaw []byte) (bool, *models.Mock) {
							if openState {
								h, _, chosen, _ := tryGenericShapeBucketOpenRead(ctx, db, [][]byte{liveRaw}, liveRaw, mocks, nil, nil, baseOpts, false)
								return h, chosen
							}
							return tryGenericShapeBucketGapRead(ctx, db, [][]byte{liveRaw}, mocks, nil, nil, nil, time.Time{}, true, baseOpts, "r24-1928")
						}

						// 200 concurrent callers with 200 distinct never-recorded IDs.
						resetGenericMarkedReadBatchedPasses()
						start := time.Now()
						var wg sync.WaitGroup
						gate := make(chan struct{})
						errs := make(chan string, 400)
						for c := 0; c < 200; c++ {
							wg.Add(1)
							go func(id int) {
								defer wg.Done()
								liveRaw := mkLive(alphaTag("never_rec", id))
								<-gate
								h, chosen := callOne(liveRaw)
								if !h || chosen != nil {
									errs <- fmt.Sprintf("never-rec-%04d: want handled=true chosen=nil (NO slow path), got h=%v chosen=%v", id, h, chosen)
								}
							}(c)
						}
						close(gate)
						wg.Wait()
						durNever := time.Since(start)
						passesNever := genericMarkedReadBatchedPasses.Load()

						// 200 concurrent callers polling tenant_seven.
						resetGenericMarkedReadBatchedPasses()
						startT7 := time.Now()
						gateT7 := make(chan struct{})
						wantPrefix := fmt.Sprintf("r24-mk-%s-tenant_seven-", proto)
						for c := 0; c < 200; c++ {
							wg.Add(1)
							go func() {
								defer wg.Done()
								liveRaw := mkLive("tenant_seven")
								<-gateT7
								h, chosen := callOne(liveRaw)
								if !h || chosen == nil || !strings.HasPrefix(chosen.Name, wantPrefix) {
									got := "<nil>"
									if chosen != nil {
										got = chosen.Name
									}
									errs <- fmt.Sprintf("tenant_seven: want handled=true prefix=%s, got h=%v chosen=%s", wantPrefix, h, got)
								}
							}()
						}
						close(gateT7)
						wg.Wait()
						durT7 := time.Since(startT7)
						passesT7 := genericMarkedReadBatchedPasses.Load()
						close(errs)
						for e := range errs {
							t.Fatal(e)
						}
						t.Logf("%s marked=%d %s: 200x never-rec=%v (batched_passes=%d), 200x tenant-7=%v (batched_passes=%d)",
							proto, numMarked, stateName, durNever, passesNever, durT7, passesT7)
						if numMarked > 256 && (passesNever == 0 || passesNever > 8) {
							t.Fatalf("expected 1..8 shared batched passes for >256 marked never-rec, got %d", passesNever)
						}
						if numMarked > 256 && (passesT7 == 0 || passesT7 >= 100) {
							t.Fatalf("expected 1..99 shared batched passes for >256 marked tenant-7, got %d", passesT7)
						}
					})
				}
			}
		}
	})

	// B1 + FA1: OpenRead on >256 pool with 16 marked recordings + M1 weekday
	// retry alongside 40 marked recordings (>32).
	t.Run("r24_b1_open_big_pool_marked_and_fa1_m1_with_40_marked", func(t *testing.T) {
		sqlStmt := "SELECT val FROM dow_tbl WHERE id = @p1 AND dt = @p2 AND DATEPART(dw, dt) = @p3"
		paramDecl := "@p1 nvarchar(32),@p2 nvarchar(32),@p3 nvarchar(8)"
		mocks := make([]*models.Mock, 0, 340)
		bgNames := make(map[string]bool, 340)
		for i := 0; i < 300; i++ {
			id := fmt.Sprintf("rec-%03d", 100+i)
			dt, dow := "2026-12-27", "0"
			at := recTS.Add(21*time.Second + time.Duration(i)*time.Millisecond)
			if i >= 150 {
				dt, dow = "2026-12-26", "6"
				at = recTS.Add(-24*time.Hour + 21*time.Second + time.Duration(i)*time.Millisecond)
			}
			nm := fmt.Sprintf("fa1-dow-%03d", i)
			raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{id, dt, dow})
			mocks = append(mocks, makeBinaryGenericMock(nm, raw, buildSharedScanTDSTabularData("own-"+id), at))
			bgNames[nm] = true
		}
		for i := 0; i < 40; i++ {
			id := fmt.Sprintf("mk-id-%02d", i)
			nm := fmt.Sprintf("fa1-marked-%02d", i)
			raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{id, "2026-12-27", "0"})
			m := makeBinaryGenericMock(nm, raw, buildSharedScanTDSTabularData("own-"+id), recTS.Add(22*time.Second+time.Duration(i)*time.Millisecond))
			m.Noise = []string{"^2026-12-27$"}
			mocks = append(mocks, m)
			bgNames[nm] = true
		}
		db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, false)
		// FA1: weekday retry on rec-100 (Monday dow=1 vs Sunday dow=0) succeeds
		// in O(1) even alongside 40 marked recordings.
		liveWD := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{"rec-100", "2026-12-28", "1"})
		if h, _, chosen, _ := tryGenericShapeBucketOpenRead(ctx, db, [][]byte{liveWD}, liveWD, mocks, nil, nil, baseOpts, false); !h || chosen == nil || chosen.Name != "fa1-dow-000" {
			t.Fatalf("FA1 OpenRead M1 with 40 marked: want fa1-dow-000, got h=%v chosen=%v", h, chosen)
		}
		// B1: OpenRead for marked recording mk-id-07 on >256 pool must NOT
		// hard-refuse at :2689 — must serve fa1-marked-07.
		liveMk := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{"mk-id-07", "2026-12-28", "1"})
		if h, _, chosen, _ := tryGenericShapeBucketOpenRead(ctx, db, [][]byte{liveMk}, liveMk, mocks, nil, nil, baseOpts, false); !h || chosen == nil || chosen.Name != "fa1-marked-07" {
			t.Fatalf("B1 OpenRead marked on >256 pool: want fa1-marked-07, got h=%v chosen=%v", h, chosen)
		}
	})

	// B2: Recorded-UUID TDS GapRead on >256 pool hitting WindowEnded (matching
	// recording sits past #64 non-fitting siblings) must NOT hard-refuse at :2382.
	t.Run("r24_b2_recorded_uuid_tds_gap_read_window_ended", func(t *testing.T) {
		sqlStmt := "SELECT val FROM uuid_tbl WHERE id = @p1 AND dt = @p2"
		paramDecl := "@p1 nvarchar(64),@p2 nvarchar(32)"
		recUUID := "e3a19c20-1a2b-43c4-95e6-123456789abc"
		mocks := make([]*models.Mock, 0, 300)
		bgNames := make(map[string]bool, 300)
		for i := 0; i < 300; i++ {
			day := "2020-01-01"
			at := recTS.Add(-365 * 24 * time.Hour)
			if i == 150 {
				day = "2026-12-27"
				at = recTS.Add(21 * time.Second)
			}
			nm := fmt.Sprintf("b2-uuid-%04d", i)
			raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{recUUID, day})
			mocks = append(mocks, makeBinaryGenericMock(nm, raw, buildSharedScanTDSTabularData(fmt.Sprintf("val-%04d", i)), at))
			bgNames[nm] = true
		}
		db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, true)
		b2Opts := baseOpts
		b2Opts.IsKnownRecordedValue = func(v string) bool { return strings.EqualFold(v, recUUID) }
		liveRaw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{recUUID, "2026-12-28"})
		for _, callers := range []int{1, 200} {
			t.Run(fmt.Sprintf("%dc", callers), func(t *testing.T) {
				var wg sync.WaitGroup
				gate := make(chan struct{})
				errs := make(chan string, callers)
				for c := 0; c < callers; c++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-gate
						h, chosen := tryGenericShapeBucketGapRead(ctx, db, [][]byte{liveRaw}, mocks, nil, nil, nil, time.Time{}, false, b2Opts, "b2-winend")
						if !h || chosen == nil || chosen.Name != "b2-uuid-0150" {
							got := "<nil>"
							if chosen != nil {
								got = chosen.Name
							}
							errs <- fmt.Sprintf("want handled=true b2-uuid-0150, got h=%v chosen=%s", h, got)
						}
					}()
				}
				close(gate)
				wg.Wait()
				close(errs)
				for e := range errs {
					t.Fatal(e)
				}
			})
		}
	})

	// FA2 (INBOX 18:50 #3): Open test with own rows, 1 caller x 300 reads on
	// a 300-mock background pool: verify median per-call latency < 5ms alongside
	// <= 2 candidate visits/call.
	t.Run("r24_fa2_open_test_1x300_median_latency", func(t *testing.T) {
		resetGenericCandidateVisitsForTest(true)
		defer resetGenericCandidateVisitsForTest(false)
		sqlStmt := "SELECT val FROM own_fast WHERE id = @p1 AND dt = @p2"
		paramDecl := "@p1 nvarchar(64),@p2 nvarchar(32)"
		const n = 300
		mocks := make([]*models.Mock, 0, n)
		bgNames := make(map[string]bool, n)
		uuids := make([]string, n)
		for i := 0; i < n; i++ {
			node := (uint64(i+1)*0x9e3779b1 + 0x123456789abc) & 0xffffffffffff
			uuids[i] = fmt.Sprintf("4b8d1f72-%04x-4%03x-9%03x-%012x", (i*37+0x1a2b)&0xffff, (i*13+0x3c4)&0xfff, (i*29+0x5e6)&0xfff, node)
			nm := fmt.Sprintf("fa2-own-%04d", i)
			raw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{uuids[i], "2026-12-27"})
			mocks = append(mocks, makeBinaryGenericMock(nm, raw, buildSharedScanTDSTabularData("own-"+uuids[i]), recTS.Add(21*time.Second+time.Duration(i)*time.Millisecond)))
			bgNames[nm] = true
		}
		db := newSharedWriteScanKeptMockDB(nil, mocks, bgNames, sched, 1, false)
		// Warm index once (outside per-call median), then measure 1x300.
		warmRaw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{uuids[0], "2026-12-28"})
		if h, _, chosen, _ := tryGenericShapeBucketOpenRead(ctx, db, [][]byte{warmRaw}, warmRaw, mocks, nil, nil, baseOpts, false); !h || chosen == nil {
			t.Fatalf("warm call failed: h=%v chosen=%v", h, chosen)
		}
		resetGenericCandidateVisitsForTest(true)
		durs := make([]time.Duration, n)
		for i := 0; i < n; i++ {
			liveRaw := buildTDSSpExecuteSQLListWriteRPC(sqlStmt, paramDecl, []string{uuids[i], "2026-12-28"})
			t0 := time.Now()
			h, _, chosen, _ := tryGenericShapeBucketOpenRead(ctx, db, [][]byte{liveRaw}, liveRaw, mocks, nil, nil, baseOpts, false)
			durs[i] = time.Since(t0)
			if !h || chosen == nil || chosen.Name != fmt.Sprintf("fa2-own-%04d", i) {
				t.Fatalf("call %d failed: h=%v chosen=%v", i, h, chosen)
			}
		}
		slices.Sort(durs)
		med := durs[n/2]
		visits := genericCandidateVisitsForTest.Load()
		t.Logf("open-test 1x300 reads: median=%v visits=%d (%.2f/call)", med, visits, float64(visits)/float64(n))
		if med > 5*time.Millisecond {
			t.Fatalf("expected median latency <= 5ms, got %v", med)
		}
		if visits > int64(n*2) {
			t.Fatalf("expected <= %d visits, got %d", n*2, visits)
		}
	})
}
