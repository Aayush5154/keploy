package replayer_test

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

type countingKeyedMockDb struct {
	*proxy.MockManager
	keyedCalls atomic.Int64
}

func (c *countingKeyedMockDb) RootMockMemDb() integrations.MockMemDb {
	return c.MockManager
}

func (c *countingKeyedMockDb) RangeRecordedSetByKeys(kind models.Kind, keys []string, visit func(name string, load func() (*models.Mock, error)) bool) (bool, error) {
	c.keyedCalls.Add(1)
	return integrations.RangeRecordedSetByKeys(c.MockManager, kind, keys, visit)
}

func TestMySQLDeferredGiantCohort_BetweenTests200Callers(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recBase := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	liveAt := recBase.Add(24 * time.Hour)

	const (
		qRead      = "SELECT val FROM items WHERE id = 1500001"
		copies     = 4500
		numCallers = 200
	)

	pool := make([]*models.Mock, 0, copies)
	for i := 0; i < copies; i++ {
		at := recBase.Add(time.Duration(i+1) * time.Millisecond)
		name := fmt.Sprintf("gap-read-%05d", i)
		pool = append(pool, mkDiskStoreQueryMock(name, "shop", qRead, name, at))
	}

	pair := setupMySQLDiskVsMemoryBetweenTestsWithBudget(t, recBase, liveAt, 2<<20, pool)

	// Verify memory vs disk parity on the first call before launching the
	// concurrent burst.
	dc := &wire.DecodeContext{Database: "shop", Username: "app"}
	req := mkDiskStoreQueryReq(qRead)
	mResp, mOK, _, mErr := replayer.MatchForTest(ctx, logger, req, pair.memMM, dc)
	if mErr != nil || !mOK || mResp == nil {
		t.Fatalf("mem first match failed: ok=%v err=%v", mOK, mErr)
	}
	dResp, dOK, _, dErr := replayer.MatchForTest(ctx, logger, req, pair.diskMM, dc)
	if dErr != nil || !dOK || dResp == nil {
		t.Fatalf("disk first match failed: ok=%v err=%v", dOK, dErr)
	}
	if mResp.Payload != dResp.Payload {
		t.Fatalf("parity mismatch: mem=%q disk=%q", mResp.Payload, dResp.Payload)
	}
	qKeys, _, _ := integrations.ExtractWindowKeys(pool[0])
	if !integrations.HasDeferredGiantCohort(pair.diskMM, models.MySQL, qKeys...) {
		t.Fatal("precondition: expected MySQL deferred giant cohort after first EnsureWindowCohort")
	}

	var diskLoads atomic.Int64
	pair.disk.SetOnLoad(func(*models.Mock) { diskLoads.Add(1) })
	pair.diskMM.SetRecordingSource(pair.disk.RangeKeys)
	wrapped := &countingKeyedMockDb{MockManager: pair.diskMM}

	var (
		wg       sync.WaitGroup
		start    = make(chan struct{})
		mu       sync.Mutex
		answered = make(map[string]int, numCallers)
		failed   atomic.Int64
	)
	for i := 0; i < numCallers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			localDC := &wire.DecodeContext{Database: "shop", Username: "app"}
			resp, ok, _, err := replayer.MatchForTest(ctx, logger, req, wrapped, localDC)
			if err != nil || !ok || resp == nil {
				failed.Add(1)
				return
			}
			mu.Lock()
			answered[resp.Payload]++
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()

	if f := failed.Load(); f != 0 {
		t.Fatalf("concurrent gap callers failed: %d/%d", f, numCallers)
	}
	if len(answered) != numCallers {
		t.Fatalf("expected %d distinct unused gap recordings, got %d", numCallers, len(answered))
	}
	loadsDelta := diskLoads.Load()
	maxAllowedLoads := int64(numCallers * 32)
	if loadsDelta > maxAllowedLoads {
		t.Fatalf("excessive disk decodes under 200 concurrent callers: loads=%d (avg %.1f/caller, limit %d)",
			loadsDelta, float64(loadsDelta)/float64(numCallers), maxAllowedLoads)
	}
	if kc := wrapped.keyedCalls.Load(); kc > 2 {
		t.Fatalf("expected single-flight cached keyed lookups <=2 across 200 callers, got %d", kc)
	}
	t.Logf("200c_gap_query ok=200/200 distinct=%d disk_loads=%d avg=%.2f/caller keyed_calls=%d",
		len(answered), loadsDelta, float64(loadsDelta)/float64(numCallers), wrapped.keyedCalls.Load())
}

func TestMySQLDeferredGiantCohort_BetweenTests200CallersExec(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recBase := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	liveAt := recBase.Add(24 * time.Hour)

	const (
		qExec      = "SELECT val FROM items WHERE id = ?"
		copies     = 4500
		numCallers = 200
	)
	param := mysql.Parameter{Type: uint16(mysql.FieldTypeLong), Value: int32(1500001)}

	pool := make([]*models.Mock, 0, copies+1)
	pool = append(pool, mkDiskStorePrepMock("prep-1", "shop", 1, qExec, 1, recBase.Add(-40*time.Second)))
	for i := 0; i < copies; i++ {
		at := recBase.Add(time.Duration(i+1) * time.Millisecond)
		name := fmt.Sprintf("gap-exec-%05d", i)
		pool = append(pool, mkDiskStoreExecMock(name, "shop", 1, qExec, name, at, param))
	}

	pair := setupMySQLDiskVsMemoryBetweenTestsWithBudget(t, recBase, liveAt, 2<<20, pool)

	req := mkDiskStoreExecReq(1, qExec, param)
	mkDC := func() *wire.DecodeContext {
		return &wire.DecodeContext{
			Database:      "shop",
			Username:      "app",
			StmtIDToQuery: map[uint32]string{1: qExec},
		}
	}

	mResp, mOK, _, mErr := replayer.MatchForTest(ctx, logger, req, pair.memMM, mkDC())
	if mErr != nil || !mOK || mResp == nil {
		t.Fatalf("mem first exec match failed: ok=%v err=%v", mOK, mErr)
	}
	dResp, dOK, _, dErr := replayer.MatchForTest(ctx, logger, req, pair.diskMM, mkDC())
	if dErr != nil || !dOK || dResp == nil {
		t.Fatalf("disk first exec match failed: ok=%v err=%v", dOK, dErr)
	}
	if mResp.Payload != dResp.Payload {
		t.Fatalf("exec parity mismatch: mem=%q disk=%q", mResp.Payload, dResp.Payload)
	}
	eKeys, _, _ := integrations.ExtractWindowKeys(pool[1])
	if !integrations.HasDeferredGiantCohort(pair.diskMM, models.MySQL, eKeys...) {
		t.Fatal("precondition: expected MySQL deferred giant cohort for COM_STMT_EXECUTE after first EnsureWindowCohort")
	}

	var diskLoads atomic.Int64
	pair.disk.SetOnLoad(func(*models.Mock) { diskLoads.Add(1) })
	var (
		wg       sync.WaitGroup
		start    = make(chan struct{})
		mu       sync.Mutex
		answered = make(map[string]int, numCallers)
		failed   atomic.Int64
	)
	for i := 0; i < numCallers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, ok, _, err := replayer.MatchForTest(ctx, logger, req, pair.diskMM, mkDC())
			if err != nil || !ok || resp == nil {
				failed.Add(1)
				return
			}
			mu.Lock()
			answered[resp.Payload]++
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()

	if f := failed.Load(); f != 0 {
		t.Fatalf("concurrent gap exec callers failed: %d/%d", f, numCallers)
	}
	if len(answered) != numCallers {
		t.Fatalf("expected %d distinct unused gap exec recordings, got %d", numCallers, len(answered))
	}
	loadsDelta := diskLoads.Load()
	maxAllowedLoads := int64(numCallers * 32)
	if loadsDelta > maxAllowedLoads {
		t.Fatalf("excessive disk decodes under 200 concurrent exec callers: loads=%d (avg %.1f/caller, limit %d)",
			loadsDelta, float64(loadsDelta)/float64(numCallers), maxAllowedLoads)
	}
	t.Logf("200c_gap_exec ok=200/200 distinct=%d disk_loads=%d avg=%.2f/caller",
		len(answered), loadsDelta, float64(loadsDelta)/float64(numCallers))
}

func TestMySQLSetExactRecordedMatchCache_AppStartAndRestageIsolation(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recBase := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	liveAt := recBase.Add(24 * time.Hour)
	w1Start := recBase.Add(-30 * time.Second)
	w1End := recBase.Add(-20 * time.Second)
	w2Start := recBase.Add(2 * time.Hour)
	w2End := recBase.Add(2*time.Hour + 10*time.Second)

	const qGapOnly = "SELECT val FROM items WHERE id = 2500001"
	const qOther = "SELECT val FROM items WHERE id = 2500002"

	pool := make([]*models.Mock, 0, 4200)
	for i := 0; i < 4200; i++ {
		at := recBase.Add(time.Duration(i+1) * time.Millisecond)
		name := fmt.Sprintf("post-t1-%05d", i)
		pool = append(pool, mkDiskStoreQueryMock(name, "shop", qGapOnly, name, at))
	}
	poolNames := make([]string, len(pool))
	for i, m := range pool {
		poolNames[i] = m.Name
	}

	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(16 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range pool {
		if err := disk.Add(m.DeepCopy()); err != nil {
			t.Fatalf("disk.Add: %v", err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 2<<20, poolNames, false, w1Start, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	ks := dynamicval.NewKnownSet()
	ks.Freeze()
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveAt, true })
	mm.SeedRecordedWindows([]models.TestWindow{
		{TestCase: "t1", Start: w1Start, End: w1End},
		{TestCase: "t2", Start: w2Start, End: w2End},
	})
	mm.SetExactPoolWindow(pw)
	mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, m := range pool {
			if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
				break
			}
		}
		return nil
	})
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, w2End.Add(time.Minute))
	mm.SetInboundOrigin(ks, false)
	// App-start state (Reached == 0): ServeExactBackground hides recordings
	// stamped after the first test window while Reached == 0.
	mm.ServeExactBackground(models.RecordedWithS12Routing, poolNames, nil)

	dc := &wire.DecodeContext{Database: "shop", Username: "app"}
	req := mkDiskStoreQueryReq(qGapOnly)
	if _, ok, _, err := replayer.MatchForTest(ctx, logger, req, mm, dc); err != nil {
		t.Fatalf("app-start match err: %v", err)
	} else if ok {
		t.Fatalf("expected post-t1 recording not to answer at app-start")
	}

	// Transition to gap1 after test-1: cache must NOT reuse the app-start miss.
	mm.ServeExactTest("t1", nil)
	mm.ServeExactPool("gap1", poolNames)
	resp, ok, _, err := replayer.MatchForTest(ctx, logger, req, mm, dc)
	if err != nil || !ok || resp == nil {
		t.Fatalf("expected gap1 to match after app-start transition: ok=%v err=%v", ok, err)
	}

	// Restage with a completely different mock set: cache must invalidate cleanly.
	otherPool := []*models.Mock{mkDiskStoreQueryMock("other-1", "shop", qOther, "other-1", recBase.Add(time.Second))}
	mm.SetExactPoolWindow(nil)
	mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, m := range otherPool {
			if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
				break
			}
		}
		return nil
	})
	mm.SetMocksWithWindow(nil, otherPool, models.BaseTime, w2End.Add(time.Minute))
	mm.ServeExactTest("t1", nil)
	mm.ServeExactPool("gap1", []string{"other-1"})
	if resp2, ok2, _, err2 := replayer.MatchForTest(ctx, logger, req, mm, dc); err2 != nil {
		t.Fatalf("post-restage match err: %v", err2)
	} else if ok2 && resp2 != nil {
		t.Fatalf("expected old query to miss after restage, got %q", resp2.Payload)
	}
}

func TestMySQLDeferredGiantCohort_RandomDiskVsMemoryParity(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recBase := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	liveAt := recBase.Add(24 * time.Hour)

	w1Start := recBase.Add(10 * time.Minute)
	w1End := recBase.Add(11 * time.Minute)
	w2Start := recBase.Add(20 * time.Minute)
	w2End := recBase.Add(21 * time.Minute)

	const (
		qStartRead   = "SELECT val FROM cfg WHERE k = 'boot'"
		qGapGiantRd  = "SELECT val FROM items WHERE id = 1500001"
		qGapGiantWr  = "INSERT INTO events (kind, code) VALUES ('hb', 1500001)"
		qGapSmallRd  = "SELECT val FROM small_pool WHERE id = 7"
		qOwnT1Read   = "SELECT val FROM orders WHERE id = 101"
		qOwnT1Write  = "INSERT INTO orders (id, state) VALUES (101, 'new')"
		qOwnT2Read   = "SELECT val FROM orders WHERE id = 202"
		qOwnT2Write  = "INSERT INTO orders (id, state) VALUES (202, 'new')"
		qNeverRead   = "SELECT val FROM items WHERE id = 9999999"
		qExecGiantRd = "SELECT val FROM items WHERE id = ?"
	)
	execParam := mysql.Parameter{Type: uint16(mysql.FieldTypeLong), Value: int32(1500001)}

	var (
		allMocks  []*models.Mock
		poolNames []string
		ownT1     []*models.Mock
		ownT2     []*models.Mock
	)
	addPool := func(m *models.Mock) {
		allMocks = append(allMocks, m)
		poolNames = append(poolNames, m.Name)
	}

	// Startup recordings (before w1Start).
	for i := 0; i < 6; i++ {
		nm := fmt.Sprintf("start-read-%02d", i)
		addPool(mkDiskStoreQueryMock(nm, "shop", qStartRead, nm, recBase.Add(time.Duration(i+1)*time.Second)))
	}
	addPool(mkDiskStorePrepMock("prep-giant", "shop", 1, qExecGiantRd, 1, recBase.Add(20*time.Second)))

	// Small pool cohort (exhausted during the run to test full exhaustion).
	for i := 0; i < 4; i++ {
		nm := fmt.Sprintf("small-gap-%02d", i)
		addPool(mkDiskStoreQueryMock(nm, "shop", qGapSmallRd, nm, w1End.Add(time.Duration(i+1)*time.Second)))
	}

	// Giant deferred cohorts (>4096) across gap1 and gap2 (read + write + exec).
	for i := 0; i < 4200; i++ {
		ts := w1End.Add(10*time.Second + time.Duration(i)*time.Millisecond)
		if i >= 2100 {
			ts = w2End.Add(10*time.Second + time.Duration(i-2100)*time.Millisecond)
		}
		nm := fmt.Sprintf("giant-rd-%05d", i)
		addPool(mkDiskStoreQueryMock(nm, "shop", qGapGiantRd, nm, ts))
	}
	for i := 0; i < 4200; i++ {
		ts := w1End.Add(20*time.Second + time.Duration(i)*time.Millisecond)
		if i >= 2100 {
			ts = w2End.Add(20*time.Second + time.Duration(i-2100)*time.Millisecond)
		}
		nm := fmt.Sprintf("giant-wr-%05d", i)
		addPool(mkDiskStoreQueryMock(nm, "shop", qGapGiantWr, nm, ts))
	}
	for i := 0; i < 4200; i++ {
		ts := w1End.Add(30*time.Second + time.Duration(i)*time.Millisecond)
		if i >= 2100 {
			ts = w2End.Add(30*time.Second + time.Duration(i-2100)*time.Millisecond)
		}
		nm := fmt.Sprintf("giant-ex-%05d", i)
		addPool(mkDiskStoreExecMock(nm, "shop", 1, qExecGiantRd, nm, ts, execParam))
	}

	// Own recordings for test-1 and test-2 (reads and writes).
	for i := 0; i < 3; i++ {
		nmR := fmt.Sprintf("t1-own-rd-%02d", i)
		mR := mkDiskStoreQueryMock(nmR, "shop", qOwnT1Read, nmR, w1Start.Add(time.Duration(i+1)*time.Second))
		mR.TestModeInfo.Lifetime = models.LifetimePerTest
		ownT1 = append(ownT1, mR)
		allMocks = append(allMocks, mR)

		nmW := fmt.Sprintf("t1-own-wr-%02d", i)
		mW := mkDiskStoreQueryMock(nmW, "shop", qOwnT1Write, nmW, w1Start.Add(time.Duration(i+10)*time.Second))
		mW.TestModeInfo.Lifetime = models.LifetimePerTest
		ownT1 = append(ownT1, mW)
		allMocks = append(allMocks, mW)
	}
	for i := 0; i < 3; i++ {
		nmR := fmt.Sprintf("t2-own-rd-%02d", i)
		mR := mkDiskStoreQueryMock(nmR, "shop", qOwnT2Read, nmR, w2Start.Add(time.Duration(i+1)*time.Second))
		mR.TestModeInfo.Lifetime = models.LifetimePerTest
		ownT2 = append(ownT2, mR)
		allMocks = append(allMocks, mR)

		nmW := fmt.Sprintf("t2-own-wr-%02d", i)
		mW := mkDiskStoreQueryMock(nmW, "shop", qOwnT2Write, nmW, w2Start.Add(time.Duration(i+10)*time.Second))
		mW.TestModeInfo.Lifetime = models.LifetimePerTest
		ownT2 = append(ownT2, mW)
		allMocks = append(allMocks, mW)
	}

	cloneSlice := func(src []*models.Mock) []*models.Mock {
		out := make([]*models.Mock, len(src))
		for i, m := range src {
			out[i] = m.DeepCopy()
		}
		return out
	}

	ks := dynamicval.NewKnownSet()
	ks.Freeze()
	wins := []models.TestWindow{
		{TestCase: "t1", Start: w1Start, End: w1End},
		{TestCase: "t2", Start: w2Start, End: w2End},
	}

	memAll := cloneSlice(allMocks)
	memPool := make([]*models.Mock, 0, len(poolNames))
	poolNameSet := make(map[string]struct{}, len(poolNames))
	for _, n := range poolNames {
		poolNameSet[n] = struct{}{}
	}
	for _, m := range memAll {
		if _, ok := poolNameSet[m.Name]; ok {
			memPool = append(memPool, m)
		}
	}
	memMM := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(memMM.Close)
	memMM.SetExactMatching(true)
	memMM.SetAppClock(func(time.Time) (time.Time, bool) { return liveAt, true })
	memMM.SeedStartupCutoff(w1Start)
	memMM.SeedRecordedWindows(wins)
	memMM.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, m := range memAll {
			if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
				break
			}
		}
		return nil
	})
	memMM.SetMocksWithWindow(nil, memPool, models.BaseTime, w2End.Add(time.Hour))
	memMM.SetInboundOrigin(ks, false)

	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(16 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range allMocks {
		if err := disk.Add(m.DeepCopy()); err != nil {
			t.Fatalf("disk.Add(%s): %v", m.Name, err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 2<<20, poolNames, false, w1Start, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	diskMM := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(diskMM.Close)
	diskMM.SetExactMatching(true)
	diskMM.SetAppClock(func(time.Time) (time.Time, bool) { return liveAt, true })
	diskMM.SeedStartupCutoff(w1Start)
	diskMM.SeedRecordedWindows(wins)
	diskMM.SetExactPoolWindow(pw)
	diskMM.SetRecordedOfKind(disk.RangeKind)
	diskMM.SetRecordingSource(disk.RangeKeys)
	diskMM.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, m := range allMocks {
			if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
				break
			}
		}
		return nil
	})
	diskMM.SetMocksWithWindow(nil, nil, models.BaseTime, w2End.Add(time.Hour))
	diskMM.SetInboundOrigin(ks, false)

	rng := rand.New(rand.NewSource(20261228))
	reqs := []mysql.Request{
		mkDiskStoreQueryReq(qStartRead),
		mkDiskStoreQueryReq(qGapGiantRd),
		mkDiskStoreQueryReq(qGapGiantWr),
		mkDiskStoreQueryReq(qGapSmallRd),
		mkDiskStoreQueryReq(qOwnT1Read),
		mkDiskStoreQueryReq(qOwnT1Write),
		mkDiskStoreQueryReq(qOwnT2Read),
		mkDiskStoreQueryReq(qOwnT2Write),
		mkDiskStoreQueryReq(qNeverRead),
		mkDiskStoreExecReq(1, qExecGiantRd, execParam),
	}
	mkDC := func() *wire.DecodeContext {
		return &wire.DecodeContext{
			Database:      "shop",
			Username:      "app",
			StmtIDToQuery: map[uint32]string{1: qExecGiantRd},
		}
	}
	checkedNames := make([]string, 0, 64)
	for _, m := range ownT1 {
		checkedNames = append(checkedNames, m.Name)
	}
	for _, m := range ownT2 {
		checkedNames = append(checkedNames, m.Name)
	}
	for i := 0; i < 6; i++ {
		checkedNames = append(checkedNames, fmt.Sprintf("start-read-%02d", i))
	}
	for i := 0; i < 4; i++ {
		checkedNames = append(checkedNames, fmt.Sprintf("small-gap-%02d", i))
	}
	for i := 0; i < 20; i++ {
		checkedNames = append(checkedNames,
			fmt.Sprintf("giant-rd-%05d", i),
			fmt.Sprintf("giant-wr-%05d", i),
			fmt.Sprintf("giant-ex-%05d", i),
		)
	}

	step := 0
	runStep := func(phase string, req mysql.Request) {
		step++
		mResp, mOK, _, mErr := replayer.MatchForTest(ctx, logger, req, memMM, mkDC())
		dResp, dOK, _, dErr := replayer.MatchForTest(ctx, logger, req, diskMM, mkDC())
		if (mErr != nil) != (dErr != nil) {
			t.Fatalf("phase=%s step=%d err mismatch: mem=%v disk=%v", phase, step, mErr, dErr)
		}
		if mOK != dOK {
			t.Fatalf("phase=%s step=%d req=%s ok mismatch: mem=%v disk=%v", phase, step, req.Header.Type, mOK, dOK)
		}
		mPay, dPay := "", ""
		if mResp != nil {
			mPay = mResp.Payload
		}
		if dResp != nil {
			dPay = dResp.Payload
		}
		if mPay != dPay {
			t.Fatalf("phase=%s step=%d payload mismatch: mem=%q disk=%q", phase, step, mPay, dPay)
		}
		for _, nm := range checkedNames {
			if memMM.MockSpent(nm) != diskMM.MockSpent(nm) {
				t.Fatalf("phase=%s step=%d spent mismatch for %s: mem=%v disk=%v", phase, step, nm, memMM.MockSpent(nm), diskMM.MockSpent(nm))
			}
		}
	}

	// Phase 1: app-start (Reached == 0, ExactServing + OutsideTestView).
	memMM.ServeExactBackground(models.RecordedWithS12Routing, poolNames, nil)
	diskMM.ServeExactBackground(models.RecordedWithS12Routing, poolNames, nil)
	memMM.ServeExactPool(models.PoolKeyNone, poolNames)
	diskMM.ServeExactPool(models.PoolKeyNone, poolNames)
	for i := 0; i < 25; i++ {
		runStep("start", reqs[rng.Intn(len(reqs))])
	}

	// Phase 2: open test-1.
	memMM.ServeExactTest("t1", cloneSlice(ownT1))
	diskMM.ServeExactTest("t1", cloneSlice(ownT1))
	for i := 0; i < 35; i++ {
		runStep("t1", reqs[rng.Intn(len(reqs))])
	}

	// Phase 3: gap1 (includes exhausting small-gap and half-using giant prefix).
	memMM.ServeExactPool("gap1", poolNames)
	diskMM.ServeExactPool("gap1", poolNames)
	for i := 0; i < 8; i++ {
		runStep("gap1-exhaust-small", mkDiskStoreQueryReq(qGapSmallRd))
	}
	for i := 0; i < 60; i++ {
		runStep("gap1", reqs[rng.Intn(len(reqs))])
	}

	// Phase 4: open test-2 (ended test-1 copies + own test-2 + giant pool).
	memMM.ServeExactTest("t2", cloneSlice(ownT2))
	diskMM.ServeExactTest("t2", cloneSlice(ownT2))
	for i := 0; i < 35; i++ {
		runStep("t2", reqs[rng.Intn(len(reqs))])
	}

	// Phase 5: gap2.
	memMM.ServeExactPool("gap2", poolNames)
	diskMM.ServeExactPool("gap2", poolNames)
	for i := 0; i < 60; i++ {
		runStep("gap2", reqs[rng.Intn(len(reqs))])
	}

	t.Logf("RANDOM_DISK_VS_MEM_PARITY steps=%d phases=5 memory==disk OK", step)
}
