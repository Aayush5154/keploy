package replayer_test

import (
	"context"
	"fmt"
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

	pw, err := proxy.NewExactPoolWindow(disk, 2<<20, poolNames, false, recBase, zap.NewNop())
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
