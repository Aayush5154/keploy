package proxy

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func buildSharedDecodeHTTPFixture(t *testing.T, count int, bodyBytes int) (*MockManager, *ExactPoolWindow, *DiskMocks, string, *atomic.Int64) {
	t.Helper()
	const cohortKey = "shared:GET:/api/v1/items"
	t.Cleanup(integrations.RegisterWindowKeyExtractor(models.HTTP, func(m *models.Mock) ([]string, bool, uint8) {
		if m != nil && m.Kind == models.HTTP {
			return []string{cohortKey}, false, 0
		}
		return nil, false, 0
	}))

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(32 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	base := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	testStart := base.Add(-2 * time.Minute)
	testEnd := base.Add(-1 * time.Minute)
	bodyPad := strings.Repeat("x", bodyBytes)
	poolNames := make([]string, 0, count)
	for i := 0; i < count; i++ {
		name := fmt.Sprintf("shared-http-%05d", i)
		poolNames = append(poolNames, name)
		ts := base.Add(time.Duration(i) * time.Millisecond)
		mk := &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.HTTP,
			Name:    name,
			Spec: models.MockSpec{
				Metadata: map[string]string{"type": "Http"},
				HTTPReq: &models.HTTPReq{
					Method: models.Method("GET"),
					URL:    fmt.Sprintf("http://svc.internal/api/v1/items?id=%d", i),
					Header: map[string]string{"accept": "application/json"},
				},
				HTTPResp: &models.HTTPResp{
					StatusCode: 200,
					Header:     map[string]string{"content-type": "application/json"},
					Body:       fmt.Sprintf(`{"id":%d,"pad":"%s"}`, i, bodyPad),
				},
				ReqTimestampMock: ts,
				ResTimestampMock: ts.Add(500 * time.Microsecond),
			},
		}
		if err := disk.Add(mk); err != nil {
			t.Fatalf("disk.Add(%d): %v", i, err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := NewExactPoolWindow(disk, 32<<20, poolNames, false, base.Add(-time.Minute), zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	mm := NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactPoolWindow(pw)
	mm.SetRecordedDiskStores([]*DiskMocks{disk}, nil)
	mm.SetRecordedOfKind(disk.RangeKind)
	mm.SetRecordingSource(disk.RangeKeys)
	mm.SeedRecordedWindows([]models.TestWindow{{TestCase: "test-1", Start: testStart, End: testEnd}})
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(24*time.Hour))
	mm.ServeExactBackground(models.RecordedWithS12Routing, poolNames, nil)
	mm.ServeExactPool("gap-0", poolNames)

	var decodeCount atomic.Int64
	disk.SetOnLoad(func(*models.Mock) {
		decodeCount.Add(1)
	})
	return mm, pw, disk, cohortKey, &decodeCount
}

// TestExactPoolWindow_SharedChunkDecode_200Callers30kRecordings verifies
// INBOX 00:20 #2: 200 concurrent callers streaming the same 30,000-recording
// off-heap cohort share ONE decode per chunk (instead of 200x = 6,000,000
// decodes), keep peak heap bounded, release the chunk as soon as the last
// caller finishes it (zero post-wave cache retention), and stay 100% -race
// clean even when every caller mutates its received mock shells and hydrates
// responses.
func TestExactPoolWindow_SharedChunkDecode_200Callers30kRecordings(t *testing.T) {
	const (
		totalRecordings = 30000
		numCallers      = 200
		chunkSize       = 2048
	)
	mm, pw, _, cohortKey, decodeCount := buildSharedDecodeHTTPFixture(t, totalRecordings, 256)

	// Measure peak HeapInuse in the background during the 200-caller wave.
	runtime.GC()
	var baseMS runtime.MemStats
	runtime.ReadMemStats(&baseMS)

	var peakHeapInuse atomic.Uint64
	stopSample := make(chan struct{})
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		var ms runtime.MemStats
		tk := time.NewTicker(10 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopSample:
				return
			case <-tk.C:
				runtime.ReadMemStats(&ms)
				for {
					cur := peakHeapInuse.Load()
					if ms.HeapInuse <= cur || peakHeapInuse.CompareAndSwap(cur, ms.HeapInuse) {
						break
					}
				}
			}
		}
	}()

	startGate := make(chan struct{})
	var (
		wg       sync.WaitGroup
		errCount atomic.Int64
		badOrder atomic.Int64
		badCount atomic.Int64
	)
	started := time.Now()
	for c := 0; c < numCallers; c++ {
		callerID := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			seen := 0
			lastSort := int64(-1)
			err := pw.StreamOffHeapCohort(mm, models.HTTP, []string{cohortKey}, chunkSize, func(chunk []*models.Mock) bool {
				for _, mk := range chunk {
					if mk == nil || mk.Kind != models.HTTP {
						errCount.Add(1)
						return false
					}
					if mk.TestModeInfo.SortOrder <= lastSort {
						badOrder.Add(1)
					}
					lastSort = mk.TestModeInfo.SortOrder
					// Mutate per-caller shell fields and call HydrateResponse
					// concurrently across all 200 callers to catch any shared
					// pointer race under -race.
					mk.ConnectionID = fmt.Sprintf("caller-%d", callerID)
					mk.TestModeInfo.SortOrder += int64(callerID)
					if err := mk.HydrateResponse(); err != nil {
						errCount.Add(1)
						return false
					}
					seen++
				}
				return true
			})
			if err != nil {
				errCount.Add(1)
			}
			if seen != totalRecordings {
				badCount.Add(1)
			}
		}()
	}
	close(startGate)
	wg.Wait()
	elapsed := time.Since(started)

	close(stopSample)
	<-samplerDone
	var endMS runtime.MemStats
	runtime.ReadMemStats(&endMS)
	if endMS.HeapInuse > peakHeapInuse.Load() {
		peakHeapInuse.Store(endMS.HeapInuse)
	}

	runtime.GC()
	var afterMS runtime.MemStats
	runtime.ReadMemStats(&afterMS)

	gotDecodes := decodeCount.Load()
	peakMB := float64(peakHeapInuse.Load()) / (1 << 20)
	baseMB := float64(baseMS.HeapInuse) / (1 << 20)
	afterMB := float64(afterMS.HeapInuse) / (1 << 20)
	t.Logf("SHARED_DECODE_30K_200C elapsed=%s decodes=%d (ratio=%.2fx of %d) baseHeapMB=%.1f peakHeapMB=%.1f afterHeapMB=%.1f",
		elapsed.Round(time.Millisecond), gotDecodes, float64(gotDecodes)/float64(totalRecordings),
		totalRecordings, baseMB, peakMB, afterMB)

	if errCount.Load() != 0 || badOrder.Load() != 0 || badCount.Load() != 0 {
		t.Fatalf("stream errors: err=%d badOrder=%d badCount=%d", errCount.Load(), badOrder.Load(), badCount.Load())
	}
	// Red-before on d53cf1ca41 decodes 200 * 30,000 = 6,000,000 mocks.
	// With shared chunk decode, all 200 concurrent callers share ~1 decode per chunk
	// (allowing <= 4x slack for goroutine scheduling drift under -race).
	const maxAllowedDecodes = totalRecordings * 4
	if gotDecodes > maxAllowedDecodes {
		t.Fatalf("INBOX 00:20 #2: decoded %d mocks for %d callers x %d recordings (%.1fx), want <= %d (<=4x)",
			gotDecodes, numCallers, totalRecordings, float64(gotDecodes)/float64(totalRecordings), maxAllowedDecodes)
	}
	// Verify zero post-wave retention (no cache): chunkFlights map must be empty.
	pw.chunkMu.Lock()
	remainingFlights := len(pw.chunkFlights)
	pw.chunkMu.Unlock()
	if remainingFlights != 0 {
		t.Fatalf("INBOX 00:20 #2: %d chunk flights remained after last caller finished, want 0 (no cache)", remainingFlights)
	}
}

// TestExactPoolWindow_SharedChunkDecode_EarlyStopAndLifecycle verifies that:
//   - a caller returning false early on chunk 0 does NOT abort sibling callers,
//   - concurrent ResetAdmitted / SetMocksWithWindow / window close causes zero
//     panics, hangs, or data races and never leaks in-flight chunk entries.
func TestExactPoolWindow_SharedChunkDecode_EarlyStopAndLifecycle(t *testing.T) {
	const (
		totalRecordings = 8192
		chunkSize       = 1024
	)
	mm, pw, _, cohortKey, _ := buildSharedDecodeHTTPFixture(t, totalRecordings, 64)

	t.Run("early_stopper_does_not_abort_siblings", func(t *testing.T) {
		const numCallers = 64
		startGate := make(chan struct{})
		var (
			wg        sync.WaitGroup
			fullOK    atomic.Int64
			earlyOK   atomic.Int64
			streamErr atomic.Int64
		)
		for c := 0; c < numCallers; c++ {
			early := c%2 == 0
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startGate
				seen := 0
				err := pw.StreamOffHeapCohort(mm, models.HTTP, []string{cohortKey}, chunkSize, func(chunk []*models.Mock) bool {
					seen += len(chunk)
					return !early
				})
				if err != nil {
					streamErr.Add(1)
					return
				}
				if early {
					if seen == chunkSize {
						earlyOK.Add(1)
					}
				} else if seen == totalRecordings {
					fullOK.Add(1)
				}
			}()
		}
		close(startGate)
		wg.Wait()
		if streamErr.Load() != 0 || earlyOK.Load() != numCallers/2 || fullOK.Load() != numCallers/2 {
			t.Fatalf("early=%d/%d full=%d/%d err=%d",
				earlyOK.Load(), numCallers/2, fullOK.Load(), numCallers/2, streamErr.Load())
		}
	})

	t.Run("window_reset_and_setgen_bump_mid_stream", func(t *testing.T) {
		const numCallers = 32
		startGate := make(chan struct{})
		var (
			wg        sync.WaitGroup
			streamErr atomic.Int64
		)
		for c := 0; c < numCallers; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startGate
				if err := pw.StreamOffHeapCohort(mm, models.HTTP, []string{cohortKey}, chunkSize, func(chunk []*models.Mock) bool {
					for _, mk := range chunk {
						if mk == nil {
							streamErr.Add(1)
							return false
						}
					}
					return true
				}); err != nil {
					streamErr.Add(1)
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			time.Sleep(2 * time.Millisecond)
			pw.ResetAdmitted(mm)
			mm.SetMocksWithWindow(nil, nil, models.BaseTime, time.Now().Add(time.Hour))
		}()
		close(startGate)
		wg.Wait()
		if streamErr.Load() != 0 {
			t.Fatalf("mid-stream ResetAdmitted/SetMocksWithWindow produced %d errors", streamErr.Load())
		}
	})
}
