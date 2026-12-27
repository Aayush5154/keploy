package replay

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/platform/yaml/mockdb"
	"go.uber.org/zap"
)

type retireTrackingInstr struct {
	*prInstr
	mu       sync.Mutex
	events   *[]string
	stored   []*models.Mock
	retired  int
	stats    models.MockStats
	hasStats bool
}

func (i *retireTrackingInstr) StoreMocks(ctx context.Context, filtered, unfiltered []*models.Mock) error {
	if err := i.prInstr.StoreMocks(ctx, filtered, unfiltered); err != nil {
		return err
	}
	i.mu.Lock()
	*i.events = append(*i.events, "store")
	i.stored = append(append([]*models.Mock(nil), filtered...), unfiltered...)
	i.mu.Unlock()
	return nil
}

func (i *retireTrackingInstr) RetireStoredMocks() {
	i.mu.Lock()
	*i.events = append(*i.events, "retire")
	i.retired++
	i.stored = nil
	i.mu.Unlock()
}

func (i *retireTrackingInstr) GetMockStats(ctx context.Context) (models.MockStats, error) {
	if i.hasStats {
		return i.stats, nil
	}
	return i.prInstr.GetMockStats(ctx)
}

func (i *retireTrackingInstr) simulateComposeRestartReapply() error {
	i.mu.Lock()
	mocks := append([]*models.Mock(nil), i.stored...)
	i.mu.Unlock()
	for _, m := range mocks {
		if m == nil {
			continue
		}
		if _, err := m.WithPayload(context.Background()); err != nil {
			return err
		}
	}
	return nil
}

type rewriteOrderMockDB struct {
	*mockdb.MockYaml
	mu           sync.Mutex
	events       *[]string
	updateCalls  int
	persistCalls int
}

func (d *rewriteOrderMockDB) UpdateMocks(ctx context.Context, testSetID string, mockStates map[string]models.MockState, pruneBefore, startupCutoff time.Time) error {
	d.mu.Lock()
	*d.events = append(*d.events, "update")
	d.updateCalls++
	d.mu.Unlock()
	return d.MockYaml.UpdateMocks(ctx, testSetID, mockStates, pruneBefore, startupCutoff)
}

func (d *rewriteOrderMockDB) PersistMockNoise(ctx context.Context, testSetID string, mockStates map[string]models.MockState) error {
	d.mu.Lock()
	*d.events = append(*d.events, "persist_noise")
	d.persistCalls++
	d.mu.Unlock()
	return d.MockYaml.PersistMockNoise(ctx, testSetID, mockStates)
}

func makeReplayOnDiskHTTPMock(name, url string, ts time.Time) *models.Mock {
	return &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.HTTP,
		Name:    name,
		Spec: models.MockSpec{
			Metadata:         map[string]string{"type": "mocks"},
			HTTPReq:          &models.HTTPReq{Method: "GET", URL: url, ProtoMajor: 1, ProtoMinor: 1},
			HTTPResp:         &models.HTTPResp{StatusCode: 200, StatusMessage: "OK", Body: `{"ok":true}`},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
		},
	}
}

func indexOfEvent(events []string, target string) int {
	for i, ev := range events {
		if ev == target {
			return i
		}
	}
	return -1
}

// TestRunTestSetRetiresStoredMocksBeforePostSetMockRewrite verifies that
// RunTestSet retires the finished test set's recorded StoreMocks step BEFORE
// UpdateMocks (--remove-unused-mocks) or PersistMockNoise atomically rewrites
// mocks.yaml. Under multi-set Docker Compose reuse, leaving a finished set's
// StoreMocks step armed causes an agent restart between sets to fail with
// models.ErrPayloadFileReplaced when re-reading the rewritten mock file.
func TestRunTestSetRetiresStoredMocksBeforePostSetMockRewrite(t *testing.T) {
	t.Run("remove_unused_mocks_retires_before_rewrite", func(t *testing.T) {
		setSwitch(t, false)
		t.Setenv("KEPLOY_MOCK_FORMAT", "")

		h := newPartialRunHarness(t, 2, 0)
		pinWindows(h)
		h.replayer.config.Test.RemoveUnusedMocks = true

		ys := mockdb.New(zap.NewNop(), h.replayer.config.Path, "mocks")
		t1 := h.cases[0].HTTPReq.Timestamp.Add(10 * time.Millisecond)
		t2 := h.cases[1].HTTPReq.Timestamp.Add(10 * time.Millisecond)
		for _, m := range []*models.Mock{
			makeReplayOnDiskHTTPMock("mock-keep", "http://orders.internal/v1/keep", t1),
			makeReplayOnDiskHTTPMock("mock-drop", "http://orders.internal/v1/drop", t2),
		} {
			if err := ys.InsertMock(context.Background(), m, "test-set-0"); err != nil {
				t.Fatalf("InsertMock(%s): %v", m.Name, err)
			}
		}

		var events []string
		db := &rewriteOrderMockDB{MockYaml: ys, events: &events}
		instr := &retireTrackingInstr{
			prInstr:  h.instr,
			events:   &events,
			hasStats: true,
			stats: models.MockStats{
				Loaded:           2,
				Consumed:         1,
				ColdCacheCounted: true,
			},
		}
		h.replayer.mockDB = db
		h.replayer.instrumentation = instr
		h.replayer.hookImpl = prHooks{
			consumedFor: consumedByWindow(h, map[string][]models.MockState{
				"test-1": {{Name: "mock-0"}},
			}),
		}

		if status := h.run(t); status != models.TestSetStatusPassed {
			t.Fatalf("status = %q, want PASSED", status)
		}
		if db.updateCalls != 1 {
			t.Fatalf("UpdateMocks calls = %d, want 1", db.updateCalls)
		}
		if err := instr.simulateComposeRestartReapply(); err != nil {
			t.Fatalf("compose restart reapply after finished set rewrite failed: %v (want nil; ErrPayloadFileReplaced=%v)",
				err, errors.Is(err, models.ErrPayloadFileReplaced))
		}
		retireIdx := indexOfEvent(events, "retire")
		updateIdx := indexOfEvent(events, "update")
		if retireIdx < 0 || updateIdx < 0 || retireIdx >= updateIdx {
			t.Fatalf("expected RetireStoredMocks before UpdateMocks, got events=%v", events)
		}
	})

	t.Run("persist_mock_noise_retires_before_rewrite", func(t *testing.T) {
		setSwitch(t, false)
		t.Setenv("KEPLOY_MOCK_FORMAT", "")

		h := newPartialRunHarness(t, 2, 0)
		pinWindows(h)
		h.replayer.config.Test.RemoveUnusedMocks = false
		h.replayer.config.Test.MockNoiseDetection = true

		ys := mockdb.New(zap.NewNop(), h.replayer.config.Path, "mocks")
		t1 := h.cases[0].HTTPReq.Timestamp.Add(10 * time.Millisecond)
		if err := ys.InsertMock(context.Background(), makeReplayOnDiskHTTPMock("mock-noisy", "http://orders.internal/v1/noisy", t1), "test-set-0"); err != nil {
			t.Fatalf("InsertMock: %v", err)
		}

		var events []string
		db := &rewriteOrderMockDB{MockYaml: ys, events: &events}
		instr := &retireTrackingInstr{
			prInstr: h.instr,
			events:  &events,
		}
		h.replayer.mockDB = db
		h.replayer.instrumentation = instr
		h.replayer.hookImpl = prHooks{
			consumedFor: consumedByWindow(h, map[string][]models.MockState{
				"test-1": {{
					Name:         "mock-0",
					ReqBodyNoise: map[string][]string{"body.request_id": nil},
				}},
			}),
		}

		if status := h.run(t); status != models.TestSetStatusPassed {
			t.Fatalf("status = %q, want PASSED", status)
		}
		if db.persistCalls != 1 {
			t.Fatalf("PersistMockNoise calls = %d, want 1", db.persistCalls)
		}
		if err := instr.simulateComposeRestartReapply(); err != nil {
			t.Fatalf("compose restart reapply after PersistMockNoise rewrite failed: %v (want nil; ErrPayloadFileReplaced=%v)",
				err, errors.Is(err, models.ErrPayloadFileReplaced))
		}
		retireIdx := indexOfEvent(events, "retire")
		persistIdx := indexOfEvent(events, "persist_noise")
		if retireIdx < 0 || persistIdx < 0 || retireIdx >= persistIdx {
			t.Fatalf("expected RetireStoredMocks before PersistMockNoise, got events=%v", events)
		}
	})
}
