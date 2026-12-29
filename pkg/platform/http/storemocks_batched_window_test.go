package http

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"go.keploy.io/server/v3/pkg/models"
)

type stubWindowPayloadSource struct {
	loadCalls    atomic.Int32
	failAt       int32
	maxBatchSeen atomic.Int32
}

func (s *stubWindowPayloadSource) LoadPayload(_ context.Context, at models.PayloadAt) (*models.Mock, error) {
	return &models.Mock{Name: at.Name}, nil
}

func (s *stubWindowPayloadSource) LoadPayloadBatch(ctx context.Context, ats []models.PayloadAt) ([]*models.Mock, error) {
	call := s.loadCalls.Add(1)
	for {
		cur := s.maxBatchSeen.Load()
		if int32(len(ats)) <= cur || s.maxBatchSeen.CompareAndSwap(cur, int32(len(ats))) {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.failAt > 0 && call == s.failAt {
		return nil, errors.New("synthetic hydration failure")
	}
	out := make([]*models.Mock, len(ats))
	for i, at := range ats {
		out[i] = &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.HTTP,
			Name:    at.Name,
			Spec: models.MockSpec{
				HTTPReq:  &models.HTTPReq{Method: "GET", URL: "http://svc/" + at.Name},
				HTTPResp: &models.HTTPResp{StatusCode: 200, Body: fmt.Sprintf("body-%s", at.Name)},
			},
		}
	}
	return out, nil
}

func (s *stubWindowPayloadSource) SetPayloadMutator(models.PayloadMutator) {}
func (s *stubWindowPayloadSource) PayloadMutator() models.PayloadMutator   { return nil }

func makeOnDiskStubMock(name string, src models.PayloadSource, diskBytes int) *models.Mock {
	m := &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.HTTP,
		Name:    name,
	}
	m.LeavePayloadOnDisk(src, models.PayloadAt{Name: name, Length: diskBytes})
	return m
}

func TestNextDecodePayloadWindow_BoundsAndOversized(t *testing.T) {
	src := &stubWindowPayloadSource{}

	// Pure in-memory mocks consume 0 on-disk bytes and pass through in one slice.
	inMem := make([]*models.Mock, 10)
	for i := range inMem {
		inMem[i] = &models.Mock{Name: fmt.Sprintf("mem-%d", i)}
	}
	if got := nextDecodePayloadWindow(inMem, 1024); len(got) != len(inMem) {
		t.Fatalf("pure in-memory window len = %d, want %d", len(got), len(inMem))
	}

	// On-disk mocks split strictly by maxBytes; a single oversized mock (>maxBytes)
	// still forms its own 1-mock window rather than stalling or splitting.
	const maxBytes = 256 << 10
	mocks := []*models.Mock{
		makeOnDiskStubMock("d0", src, 100<<10),
		makeOnDiskStubMock("d1", src, 100<<10),
		makeOnDiskStubMock("d2", src, 100<<10),      // pushes past 256 KiB -> starts window 2
		makeOnDiskStubMock("big-5mb", src, 5<<20),   // oversized -> alone in window 3
		makeOnDiskStubMock("big-20mb", src, 20<<20), // oversized -> alone in window 4
		makeOnDiskStubMock("d3", src, 50<<10),       // window 5
	}
	var gotSizes []int
	for pos := 0; pos < len(mocks); {
		w := nextDecodePayloadWindow(mocks[pos:], maxBytes)
		if len(w) == 0 {
			t.Fatalf("empty window at pos %d", pos)
		}
		gotSizes = append(gotSizes, len(w))
		pos += len(w)
	}
	wantSizes := []int{2, 1, 1, 1, 1}
	if len(gotSizes) != len(wantSizes) {
		t.Fatalf("window sizes = %v, want %v", gotSizes, wantSizes)
	}
	for i := range wantSizes {
		if gotSizes[i] != wantSizes[i] {
			t.Fatalf("window %d len = %d, want %d (all=%v)", i, gotSizes[i], wantSizes[i], gotSizes)
		}
	}
}

func TestEncodeStoreMocksBatch_SubWindowHydrationBoundsAndErrors(t *testing.T) {
	t.Run("hydrates_in_bounded_subwindows", func(t *testing.T) {
		src := &stubWindowPayloadSource{}
		// 10 mocks x 100 KiB = 1000 KiB -> at 256 KiB window, at most 2 mocks/call -> 5 calls.
		mocks := make([]*models.Mock, 10)
		for i := range mocks {
			mocks[i] = makeOnDiskStubMock(fmt.Sprintf("m-%02d", i), src, 100<<10)
		}
		zw, err := newStoreMocksBatchZstdWriter()
		if err != nil {
			t.Fatalf("newStoreMocksBatchZstdWriter: %v", err)
		}
		defer func() { _ = zw.Close() }()

		wire, raw, rb, err := encodeStoreMocksBatch(context.Background(), 0, mocks, models.MockStreamEncodingZstd, zw)
		if err != nil {
			t.Fatalf("encodeStoreMocksBatch: %v", err)
		}
		if len(wire) == 0 || raw == 0 || rb != 10 {
			t.Fatalf("wire=%d raw=%d readBack=%d, want non-empty and readBack=10", len(wire), raw, rb)
		}
		if got := src.loadCalls.Load(); got != 5 {
			t.Fatalf("LoadPayloadBatch calls = %d, want 5 (2 mocks per 256 KiB sub-window)", got)
		}
		if got := src.maxBatchSeen.Load(); got != 2 {
			t.Fatalf("max sub-window size = %d, want 2", got)
		}
	})

	t.Run("propagates_mid_batch_error_and_cancels", func(t *testing.T) {
		src := &stubWindowPayloadSource{failAt: 2}
		mocks := make([]*models.Mock, 6)
		for i := range mocks {
			mocks[i] = makeOnDiskStubMock(fmt.Sprintf("e-%02d", i), src, 150<<10)
		}
		if _, _, _, err := encodeStoreMocksBatch(context.Background(), 0, mocks, models.MockStreamEncodingZstd, nil); err == nil {
			t.Fatal("expected mid-batch hydration error, got nil")
		}
		if got := src.loadCalls.Load(); got != 2 {
			t.Fatalf("expected stop at failing sub-window 2, got %d calls", got)
		}

		cctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, _, err := encodeStoreMocksBatch(cctx, 0, mocks, models.MockStreamEncodingZstd, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}
