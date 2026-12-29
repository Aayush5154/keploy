package http

import (
	"context"
	"fmt"
	"testing"

	"go.keploy.io/server/v3/pkg/models"
)

type stubWindowPayloadSource struct{}

func (stubWindowPayloadSource) LoadPayload(_ context.Context, at models.PayloadAt) (*models.Mock, error) {
	return &models.Mock{Name: at.Name}, nil
}

func (stubWindowPayloadSource) PayloadMutator() models.PayloadMutator { return nil }

func (stubWindowPayloadSource) SetPayloadMutator(models.PayloadMutator) {}

func makeOnDiskStubMock(name string, diskBytes int) *models.Mock {
	m := &models.Mock{
		Name: name,
		Kind: models.HTTP,
		Spec: models.MockSpec{
			Metadata: map[string]string{"type": "mocks"},
		},
	}
	m.LeavePayloadOnDisk(stubWindowPayloadSource{}, models.PayloadAt{
		Name:   name,
		Offset: 0,
		Length: diskBytes,
	})
	return m
}

func TestNextDecodePayloadWindow_ByteBoundedAndEdgeCases(t *testing.T) {
	if got := nextDecodePayloadWindow(nil, storeMocksDecodeWindowBytes); got != nil {
		t.Fatalf("nil input returned %v, want nil", got)
	}

	// Pure in-memory slice has 0 on-disk bytes and passes through in one slice.
	inMem := make([]*models.Mock, 10)
	for i := range inMem {
		inMem[i] = &models.Mock{Name: fmt.Sprintf("inmem-%d", i), Kind: models.HTTP}
	}
	if got := nextDecodePayloadWindow(inMem, storeMocksDecodeWindowBytes); len(got) != len(inMem) {
		t.Fatalf("in-memory slice returned %d mocks, want %d", len(got), len(inMem))
	}
	if hasOnDiskPayloads(inMem) {
		t.Fatalf("hasOnDiskPayloads(inMem) = true, want false")
	}

	// Mixed sequence: in-memory prefix + two 100 KiB on-disk mocks + one 20 MiB
	// recording + trailing 100 KiB mock + 0-length custom on-disk mock.
	seq := []*models.Mock{
		{Name: "inmem-0", Kind: models.HTTP},
		makeOnDiskStubMock("disk-100k-a", 100<<10),
		makeOnDiskStubMock("disk-100k-b", 100<<10),
		makeOnDiskStubMock("disk-20m", 20<<20),
		makeOnDiskStubMock("disk-100k-c", 100<<10),
		makeOnDiskStubMock("disk-zero-len", 0),
	}

	var windows [][]string
	for pos := 0; pos < len(seq); {
		sub := nextDecodePayloadWindow(seq[pos:], storeMocksDecodeWindowBytes)
		if len(sub) == 0 {
			t.Fatalf("empty window at pos %d", pos)
		}
		names := make([]string, len(sub))
		for i, m := range sub {
			names[i] = m.Name
		}
		windows = append(windows, names)
		pos += len(sub)
	}

	want := [][]string{
		{"inmem-0", "disk-100k-a", "disk-100k-b"},
		{"disk-20m"},
		{"disk-100k-c", "disk-zero-len"},
	}
	if len(windows) != len(want) {
		t.Fatalf("got %d windows (%v), want %d (%v)", len(windows), windows, len(want), want)
	}
	for i := range want {
		if len(windows[i]) != len(want[i]) {
			t.Fatalf("window %d = %v, want %v", i, windows[i], want[i])
		}
		for j := range want[i] {
			if windows[i][j] != want[i][j] {
				t.Fatalf("window %d[%d] = %q, want %q", i, j, windows[i][j], want[i][j])
			}
		}
	}

	// Oversized single mock immediately after an in-memory mock must still be
	// isolated into its own 1-mock decode window.
	seq2 := []*models.Mock{
		{Name: "inmem-front", Kind: models.HTTP},
		makeOnDiskStubMock("disk-20m", 20<<20),
	}
	w0 := nextDecodePayloadWindow(seq2, storeMocksDecodeWindowBytes)
	if len(w0) != 1 || w0[0].Name != "inmem-front" {
		t.Fatalf("w0 = %v, want [inmem-front]", w0)
	}
	w1 := nextDecodePayloadWindow(seq2[1:], storeMocksDecodeWindowBytes)
	if len(w1) != 1 || w1[0].Name != "disk-20m" {
		t.Fatalf("w1 = %v, want [disk-20m]", w1)
	}
}
