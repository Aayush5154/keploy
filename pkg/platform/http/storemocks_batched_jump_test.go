package http_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/platform/yaml/mockdb"
	"go.uber.org/zap"
)

func writeMongoYAMLCorpus(t *testing.T, dir, setID string, count int) {
	t.Helper()
	setDir := filepath.Join(dir, setID)
	if err := os.MkdirAll(setDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", setDir, err)
	}
	f, err := os.Create(filepath.Join(setDir, "mocks.yaml"))
	if err != nil {
		t.Fatalf("create mocks.yaml: %v", err)
	}
	bw := bufio.NewWriterSize(f, 256<<10)
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	for i := 0; i < count; i++ {
		if i > 0 {
			_, _ = bw.WriteString("---\n")
		}
		ts := base.Add(time.Duration(i) * time.Millisecond)
		_, _ = fmt.Fprintf(bw, `version: api.keploy.io/v1beta1
kind: Mongo
name: mock-mongo-%05d
spec:
  metadata:
    operation: '{ OpMsg flags: 0, sections: [{ SectionSingle msg: {"find":"orders","filter":{"customer_id":%d,"email":"cust%d@example.com"},"$db":"shop"} }], checksum: 0 }'
    type: mocks
  requests:
    - header:
        length: 148
        requestId: %d
        responseTo: 0
        Opcode: 2013
      message:
        flagBits: 0
        sections:
          - '{ SectionSingle msg: {"find":"orders","filter":{"customer_id":%d,"email":"cust%d@example.com","status":"active","region":"us-east-1"},"$db":"shop"} }'
        checksum: 0
      read_delay: 1200
  responses:
    - header:
        length: 210
        requestId: %d
        responseTo: %d
        Opcode: 2013
      message:
        flagBits: 0
        sections:
          - '{ SectionSingle msg: {"cursor":{"firstBatch":[{"_id":"ord-%05d","customer_id":%d,"email":"cust%d@example.com","amount":1999,"currency":"USD","note":"payload-data-item-%05d"}],"id":0,"ns":"shop.orders"},"ok":1} }'
        checksum: 0
      read_delay: 2400
  created: %d
  reqTimestampMock: %s
  resTimestampMock: %s
`, i, 1000000+i, i, 100+i, 1000000+i, i, 200+i, 100+i, i, 1000000+i, i, i, ts.Unix(), ts.Format(time.RFC3339Nano), ts.Add(500*time.Microsecond).Format(time.RFC3339Nano))
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		t.Fatalf("flush mocks.yaml: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close mocks.yaml: %v", err)
	}
}

// TestStoreMocksBatched_SubWindowHydrationByteEqualToReference verifies that
// what the agent receives over /agent/storemocks/batch (zstd and uncompressed)
// and legacy /agent/storemocks matches direct models.WithPayloads hydration
// mock-for-mock in exact order and gob-encoded content.
func TestStoreMocksBatched_SubWindowHydrationByteEqualToReference(t *testing.T) {
	t.Setenv("KEPLOY_MOCK_FORMAT", "")
	ctx := context.Background()
	dir := t.TempDir()
	const n = 1200
	writeMongoYAMLCorpus(t, dir, "set-eq", n)

	ys := mockdb.New(zap.NewNop(), dir, "mocks")
	idx, err := ys.IndexTestSetMocks(ctx, "set-eq", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}
	all := make([]*models.Mock, 0, len(idx.Filtered)+len(idx.Unfiltered))
	all = append(all, idx.Filtered...)
	all = append(all, idx.Unfiltered...)
	if len(all) != n {
		t.Fatalf("indexed %d mocks, want %d", len(all), n)
	}

	// Build exact gob-round-tripped reference via direct single-mock WithPayload
	// (matching gob's own wire normalization for time.Time locations & empty slices).
	wantMocks := make([]*models.Mock, len(all))
	for i, m := range all {
		full, err := m.WithPayload(ctx)
		if err != nil {
			t.Fatalf("WithPayload(%d): %v", i, err)
		}
		var b bytes.Buffer
		if err := gob.NewEncoder(&b).Encode(full); err != nil {
			t.Fatalf("gob encode ref %d: %v", i, err)
		}
		var rt models.Mock
		if err := gob.NewDecoder(&b).Decode(&rt); err != nil {
			t.Fatalf("gob decode ref %d: %v", i, err)
		}
		wantMocks[i] = &rt
	}

	for _, tc := range []struct {
		name    string
		batched bool
		zstd    bool
	}{
		{name: "batched_zstd", batched: true, zstd: true},
		{name: "batched_plain", batched: true, zstd: false},
		{name: "stream_zstd", batched: false, zstd: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu       sync.Mutex
				gotMocks []*models.Mock
				batches  int
			)
			zr, err := zstd.NewReader(nil, zstd.WithDecoderMaxWindow(models.MockStreamZstdWindow))
			if err != nil {
				t.Fatalf("zstd.NewReader: %v", err)
			}
			defer zr.Close()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/agent/health":
					if tc.zstd {
						w.Header().Set("Accept-Encoding", models.MockStreamEncodingZstd)
					}
					if tc.batched {
						w.Header().Set(models.StoreMocksProtocolHeader, models.StoreMocksProtocolBatchedV1)
					}
					w.Header().Set(models.AgentInstanceHeader, "inst-eq")
					w.WriteHeader(http.StatusOK)
				case "/agent/storemocks/begin":
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(models.AgentInstanceHeader, "inst-eq")
					_ = json.NewEncoder(w).Encode(models.StoreMocksBeginResp{IsSuccess: true, StagingID: "stg-eq"})
				case "/agent/storemocks/batch":
					body, err := io.ReadAll(r.Body)
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					raw := body
					if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
						raw, err = zr.DecodeAll(body, nil)
						if err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
					}
					dec := gob.NewDecoder(bytes.NewReader(raw))
					var hdr models.MockBatchHeader
					if err := dec.Decode(&hdr); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					batch := make([]*models.Mock, hdr.Count)
					for i := 0; i < hdr.Count; i++ {
						var m models.Mock
						if err := dec.Decode(&m); err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						batch[i] = &m
					}
					mu.Lock()
					batches++
					gotMocks = append(gotMocks, batch...)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(models.AgentInstanceHeader, "inst-eq")
					_ = json.NewEncoder(w).Encode(models.StoreMocksBatchResp{IsSuccess: true})
				case "/agent/storemocks/commit":
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(models.AgentInstanceHeader, "inst-eq")
					_ = json.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
				case "/agent/storemocks":
					var rd io.Reader = r.Body
					if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
						dr, err := zstd.NewReader(r.Body, zstd.WithDecoderMaxWindow(models.MockStreamZstdWindow))
						if err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						defer dr.Close()
						rd = dr
					}
					dec := gob.NewDecoder(rd)
					var hdr models.MockStreamHeader
					if err := dec.Decode(&hdr); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					total := hdr.FilteredCount + hdr.UnfilteredCount
					batch := make([]*models.Mock, total)
					for i := 0; i < total; i++ {
						var m models.Mock
						if err := dec.Decode(&m); err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						batch[i] = &m
					}
					mu.Lock()
					gotMocks = append(gotMocks, batch...)
					mu.Unlock()
					_ = gob.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			client := newClient(t, srv.URL+"/agent")
			if err := client.StoreMocks(ctx, idx.Filtered, idx.Unfiltered); err != nil {
				t.Fatalf("StoreMocks(%s): %v", tc.name, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(gotMocks) != len(wantMocks) {
				t.Fatalf("%s: agent received %d mocks, want %d", tc.name, len(gotMocks), len(wantMocks))
			}
			for i := range wantMocks {
				if !reflect.DeepEqual(gotMocks[i], wantMocks[i]) {
					t.Fatalf("%s: mock %d (%s) content mismatch vs reference", tc.name, i, wantMocks[i].Name)
				}
			}
			if tc.batched && batches < 2 {
				t.Fatalf("%s: expected multi-batch upload for %d mocks, got %d batch", tc.name, n, batches)
			}
		})
	}
}

// TestStoreMocksBatched_30kMongoYAMLMemoryJump measures peak HeapInuse and
// HeapSys jump, TotalAlloc, and wall time when uploading 30,000 on-disk Mongo
// YAML mocks via StoreMocks (batched-v1 + zstd).
func TestStoreMocksBatched_30kMongoYAMLMemoryJump(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 30k memory jump measurement in -short mode")
	}
	t.Setenv("KEPLOY_MOCK_FORMAT", "")
	ctx := context.Background()
	dir := t.TempDir()
	const n = 30000
	writeMongoYAMLCorpus(t, dir, "set-30k", n)

	ys := mockdb.New(zap.NewNop(), dir, "mocks")
	idx, err := ys.IndexTestSetMocks(ctx, "set-30k", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}
	totalIndexed := len(idx.Filtered) + len(idx.Unfiltered)
	if totalIndexed != n {
		t.Fatalf("indexed %d mocks, want %d", totalIndexed, n)
	}

	var received atomic.Int64
	var wireTotal atomic.Int64
	zr, err := zstd.NewReader(nil, zstd.WithDecoderMaxWindow(models.MockStreamZstdWindow))
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer zr.Close()

	var zrMu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/agent/health":
			w.Header().Set("Accept-Encoding", models.MockStreamEncodingZstd)
			w.Header().Set(models.StoreMocksProtocolHeader, models.StoreMocksProtocolBatchedV1)
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			w.WriteHeader(http.StatusOK)
		case "/agent/storemocks/begin":
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBeginResp{IsSuccess: true, StagingID: "stg-30k"})
		case "/agent/storemocks/batch":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			wireTotal.Add(int64(len(body)))
			raw := body
			if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
				zrMu.Lock()
				raw, err = zr.DecodeAll(body, nil)
				zrMu.Unlock()
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
			}
			dec := gob.NewDecoder(bytes.NewReader(raw))
			var hdr models.MockBatchHeader
			if err := dec.Decode(&hdr); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			for i := 0; i < hdr.Count; i++ {
				var m models.Mock
				if err := dec.Decode(&m); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				received.Add(1)
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBatchResp{IsSuccess: true})
		case "/agent/storemocks/commit":
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			_ = json.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Settle baseline after IndexTestSetMocks (test harness only, never in prod).
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	var (
		peakHeapInuse = before.HeapInuse
		peakHeapAlloc = before.HeapAlloc
		peakHeapSys   = before.HeapSys
		stopSample    = make(chan struct{})
		sampleDone    = make(chan struct{})
	)
	go func() {
		defer close(sampleDone)
		tk := time.NewTicker(15 * time.Millisecond)
		defer tk.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-stopSample:
				return
			case <-tk.C:
				runtime.ReadMemStats(&ms)
				if ms.HeapInuse > peakHeapInuse {
					peakHeapInuse = ms.HeapInuse
				}
				if ms.HeapAlloc > peakHeapAlloc {
					peakHeapAlloc = ms.HeapAlloc
				}
				if ms.HeapSys > peakHeapSys {
					peakHeapSys = ms.HeapSys
				}
			}
		}
	}()

	start := time.Now()
	client := newClient(t, srv.URL+"/agent")
	err = client.StoreMocks(ctx, idx.Filtered, idx.Unfiltered)
	elapsed := time.Since(start)
	close(stopSample)
	<-sampleDone
	if err != nil {
		t.Fatalf("StoreMocks(30k): %v", err)
	}

	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapInuse > peakHeapInuse {
		peakHeapInuse = after.HeapInuse
	}
	if after.HeapAlloc > peakHeapAlloc {
		peakHeapAlloc = after.HeapAlloc
	}
	if after.HeapSys > peakHeapSys {
		peakHeapSys = after.HeapSys
	}

	if got := received.Load(); got != n {
		t.Fatalf("agent received %d mocks, want %d", got, n)
	}

	const mb = 1024 * 1024
	inuseJumpMB := float64(peakHeapInuse-before.HeapInuse) / mb
	allocJumpMB := float64(peakHeapAlloc-before.HeapAlloc) / mb
	sysJumpMB := float64(peakHeapSys-before.HeapSys) / mb
	totalAllocMB := float64(after.TotalAlloc-before.TotalAlloc) / mb
	t.Logf("30K_STOREMOCKS elapsed=%v wireMB=%.2f totalAllocMB=%.1f baseInuseMB=%.1f peakInuseJumpMB=%.1f peakAllocJumpMB=%.1f baseSysMB=%.1f peakSysJumpMB=%.1f numGC=%d",
		elapsed.Round(time.Millisecond),
		float64(wireTotal.Load())/mb,
		totalAllocMB,
		float64(before.HeapInuse)/mb,
		inuseJumpMB,
		allocJumpMB,
		float64(before.HeapSys)/mb,
		sysJumpMB,
		after.NumGC-before.NumGC,
	)
}

// TestStoreMocksBatched_5MBPayloadByteEqual verifies that a 5 MiB on-disk
// recording (larger than the 256 KiB hydration sub-window and 512 KiB zstd
// window) arrives byte-equal on the agent across batched zstd, batched plain,
// and legacy stream uploads, preserving exact order with neighboring mocks.
func TestStoreMocksBatched_5MBPayloadByteEqual(t *testing.T) {
	t.Setenv("KEPLOY_MOCK_FORMAT", "")
	ctx := context.Background()
	dir := t.TempDir()
	ys := mockdb.New(zap.NewNop(), dir, "mocks")

	const payloadSize = 5 << 20 // 5 MiB
	bigBuf := make([]byte, payloadSize)
	for i := range bigBuf {
		bigBuf[i] = byte('a' + ((i*31 + (i>>8)*17 + (i>>16)*13) % 26))
	}
	wantBody := string(bigBuf)
	base := time.Date(2026, 12, 27, 11, 0, 0, 0, time.UTC)

	inputs := []*models.Mock{
		{
			Version: models.GetVersion(),
			Kind:    models.HTTP,
			Name:    "mock-before-5mb",
			Spec: models.MockSpec{
				Metadata:         map[string]string{"type": "mocks"},
				HTTPReq:          &models.HTTPReq{Method: "GET", URL: "http://svc/before", ProtoMajor: 1, ProtoMinor: 1},
				HTTPResp:         &models.HTTPResp{StatusCode: 200, Body: `{"pos":"before"}`},
				ReqTimestampMock: base,
				ResTimestampMock: base.Add(time.Millisecond),
			},
		},
		{
			Version: models.GetVersion(),
			Kind:    models.HTTP,
			Name:    "mock-payload-5mb",
			Spec: models.MockSpec{
				Metadata:         map[string]string{"type": "mocks"},
				HTTPReq:          &models.HTTPReq{Method: "POST", URL: "http://svc/blob5mb", ProtoMajor: 1, ProtoMinor: 1, Body: `{"id":"big"}`},
				HTTPResp:         &models.HTTPResp{StatusCode: 200, Body: wantBody},
				ReqTimestampMock: base.Add(2 * time.Millisecond),
				ResTimestampMock: base.Add(3 * time.Millisecond),
			},
		},
		{
			Version: models.GetVersion(),
			Kind:    models.HTTP,
			Name:    "mock-after-5mb",
			Spec: models.MockSpec{
				Metadata:         map[string]string{"type": "mocks"},
				HTTPReq:          &models.HTTPReq{Method: "GET", URL: "http://svc/after", ProtoMajor: 1, ProtoMinor: 1},
				HTTPResp:         &models.HTTPResp{StatusCode: 200, Body: `{"pos":"after"}`},
				ReqTimestampMock: base.Add(4 * time.Millisecond),
				ResTimestampMock: base.Add(5 * time.Millisecond),
			},
		},
	}
	for _, m := range inputs {
		if err := ys.InsertMock(ctx, m, "set-5mb"); err != nil {
			t.Fatalf("InsertMock %s: %v", m.Name, err)
		}
	}
	if err := ys.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	idx, err := ys.IndexTestSetMocks(ctx, "set-5mb", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}

	for _, tc := range []struct {
		name    string
		batched bool
		zstd    bool
	}{
		{name: "batched_zstd", batched: true, zstd: true},
		{name: "batched_plain", batched: true, zstd: false},
		{name: "stream_zstd", batched: false, zstd: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu       sync.Mutex
				gotMocks []*models.Mock
			)
			zr, err := zstd.NewReader(nil, zstd.WithDecoderMaxWindow(models.MockStreamZstdWindow))
			if err != nil {
				t.Fatalf("zstd.NewReader: %v", err)
			}
			defer zr.Close()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/agent/health":
					if tc.zstd {
						w.Header().Set("Accept-Encoding", models.MockStreamEncodingZstd)
					}
					if tc.batched {
						w.Header().Set(models.StoreMocksProtocolHeader, models.StoreMocksProtocolBatchedV1)
					}
					w.Header().Set(models.AgentInstanceHeader, "inst-5mb")
					w.WriteHeader(http.StatusOK)
				case "/agent/storemocks/begin":
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(models.AgentInstanceHeader, "inst-5mb")
					_ = json.NewEncoder(w).Encode(models.StoreMocksBeginResp{IsSuccess: true, StagingID: "stg-5mb"})
				case "/agent/storemocks/batch":
					body, err := io.ReadAll(r.Body)
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					raw := body
					if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
						raw, err = zr.DecodeAll(body, nil)
						if err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
					}
					dec := gob.NewDecoder(bytes.NewReader(raw))
					var hdr models.MockBatchHeader
					if err := dec.Decode(&hdr); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					batch := make([]*models.Mock, hdr.Count)
					for i := 0; i < hdr.Count; i++ {
						var m models.Mock
						if err := dec.Decode(&m); err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						batch[i] = &m
					}
					mu.Lock()
					gotMocks = append(gotMocks, batch...)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(models.AgentInstanceHeader, "inst-5mb")
					_ = json.NewEncoder(w).Encode(models.StoreMocksBatchResp{IsSuccess: true})
				case "/agent/storemocks/commit":
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(models.AgentInstanceHeader, "inst-5mb")
					_ = json.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
				case "/agent/storemocks":
					var rd io.Reader = r.Body
					if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
						dr, err := zstd.NewReader(r.Body, zstd.WithDecoderMaxWindow(models.MockStreamZstdWindow))
						if err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						defer dr.Close()
						rd = dr
					}
					dec := gob.NewDecoder(rd)
					var hdr models.MockStreamHeader
					if err := dec.Decode(&hdr); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					total := hdr.FilteredCount + hdr.UnfilteredCount
					batch := make([]*models.Mock, total)
					for i := 0; i < total; i++ {
						var m models.Mock
						if err := dec.Decode(&m); err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						batch[i] = &m
					}
					mu.Lock()
					gotMocks = append(gotMocks, batch...)
					mu.Unlock()
					_ = gob.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			client := newClient(t, srv.URL+"/agent")
			if err := client.StoreMocks(ctx, idx.Filtered, idx.Unfiltered); err != nil {
				t.Fatalf("StoreMocks(%s): %v", tc.name, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(gotMocks) != 3 {
				t.Fatalf("%s: got %d mocks, want 3", tc.name, len(gotMocks))
			}
			if gotMocks[0].Spec.HTTPResp == nil || gotMocks[0].Spec.HTTPResp.Body != `{"pos":"before"}` {
				t.Fatalf("%s: mock 0 body mismatch", tc.name)
			}
			if gotMocks[1].Spec.HTTPResp == nil || len(gotMocks[1].Spec.HTTPResp.Body) != payloadSize || gotMocks[1].Spec.HTTPResp.Body != wantBody {
				t.Fatalf("%s: 5 MiB mock body mismatch (got len=%d, want %d)", tc.name, len(gotMocks[1].Spec.HTTPResp.Body), payloadSize)
			}
			if gotMocks[2].Spec.HTTPResp == nil || gotMocks[2].Spec.HTTPResp.Body != `{"pos":"after"}` {
				t.Fatalf("%s: mock 2 body mismatch", tc.name)
			}
		})
	}
}
