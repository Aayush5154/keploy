package http_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/platform/yaml"
	"go.keploy.io/server/v3/pkg/platform/yaml/mockdb"
	"go.uber.org/zap"
)

func writeRealisticMongoMocksYAML(t *testing.T, dir, testSet string, count int, payloadPadBytes int) {
	t.Helper()
	setDir := filepath.Join(dir, testSet)
	if err := os.MkdirAll(setDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", setDir, err)
	}
	f, err := os.Create(filepath.Join(setDir, "mocks.yaml"))
	if err != nil {
		t.Fatalf("create mocks.yaml: %v", err)
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	base := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	pad := strings.Repeat("a", payloadPadBytes)
	for i := 0; i < count; i++ {
		reqTS := base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano)
		resTS := base.Add(time.Duration(i)*time.Millisecond + 100*time.Microsecond).Format(time.RFC3339Nano)
		if i > 0 {
			_, _ = bw.WriteString("---\n")
		}
		_, err = fmt.Fprintf(bw, `version: api.keploy.io/v1beta1
kind: Mongo
name: mock-%05d
spec:
    metadata:
        operation: '{ OpMsg flags: 0, sections: [{ SectionSingle msg: {"find":"customers","filter":{"customer_id":"cust-%05d"}} }], checksum: 0 }'
        type: mocks
    requests:
        - header:
            length: 140
            requestId: %d
            responseTo: 0
            Opcode: 2013
          message:
            flagBits: 0
            sections:
                - '{ SectionSingle msg: {"find":"customers","filter":{"customer_id":"cust-%05d","tenant":"acme-corp"},"$db":"appdb"} }'
            checksum: 0
          read_delay: 1000
    responses:
        - header:
            length: 2200
            requestId: %d
            responseTo: %d
            Opcode: 2013
          message:
            flagBits: 0
            sections:
                - '{ SectionSingle msg: {"cursor":{"firstBatch":[{"_id":"id-%05d","customer_id":"cust-%05d","name":"Customer %05d","email":"user%05d@example.com","payload":"%s"}],"id":0,"ns":"appdb.customers"},"ok":1} }'
            checksum: 0
          read_delay: 2000
    created: %d
    reqTimestampMock: %s
    resTimestampMock: %s
`, i, i, i*2+1, i, i*2+2, i*2+1, i, i, i, i, pad, base.Unix()+int64(i), reqTS, resTS)
		if err != nil {
			_ = f.Close()
			t.Fatalf("write mock %d: %v", i, err)
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		t.Fatalf("flush mocks.yaml: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close mocks.yaml: %v", err)
	}
}

// TestStoreMocksBatched_30000Recordings_PeakBatchDecodeBounded proves that
// sending 30,000 realistic on-disk YAML recordings via StoreMocks keeps each
// decode window bounded by bytes (not by 500-mock count) so live + transient
// YAML garbage per decode pass stays low under default GC pacing.
func TestStoreMocksBatched_30000Recordings_PeakBatchDecodeBounded(t *testing.T) {
	t.Setenv("KEPLOY_MOCK_FORMAT", "")
	ctx := context.Background()

	const (
		totalMocks = 30000
		// ~1.4 KiB body pad -> ~2.5 KiB YAML per doc (~75 MiB YAML total).
		padBytes = 1400
	)
	dir := t.TempDir()
	writeRealisticMongoMocksYAML(t, dir, "set-0", totalMocks, padBytes)

	ys := mockdb.NewWithFormat(zap.NewNop(), dir, "mocks", yaml.FormatYAML)
	idx, err := ys.IndexTestSetMocks(ctx, "set-0", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}
	allIndexed := append(append([]*models.Mock(nil), idx.Filtered...), idx.Unfiltered...)
	if len(allIndexed) != totalMocks {
		t.Fatalf("indexed %d mocks, want %d", len(allIndexed), totalMocks)
	}

	diskBytesByName := make(map[string]int, len(allIndexed))
	for _, m := range allIndexed {
		diskBytesByName[m.Name] = m.PayloadDiskBytes()
	}

	var (
		obsMu           sync.Mutex
		decodeCalls     int
		maxBatchMocks   int
		maxBatchDiskB   int
		maxBatchAllocB  uint64
		maxSteadyAllocB uint64
		prevTotalAlloc  uint64
		peakHeapAllocB  uint64
		peakHeapInuseB  uint64
		baseHeapAllocB  uint64
		baseHeapInuseB  uint64
		baseTotalAllocB uint64
	)

	bmSrc, ok := idx.Payloads.(models.BatchPayloadMutatorSource)
	if !ok {
		t.Fatalf("idx.Payloads (%T) does not implement BatchPayloadMutatorSource", idx.Payloads)
	}
	bmSrc.SetBatchPayloadMutator(func(_ context.Context, ms []*models.Mock) error {
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		diskB := 0
		for _, m := range ms {
			diskB += diskBytesByName[m.Name]
		}
		obsMu.Lock()
		decodeCalls++
		if len(ms) > maxBatchMocks {
			maxBatchMocks = len(ms)
		}
		if diskB > maxBatchDiskB {
			maxBatchDiskB = diskB
		}
		if prevTotalAlloc > 0 && mem.TotalAlloc > prevTotalAlloc {
			delta := mem.TotalAlloc - prevTotalAlloc
			if delta > maxBatchAllocB {
				maxBatchAllocB = delta
			}
			// Decode call 1 includes batch-0 setup and call 2 includes the
			// one-time 16 MiB lazy zstd encoder history buffer allocation on
			// the first Write; calls 3..N reflect pure steady-state per-window
			// decode + gob/zstd allocations.
			if decodeCalls > 2 && delta > maxSteadyAllocB {
				maxSteadyAllocB = delta
			}
		}
		prevTotalAlloc = mem.TotalAlloc
		if mem.HeapAlloc > peakHeapAllocB {
			peakHeapAllocB = mem.HeapAlloc
		}
		if mem.HeapInuse > peakHeapInuseB {
			peakHeapInuseB = mem.HeapInuse
		}
		obsMu.Unlock()
		return nil
	})

	zr, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer zr.Close()

	type capturedWireBatch struct {
		encoding string
		wire     []byte
	}
	var (
		srvMu        sync.Mutex
		capturedWire []capturedWireBatch
		gotBatches   int
		gotCount     int
		firstName    string
		lastName     string
		orderBad     string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/agent/health":
			w.Header().Set("Accept-Encoding", models.MockStreamEncodingZstd)
			w.Header().Set(models.StoreMocksProtocolHeader, models.StoreMocksProtocolBatchedV1)
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			w.WriteHeader(http.StatusOK)
		case "/agent/storemocks/begin":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBeginResp{IsSuccess: true, StagingID: "stage-30k"})
		case "/agent/storemocks/batch":
			// Capture only the compact compressed wire bytes during upload so
			// in-process server decoding never pollutes client MemStats; full
			// decompression + gob decode verification runs right after
			// StoreMocks returns.
			var body bytes.Buffer
			if _, rErr := body.ReadFrom(r.Body); rErr != nil {
				http.Error(w, rErr.Error(), http.StatusBadRequest)
				return
			}
			wireCopy := append([]byte(nil), body.Bytes()...)
			srvMu.Lock()
			capturedWire = append(capturedWire, capturedWireBatch{
				encoding: r.Header.Get("Content-Encoding"),
				wire:     wireCopy,
			})
			gotBatches++
			srvMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBatchResp{IsSuccess: true})
		case "/agent/storemocks/commit":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k")
			_ = json.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := newClient(t, srv.URL+"/agent")

	var mStart, mEnd runtime.MemStats
	runtime.ReadMemStats(&mStart)
	obsMu.Lock()
	baseHeapAllocB = mStart.HeapAlloc
	baseHeapInuseB = mStart.HeapInuse
	baseTotalAllocB = mStart.TotalAlloc
	prevTotalAlloc = mStart.TotalAlloc
	peakHeapAllocB = mStart.HeapAlloc
	peakHeapInuseB = mStart.HeapInuse
	obsMu.Unlock()

	var stopSample atomic.Bool
	sampleDone := make(chan struct{})
	go func() {
		defer close(sampleDone)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for !stopSample.Load() {
			<-ticker.C
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			obsMu.Lock()
			if ms.HeapAlloc > peakHeapAllocB {
				peakHeapAllocB = ms.HeapAlloc
			}
			if ms.HeapInuse > peakHeapInuseB {
				peakHeapInuseB = ms.HeapInuse
			}
			obsMu.Unlock()
		}
	}()

	t0 := time.Now()
	err = client.StoreMocks(ctx, idx.Filtered, idx.Unfiltered)
	dur := time.Since(t0)
	stopSample.Store(true)
	<-sampleDone
	runtime.ReadMemStats(&mEnd)

	if err != nil {
		t.Fatalf("StoreMocks(30000): %v", err)
	}

	// Decompress and verify every batch's gob framing and exact mock order.
	var decBuf []byte
	for bi, cb := range capturedWire {
		raw := cb.wire
		if cb.encoding == models.MockStreamEncodingZstd {
			var decErr error
			decBuf, decErr = zr.DecodeAll(raw, decBuf[:0])
			if decErr != nil {
				t.Fatalf("batch %d zstd decode: %v", bi, decErr)
			}
			raw = decBuf
		}
		dec := gob.NewDecoder(bytes.NewReader(raw))
		var hdr models.MockBatchHeader
		if hErr := dec.Decode(&hdr); hErr != nil {
			t.Fatalf("batch %d header decode: %v", bi, hErr)
		}
		if hdr.Seq != bi {
			t.Fatalf("batch %d seq=%d, want %d", bi, hdr.Seq, bi)
		}
		for i := 0; i < hdr.Count; i++ {
			var m models.Mock
			if mErr := dec.Decode(&m); mErr != nil {
				t.Fatalf("batch %d mock %d decode: %v", bi, i, mErr)
			}
			want := allIndexed[gotCount].Name
			if m.Name != want && orderBad == "" {
				orderBad = fmt.Sprintf("idx %d got %q want %q", gotCount, m.Name, want)
			}
			if gotCount == 0 {
				firstName = m.Name
			}
			lastName = m.Name
			gotCount++
		}
	}
	if orderBad != "" {
		t.Fatalf("order mismatch: %s", orderBad)
	}
	if gotCount != totalMocks {
		t.Fatalf("received %d mocks, want %d (first=%q last=%q)", gotCount, totalMocks, firstName, lastName)
	}

	const mb = 1024 * 1024
	obsMu.Lock()
	gotDecodeCalls := decodeCalls
	gotMaxMocks := maxBatchMocks
	gotMaxDiskB := maxBatchDiskB
	gotMaxBatchAllocMB := float64(maxBatchAllocB) / mb
	gotMaxSteadyAllocMB := float64(maxSteadyAllocB) / mb
	peakAllocDeltaMB := float64(peakHeapAllocB-baseHeapAllocB) / mb
	peakInuseDeltaMB := float64(peakHeapInuseB-baseHeapInuseB) / mb
	totalAllocMB := float64(mEnd.TotalAlloc-baseTotalAllocB) / mb
	obsMu.Unlock()

	t.Logf("STOREMOCKS_30K dur=%v httpBatches=%d decodeCalls=%d maxDecodeMocks=%d maxDecodeDiskKiB=%.1f maxDecodeBatchAllocMB=%.2f maxSteadyWindowAllocMB=%.2f peakHeapAllocDeltaMB=%.2f peakHeapInuseDeltaMB=%.2f totalAllocMB=%.2f",
		dur, gotBatches, gotDecodeCalls, gotMaxMocks, float64(gotMaxDiskB)/1024.0, gotMaxBatchAllocMB, gotMaxSteadyAllocMB, peakAllocDeltaMB, peakInuseDeltaMB, totalAllocMB)

	// Per-decode-window disk payload budget: must decode <= 256 KiB of YAML at
	// a time (by bytes, never 500 mocks = ~1.25 MiB at once).
	const maxAllowedDecodeDiskBytes = 256 << 10
	if gotMaxDiskB > maxAllowedDecodeDiskBytes {
		t.Fatalf("max single decode batch disk bytes = %d (%.1f KiB across %d mocks), want <= %d (256 KiB)",
			gotMaxDiskB, float64(gotMaxDiskB)/1024.0, gotMaxMocks, maxAllowedDecodeDiskBytes)
	}
	// Live + garbage allocated in any steady-state decode window must stay
	// tightly bounded well below the unchunked 500-mock YAML burst (~20-43 MiB).
	if gotMaxSteadyAllocMB > 8.0 {
		t.Fatalf("max steady-state single decode window alloc = %.2f MiB, want <= 8.0 MiB", gotMaxSteadyAllocMB)
	}
}

// TestStoreMocksBatched_ByteIdentical_Mixed20MBAndEmptyPayloads proves that
// byte-bounded decoding + buffer reuse sends byte-for-byte identical gob batch
// payloads and exact mock order across mixed sizes, a single 20 MiB on-disk
// recording, and empty-payload mocks.
func TestStoreMocksBatched_ByteIdentical_Mixed20MBAndEmptyPayloads(t *testing.T) {
	t.Setenv("KEPLOY_MOCK_FORMAT", "")
	ctx := context.Background()

	dir := t.TempDir()
	ys := mockdb.NewWithFormat(zap.NewNop(), dir, "mocks", yaml.FormatYAML)
	base := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)

	type specItem struct {
		name      string
		bodyBytes int
		onDisk    bool
	}
	items := []specItem{
		{name: "empty-0", bodyBytes: 0, onDisk: true},
		{name: "tiny-1", bodyBytes: 64, onDisk: true},
		{name: "med-2", bodyBytes: 4096, onDisk: true},
		{name: "large-3", bodyBytes: 512 << 10, onDisk: true},
		{name: "empty-4", bodyBytes: 0, onDisk: true},
		{name: "huge-20m", bodyBytes: 20 << 20, onDisk: true},
		{name: "tiny-5", bodyBytes: 128, onDisk: true},
		{name: "med-6", bodyBytes: 64 << 10, onDisk: true},
		{name: "empty-7", bodyBytes: 0, onDisk: true},
	}
	// Also append 120 medium on-disk mocks (~4 KiB each = ~480 KiB) so at least
	// one HTTP batch splits across multiple 256 KiB decode windows.
	for i := 0; i < 120; i++ {
		items = append(items, specItem{
			name:      fmt.Sprintf("stream-%03d", i),
			bodyBytes: 3500,
			onDisk:    true,
		})
	}

	for i, it := range items {
		body := ""
		if it.bodyBytes > 0 {
			body = strings.Repeat(string(rune('a'+(i%26))), it.bodyBytes)
		}
		m := &models.Mock{
			Version: models.GetVersion(),
			Name:    it.name,
			Kind:    models.HTTP,
			Spec: models.MockSpec{
				Metadata:         map[string]string{"type": "mocks"},
				HTTPReq:          &models.HTTPReq{Method: "POST", URL: fmt.Sprintf("http://svc/item/%s?seq=%d", it.name, i), ProtoMajor: 1, ProtoMinor: 1},
				HTTPResp:         &models.HTTPResp{StatusCode: 200, Body: body},
				ReqTimestampMock: base.Add(time.Duration(i) * time.Millisecond),
				ResTimestampMock: base.Add(time.Duration(i)*time.Millisecond + time.Microsecond),
			},
		}
		if err := ys.InsertMock(ctx, m, "set-mixed"); err != nil {
			t.Fatalf("InsertMock %s: %v", it.name, err)
		}
	}
	if err := ys.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	idx, err := ys.IndexTestSetMocks(ctx, "set-mixed", base.Add(-time.Second), base.Add(time.Hour), nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}
	if got := len(idx.Filtered) + len(idx.Unfiltered); got != len(items) {
		t.Fatalf("IndexTestSetMocks returned %d mocks (filtered=%d unfiltered=%d), want %d", got, len(idx.Filtered), len(idx.Unfiltered), len(items))
	}
	// Mix an in-memory empty-payload mock at the very front and end too.
	inMemFront := &models.Mock{
		Version: models.GetVersion(),
		Name:    "inmem-empty-front",
		Kind:    models.HTTP,
		Spec: models.MockSpec{
			Metadata:         map[string]string{"type": "mocks"},
			HTTPReq:          &models.HTTPReq{Method: "GET", URL: "http://svc/empty-front", ProtoMajor: 1, ProtoMinor: 1},
			HTTPResp:         &models.HTTPResp{StatusCode: 204, Body: ""},
			ReqTimestampMock: base.Add(-2 * time.Millisecond),
			ResTimestampMock: base.Add(-1 * time.Millisecond),
		},
	}
	inMemBack := &models.Mock{
		Version: models.GetVersion(),
		Name:    "inmem-empty-back",
		Kind:    models.HTTP,
		Spec: models.MockSpec{
			Metadata:         map[string]string{"type": "mocks"},
			HTTPReq:          &models.HTTPReq{Method: "GET", URL: "http://svc/empty-back", ProtoMajor: 1, ProtoMinor: 1},
			HTTPResp:         &models.HTTPResp{StatusCode: 204, Body: ""},
			ReqTimestampMock: base.Add(10 * time.Second),
			ResTimestampMock: base.Add(10*time.Second + time.Millisecond),
		},
	}
	filtered := append([]*models.Mock{inMemFront}, idx.Filtered...)
	unfiltered := append(append([]*models.Mock(nil), idx.Unfiltered...), inMemBack)
	all := append(append([]*models.Mock(nil), filtered...), unfiltered...)

	// Build expected reference mocks by resolving all payloads cleanly once.
	wantAll, _, err := models.WithPayloads(ctx, all)
	if err != nil {
		t.Fatalf("reference WithPayloads: %v", err)
	}

	// Track per-decode-window sizes on the real payloadSource.
	diskByName := make(map[string]int, len(all))
	for _, m := range all {
		diskByName[m.Name] = m.PayloadDiskBytes()
	}
	var (
		obsMu           sync.Mutex
		saw20MAlone     bool
		oversizedMulti  string
		multiWindowSeen int
	)
	if bmSrc, ok := idx.Payloads.(models.BatchPayloadMutatorSource); ok {
		bmSrc.SetBatchPayloadMutator(func(_ context.Context, ms []*models.Mock) error {
			diskB := 0
			has20M := false
			for _, m := range ms {
				sz := diskByName[m.Name]
				diskB += sz
				if sz >= 20<<20 {
					has20M = true
				}
			}
			obsMu.Lock()
			multiWindowSeen++
			if has20M && len(ms) == 1 {
				saw20MAlone = true
			}
			if diskB > 256<<10 && len(ms) > 1 && oversizedMulti == "" {
				oversizedMulti = fmt.Sprintf("decoded %d mocks totaling %d bytes in one window", len(ms), diskB)
			}
			obsMu.Unlock()
			return nil
		})
	}

	zr, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer zr.Close()

	type gotBatch struct {
		seq int
		raw []byte
	}
	var (
		srvMu      sync.Mutex
		gotBatches []gotBatch
		gotMocks   []*models.Mock
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/agent/health":
			w.Header().Set("Accept-Encoding", models.MockStreamEncodingZstd)
			w.Header().Set(models.StoreMocksProtocolHeader, models.StoreMocksProtocolBatchedV1)
			w.Header().Set(models.AgentInstanceHeader, "inst-mixed")
			w.WriteHeader(http.StatusOK)
		case "/agent/storemocks/begin":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-mixed")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBeginResp{IsSuccess: true, StagingID: "stage-mixed"})
		case "/agent/storemocks/batch":
			var body bytes.Buffer
			if _, rErr := body.ReadFrom(r.Body); rErr != nil {
				http.Error(w, rErr.Error(), http.StatusBadRequest)
				return
			}
			raw := body.Bytes()
			if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
				var decErr error
				raw, decErr = zr.DecodeAll(raw, nil)
				if decErr != nil {
					http.Error(w, decErr.Error(), http.StatusBadRequest)
					return
				}
			}
			rawCopy := append([]byte(nil), raw...)
			dec := gob.NewDecoder(bytes.NewReader(rawCopy))
			var hdr models.MockBatchHeader
			if hErr := dec.Decode(&hdr); hErr != nil {
				http.Error(w, hErr.Error(), http.StatusBadRequest)
				return
			}
			batchMocks := make([]*models.Mock, 0, hdr.Count)
			for i := 0; i < hdr.Count; i++ {
				var m models.Mock
				if mErr := dec.Decode(&m); mErr != nil {
					http.Error(w, mErr.Error(), http.StatusBadRequest)
					return
				}
				batchMocks = append(batchMocks, &m)
			}
			srvMu.Lock()
			gotBatches = append(gotBatches, gotBatch{seq: hdr.Seq, raw: rawCopy})
			gotMocks = append(gotMocks, batchMocks...)
			srvMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-mixed")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBatchResp{IsSuccess: true})
		case "/agent/storemocks/commit":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-mixed")
			_ = json.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := newClient(t, srv.URL+"/agent")
	if err := client.StoreMocks(ctx, filtered, unfiltered); err != nil {
		t.Fatalf("StoreMocks(mixed+20MB): %v", err)
	}

	if len(gotMocks) != len(wantAll) {
		t.Fatalf("received %d mocks, want %d", len(gotMocks), len(wantAll))
	}
	// Verify byte-for-byte identical gob framing per batch by re-encoding the
	// exact slice of wantAll corresponding to each batch's header count.
	pos := 0
	for bi, gb := range gotBatches {
		if gb.seq != bi {
			t.Fatalf("batch %d seq=%d, want %d", bi, gb.seq, bi)
		}
		var refBuf bytes.Buffer
		dec := gob.NewDecoder(bytes.NewReader(gb.raw))
		var hdr models.MockBatchHeader
		if err := dec.Decode(&hdr); err != nil {
			t.Fatalf("decode batch %d header: %v", bi, err)
		}
		enc := gob.NewEncoder(&refBuf)
		if err := enc.Encode(hdr); err != nil {
			t.Fatalf("ref encode batch %d header: %v", bi, err)
		}
		for k := 0; k < hdr.Count; k++ {
			if err := enc.Encode(wantAll[pos+k]); err != nil {
				t.Fatalf("ref encode batch %d mock %d: %v", bi, k, err)
			}
		}
		if !bytes.Equal(gb.raw, refBuf.Bytes()) {
			t.Fatalf("batch %d gob bytes differ from reference (got %dB, want %dB)", bi, len(gb.raw), refBuf.Len())
		}
		pos += hdr.Count
	}
	if pos != len(wantAll) {
		t.Fatalf("sum of batch counts = %d, want %d", pos, len(wantAll))
	}
	for i := range wantAll {
		if gotMocks[i].Name != wantAll[i].Name || gotMocks[i].Kind != wantAll[i].Kind ||
			!reflect.DeepEqual(gotMocks[i].Spec.HTTPReq, wantAll[i].Spec.HTTPReq) ||
			!reflect.DeepEqual(gotMocks[i].Spec.HTTPResp, wantAll[i].Spec.HTTPResp) ||
			!reflect.DeepEqual(gotMocks[i].Noise, wantAll[i].Noise) {
			t.Fatalf("mock %d (%s) content mismatch", i, wantAll[i].Name)
		}
	}

	obsMu.Lock()
	if !saw20MAlone {
		obsMu.Unlock()
		t.Fatalf("expected 20 MiB recording to be decoded alone in a 1-mock window")
	}
	if oversizedMulti != "" {
		obsMu.Unlock()
		t.Fatalf("byte-bounded decode violated: %s", oversizedMulti)
	}
	t.Logf("MIXED_20MB_BYTE_IDENTICAL ok: mocks=%d httpBatches=%d decodeWindows=%d", len(gotMocks), len(gotBatches), multiWindowSeen)
	obsMu.Unlock()
}

// TestStoreMocksStream_Legacy_ByteBoundedDecode verifies that the legacy
// single-stream /storemocks fallback also decodes on-disk payloads in
// byte-bounded windows (<= 256 KiB) while preserving exact mock order and
// content.
func TestStoreMocksStream_Legacy_ByteBoundedDecode(t *testing.T) {
	t.Setenv("KEPLOY_MOCK_FORMAT", "")
	ctx := context.Background()

	dir := t.TempDir()
	const count = 180
	writeRealisticMongoMocksYAML(t, dir, "set-legacy", count, 2000)

	ys := mockdb.NewWithFormat(zap.NewNop(), dir, "mocks", yaml.FormatYAML)
	idx, err := ys.IndexTestSetMocks(ctx, "set-legacy", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}
	all := append(append([]*models.Mock(nil), idx.Filtered...), idx.Unfiltered...)
	if len(all) != count {
		t.Fatalf("indexed %d mocks, want %d", len(all), count)
	}

	diskByName := make(map[string]int, len(all))
	for _, m := range all {
		diskByName[m.Name] = m.PayloadDiskBytes()
	}
	var (
		obsMu    sync.Mutex
		maxDiskB int
		windows  int
	)
	if bmSrc, ok := idx.Payloads.(models.BatchPayloadMutatorSource); ok {
		bmSrc.SetBatchPayloadMutator(func(_ context.Context, ms []*models.Mock) error {
			diskB := 0
			for _, m := range ms {
				diskB += diskByName[m.Name]
			}
			obsMu.Lock()
			windows++
			if diskB > maxDiskB {
				maxDiskB = diskB
			}
			obsMu.Unlock()
			return nil
		})
	}

	var (
		srvMu    sync.Mutex
		gotNames []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/agent/health":
			// Advertise no batched-v1 protocol so StoreMocks takes storeMocksStream.
			w.WriteHeader(http.StatusOK)
		case "/agent/storemocks":
			dec := gob.NewDecoder(r.Body)
			var hdr models.MockStreamHeader
			if err := dec.Decode(&hdr); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			total := hdr.FilteredCount + hdr.UnfilteredCount
			names := make([]string, 0, total)
			for i := 0; i < total; i++ {
				var m models.Mock
				if err := dec.Decode(&m); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				names = append(names, m.Name)
			}
			srvMu.Lock()
			gotNames = names
			srvMu.Unlock()
			w.Header().Set("Content-Type", "application/x-gob")
			_ = gob.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := newClient(t, srv.URL+"/agent")
	if err := client.StoreMocks(ctx, idx.Filtered, idx.Unfiltered); err != nil {
		t.Fatalf("StoreMocks(legacy stream): %v", err)
	}
	if len(gotNames) != count {
		t.Fatalf("legacy stream received %d mocks, want %d", len(gotNames), count)
	}
	for i := range all {
		if gotNames[i] != all[i].Name {
			t.Fatalf("legacy stream mock %d = %q, want %q", i, gotNames[i], all[i].Name)
		}
	}
	obsMu.Lock()
	defer obsMu.Unlock()
	if windows < 2 {
		t.Fatalf("expected >= 2 byte-bounded decode windows on legacy stream, got %d", windows)
	}
	if maxDiskB > 256<<10 {
		t.Fatalf("legacy stream max decode window = %d bytes, want <= %d", maxDiskB, 256<<10)
	}
}
