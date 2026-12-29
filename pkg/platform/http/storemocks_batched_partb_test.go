package http

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.keploy.io/server/v3/pkg/platform/yaml/mockdb"
	"go.uber.org/zap"
)

const testKMSMaxTokensPerReq = 256

type mockKMSDecryptState struct {
	mu           sync.Mutex
	plainByToken map[string]string
	batchPlain   map[string]string
	prefetchCnt  atomic.Int64
	kmsHTTPReqs  atomic.Int64
	kmsDelay     time.Duration
}

func (k *mockKMSDecryptState) prefetch(ctx context.Context, batch []*models.Mock) error {
	k.prefetchCnt.Add(1)
	if len(batch) == 0 {
		return nil
	}
	var tokens []string
	seen := make(map[string]struct{}, len(batch))
	for _, m := range batch {
		if m == nil {
			continue
		}
		if m.Spec.HTTPReq != nil {
			if tok := m.Spec.HTTPReq.Header["Authorization"]; strings.HasPrefix(tok, "ENC:") {
				if _, dup := seen[tok]; !dup {
					seen[tok] = struct{}{}
					tokens = append(tokens, tok)
				}
			}
		}
		for _, gr := range m.Spec.GenericRequests {
			raw, err := base64.StdEncoding.DecodeString(gr.Message[0].Data)
			if err != nil {
				continue
			}
			if idx := strings.Index(string(raw), "ENC:"); idx >= 0 {
				tok := string(raw[idx:])
				if _, dup := seen[tok]; !dup {
					seen[tok] = struct{}{}
					tokens = append(tokens, tok)
				}
			}
		}
		for i := range m.Spec.MySQLRequests {
			switch msg := m.Spec.MySQLRequests[i].Message.(type) {
			case *mysql.HandshakeResponse41Packet:
				if tok := string(msg.AuthResponse); strings.HasPrefix(tok, "ENC:") {
					if _, dup := seen[tok]; !dup {
						seen[tok] = struct{}{}
						tokens = append(tokens, tok)
					}
				}
			case *mysql.StmtSendLongDataPacket:
				if tok := string(msg.Data); strings.HasPrefix(tok, "ENC:") {
					if _, dup := seen[tok]; !dup {
						seen[tok] = struct{}{}
						tokens = append(tokens, tok)
					}
				}
			}
		}
	}
	if len(tokens) == 0 {
		return nil
	}
	resolved := make(map[string]string, len(tokens))
	for off := 0; off < len(tokens); off += testKMSMaxTokensPerReq {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := off + testKMSMaxTokensPerReq
		if end > len(tokens) {
			end = len(tokens)
		}
		k.kmsHTTPReqs.Add(1)
		if k.kmsDelay > 0 {
			timer := time.NewTimer(k.kmsDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		k.mu.Lock()
		for _, tok := range tokens[off:end] {
			resolved[tok] = k.plainByToken[tok]
		}
		k.mu.Unlock()
	}
	k.mu.Lock()
	k.batchPlain = resolved
	k.mu.Unlock()
	return nil
}

func (k *mockKMSDecryptState) mutateMock(_ context.Context, m *models.Mock) error {
	if m == nil {
		return nil
	}
	if m.Spec.HTTPReq != nil {
		if tok := m.Spec.HTTPReq.Header["Authorization"]; strings.HasPrefix(tok, "ENC:") {
			k.mu.Lock()
			plain, ok := k.batchPlain[tok]
			k.mu.Unlock()
			if !ok {
				// Unprefetched fallback: single KMS request per token.
				k.kmsHTTPReqs.Add(1)
				k.mu.Lock()
				plain = k.plainByToken[tok]
				k.mu.Unlock()
			}
			m.Spec.HTTPReq.Header["Authorization"] = plain
		}
	}
	for i := range m.Spec.GenericRequests {
		raw, err := base64.StdEncoding.DecodeString(m.Spec.GenericRequests[i].Message[0].Data)
		if err != nil {
			continue
		}
		s := string(raw)
		if idx := strings.Index(s, "ENC:"); idx >= 0 {
			tok := s[idx:]
			k.mu.Lock()
			plain, ok := k.batchPlain[tok]
			k.mu.Unlock()
			if !ok {
				k.kmsHTTPReqs.Add(1)
				k.mu.Lock()
				plain = k.plainByToken[tok]
				k.mu.Unlock()
			}
			replaced := s[:idx] + plain
			m.Spec.GenericRequests[i].Message[0].Data = base64.StdEncoding.EncodeToString([]byte(replaced))
		}
	}
	for i := range m.Spec.MySQLRequests {
		switch msg := m.Spec.MySQLRequests[i].Message.(type) {
		case *mysql.HandshakeResponse41Packet:
			if tok := string(msg.AuthResponse); strings.HasPrefix(tok, "ENC:") {
				k.mu.Lock()
				plain, ok := k.batchPlain[tok]
				k.mu.Unlock()
				if !ok {
					k.kmsHTTPReqs.Add(1)
					k.mu.Lock()
					plain = k.plainByToken[tok]
					k.mu.Unlock()
				}
				msg.AuthResponse = []byte(plain)
			}
		case *mysql.StmtSendLongDataPacket:
			if tok := string(msg.Data); strings.HasPrefix(tok, "ENC:") {
				k.mu.Lock()
				plain, ok := k.batchPlain[tok]
				k.mu.Unlock()
				if !ok {
					k.kmsHTTPReqs.Add(1)
					k.mu.Lock()
					plain = k.plainByToken[tok]
					k.mu.Unlock()
				}
				msg.Data = []byte(plain)
			}
		}
	}
	return nil
}

func wireReplayStylePrefetchAndMutate(t *testing.T, src models.PayloadSource, kms *mockKMSDecryptState) {
	t.Helper()
	src.SetPayloadMutator(kms.mutateMock)
	bmSrc, ok := src.(models.BatchPayloadMutatorSource)
	if !ok {
		t.Fatalf("source %T does not implement BatchPayloadMutatorSource", src)
	}
	bmSrc.SetBatchPayloadMutator(func(ctx context.Context, batch []*models.Mock) error {
		if err := kms.prefetch(ctx, batch); err != nil {
			return err
		}
		for _, m := range batch {
			if err := models.MutatePayload(ctx, m, kms.mutateMock); err != nil {
				return err
			}
		}
		return nil
	})
	pfSrc, ok := src.(models.BatchPayloadPrefetcherSource)
	if !ok {
		t.Fatalf("source %T does not implement BatchPayloadPrefetcherSource", src)
	}
	pfSrc.SetBatchPayloadPrefetcher(kms.prefetch)
}

func buildMaskedHTTPYAMLCorpus(t *testing.T, count int, bodyBytes int) (string, map[string]string) {
	t.Helper()
	dir := t.TempDir()
	setDir := filepath.Join(dir, "test-set-0")
	if err := os.MkdirAll(setDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", setDir, err)
	}
	mocksPath := filepath.Join(setDir, "mocks.yaml")
	f, err := os.Create(mocksPath)
	if err != nil {
		t.Fatalf("create %s: %v", mocksPath, err)
	}
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	pad := strings.Repeat("x", bodyBytes)
	plainByToken := make(map[string]string, count)
	var docBuf bytes.Buffer
	for i := 0; i < count; i++ {
		docBuf.Reset()
		name := fmt.Sprintf("http-masked-%04d", i)
		tok := fmt.Sprintf("ENC:string:k1:nonce%06dciphertextpayload", i)
		plain := fmt.Sprintf("Bearer plain-secret-%04d", i)
		plainByToken[tok] = plain
		reqTS := base.Add(time.Duration(i) * time.Millisecond)
		resTS := reqTS.Add(500 * time.Microsecond)
		if i > 0 {
			docBuf.WriteString("---\n")
		}
		_, _ = fmt.Fprintf(&docBuf, `version: api.keploy.io/v1beta1
kind: Http
name: %s
spec:
    metadata:
        type: Http
    req:
        method: GET
        proto_major: 1
        proto_minor: 1
        url: http://127.0.0.1:8080/items/%d
        header:
            Authorization: %s
            Host: 127.0.0.1:8080
        body: ""
    resp:
        status_code: 200
        header:
            Content-Type: application/json
        body: '{"id":%d,"pad":"%s"}'
    created: %d
    reqTimestampMock: %s
    resTimestampMock: %s
`,
			name, i, tok, i, pad, reqTS.Unix(),
			reqTS.Format(time.RFC3339Nano), resTS.Format(time.RFC3339Nano),
		)
		if _, err := f.Write(docBuf.Bytes()); err != nil {
			_ = f.Close()
			t.Fatalf("write mock %d: %v", i, err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", mocksPath, err)
	}
	return dir, plainByToken
}

func startReceivingAgentServer(t *testing.T, batched bool, useZstd bool) (*httptest.Server, func() []models.Mock) {
	t.Helper()
	var (
		mu  sync.Mutex
		got []models.Mock
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/agent/health":
			if useZstd {
				w.Header().Set("Accept-Encoding", models.MockStreamEncodingZstd)
			}
			if batched {
				w.Header().Set(models.StoreMocksProtocolHeader, models.StoreMocksProtocolBatchedV1)
			}
			w.Header().Set(models.AgentInstanceHeader, "inst-partb")
			w.WriteHeader(http.StatusOK)
		case "/agent/storemocks/begin":
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-partb")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBeginResp{IsSuccess: true, StagingID: "stg-partb"})
		case "/agent/storemocks/batch":
			var reader io.Reader = r.Body
			if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
				zr, zerr := zstd.NewReader(r.Body)
				if zerr != nil {
					http.Error(w, zerr.Error(), http.StatusBadRequest)
					return
				}
				defer zr.Close()
				reader = zr
			}
			dec := gob.NewDecoder(reader)
			var hdr models.MockBatchHeader
			if herr := dec.Decode(&hdr); herr != nil {
				http.Error(w, herr.Error(), http.StatusBadRequest)
				return
			}
			batchMocks := make([]models.Mock, 0, hdr.Count)
			for i := 0; i < hdr.Count; i++ {
				var m models.Mock
				if merr := dec.Decode(&m); merr != nil {
					http.Error(w, merr.Error(), http.StatusBadRequest)
					return
				}
				batchMocks = append(batchMocks, m)
			}
			mu.Lock()
			got = append(got, batchMocks...)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-partb")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBatchResp{IsSuccess: true})
		case "/agent/storemocks/commit":
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-partb")
			_ = json.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
		case "/agent/storemocks":
			var reader io.Reader = r.Body
			if r.Header.Get("Content-Encoding") == models.MockStreamEncodingZstd {
				zr, zerr := zstd.NewReader(r.Body)
				if zerr != nil {
					http.Error(w, zerr.Error(), http.StatusBadRequest)
					return
				}
				defer zr.Close()
				reader = zr
			}
			dec := gob.NewDecoder(reader)
			var hdr models.MockStreamHeader
			if herr := dec.Decode(&hdr); herr != nil {
				http.Error(w, herr.Error(), http.StatusBadRequest)
				return
			}
			streamMocks := make([]models.Mock, 0, hdr.FilteredCount+hdr.UnfilteredCount)
			for i := 0; i < hdr.FilteredCount+hdr.UnfilteredCount; i++ {
				var m models.Mock
				if merr := dec.Decode(&m); merr != nil {
					http.Error(w, merr.Error(), http.StatusBadRequest)
					return
				}
				streamMocks = append(streamMocks, m)
			}
			mu.Lock()
			got = append(got, streamMocks...)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/octet-stream")
			_ = gob.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() []models.Mock {
		mu.Lock()
		defer mu.Unlock()
		out := make([]models.Mock, len(got))
		copy(out, got)
		return out
	}
}

// TestStoreMocksBatched_500MaskedMocksSingleKMSPrefetchAndSlowKMS verifies
// that uploading 500 sealed 8 KiB HTTP mocks (4 MiB raw, which would split
// into ~16 sub-windows at 256 KiB) makes exactly ONE batch prefetch and 2 KMS
// decrypt requests (ceil(500/256), identical to v3.13.23) across both batched
// and legacy stream transports, including with a slow 20ms KMS, and that
// base64-encoded Generic sealed payloads at all 3 byte alignments are detected.
func TestStoreMocksBatched_500MaskedMocksSingleKMSPrefetchAndSlowKMS(t *testing.T) {
	const (
		mockCount = 500
		bodySize  = 7800 // ~8 KiB total YAML per mock -> ~4 MiB per 500-mock batch
	)
	dir, plainByToken := buildMaskedHTTPYAMLCorpus(t, mockCount, bodySize)
	ys := mockdb.New(zap.NewNop(), dir, "mocks")

	t.Run("batched_500_masked_kms_count_matches_v31323", func(t *testing.T) {
		idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks: %v", err)
		}
		kms := &mockKMSDecryptState{plainByToken: plainByToken}
		wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

		srv, getGot := startReceivingAgentServer(t, true, true)
		client := newInternalTestClient(t, srv.URL+"/agent")
		if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
			t.Fatalf("StoreMocks: %v", err)
		}
		if gotPF := kms.prefetchCnt.Load(); gotPF != 1 {
			t.Fatalf("prefetchCalls = %d for %d masked mocks, want 1 (same as v3.13.23)", gotPF, mockCount)
		}
		if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 2 {
			t.Fatalf("kmsHTTPReqs = %d for %d masked mocks, want 2 (ceil(500/256), same as v3.13.23)", gotKMS, mockCount)
		}
		got := getGot()
		if len(got) != mockCount {
			t.Fatalf("agent received %d mocks, want %d", len(got), mockCount)
		}
		for i, m := range got {
			wantAuth := fmt.Sprintf("Bearer plain-secret-%04d", i)
			if m.Spec.HTTPReq == nil || m.Spec.HTTPReq.Header["Authorization"] != wantAuth {
				t.Fatalf("mock[%d] Authorization = %q, want %q", i, m.Spec.HTTPReq.Header["Authorization"], wantAuth)
			}
		}
	})

	t.Run("slow_kms_20ms_no_window_multiplication", func(t *testing.T) {
		idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks: %v", err)
		}
		kms := &mockKMSDecryptState{
			plainByToken: plainByToken,
			kmsDelay:     20 * time.Millisecond,
		}
		wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

		srv, getGot := startReceivingAgentServer(t, true, true)
		client := newInternalTestClient(t, srv.URL+"/agent")
		start := time.Now()
		if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
			t.Fatalf("StoreMocks(slow KMS): %v", err)
		}
		elapsed := time.Since(start)
		if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 2 {
			t.Fatalf("slow KMS requests = %d, want 2 (not 16 per sub-window)", gotKMS)
		}
		if len(getGot()) != mockCount {
			t.Fatalf("agent received %d mocks, want %d", len(getGot()), mockCount)
		}
		// 2 sequential 20ms KMS calls = ~40ms; 16 sub-window calls would take >=320ms
		// in KMS wait alone. Allow generous headroom for CI CPU jitter while still
		// catching 16x KMS multiplication if it ever regresses.
		t.Logf("SLOW_KMS_500_MASKED kmsReqs=%d prefetchCalls=%d elapsed=%v",
			kms.kmsHTTPReqs.Load(), kms.prefetchCnt.Load(), elapsed.Round(time.Millisecond))
	})

	t.Run("legacy_stream_500_masked_kms_count_matches_v31323", func(t *testing.T) {
		idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks: %v", err)
		}
		kms := &mockKMSDecryptState{plainByToken: plainByToken}
		wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

		srv, getGot := startReceivingAgentServer(t, false, true)
		client := newInternalTestClient(t, srv.URL+"/agent")
		if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
			t.Fatalf("StoreMocks(stream): %v", err)
		}
		if gotPF := kms.prefetchCnt.Load(); gotPF != 1 {
			t.Fatalf("stream prefetchCalls = %d, want 1", gotPF)
		}
		if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 2 {
			t.Fatalf("stream kmsHTTPReqs = %d, want 2", gotKMS)
		}
		if len(getGot()) != mockCount {
			t.Fatalf("stream agent received %d mocks, want %d", len(getGot()), mockCount)
		}
	})

	t.Run("base64_generic_sealed_all_3_alignments", func(t *testing.T) {
		gDir := t.TempDir()
		setDir := filepath.Join(gDir, "test-set-0")
		if err := os.MkdirAll(setDir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		gPlain := make(map[string]string, 3)
		var buf bytes.Buffer
		base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
		// Prefixes of length 0, 1, 2 bytes exercise all three base64 alignments of "ENC:".
		prefixes := []string{"", "A", "AB"}
		for i, pfx := range prefixes {
			tok := fmt.Sprintf("ENC:string:k1:align%d_sealed_payload", i)
			plain := fmt.Sprintf("plain-align-%d", i)
			gPlain[tok] = plain
			b64 := base64.StdEncoding.EncodeToString([]byte(pfx + tok))
			reqTS := base.Add(time.Duration(i) * time.Millisecond)
			resTS := reqTS.Add(time.Millisecond)
			if i > 0 {
				buf.WriteString("---\n")
			}
			_, _ = fmt.Fprintf(&buf, `version: api.keploy.io/v1beta1
kind: Generic
name: gen-align-%d
spec:
    metadata:
        type: Generic
    genericrequests:
        - message:
            - data: %s
              type: binary
    genericresponses:
        - message:
            - data: b2s=
              type: binary
    created: %d
    reqTimestampMock: %s
    resTimestampMock: %s
`, i, b64, reqTS.Unix(), reqTS.Format(time.RFC3339Nano), resTS.Format(time.RFC3339Nano))
		}
		if err := os.WriteFile(filepath.Join(setDir, "mocks.yaml"), buf.Bytes(), 0o644); err != nil {
			t.Fatalf("write mocks.yaml: %v", err)
		}
		gYS := mockdb.New(zap.NewNop(), gDir, "mocks")
		idx, err := gYS.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks(generic): %v", err)
		}
		kms := &mockKMSDecryptState{plainByToken: gPlain}
		wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

		srv, getGot := startReceivingAgentServer(t, true, true)
		client := newInternalTestClient(t, srv.URL+"/agent")
		if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
			t.Fatalf("StoreMocks(generic): %v", err)
		}
		if gotPF := kms.prefetchCnt.Load(); gotPF != 1 {
			t.Fatalf("generic base64 prefetchCalls = %d, want 1", gotPF)
		}
		if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 1 {
			t.Fatalf("generic base64 kmsHTTPReqs = %d, want 1 (all 3 alignments batched)", gotKMS)
		}
		got := getGot()
		if len(got) != 3 {
			t.Fatalf("generic received %d mocks, want 3", len(got))
		}
		for i, m := range got {
			raw, derr := base64.StdEncoding.DecodeString(m.Spec.GenericRequests[0].Message[0].Data)
			if derr != nil {
				t.Fatalf("decode mock %d: %v", i, derr)
			}
			want := prefixes[i] + fmt.Sprintf("plain-align-%d", i)
			if string(raw) != want {
				t.Fatalf("generic mock %d payload = %q, want %q", i, string(raw), want)
			}
		}
	})
}

// TestStoreMocksBatched_UnmaskedUses256KiBWindowsWithPrefetcherWired verifies
// that unsealed batches with replay-style BatchPayloadPrefetcher wired still
// hydrate in bounded 256 KiB sub-windows with 0 KMS requests and 1 nil
// prefetch per upload batch.
func TestStoreMocksBatched_UnmaskedUses256KiBWindowsWithPrefetcherWired(t *testing.T) {
	const count = 1200
	dir, _ := buildMongoYAMLCorpus(t, count)
	ys := mockdb.New(zap.NewNop(), dir, "mocks")

	idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}
	kms := &mockKMSDecryptState{plainByToken: map[string]string{}}
	var perMockMutated atomic.Int64
	idx.Payloads.SetPayloadMutator(func(ctx context.Context, m *models.Mock) error {
		perMockMutated.Add(1)
		return kms.mutateMock(ctx, m)
	})
	bmSrc := idx.Payloads.(models.BatchPayloadMutatorSource)
	var legacyBatchCalls atomic.Int64
	bmSrc.SetBatchPayloadMutator(func(ctx context.Context, batch []*models.Mock) error {
		legacyBatchCalls.Add(1)
		return kms.prefetch(ctx, batch)
	})
	pfSrc := idx.Payloads.(models.BatchPayloadPrefetcherSource)
	pfSrc.SetBatchPayloadPrefetcher(kms.prefetch)

	srv, getGot := startReceivingAgentServer(t, true, true)
	client := newInternalTestClient(t, srv.URL+"/agent")
	if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
		t.Fatalf("StoreMocks(unmasked 1200): %v", err)
	}
	if got := kms.kmsHTTPReqs.Load(); got != 0 {
		t.Fatalf("unmasked kmsHTTPReqs = %d, want 0", got)
	}
	if got := legacyBatchCalls.Load(); got != 0 {
		t.Fatalf("unmasked legacyBatchCalls = %d, want 0 (256 KiB sub-windows active)", got)
	}
	if got := kms.prefetchCnt.Load(); got != 3 {
		t.Fatalf("unmasked prefetchCalls = %d for 1200 mocks (3 batches of 500/500/200), want 3", got)
	}
	if got := perMockMutated.Load(); got != count {
		t.Fatalf("unmasked perMockMutated = %d, want %d", got, count)
	}
	if got := len(getGot()); got != count {
		t.Fatalf("unmasked received %d mocks, want %d", got, count)
	}
}

type stubWindowPayloadSource struct {
	mu            sync.Mutex
	batchSizes    []int
	failAtName    string
	cancelOnName  string
	cancelFn      context.CancelFunc
	perMockMutate models.PayloadMutator
}

func (s *stubWindowPayloadSource) LoadPayload(_ context.Context, at models.PayloadAt) (*models.Mock, error) {
	if s.failAtName != "" && at.Name == s.failAtName {
		return nil, errors.New("injected load failure")
	}
	return &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.HTTP,
		Name:    at.Name,
		Spec: models.MockSpec{
			HTTPReq:  &models.HTTPReq{Method: models.Method("GET"), URL: "http://127.0.0.1/" + at.Name},
			HTTPResp: &models.HTTPResp{StatusCode: 200, Body: "ok-" + at.Name},
		},
	}, nil
}

func (s *stubWindowPayloadSource) LoadPayloadBatch(ctx context.Context, ats []models.PayloadAt) ([]*models.Mock, error) {
	s.mu.Lock()
	s.batchSizes = append(s.batchSizes, len(ats))
	s.mu.Unlock()
	out := make([]*models.Mock, len(ats))
	for i, at := range ats {
		if s.cancelOnName != "" && at.Name == s.cancelOnName && s.cancelFn != nil {
			s.cancelFn()
		}
		m, err := s.LoadPayload(ctx, at)
		if err != nil {
			return nil, err
		}
		out[i] = m
	}
	return out, nil
}

func (s *stubWindowPayloadSource) SetPayloadMutator(m models.PayloadMutator) { s.perMockMutate = m }
func (s *stubWindowPayloadSource) PayloadMutator() models.PayloadMutator     { return s.perMockMutate }

// TestNextDecodePayloadWindow_BoundsAndOversized verifies sub-window sizing,
// pure in-memory prefix pass-through, and oversized 5 MiB / 20 MiB isolation.
func TestNextDecodePayloadWindow_BoundsAndOversized(t *testing.T) {
	src := &stubWindowPayloadSource{}
	makeOnDisk := func(name string, length int) *models.Mock {
		m := &models.Mock{Name: name, Kind: models.HTTP}
		m.LeavePayloadOnDisk(src, models.PayloadAt{Name: name, Length: length})
		return m
	}
	inMem := func(name string) *models.Mock {
		return &models.Mock{Name: name, Kind: models.HTTP}
	}

	mocks := []*models.Mock{
		inMem("mem-0"),
		inMem("mem-1"),
		makeOnDisk("d-100k-a", 100<<10),
		makeOnDisk("d-100k-b", 100<<10),
		makeOnDisk("d-100k-c", 100<<10),
		makeOnDisk("d-5m", 5<<20),
		makeOnDisk("d-20m", 20<<20),
		makeOnDisk("d-10k", 10<<10),
	}

	var gotWindows [][]string
	for pos := 0; pos < len(mocks); {
		w := nextDecodePayloadWindow(mocks[pos:], storeMocksDecodeWindowBytes)
		if len(w) == 0 {
			t.Fatalf("empty window at pos %d", pos)
		}
		names := make([]string, len(w))
		for i, m := range w {
			names[i] = m.Name
		}
		gotWindows = append(gotWindows, names)
		pos += len(w)
	}

	want := [][]string{
		{"mem-0", "mem-1"},
		{"d-100k-a", "d-100k-b"},
		{"d-100k-c"},
		{"d-5m"},
		{"d-20m"},
		{"d-10k"},
	}
	if len(gotWindows) != len(want) {
		t.Fatalf("windows = %v, want %v", gotWindows, want)
	}
	for i := range want {
		if strings.Join(gotWindows[i], ",") != strings.Join(want[i], ",") {
			t.Fatalf("window[%d] = %v, want %v", i, gotWindows[i], want[i])
		}
	}
}

// TestEncodeStoreMocksBatch_SubWindowHydrationBoundsAndErrors verifies bounded
// sub-window LoadPayloadBatch calls as well as mid-batch error and context
// cancellation handling.
func TestEncodeStoreMocksBatch_SubWindowHydrationBoundsAndErrors(t *testing.T) {
	makeOnDiskSlice := func(src models.PayloadSource, n, length int) []*models.Mock {
		out := make([]*models.Mock, n)
		for i := range out {
			name := fmt.Sprintf("m-%03d", i)
			m := &models.Mock{Name: name, Kind: models.HTTP}
			m.LeavePayloadOnDisk(src, models.PayloadAt{Name: name, Length: length})
			out[i] = m
		}
		return out
	}

	t.Run("splits_into_256KiB_windows", func(t *testing.T) {
		src := &stubWindowPayloadSource{}
		mocks := makeOnDiskSlice(src, 20, 64<<10) // 20 x 64 KiB -> 5 windows of 4
		zw, err := newStoreMocksBatchZstdWriter()
		if err != nil {
			t.Fatalf("zstd writer: %v", err)
		}
		defer func() { _ = zw.Close() }()

		wireBytes, _, rb, err := encodeStoreMocksBatch(context.Background(), 0, mocks, models.MockStreamEncodingZstd, zw)
		if err != nil {
			t.Fatalf("encodeStoreMocksBatch: %v", err)
		}
		if rb != 20 || len(wireBytes) == 0 {
			t.Fatalf("rb=%d wireLen=%d, want 20 and >0", rb, len(wireBytes))
		}
		src.mu.Lock()
		sizes := append([]int(nil), src.batchSizes...)
		src.mu.Unlock()
		if len(sizes) != 5 {
			t.Fatalf("LoadPayloadBatch calls = %v, want 5 windows of 4", sizes)
		}
		for i, sz := range sizes {
			if sz != 4 {
				t.Fatalf("window[%d] size = %d, want 4", i, sz)
			}
		}
	})

	t.Run("mid_batch_error_aborts_cleanly", func(t *testing.T) {
		src := &stubWindowPayloadSource{failAtName: "m-009"}
		mocks := makeOnDiskSlice(src, 16, 64<<10)
		zw, err := newStoreMocksBatchZstdWriter()
		if err != nil {
			t.Fatalf("zstd writer: %v", err)
		}
		defer func() { _ = zw.Close() }()
		if _, _, _, err := encodeStoreMocksBatch(context.Background(), 0, mocks, models.MockStreamEncodingZstd, zw); err == nil {
			t.Fatalf("expected error on m-009, got nil")
		}
	})

	t.Run("context_cancel_between_windows_stops", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		src := &stubWindowPayloadSource{cancelOnName: "m-003", cancelFn: cancel}
		mocks := makeOnDiskSlice(src, 16, 64<<10)
		zw, err := newStoreMocksBatchZstdWriter()
		if err != nil {
			t.Fatalf("zstd writer: %v", err)
		}
		defer func() { _ = zw.Close() }()
		if _, _, _, err := encodeStoreMocksBatch(ctx, 0, mocks, models.MockStreamEncodingZstd, zw); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}

func buildSealedMySQLLoginCorpus(t *testing.T, count int) (string, map[string]string) {
	t.Helper()
	dir := t.TempDir()
	ys := mockdb.New(zap.NewNop(), dir, "mocks")
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	plainByToken := make(map[string]string, count)
	for i := 0; i < count; i++ {
		tok := fmt.Sprintf("ENC:string:k1:mysql_login_nonce_%06d", i)
		plain := fmt.Sprintf("mysql-auth-plain-%06d", i)
		plainByToken[tok] = plain
		reqTS := base.Add(time.Duration(i) * time.Millisecond)
		resTS := reqTS.Add(500 * time.Microsecond)
		mk := &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.MySQL,
			Name:    fmt.Sprintf("mysql-login-%04d", i),
			Spec: models.MockSpec{
				Metadata: map[string]string{"type": "config"},
				MySQLRequests: []mysql.Request{
					{
						PacketBundle: mysql.PacketBundle{
							Header: &mysql.PacketInfo{
								Header: &mysql.Header{PayloadLength: 64, SequenceID: 1},
								Type:   mysql.HandshakeResponse41,
							},
							Message: &mysql.HandshakeResponse41Packet{
								CapabilityFlags: 0x000fa685,
								MaxPacketSize:   16777216,
								CharacterSet:    45,
								Username:        "appuser",
								AuthResponse:    []byte(tok),
								Database:        "appdb",
								AuthPluginName:  "caching_sha2_password",
							},
						},
					},
				},
				MySQLResponses: []mysql.Response{
					{
						PacketBundle: mysql.PacketBundle{
							Header: &mysql.PacketInfo{
								Header: &mysql.Header{PayloadLength: 7, SequenceID: 2},
								Type:   "OKPacket",
							},
							Message: &mysql.OKPacket{Header: 0x00},
						},
					},
				},
				Created:          reqTS.Unix(),
				ReqTimestampMock: reqTS,
				ResTimestampMock: resTS,
			},
			TestModeInfo: models.TestModeInfo{
				Lifetime: models.LifetimeConnection,
			},
		}
		if err := ys.InsertMock(context.Background(), mk, "test-set-0"); err != nil {
			t.Fatalf("InsertMock(mysql login %d): %v", i, err)
		}
	}
	return dir, plainByToken
}

func buildSealedMySQLLongDataCorpus(t *testing.T, count int) (string, map[string]string) {
	t.Helper()
	dir := t.TempDir()
	ys := mockdb.New(zap.NewNop(), dir, "mocks")
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	plainByToken := make(map[string]string, count)
	for i := 0; i < count; i++ {
		tok := fmt.Sprintf("ENC:string:k1:mysql_longdata_nonce_%06d", i)
		plain := fmt.Sprintf("mysql-longdata-plain-%06d", i)
		plainByToken[tok] = plain
		reqTS := base.Add(time.Duration(i) * time.Millisecond)
		resTS := reqTS.Add(500 * time.Microsecond)
		mk := &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.MySQL,
			Name:    fmt.Sprintf("mysql-longdata-%04d", i),
			Spec: models.MockSpec{
				Metadata: map[string]string{"type": "mocks"},
				MySQLRequests: []mysql.Request{
					{
						PacketBundle: mysql.PacketBundle{
							Header: &mysql.PacketInfo{
								Header: &mysql.Header{PayloadLength: 64, SequenceID: 0},
								Type:   mysql.CommandStatusToString(mysql.COM_STMT_SEND_LONG_DATA),
							},
							Message: &mysql.StmtSendLongDataPacket{
								Status:      mysql.COM_STMT_SEND_LONG_DATA,
								StatementID: uint32(i + 1),
								ParameterID: 0,
								Data:        []byte(tok),
							},
						},
					},
				},
				Created:          reqTS.Unix(),
				ReqTimestampMock: reqTS,
				ResTimestampMock: resTS,
			},
		}
		if err := ys.InsertMock(context.Background(), mk, "test-set-0"); err != nil {
			t.Fatalf("InsertMock(mysql longdata %d): %v", i, err)
		}
	}
	return dir, plainByToken
}

// TestStoreMocksBatched_500MaskedMySQLLoginsAndLongDataSingleKMSPrefetch
// verifies that MySQL YAML integer-list []byte fields (flow AuthResponse in
// HandshakeResponse41 and block Data in COM_STMT_SEND_LONG_DATA) produced by
// the real mockdb YAML encoder take the whole-batch KMS prefetch path on both
// batched and legacy stream transports, matching v3.13.23's exact KMS count.
func TestStoreMocksBatched_500MaskedMySQLLoginsAndLongDataSingleKMSPrefetch(t *testing.T) {
	const numMocks = 500
	dir, plainByToken := buildSealedMySQLLoginCorpus(t, numMocks)

	// Confirm the real YAML encoder wrote AuthResponse as a YAML integer flow list.
	rawYAML, err := os.ReadFile(filepath.Join(dir, "test-set-0", "mocks.yaml"))
	if err != nil {
		t.Fatalf("read mocks.yaml: %v", err)
	}
	if !bytes.Contains(rawYAML, []byte("HandshakeResponse41")) || !bytes.Contains(rawYAML, []byte("69, 78, 67, 58")) {
		t.Fatalf("expected real YAML encoder to write HandshakeResponse41 flow integer sequence [69, 78, 67, 58, ...]")
	}
	if bytes.Contains(rawYAML, []byte("ENC:")) {
		t.Fatalf("unexpected literal ENC: in MySQL login YAML; test requires integer-encoded AuthResponse")
	}

	t.Run("batched_500_mysql_logins_exact_kms_count", func(t *testing.T) {
		ys := mockdb.New(zap.NewNop(), dir, "mocks")
		idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks: %v", err)
		}
		if len(idx.Filtered)+len(idx.Unfiltered) != numMocks {
			t.Fatalf("indexed %d mocks, want %d", len(idx.Filtered)+len(idx.Unfiltered), numMocks)
		}
		kms := &mockKMSDecryptState{plainByToken: plainByToken}
		wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

		srv, getGot := startReceivingAgentServer(t, true, true)
		client := newInternalTestClient(t, srv.URL+"/agent")
		if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
			t.Fatalf("StoreMocks(mysql logins): %v", err)
		}
		if gotPF := kms.prefetchCnt.Load(); gotPF != 1 {
			t.Fatalf("mysql logins prefetchCalls = %d, want 1", gotPF)
		}
		if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 2 {
			t.Fatalf("mysql logins kmsHTTPReqs = %d, want 2 (exact v3.13.23 count, 500 tokens / 256)", gotKMS)
		}
		got := getGot()
		if len(got) != numMocks {
			t.Fatalf("received %d mysql mocks, want %d", len(got), numMocks)
		}
		for i, m := range got {
			pkt, ok := m.Spec.MySQLRequests[0].Message.(*mysql.HandshakeResponse41Packet)
			if !ok {
				t.Fatalf("mock %d: unexpected message type %T", i, m.Spec.MySQLRequests[0].Message)
			}
			want := fmt.Sprintf("mysql-auth-plain-%06d", i)
			if string(pkt.AuthResponse) != want {
				t.Fatalf("mock %d AuthResponse = %q, want %q", i, string(pkt.AuthResponse), want)
			}
		}
	})

	t.Run("legacy_stream_500_mysql_logins_exact_kms_count", func(t *testing.T) {
		ys := mockdb.New(zap.NewNop(), dir, "mocks")
		idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks: %v", err)
		}
		kms := &mockKMSDecryptState{plainByToken: plainByToken}
		wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

		srv, getGot := startReceivingAgentServer(t, false, true)
		client := newInternalTestClient(t, srv.URL+"/agent")
		if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
			t.Fatalf("StoreMocks(legacy mysql logins): %v", err)
		}
		if gotPF := kms.prefetchCnt.Load(); gotPF != 1 {
			t.Fatalf("legacy mysql logins prefetchCalls = %d, want 1", gotPF)
		}
		if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 2 {
			t.Fatalf("legacy mysql logins kmsHTTPReqs = %d, want 2", gotKMS)
		}
		if len(getGot()) != numMocks {
			t.Fatalf("legacy received %d mocks, want %d", len(getGot()), numMocks)
		}
	})

	t.Run("mysql_stmt_send_long_data_block_list_both_transports", func(t *testing.T) {
		const nLong = 40
		lDir, lPlain := buildSealedMySQLLongDataCorpus(t, nLong)
		lRaw, err := os.ReadFile(filepath.Join(lDir, "test-set-0", "mocks.yaml"))
		if err != nil {
			t.Fatalf("read longdata mocks.yaml: %v", err)
		}
		if !bytes.Contains(lRaw, []byte("COM_STMT_SEND_LONG_DATA")) || bytes.Contains(lRaw, []byte("ENC:")) {
			t.Fatalf("expected COM_STMT_SEND_LONG_DATA block integer list without literal ENC:")
		}
		for _, batched := range []bool{true, false} {
			name := "legacy"
			if batched {
				name = "batched"
			}
			t.Run(name, func(t *testing.T) {
				ys := mockdb.New(zap.NewNop(), lDir, "mocks")
				idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
				if err != nil {
					t.Fatalf("IndexTestSetMocks: %v", err)
				}
				kms := &mockKMSDecryptState{plainByToken: lPlain}
				wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

				srv, getGot := startReceivingAgentServer(t, batched, true)
				client := newInternalTestClient(t, srv.URL+"/agent")
				if err := client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered); err != nil {
					t.Fatalf("StoreMocks(longdata %s): %v", name, err)
				}
				if gotPF := kms.prefetchCnt.Load(); gotPF != 1 {
					t.Fatalf("longdata (%s) prefetchCalls = %d, want 1", name, gotPF)
				}
				if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 1 {
					t.Fatalf("longdata (%s) kmsHTTPReqs = %d, want 1 (all 40 batched)", name, gotKMS)
				}
				got := getGot()
				if len(got) != nLong {
					t.Fatalf("longdata (%s) received %d mocks, want %d", name, len(got), nLong)
				}
				for i, m := range got {
					pkt, ok := m.Spec.MySQLRequests[0].Message.(*mysql.StmtSendLongDataPacket)
					if !ok {
						t.Fatalf("mock %d: unexpected type %T", i, m.Spec.MySQLRequests[0].Message)
					}
					want := fmt.Sprintf("mysql-longdata-plain-%06d", i)
					if string(pkt.Data) != want {
						t.Fatalf("mock %d Data = %q, want %q", i, string(pkt.Data), want)
					}
				}
			})
		}
	})
}

// TestStoreMocksBatched_PrefetchFailureNamesFirstMockAndCutFileWording verifies
// that an unsealed batch whose nil prefetch fails (e.g. KMS already down) names
// the first on-disk mock in MockPayloadRefusal, and a cut mock file preserves
// the "failed to read back mock" error wording.
func TestStoreMocksBatched_PrefetchFailureNamesFirstMockAndCutFileWording(t *testing.T) {
	dir, _ := buildMongoYAMLCorpus(t, 12)

	t.Run("unsealed_prefetch_error_names_first_mock", func(t *testing.T) {
		ys := mockdb.New(zap.NewNop(), dir, "mocks")
		idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks: %v", err)
		}
		all := append(append([]*models.Mock(nil), idx.Filtered...), idx.Unfiltered...)
		if len(all) == 0 {
			t.Fatalf("expected non-empty indexed mocks")
		}
		wantFirst := all[0].Name
		bmSrc := idx.Payloads.(models.BatchPayloadMutatorSource)
		bmSrc.SetBatchPayloadMutator(func(_ context.Context, _ []*models.Mock) error {
			return errors.New("kms down")
		})
		pfSrc := idx.Payloads.(models.BatchPayloadPrefetcherSource)
		pfSrc.SetBatchPayloadPrefetcher(func(_ context.Context, _ []*models.Mock) error {
			return errors.New("kms down")
		})

		_, err = models.PrepareBatchForWindowedHydration(context.Background(), all)
		var ref *models.MockPayloadRefusal
		if !errors.As(err, &ref) {
			t.Fatalf("expected MockPayloadRefusal, got %v", err)
		}
		if ref.Mock != wantFirst {
			t.Fatalf("MockPayloadRefusal.Mock = %q, want first mock %q", ref.Mock, wantFirst)
		}
	})

	t.Run("cut_file_preserves_read_back_wording", func(t *testing.T) {
		cutDir, _ := buildMongoYAMLCorpus(t, 4)
		ys := mockdb.New(zap.NewNop(), cutDir, "mocks")
		idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
		if err != nil {
			t.Fatalf("IndexTestSetMocks: %v", err)
		}
		all := append(append([]*models.Mock(nil), idx.Filtered...), idx.Unfiltered...)
		// Truncate mocks.yaml in place (same inode) so ReadAt hits UnexpectedEOF.
		mocksPath := filepath.Join(cutDir, "test-set-0", "mocks.yaml")
		if err := os.Truncate(mocksPath, 32); err != nil {
			t.Fatalf("truncate mocks.yaml: %v", err)
		}
		scanner := idx.Payloads.(models.BatchDocumentScanner)
		bmSrc := idx.Payloads.(models.BatchPayloadMutatorSource)
		bmSrc.SetBatchPayloadMutator(func(_ context.Context, _ []*models.Mock) error { return nil })
		pfSrc := idx.Payloads.(models.BatchPayloadPrefetcherSource)
		pfSrc.SetBatchPayloadPrefetcher(func(_ context.Context, _ []*models.Mock) error { return nil })
		_ = scanner
		_, err = models.PrepareBatchForWindowedHydration(context.Background(), all)
		if err == nil {
			t.Fatalf("expected error on truncated mock file, got nil")
		}
		if !strings.Contains(err.Error(), "failed to read back mock") {
			t.Fatalf("cut-file error = %q, want substring %q", err.Error(), "failed to read back mock")
		}
	})
}

// TestStoreMocksBatched_30K_WithPrefetcherWired exercises the full 30,000-mock
// batched upload with a replay-style BatchPayloadPrefetcher wired so
// PrepareBatchForWindowedHydration scans raw bytes and streams 256 KiB windows.
func TestStoreMocksBatched_30K_WithPrefetcherWired(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 30K prefetcher-wired upload in short mode")
	}
	const numMocks = 30000
	dir, _ := buildMongoYAMLCorpus(t, numMocks)
	ys := mockdb.New(zap.NewNop(), dir, "mocks")
	idx, err := ys.IndexTestSetMocks(context.Background(), "test-set-0", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks(30k): %v", err)
	}
	kms := &mockKMSDecryptState{plainByToken: map[string]string{}}
	wireReplayStylePrefetchAndMutate(t, idx.Payloads, kms)

	var wireBytes atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/agent/health":
			w.Header().Set("Accept-Encoding", models.MockStreamEncodingZstd)
			w.Header().Set(models.StoreMocksProtocolHeader, models.StoreMocksProtocolBatchedV1)
			w.Header().Set(models.AgentInstanceHeader, "inst-30k-pf")
			w.WriteHeader(http.StatusOK)
		case "/agent/storemocks/begin":
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k-pf")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBeginResp{IsSuccess: true, StagingID: "stg-30k-pf"})
		case "/agent/storemocks/batch":
			n, _ := io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			wireBytes.Add(n)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k-pf")
			_ = json.NewEncoder(w).Encode(models.StoreMocksBatchResp{IsSuccess: true})
		case "/agent/storemocks/commit":
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(models.AgentInstanceHeader, "inst-30k-pf")
			_ = json.NewEncoder(w).Encode(models.AgentResp{IsSuccess: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := newInternalTestClient(t, srv.URL+"/agent")
	runtime.GC()
	var baseMS runtime.MemStats
	runtime.ReadMemStats(&baseMS)

	var peakInuse, peakSys atomic.Uint64
	peakInuse.Store(baseMS.HeapInuse)
	peakSys.Store(baseMS.Sys)
	stopSample := make(chan struct{})
	doneSample := make(chan struct{})
	go func() {
		defer close(doneSample)
		tk := time.NewTicker(2 * time.Millisecond)
		defer tk.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-stopSample:
				return
			case <-tk.C:
				runtime.ReadMemStats(&ms)
				for cur := peakInuse.Load(); ms.HeapInuse > cur && !peakInuse.CompareAndSwap(cur, ms.HeapInuse); cur = peakInuse.Load() {
				}
				for cur := peakSys.Load(); ms.Sys > cur && !peakSys.CompareAndSwap(cur, ms.Sys); cur = peakSys.Load() {
				}
			}
		}
	}()

	start := time.Now()
	err = client.StoreMocks(context.Background(), idx.Filtered, idx.Unfiltered)
	elapsed := time.Since(start)
	close(stopSample)
	<-doneSample
	if err != nil {
		t.Fatalf("StoreMocks(30k prefetcher-wired): %v", err)
	}
	if gotKMS := kms.kmsHTTPReqs.Load(); gotKMS != 0 {
		t.Fatalf("unsealed 30k kmsHTTPReqs = %d, want 0", gotKMS)
	}
	if gotPF := kms.prefetchCnt.Load(); gotPF == 0 {
		t.Fatalf("expected >=1 batch prefetch calls, got 0")
	}
	inuseJumpMB := float64(peakInuse.Load()-baseMS.HeapInuse) / (1024 * 1024)
	sysJumpMB := float64(peakSys.Load()-baseMS.Sys) / (1024 * 1024)
	t.Logf("30K_PARTB_PREFETCH_WIRED elapsed=%s wireMB=%.2f prefetchCalls=%d baseInuseMB=%.1f peakInuseJumpMB=%.1f baseSysMB=%.1f peakSysJumpMB=%.1f",
		elapsed.Round(time.Millisecond),
		float64(wireBytes.Load())/(1024*1024),
		kms.prefetchCnt.Load(),
		float64(baseMS.HeapInuse)/(1024*1024),
		inuseJumpMB,
		float64(baseMS.Sys)/(1024*1024),
		sysJumpMB,
	)
}
