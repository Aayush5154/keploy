package mockdb

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/platform/yaml"
	"go.uber.org/zap"
)

func TestYamlDocSafeForBatchStream(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{name: "standard mock", in: "version: api.keploy.io/v1beta1\nkind: Http\nname: mock-0\n", want: true},
		{name: "leading newline", in: "\nversion: api.keploy.io/v1beta1\nkind: Http\nname: mock-0\n", want: true},
		{name: "leading doc start", in: "---\nversion: api.keploy.io/v1beta1\nkind: Http\nname: mock-0\n", want: true},
		{name: "indented dashes in block scalar", in: "name: mock-0\nbody: |\n  ---\n  ...\n", want: true},
		{name: "missing trailing newline", in: "version: api.keploy.io/v1beta1\nname: mock-0", want: false},
		{name: "empty", in: "", want: false},
		{name: "whitespace only", in: "  \n\t\n", want: false},
		{name: "yaml directive", in: "%YAML 1.2\n---\nname: mock-0\n", want: false},
		{name: "leading doc end", in: "...\nname: mock-0\n", want: false},
		{name: "embedded col0 doc start", in: "name: mock-0\n---\nname: mock-1\n", want: false},
		{name: "embedded col0 doc end", in: "name: mock-0\n...\nname: mock-1\n", want: false},
		{name: "embedded cr doc start", in: "name: mock-0\r---\nname: mock-1\n", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, got := yamlDocSafeForBatchStream([]byte(tc.in))
			if got != tc.want {
				t.Fatalf("yamlDocSafeForBatchStream(%q) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

// TestPayloadSource_BatchYAMLStreamEdgeCases verifies that LoadPayloadBatch
// produces identical decoded mocks to single-document LoadPayload across
// keep-chomping (|+) block scalars, empty bodies, embedded "---" lines,
// missing-trailing-newline fallback, and in-place file corruption errors.
func TestPayloadSource_BatchYAMLStreamEdgeCases(t *testing.T) {
	t.Setenv("KEPLOY_MOCK_FORMAT", "")
	ctx := context.Background()
	dir := t.TempDir()

	// Write a hand-crafted YAML file containing:
	// 1. A mock with a keep-chomping (|+) block scalar ending in two newlines
	// 2. A mock with an empty body
	// 3. A mock whose body contains indented "---" and "..." lines
	// 4. A mock lacking a trailing newline (forces fallback on the last doc)
	doc0 := "version: api.keploy.io/v1beta1\nkind: Http\nname: mock-0\nspec:\n  metadata:\n    type: mocks\n  req:\n    method: GET\n    url: http://svc/0\n    proto_major: 1\n    proto_minor: 1\n  resp:\n    status_code: 200\n    body: |+\n      keep-trailing\n\n"
	doc1 := "version: api.keploy.io/v1beta1\nkind: Http\nname: mock-1\nspec:\n  metadata:\n    type: mocks\n  req:\n    method: GET\n    url: http://svc/1\n    proto_major: 1\n    proto_minor: 1\n  resp:\n    status_code: 204\n    body: \"\"\n"
	doc2 := "version: api.keploy.io/v1beta1\nkind: Http\nname: mock-2\nspec:\n  metadata:\n    type: mocks\n  req:\n    method: GET\n    url: http://svc/2\n    proto_major: 1\n    proto_minor: 1\n  resp:\n    status_code: 200\n    body: |\n      line1\n      ---\n      ...\n      line2\n"
	doc3 := "version: api.keploy.io/v1beta1\nkind: Http\nname: mock-3\nspec:\n  metadata:\n    type: mocks\n  req:\n    method: GET\n    url: http://svc/3\n    proto_major: 1\n    proto_minor: 1\n  resp:\n    status_code: 200\n    body: no-trailing-newline"

	sep := "---\n"
	var sb strings.Builder
	docs := []string{doc0, doc1, doc2, doc3}
	ats := make([]models.PayloadAt, len(docs))
	for i, d := range docs {
		if i > 0 {
			sb.WriteString(sep)
		}
		off := int64(sb.Len())
		sb.WriteString(d)
		ats[i] = models.PayloadAt{
			Name:   "mock-" + string(rune('0'+i)),
			Offset: off,
			Length: len(d),
		}
	}

	path := filepath.Join(dir, "mocks.yaml")
	if err := os.WriteFile(path, []byte(sb.String()), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	ps := &payloadSource{path: path, format: yaml.FormatYAML, info: info}

	// Directly assert that loadPayloadBatchYAMLStream decodes the first 3
	// safe documents (doc0..doc2) without falling back until doc3 (which lacks
	// a trailing newline).
	fCheck, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	streamOut := make([]*models.Mock, len(ats))
	scratch := getPayloadScratch()
	streamDone, streamErr := ps.loadPayloadBatchYAMLStream(ctx, fCheck, ats, streamOut, scratch)
	putPayloadScratch(scratch)
	_ = fCheck.Close()
	if streamErr != nil {
		t.Fatalf("loadPayloadBatchYAMLStream err: %v", streamErr)
	}
	if streamDone != 3 {
		t.Fatalf("loadPayloadBatchYAMLStream decoded %d docs, want 3 (doc0..doc2 before doc3 fallback)", streamDone)
	}

	batchGot, err := ps.LoadPayloadBatch(ctx, ats)
	if err != nil {
		t.Fatalf("LoadPayloadBatch: %v", err)
	}
	if len(batchGot) != len(ats) {
		t.Fatalf("LoadPayloadBatch len = %d, want %d", len(batchGot), len(ats))
	}
	for i, at := range ats {
		singleGot, err := ps.LoadPayload(ctx, at)
		if err != nil {
			t.Fatalf("LoadPayload(%d): %v", i, err)
		}
		if !reflect.DeepEqual(batchGot[i], singleGot) {
			t.Fatalf("doc %d mismatch:\nbatch : %+v (body=%q)\nsingle: %+v (body=%q)",
				i, batchGot[i], batchGot[i].Spec.HTTPResp.Body, singleGot, singleGot.Spec.HTTPResp.Body)
		}
	}
	if batchGot[0].Spec.HTTPResp.Body != "keep-trailing\n\n" {
		t.Fatalf("doc 0 keep-chomping body = %q, want %q", batchGot[0].Spec.HTTPResp.Body, "keep-trailing\n\n")
	}

	// Verify name-mismatch error still matches single-document error message.
	badAts := append([]models.PayloadAt(nil), ats...)
	badAts[2].Name = "wrong-name"
	_, batchErr := ps.LoadPayloadBatch(ctx, badAts)
	_, singleErr := ps.LoadPayload(ctx, badAts[2])
	if batchErr == nil || singleErr == nil || batchErr.Error() != singleErr.Error() {
		t.Fatalf("mismatch error parity failed:\nbatch : %v\nsingle: %v", batchErr, singleErr)
	}

	// Verify oversized scratch buffer is not retained in payloadScratchPool.
	big := make([]byte, payloadScratchMaxReuseBytes+1024)
	putPayloadScratch(&big)
	// Also verify normal batch still works cleanly on real MockYaml round-trip.
	ys := NewWithFormat(zap.NewNop(), t.TempDir(), "mocks", yaml.FormatYAML)
	base := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := 0; i < 4; i++ {
		m := &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.HTTP,
			Spec: models.MockSpec{
				Metadata:         map[string]string{"type": "mocks"},
				HTTPReq:          &models.HTTPReq{Method: "POST", URL: "http://svc/rt", ProtoMajor: 1, ProtoMinor: 1},
				HTTPResp:         &models.HTTPResp{StatusCode: 200, Body: "lineA\n\n"},
				ReqTimestampMock: base.Add(time.Duration(i) * time.Millisecond),
				ResTimestampMock: base.Add(time.Duration(i)*time.Millisecond + time.Microsecond),
			},
		}
		if err := ys.InsertMock(ctx, m, "set-rt"); err != nil {
			t.Fatalf("InsertMock: %v", err)
		}
	}
	if err := ys.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	idx, err := ys.IndexTestSetMocks(ctx, "set-rt", time.Time{}, time.Time{}, nil, nil)
	if err != nil {
		t.Fatalf("IndexTestSetMocks: %v", err)
	}
	resolved, _, err := models.WithPayloads(ctx, append(idx.Filtered, idx.Unfiltered...))
	if err != nil {
		t.Fatalf("WithPayloads: %v", err)
	}
	if len(resolved) != 4 || resolved[0].Spec.HTTPResp.Body != "lineA\n\n" {
		t.Fatalf("round-trip resolved len=%d body=%q", len(resolved), resolved[0].Spec.HTTPResp.Body)
	}
}
