package mockdb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/platform/yaml"
	"go.uber.org/zap"
	yamlLib "gopkg.in/yaml.v3"
)

const (
	// payloadScratchMaxReuseBytes caps scratch buffers returned to
	// payloadScratchPool so an oversized document (for example a 20 MiB
	// payload) is never retained across calls.
	payloadScratchMaxReuseBytes = 512 << 10
)

var (
	payloadNopLogger   = zap.NewNop()
	payloadScratchPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 16<<10)
			return &b
		},
	}
	yamlDocEndOnly    = []byte("...\n")
	yamlDocEndAndNext = []byte("...\n---\n")
)

func getPayloadScratch() *[]byte {
	return payloadScratchPool.Get().(*[]byte)
}

func putPayloadScratch(bp *[]byte) {
	if bp == nil || cap(*bp) > payloadScratchMaxReuseBytes {
		return
	}
	*bp = (*bp)[:0]
	payloadScratchPool.Put(bp)
}

// payloadSource is a yaml or json mock file that a read left its mocks'
// payloads in (IndexTestSetMocks). Each mock keeps where in the file the
// document it was decoded from is, and reads that document again, and only
// that one, when it is sent (models.Mock.WithPayload / models.WithPayloads).
//
// It does not hold the file open: the file is opened per read or per batch and
// must still be the one the mocks were read from. A rewrite of the file after a
// replay (the prune, the noise write-back) puts a new file in its place, which
// a read then refuses rather than take a payload from another document; and a
// file held open could not be replaced on every platform. A file only appended
// to since (a live recording's) is the same file, its documents where they
// were.
type payloadSource struct {
	path   string
	format yaml.Format
	// info is the file the mocks were read from, told apart from a file put
	// in its place since by os.SameFile.
	info        os.FileInfo
	mutate      atomic.Pointer[models.PayloadMutator]
	batchMutate atomic.Pointer[models.BatchPayloadMutator]
	opens       atomic.Int64 // number of os.Open calls performed (diagnostics/tests)
}

var (
	_ models.PayloadSource             = (*payloadSource)(nil)
	_ models.DocumentSource            = (*payloadSource)(nil)
	_ models.BatchPayloadSource        = (*payloadSource)(nil)
	_ models.BatchPayloadMutatorSource = (*payloadSource)(nil)
)

func newPayloadSource(reader *yaml.MockReader) (*payloadSource, error) {
	info, err := reader.Stat()
	if err != nil {
		return nil, fmt.Errorf("failed to stat the mock file %s: %w", reader.Path(), err)
	}
	return &payloadSource{path: reader.Path(), format: reader.Format(), info: info}, nil
}

func (s *payloadSource) SetPayloadMutator(mutate models.PayloadMutator) {
	s.mutate.Store(&mutate)
}

func (s *payloadSource) PayloadMutator() models.PayloadMutator {
	if p := s.mutate.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *payloadSource) SetBatchPayloadMutator(mutate models.BatchPayloadMutator) {
	s.batchMutate.Store(&mutate)
}

func (s *payloadSource) BatchPayloadMutator() models.BatchPayloadMutator {
	if p := s.batchMutate.Load(); p != nil {
		return *p
	}
	return nil
}

// openCount returns how many times this source opened its backing mock file.
func (s *payloadSource) openCount() int64 {
	return s.opens.Load()
}

// openVerified opens s.path once and verifies via os.SameFile that it is still
// the exact file indexed. Caller must close the returned *os.File.
func (s *payloadSource) openVerified(firstMockName string) (*os.File, error) {
	s.opens.Add(1)
	f, err := os.Open(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s is gone, so mock %q cannot be read back from it", models.ErrPayloadFileReplaced, s.path, firstMockName)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to open the mock file %s to read back mock %q: %w", s.path, firstMockName, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("failed to stat the mock file %s to read back mock %q: %w", s.path, firstMockName, err)
	}
	if !os.SameFile(info, s.info) {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %s, so mock %q cannot be read back from it", models.ErrPayloadFileReplaced, s.path, firstMockName)
	}
	return f, nil
}

// readAndDecodeAt reads the document at from the already-verified open file f
// using scratch (grown as needed) and decodes it into a single *models.Mock.
// LoadDocument reads the document at at as the file holds it.
func (s *payloadSource) LoadDocument(ctx context.Context, at models.PayloadAt) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if at.Length < 0 {
		return nil, fmt.Errorf("failed to read back mock %q from the mock file %s: negative length %d", at.Name, s.path, at.Length)
	}
	f, err := s.openVerified(at.Name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	data := make([]byte, at.Length)
	if n, err := f.ReadAt(data, at.Offset); n != at.Length {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("failed to read back mock %q from the mock file %s: %w", at.Name, s.path, err)
	}
	// The file is the one read (openVerified); a document at this place that
	// is not named exactly the mock (its top-level name, not a substring:
	// "mock-1" is also in "mock-10" and in bodies) means the file changed in
	// place, as readAndDecodeAt finds by decoding it.
	// mockDocHeader reads the name without decoding the document, but
	// answers only for the plain layout a rewrite may touch: for any other
	// (ok false) the document is decoded, as readAndDecodeAt does.
	if name, _, ok := mockDocHeader(data, s.format); ok {
		if name != at.Name {
			return nil, fmt.Errorf("the mock file %s changed in place after its mocks were read: mock %q is no longer where it was read from", s.path, at.Name)
		}
		return data, nil
	}
	if _, err := s.decodeDoc(data, at); err != nil {
		return nil, err
	}
	return data, nil
}

// DocumentFormat is the file's format, "yaml" or "json".
func (s *payloadSource) DocumentFormat() string { return s.format.FileExtension() }

func (s *payloadSource) readAndDecodeAt(f *os.File, at models.PayloadAt, scratch *[]byte) (*models.Mock, error) {
	if at.Length < 0 {
		return nil, fmt.Errorf("failed to read back mock %q from the mock file %s: negative length %d", at.Name, s.path, at.Length)
	}
	if cap(*scratch) < at.Length {
		*scratch = make([]byte, at.Length)
	}
	data := (*scratch)[:at.Length]
	if n, err := f.ReadAt(data, at.Offset); n != at.Length {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("failed to read back mock %q from the mock file %s: %w", at.Name, s.path, err)
	}

	// The read that left the payload logged what it had to say about the
	// document; reading it again says nothing more.
	return s.decodeDoc(data, at)
}

// decodeDoc decodes the document data read from at, which must be exactly one
// mock named at.Name.
func (s *payloadSource) decodeDoc(data []byte, at models.PayloadAt) (*models.Mock, error) {
	var mocks []*models.Mock
	var err error
	if s.format == yaml.FormatJSON {
		var doc yaml.NetworkTrafficDocJSON
		if err := json.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("failed to read back mock %q from the mock file %s: %w", at.Name, s.path, err)
		}
		docs := [1]*yaml.NetworkTrafficDocJSON{&doc}
		mocks, err = decodeMocksJSON(docs[:], payloadNopLogger, false)
	} else {
		var doc yaml.NetworkTrafficDoc
		if err := yamlLib.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("failed to read back mock %q from the mock file %s: %w", at.Name, s.path, err)
		}
		docs := [1]*yaml.NetworkTrafficDoc{&doc}
		mocks, err = decodeMocks(docs[:], payloadNopLogger, false)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read back mock %q from the mock file %s: %w", at.Name, s.path, err)
	}
	if len(mocks) != 1 || mocks[0].Name != at.Name {
		return nil, fmt.Errorf("the mock file %s changed in place after its mocks were read: mock %q is no longer where it was read from", s.path, at.Name)
	}
	return mocks[0], nil
}

// LoadPayload decodes the document at at again, as the read that left its
// payload decoded it.
func (s *payloadSource) LoadPayload(ctx context.Context, at models.PayloadAt) (*models.Mock, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := s.openVerified(at.Name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	scratch := getPayloadScratch()
	defer putPayloadScratch(scratch)
	return s.readAndDecodeAt(f, at, scratch)
}

// yamlDocSafeForBatchStream reports whether a single YAML document slice can
// be safely concatenated into a multi-document yaml.Decoder stream delimited
// by "\n...\n" without risking document-boundary ambiguity. Any edge-case
// document (empty, directives, or embedded column-0 "---"/"..." markers)
// returns false so LoadPayloadBatch falls back to single-document Unmarshal.
func hasCol0Marker(b, marker []byte) bool {
	off := 0
	for {
		idx := bytes.Index(b[off:], marker)
		if idx < 0 {
			return false
		}
		pos := off + idx
		if pos > 0 && (b[pos-1] == '\n' || b[pos-1] == '\r') {
			return true
		}
		off = pos + len(marker)
	}
}

func yamlDocSafeForBatchStream(data []byte) ([]byte, bool) {
	trimmed := bytes.TrimLeft(data, "\r\n")
	if len(trimmed) == 0 || trimmed[len(trimmed)-1] != '\n' {
		return nil, false
	}
	if trimmed[0] == '%' || bytes.HasPrefix(trimmed, []byte("...")) {
		return nil, false
	}
	if (trimmed[0] == ' ' || trimmed[0] == '\t') && len(bytes.TrimSpace(trimmed)) == 0 {
		return nil, false
	}
	if hasCol0Marker(trimmed, []byte("---")) || hasCol0Marker(trimmed, []byte("...")) {
		return nil, false
	}
	return trimmed, true
}

// yamlBatchStreamReader streams a sequence of indexed YAML documents from f
// separated by "...\n---\n" into a single yaml.Decoder so yaml.v3 reuses one
// parser buffer set across the whole batch instead of allocating a fresh
// parser per mock.
type yamlBatchStreamReader struct {
	f       *os.File
	ats     []models.PayloadAt
	scratch *[]byte
	next    int
	rem     []byte
	sepRem  []byte
	needEnd bool
	stopped bool
}

func (r *yamlBatchStreamReader) Read(p []byte) (int, error) {
	for len(r.sepRem) == 0 && len(r.rem) == 0 {
		if r.stopped || r.next >= len(r.ats) {
			if r.needEnd {
				r.needEnd = false
				r.sepRem = yamlDocEndOnly
				break
			}
			return 0, io.EOF
		}
		at := r.ats[r.next]
		if at.Length <= 0 {
			r.stopped = true
			continue
		}
		if cap(*r.scratch) < at.Length {
			*r.scratch = make([]byte, at.Length)
		}
		buf := (*r.scratch)[:at.Length]
		if n, err := r.f.ReadAt(buf, at.Offset); n != at.Length || (err != nil && !errors.Is(err, io.EOF)) {
			r.stopped = true
			continue
		}
		trimmed, ok := yamlDocSafeForBatchStream(buf)
		if !ok {
			r.stopped = true
			continue
		}
		r.next++
		if r.needEnd {
			if bytes.HasPrefix(trimmed, []byte("---")) {
				r.sepRem = yamlDocEndOnly
			} else {
				r.sepRem = yamlDocEndAndNext
			}
		}
		r.rem = trimmed
		r.needEnd = true
	}
	if len(r.sepRem) > 0 {
		n := copy(p, r.sepRem)
		r.sepRem = r.sepRem[n:]
		return n, nil
	}
	n := copy(p, r.rem)
	r.rem = r.rem[n:]
	return n, nil
}

// loadPayloadBatchYAMLStream decodes ats[0..] into out using one reusable
// yaml.Decoder, returning how many leading mocks were decoded cleanly. If any
// document hits an edge case or error, it stops and lets LoadPayloadBatch
// finish from that index with readAndDecodeAt for identical error handling.
func (s *payloadSource) loadPayloadBatchYAMLStream(ctx context.Context, f *os.File, ats []models.PayloadAt, out []*models.Mock, scratch *[]byte) (int, error) {
	dec := yamlLib.NewDecoder(&yamlBatchStreamReader{
		f:       f,
		ats:     ats,
		scratch: scratch,
	})
	for i, at := range ats {
		if i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return i, err
			}
		}
		var doc yaml.NetworkTrafficDoc
		if err := dec.Decode(&doc); err != nil {
			return i, nil
		}
		docs := [1]*yaml.NetworkTrafficDoc{&doc}
		mocks, err := decodeMocks(docs[:], payloadNopLogger, false)
		if err != nil || len(mocks) != 1 || mocks[0].Name != at.Name {
			return i, nil
		}
		out[i] = mocks[0]
	}
	return len(ats), nil
}

// LoadPayloadBatch decodes a batch of documents using a single os.Open, f.Stat,
// os.SameFile check, and f.Close (always closed before returning).
func (s *payloadSource) LoadPayloadBatch(ctx context.Context, ats []models.PayloadAt) ([]*models.Mock, error) {
	if len(ats) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := s.openVerified(ats[0].Name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	out := make([]*models.Mock, len(ats))
	scratch := getPayloadScratch()
	defer putPayloadScratch(scratch)

	start := 0
	if s.format == yaml.FormatYAML && len(ats) > 1 {
		done, ctxErr := s.loadPayloadBatchYAMLStream(ctx, f, ats, out, scratch)
		if ctxErr != nil {
			return nil, ctxErr
		}
		start = done
	}
	for i := start; i < len(ats); i++ {
		if i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		m, err := s.readAndDecodeAt(f, ats[i], scratch)
		if err != nil {
			return nil, err
		}
		out[i] = m
	}
	return out, nil
}
