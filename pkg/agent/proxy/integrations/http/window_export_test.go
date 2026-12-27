package http

import (
	"context"
	"net/http"
	"net/url"
	"sync/atomic"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
)

// MatchForWindowTest exposes HTTP's match path (including strictIndexed,
// keyedLaxRead, cursorPick, MatchPhaseSchema, and CallOutcomeEvent) to
// package http_test so tests can drive a real proxy.MockManager + UnfilteredWindow.
func MatchForWindowTest(ctx context.Context, method, rawURL string, headers http.Header, body []byte, mockDb, base integrations.MockMemDb, urlNoise []string, autoURLDynamic, statefulMocks bool) (bool, *models.Mock, string, *models.MockMismatchReport, error) {
	return matchForWindowTestWith(ctx, method, rawURL, headers, body, mockDb, base, urlNoise, autoURLDynamic, false, statefulMocks, false)
}

// MatchStrictNoiseForWindowTest exposes HTTP's match path with schemaNoiseStrict=true.
func MatchStrictNoiseForWindowTest(ctx context.Context, method, rawURL string, headers http.Header, body []byte, mockDb, base integrations.MockMemDb, urlNoise []string, autoURLDynamic, statefulMocks bool) (bool, *models.Mock, string, *models.MockMismatchReport, error) {
	return matchForWindowTestWith(ctx, method, rawURL, headers, body, mockDb, base, urlNoise, autoURLDynamic, true, statefulMocks, false)
}

// MatchWithCorrelationForWindowTest exposes HTTP's match path with mockCorrelation=true.
func MatchWithCorrelationForWindowTest(ctx context.Context, method, rawURL string, headers http.Header, body []byte, mockDb, base integrations.MockMemDb, urlNoise []string, autoURLDynamic, statefulMocks bool) (bool, *models.Mock, string, *models.MockMismatchReport, error) {
	return matchForWindowTestWith(ctx, method, rawURL, headers, body, mockDb, base, urlNoise, autoURLDynamic, false, statefulMocks, true)
}

func matchForWindowTestWith(ctx context.Context, method, rawURL string, headers http.Header, body []byte, mockDb, base integrations.MockMemDb, urlNoise []string, autoURLDynamic, schemaNoiseStrict, statefulMocks, mockCorrelation bool) (bool, *models.Mock, string, *models.MockMismatchReport, error) {
	h := newHTTP()
	u, err := url.Parse(rawURL)
	if err != nil {
		return false, nil, "", nil, err
	}
	if headers == nil {
		headers = http.Header{}
	}
	if headers.Get("Host") == "" && u.Host != "" {
		headers.Set("Host", u.Host)
	}
	in := &req{
		method: method,
		url:    u,
		header: headers,
		body:   body,
	}
	ok, stub, diag, err := h.matchOf(ctx, in, mockDb, base, nil, nil, urlNoise, autoURLDynamic, false, schemaNoiseStrict, statefulMocks, mockCorrelation)
	if err != nil {
		return false, nil, "", nil, err
	}
	if !ok && canRunAbsentHeaderFallback(diag, mockDb) {
		fbCtx := context.WithValue(ctx, absentHeaderFallbackOnlyKey{}, true)
		fbOK, fbStub, _, fbErr := h.matchOf(fbCtx, in, mockDb, base, nil, nil, urlNoise, false, false, schemaNoiseStrict, statefulMocks, mockCorrelation)
		if fbErr != nil {
			return false, nil, "", nil, fbErr
		}
		if fbOK {
			return true, fbStub, "", nil, nil
		}
	}
	if ok {
		return true, stub, "", nil, nil
	}
	phase := ""
	if diag != nil {
		phase = diag.phase
	}
	httpReq := &http.Request{Method: method, URL: u, Header: headers, Host: headers.Get("Host")}
	rep, _ := h.buildHTTPMismatchReportOf(ctx, httpReq, body, mockDb, nil, nil, nil, urlNoise, autoURLDynamic, diag)
	return false, nil, phase, rep, nil
}

// HasExpectContinueRefusedForWindowTest exposes hasExpectContinueRefusedHTTPMocks
// so window tests can verify that Expect: 100-continue refusals stay permanently
// pinned resident even before matchCascade runs.
func HasExpectContinueRefusedForWindowTest(mockDb integrations.MockMemDb) bool {
	return newHTTP().hasExpectContinueRefusedHTTPMocks(mockDb)
}

// WithExpectContinueRefusedOnlyForWindowTest exposes expectContinueRefusedOnlyKey
// so window tests can exercise refused Expect: 100-continue matching directly.
func WithExpectContinueRefusedOnlyForWindowTest(ctx context.Context) context.Context {
	return context.WithValue(ctx, expectContinueRefusedOnlyKey{}, true)
}

// ServePassThroughForWindowTest exposes serveOnePassThroughMock for window
// backstop testing.
func ServePassThroughForWindowTest(mockDb integrations.MockMemDb, method, rawURL, host string, port uint32) []byte {
	h := newHTTP()
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil
	}
	in := &req{method: method, url: u, header: http.Header{"Host": {host}}}
	return h.serveOnePassThroughMock(mockDb, in, host, port, nil)
}

// HoldAllButOneHeavyTurnForWindowTest occupies cap(heavyTurns())-1 turns so a
// test can verify that a single match taking a heavy turn does not deadlock by
// re-admitting on retry and returns the turn cleanly on exit.
func HoldAllButOneHeavyTurnForWindowTest() (release func(), heavyThreshold int) {
	ch := heavyTurns()
	n := cap(ch) - 1
	for i := 0; i < n; i++ {
		ch <- struct{}{}
	}
	return func() {
		for i := 0; i < n; i++ {
			<-ch
		}
	}, heavyCallBytes
}

// HeavyTurnsInUseForWindowTest reports the number of currently occupied heavy
// call turns.
func HeavyTurnsInUseForWindowTest() int {
	return len(heavyTurns())
}

// NewHTTPForWindowTest returns a single shared *HTTP matcher instance for
// concurrent multi-connection tests mirroring production proxy behavior.
func NewHTTPForWindowTest() *HTTP {
	return newHTTP()
}

// NewHTTPWithVerifyForWindowTest returns a shared *HTTP matcher instance with
// an explicit per-instance verifying flag (false = fast path with
// CanStopExactWalk + ExactKeyCursor, true = unaccelerated full walk).
func NewHTTPWithVerifyForWindowTest(verify bool) *HTTP {
	h := newHTTP()
	b := new(atomic.Bool)
	b.Store(verify)
	h.verify = b
	return h
}

// MatchWithSharedForWindowTest runs h.matchOf using the shared *HTTP instance
// h (preserving strictIx and dynPoolIx across calls and concurrent goroutines).
func (h *HTTP) MatchWithSharedForWindowTest(ctx context.Context, method, rawURL string, headers http.Header, body []byte, mockDb, base integrations.MockMemDb, urlNoise []string, autoURLDynamic, statefulMocks bool) (bool, *models.Mock, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false, nil, err
	}
	if headers == nil {
		headers = http.Header{}
	}
	if headers.Get("Host") == "" && u.Host != "" {
		headers.Set("Host", u.Host)
	}
	in := &req{
		method: method,
		url:    u,
		header: headers,
		body:   body,
	}
	ok, stub, _, err := h.matchOf(ctx, in, mockDb, base, nil, nil, urlNoise, autoURLDynamic, false, false, statefulMocks, false)
	return ok, stub, err
}

// StrictVisitsForWindowTest returns the cumulative strictVisits counter.
func StrictVisitsForWindowTest() int64 {
	return strictVisits.Load()
}
