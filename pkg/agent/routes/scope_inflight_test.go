package routes

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"go.keploy.io/server/v3/pkg/service/agent"
	"go.uber.org/zap"
)

type fakeInFlightSvc struct {
	agent.Service
	inFlight int
	timedOut bool
	tracked  bool
	gotWait  time.Duration
}

func (f *fakeInFlightSvc) WaitProxyInFlight(_ context.Context, maxWait time.Duration) (int, bool, bool) {
	f.gotWait = maxWait
	return f.inFlight, f.timedOut, f.tracked
}

func TestHandleProxyInFlight_RouteAndCap(t *testing.T) {
	svc := &fakeInFlightSvc{inFlight: 0, timedOut: false, tracked: true}
	r := chi.NewRouter()
	(DefaultRoutes{}).New(r, svc, zap.NewNop())

	// waitMs=5000 must be clamped to maxProxyInFlightWait (2000ms).
	req := httptest.NewRequest(http.MethodGet, "/agent/proxy/inflight?waitMs=5000", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /agent/proxy/inflight = %d, want 200", rec.Code)
	}
	if svc.gotWait != 2*time.Second {
		t.Fatalf("waitMs clamp: got %v, want 2s", svc.gotWait)
	}
	var body struct {
		InFlight int  `json:"inFlight"`
		TimedOut bool `json:"timedOut"`
		Tracked  bool `json:"tracked"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.InFlight != 0 || body.TimedOut || !body.Tracked {
		t.Fatalf("got %+v, want inFlight=0 timedOut=false tracked=true", body)
	}

	// Service without proxyInFlightWaiter returns 501.
	a := &Agent{logger: zap.NewNop()}
	rec501 := httptest.NewRecorder()
	a.HandleProxyInFlight(rec501, httptest.NewRequest(http.MethodGet, "/agent/proxy/inflight", nil))
	if rec501.Code != http.StatusNotImplemented {
		t.Fatalf("unimplemented svc status = %d, want 501", rec501.Code)
	}
}
