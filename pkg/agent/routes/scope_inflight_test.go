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
	inFlight  int
	timedOut  bool
	tracked   bool
	gotWait   time.Duration
	gotDelta  time.Duration
	callOrder []string
}

func (f *fakeInFlightSvc) WakeProxyIdleWaits(delta time.Duration) int {
	f.gotDelta = delta
	f.callOrder = append(f.callOrder, "wake")
	return 1
}

func (f *fakeInFlightSvc) WaitProxyInFlight(_ context.Context, maxWait time.Duration) (int, bool, bool) {
	f.gotWait = maxWait
	f.callOrder = append(f.callOrder, "wait")
	return f.inFlight, f.timedOut, f.tracked
}

func TestHandleProxyInFlight_RouteAndCap(t *testing.T) {
	svc := &fakeInFlightSvc{inFlight: 0, timedOut: false, tracked: true}
	r := chi.NewRouter()
	(DefaultRoutes{}).New(r, svc, zap.NewNop())

	// waitMs=5000 must be clamped to maxProxyInFlightWait (2000ms), and
	// jumpDeltaMs=35000 must wake idle waits BEFORE WaitProxyInFlight runs.
	req := httptest.NewRequest(http.MethodGet, "/agent/proxy/inflight?waitMs=5000&jumpDeltaMs=35000", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /agent/proxy/inflight = %d, want 200", rec.Code)
	}
	if svc.gotWait != 2*time.Second {
		t.Fatalf("waitMs clamp: got %v, want 2s", svc.gotWait)
	}
	if svc.gotDelta != 35*time.Second {
		t.Fatalf("jumpDeltaMs: got %v, want 35s", svc.gotDelta)
	}
	if len(svc.callOrder) != 2 || svc.callOrder[0] != "wake" || svc.callOrder[1] != "wait" {
		t.Fatalf("call order = %v, want [wake wait]", svc.callOrder)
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

type fakeInFlightJumpSvc struct {
	agent.Service
	gotWait  time.Duration
	gotDelta time.Duration
	called   bool
}

func (f *fakeInFlightJumpSvc) WaitProxyInFlight(_ context.Context, _ time.Duration) (int, bool, bool) {
	return 0, false, true
}

func (f *fakeInFlightJumpSvc) WaitProxyInFlightForJump(_ context.Context, maxWait, jumpDelta time.Duration) (int, bool, bool) {
	f.called = true
	f.gotWait = maxWait
	f.gotDelta = jumpDelta
	return 0, false, true
}

func TestHandleProxyInFlight_UsesJumpWaiterWhenAvailable(t *testing.T) {
	svc := &fakeInFlightJumpSvc{}
	r := chi.NewRouter()
	(DefaultRoutes{}).New(r, svc, zap.NewNop())

	req := httptest.NewRequest(http.MethodGet, "/agent/proxy/inflight?waitMs=2000&jumpDeltaMs=384000", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /agent/proxy/inflight = %d, want 200", rec.Code)
	}
	if !svc.called || svc.gotWait != 2*time.Second || svc.gotDelta != 384*time.Second {
		t.Fatalf("WaitProxyInFlightForJump: called=%v wait=%v delta=%v, want (true, 2s, 384s)", svc.called, svc.gotWait, svc.gotDelta)
	}
}
