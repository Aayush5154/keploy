package proxy

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpint "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

func TestWaitProxyInFlight_HeldHandshakeAndIdleAndCap(t *testing.T) {
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})

	if !p.tracksClockInFlight() {
		t.Fatalf("MODE_TEST must track accepted connections in clockInFlight for pre-jump in-flight wait even when KEPLOY_PROVEN is unset")
	}

	// 1. No connections: returns immediately (0ms).
	start := time.Now()
	n, timedOut := p.WaitProxyInFlight(context.Background(), 2*time.Second)
	if n != 0 || timedOut || time.Since(start) > 25*time.Millisecond {
		t.Fatalf("empty proxy: got (n=%d timedOut=%v dur=%v), want (0, false, <25ms)", n, timedOut, time.Since(start))
	}

	// 2. Active handshake held open for 300ms (even while blocked inside Read waiting
	//    for client handshake records): WaitProxyInFlight MUST wait until released.
	c1, s1 := net.Pipe()
	defer func() { _ = c1.Close(); _ = s1.Close() }()
	_, tracked := p.acceptedConn(context.Background(), s1)
	if tracked == nil {
		t.Fatalf("acceptedConn in MODE_TEST must return trackedConn")
	}
	defer tracked.forget()

	// Simulate an active TLS/protocol handshake holding tracked for 300ms while
	// blocked in Read (matching handleConnection's Hold() around HandleTLSConnection).
	hsRelease := tracked.Hold()
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 16)
		_, _ = tracked.Read(buf)
	}()
	go func() {
		time.Sleep(300 * time.Millisecond)
		hsRelease()
	}()

	start = time.Now()
	n, timedOut = p.WaitProxyInFlight(context.Background(), 2*time.Second)
	elapsed := time.Since(start)
	if n != 0 || timedOut {
		t.Fatalf("300ms held handshake: got (n=%d timedOut=%v), want (0, false)", n, timedOut)
	}
	if elapsed < 250*time.Millisecond {
		t.Fatalf("WaitProxyInFlight returned too early (%v) while 300ms handshake was still in flight", elapsed)
	}

	// 3. 3 idle pooled connections (blocked in Read) + 1 blocking consumer / long
	//    poll (marked via MarkIdle) MUST NOT count as in-flight: 0ms wait!
	var idleClosers []func()
	for i := 0; i < 3; i++ {
		ic, is := net.Pipe()
		_, it := p.acceptedConn(context.Background(), is)
		if it == nil {
			t.Fatalf("idle conn %d must be tracked in MODE_TEST", i)
		}
		go func(tc *trackedConn) {
			buf := make([]byte, 16)
			_, _ = tc.Read(buf)
		}(it)
		idleClosers = append(idleClosers, func() {
			_ = ic.Close()
			_ = is.Close()
			it.forget()
		})
	}
	// 1 blocking consumer / long poll / change stream (not blocked in Read,
	// marked idle by parser via integrations.MarkIdle).
	cc, cs := net.Pipe()
	_, consumerTracked := p.acceptedConn(context.Background(), cs)
	if consumerTracked == nil {
		t.Fatalf("consumer conn must be tracked in MODE_TEST")
	}
	releaseIdle := consumerTracked.MarkIdle()
	defer func() {
		releaseIdle()
		_ = cc.Close()
		_ = cs.Close()
		consumerTracked.forget()
		for _, fn := range idleClosers {
			fn()
		}
	}()
	// Give the 3 reader goroutines a moment to enter Read().
	time.Sleep(10 * time.Millisecond)

	start = time.Now()
	n, timedOut = p.WaitProxyInFlight(context.Background(), 2*time.Second)
	elapsed = time.Since(start)
	if n != 0 || timedOut || elapsed > 25*time.Millisecond {
		t.Fatalf("3 idle conns + 1 blocking consumer (MarkIdle): got (n=%d timedOut=%v dur=%v), want (0, false, ~0ms)", n, timedOut, elapsed)
	}

	// 4. Held handshake exceeding maxWait cap: returns (1, true) promptly at cap.
	capRelease := tracked.Hold()
	defer capRelease()
	start = time.Now()
	n, timedOut = p.WaitProxyInFlight(context.Background(), 120*time.Millisecond)
	elapsed = time.Since(start)
	if n < 1 || !timedOut {
		t.Fatalf("exceeded cap: got (n=%d timedOut=%v), want (>=1, true)", n, timedOut)
	}
	if elapsed < 100*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Fatalf("cap wait duration %v outside expected [100ms, 500ms]", elapsed)
	}
}

// TestWaitProxyInFlight_IntentionalLongWaitsZeroMs verifies INBOX 19:07 #2:
// intentional waiting calls (Mongo awaitable hello / change stream, Kafka Fetch
// waiting out MaxWait after unhold, open gRPC/HTTP2 streams, and recorded slow
// FaultDelay waits) MUST NOT stall a pre-jump WaitProxyInFlight for 2s.
func TestWaitProxyInFlight_IntentionalLongWaitsZeroMs(t *testing.T) {
	t.Run("mongo_awaitable_hello_and_changestream", func(t *testing.T) {
		p := &Proxy{}
		p.setSession(&agent.Session{Mode: models.MODE_TEST})

		// (a) Mongo awaitable hello: reply written immediately (MoreToCome cleared),
		// connection back in Read() waiting for next cycle.
		hc, hs := net.Pipe()
		defer func() { _ = hc.Close(); _ = hs.Close() }()
		_, helloTracked := p.acceptedConn(context.Background(), hs)
		defer helloTracked.forget()
		go func() {
			buf := make([]byte, 16)
			_, _ = helloTracked.Read(buf)
		}()

		// (b) Mongo change stream getMore waiting on maxAwaitTimeMS via MarkIdle.
		cc, cs := net.Pipe()
		defer func() { _ = cc.Close(); _ = cs.Close() }()
		_, csTracked := p.acceptedConn(context.Background(), cs)
		defer csTracked.forget()
		relCS := integrations.MarkIdle(integrations.WithRequestHolder(context.Background(), csTracked))
		defer relCS()

		time.Sleep(10 * time.Millisecond)
		start := time.Now()
		n, timedOut := p.WaitProxyInFlight(context.Background(), 2*time.Second)
		if n != 0 || timedOut || time.Since(start) > 50*time.Millisecond {
			t.Fatalf("mongo awaitable hello + changestream: got (n=%d timedOut=%v dur=%v), want (0, false, ~0ms)", n, timedOut, time.Since(start))
		}
	})

	t.Run("kafka_fetch_maxwait_unhold", func(t *testing.T) {
		p := &Proxy{}
		p.setSession(&agent.Session{Mode: models.MODE_TEST})

		kc, ks := net.Pipe()
		defer func() { _ = kc.Close(); _ = ks.Close() }()
		_, kafkaTracked := p.acceptedConn(context.Background(), ks)
		defer kafkaTracked.forget()
		ctx := integrations.WithRequestHolder(context.Background(), kafkaTracked)

		// Reader loop blocked reading next frame; Fetch took HoldRequest then called
		// unhold() while waiting out MaxWait (kafka/replayer/replayer.go:2945).
		holdRel := integrations.HoldRequest(ctx)
		go func() {
			buf := make([]byte, 16)
			_, _ = kafkaTracked.Read(buf)
		}()
		time.Sleep(10 * time.Millisecond)
		holdRel() // unhold()

		start := time.Now()
		n, timedOut := p.WaitProxyInFlight(context.Background(), 2*time.Second)
		if n != 0 || timedOut || time.Since(start) > 50*time.Millisecond {
			t.Fatalf("kafka fetch waiting out MaxWait after unhold: got (n=%d timedOut=%v dur=%v), want (0, false, ~0ms)", n, timedOut, time.Since(start))
		}
	})

	t.Run("open_grpc_and_http2_streams", func(t *testing.T) {
		p := &Proxy{}
		p.setSession(&agent.Session{Mode: models.MODE_TEST})

		// (a) Open gRPC server-streaming Watch: h2holds released HoldRequest after
		// first DATA frame; connection reader stays blocked in Read().
		gc, gs := net.Pipe()
		defer func() { _ = gc.Close(); _ = gs.Close() }()
		_, grpcTracked := p.acceptedConn(context.Background(), gs)
		defer grpcTracked.forget()
		grpcCtx := integrations.WithRequestHolder(context.Background(), grpcTracked)
		grpcHold := integrations.HoldRequest(grpcCtx)
		go func() {
			buf := make([]byte, 16)
			_, _ = grpcTracked.Read(buf)
		}()
		time.Sleep(10 * time.Millisecond)
		grpcHold()

		// (b) Open HTTP/2 watch stream (OpenAtStop): marked idle via MarkIdle.
		h2c, h2s := net.Pipe()
		defer func() { _ = h2c.Close(); _ = h2s.Close() }()
		_, h2Tracked := p.acceptedConn(context.Background(), h2s)
		defer h2Tracked.forget()
		relH2 := integrations.MarkIdle(integrations.WithRequestHolder(context.Background(), h2Tracked))
		defer relH2()

		start := time.Now()
		n, timedOut := p.WaitProxyInFlight(context.Background(), 2*time.Second)
		if n != 0 || timedOut || time.Since(start) > 50*time.Millisecond {
			t.Fatalf("open gRPC + HTTP/2 streams: got (n=%d timedOut=%v dur=%v), want (0, false, ~0ms)", n, timedOut, time.Since(start))
		}
	})

	t.Run("slow_recorded_http_fault_delay", func(t *testing.T) {
		p := &Proxy{}
		p.setSession(&agent.Session{Mode: models.MODE_TEST})

		fc, fs := net.Pipe()
		defer func() { _ = fc.Close(); _ = fs.Close() }()
		_, faultTracked := p.acceptedConn(context.Background(), fs)
		defer faultTracked.forget()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		faultCtx := integrations.WithRequestHolder(ctx, faultTracked)

		h := &httpint.HTTP{Logger: zap.NewNop()}
		stub := &models.Mock{
			Name: "slow-recorded-call",
			Kind: models.HTTP,
			Spec: models.MockSpec{
				Fault: &models.Fault{Kind: models.FaultDelay, Delay: 3 * time.Second},
			},
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = h.EnactFault(faultCtx, faultTracked, stub)
		}()
		// Wait for EnactFault to enter its FaultDelay timer wait.
		time.Sleep(30 * time.Millisecond)

		start := time.Now()
		n, timedOut := p.WaitProxyInFlight(context.Background(), 2*time.Second)
		elapsed := time.Since(start)
		cancel()
		<-done
		if n != 0 || timedOut || elapsed > 100*time.Millisecond {
			t.Fatalf("slow recorded FaultDelay wait must NOT stall pre-jump wait: got (n=%d timedOut=%v dur=%v), want (0, false, ~0ms)", n, timedOut, elapsed)
		}
	})
}

// TestClockInFlight_ProvenUnsetDoesNotActivateWindowClose_50Tests proves that
// when KEPLOY_PROVEN is unset and replay pre-jump clock tracking is active,
// accepted connections use the clock's own counter and NEVER populate
// p.inflight.conns or activate Agent.settleBeforeWindowClose /
// waitProxyInFlight at test window close: across 50 tests with a live
// background connection holding an unanswered call, answer-to-window-close time
// matches baseline (without clock tracking) while WaitProxyInFlight still waits
// for the active call before a monotonic clock jump.
func TestClockInFlight_ProvenUnsetDoesNotActivateWindowClose_50Tests(t *testing.T) {
	t.Setenv(provenswitch.Env, "")
	if provenswitch.On() {
		t.Fatalf("expected KEPLOY_PROVEN unset")
	}

	// Simulate the exact drain loop Agent.waitProxyInFlight runs inside
	// CloseActiveTestWindow -> settleBeforeWindowClose, bounded per test so a
	// regression fails fast instead of waiting out the 19.4s stall watchdog.
	simulateWindowClose := func(p *Proxy, capPerTest time.Duration) (stalled bool) {
		sc := p.InFlightScope()
		deadline := time.NewTimer(capPerTest)
		defer deadline.Stop()
		for {
			ch := p.InFlightChanged()
			pending, _ := sc.State(true)
			if pending == 0 {
				return false
			}
			select {
			case <-ch:
			case <-deadline.C:
				return true
			}
		}
	}

	// 1. Baseline without clock tracking (MODE_RECORD, keepsConnections=false):
	//    exact Join 4x behavior across 50 test window closes.
	baseProxy := &Proxy{}
	baseProxy.setSession(&agent.Session{Mode: models.MODE_RECORD})
	bc, bs := net.Pipe()
	defer func() { _ = bc.Close(); _ = bs.Close() }()
	_, baseTracked := baseProxy.acceptedConn(context.Background(), bs)
	if baseTracked != nil {
		t.Fatalf("baseline MODE_RECORD with KEPLOY_PROVEN unset must not wrap conn")
	}
	baseStart := time.Now()
	for i := 0; i < 50; i++ {
		if simulateWindowClose(baseProxy, 20*time.Millisecond) {
			t.Fatalf("baseline test %d unexpectedly stalled", i)
		}
	}
	baseDur := time.Since(baseStart)

	// 2. Clock on (MODE_TEST) with KEPLOY_PROVEN unset and an active background
	//    connection holding an unanswered call across all 50 tests.
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})
	if p.keepsConnections() {
		t.Fatalf("keepsConnections() must be false when KEPLOY_PROVEN is unset")
	}
	c1, s1 := net.Pipe()
	defer func() { _ = c1.Close(); _ = s1.Close() }()
	_, tracked := p.acceptedConn(context.Background(), s1)
	if tracked == nil {
		t.Fatalf("acceptedConn in MODE_TEST must track connection for clock pre-jump wait")
	}
	defer func() {
		if tracked.t != nil {
			tracked.t.forget(tracked)
		}
	}()

	bgHold := tracked.Hold()
	defer func() {
		if bgHold != nil {
			bgHold()
		}
	}()

	// p.inflight.conns MUST stay empty when KEPLOY_PROVEN is unset.
	p.inflight.mu.Lock()
	inflightCount := len(p.inflight.conns)
	p.inflight.mu.Unlock()
	if inflightCount != 0 {
		t.Fatalf("p.inflight.conns has %d entries with KEPLOY_PROVEN unset; want 0 (clock must use its own counter)", inflightCount)
	}
	if pending, _ := p.InFlightState(true); pending != 0 {
		t.Fatalf("p.InFlightState(true) = %d with KEPLOY_PROVEN unset; want 0", pending)
	}

	clockStart := time.Now()
	stalledTests := 0
	for i := 0; i < 50; i++ {
		if simulateWindowClose(p, 20*time.Millisecond) {
			stalledTests++
		}
	}
	clockDur := time.Since(clockStart)
	if stalledTests > 0 {
		t.Fatalf("clock-on window close stalled on %d/50 tests (clockDur=%v vs baseline=%v); settleBeforeWindowClose must not activate without KEPLOY_PROVEN", stalledTests, clockDur, baseDur)
	}
	if clockDur > baseDur+25*time.Millisecond {
		t.Fatalf("50-test window close time regressed: clockDur=%v vs baseline=%v", clockDur, baseDur)
	}

	// 3. Meanwhile, WaitProxyInFlight (used before monotonic clock jump) MUST
	//    still observe the active call on the clock's own counter, and drop to 0
	//    once the call is answered and the handler returns to Read().
	if n, timedOut := p.WaitProxyInFlight(context.Background(), 60*time.Millisecond); n != 1 || !timedOut {
		t.Fatalf("WaitProxyInFlight while call held: got (n=%d timedOut=%v), want (1, true)", n, timedOut)
	}
	bgHold()
	bgHold = nil
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 16)
		_, _ = tracked.Read(buf)
	}()
	time.Sleep(10 * time.Millisecond)
	if n, timedOut := p.WaitProxyInFlight(context.Background(), 500*time.Millisecond); n != 0 || timedOut {
		t.Fatalf("WaitProxyInFlight after answer+Read: got (n=%d timedOut=%v), want (0, false)", n, timedOut)
	}
	_ = c1.Close()
	<-readDone

	// 4. With KEPLOY_PROVEN=1, p.inflight.conns IS populated as before, and
	//    WaitProxyInFlight still waits on it.
	t.Setenv(provenswitch.Env, "1")
	pProven := &Proxy{}
	pProven.setSession(&agent.Session{Mode: models.MODE_TEST})
	pc, ps := net.Pipe()
	defer func() { _ = pc.Close(); _ = ps.Close() }()
	_, pt := pProven.acceptedConn(context.Background(), ps)
	if pt == nil {
		t.Fatalf("acceptedConn with KEPLOY_PROVEN=1 must return trackedConn")
	}
	defer pProven.inflight.forget(pt)
	pHold := pt.Hold()
	if pending, _ := pProven.InFlightState(true); pending != 1 {
		t.Fatalf("KEPLOY_PROVEN=1 InFlightState(true) = %d; want 1", pending)
	}
	if n, timedOut := pProven.WaitProxyInFlight(context.Background(), 60*time.Millisecond); n != 1 || !timedOut {
		t.Fatalf("KEPLOY_PROVEN=1 WaitProxyInFlight while held: got (n=%d timedOut=%v), want (1, true)", n, timedOut)
	}
	pHold()
	pReadDone := make(chan struct{})
	go func() {
		defer close(pReadDone)
		buf := make([]byte, 16)
		_, _ = pt.Read(buf)
	}()
	time.Sleep(10 * time.Millisecond)
	if n, timedOut := pProven.WaitProxyInFlight(context.Background(), 500*time.Millisecond); n != 0 || timedOut {
		t.Fatalf("KEPLOY_PROVEN=1 WaitProxyInFlight after release: got (n=%d timedOut=%v), want (0, false)", n, timedOut)
	}
	_ = pc.Close()
	<-pReadDone
}

func TestWaitProxyInFlight_DescribesHoldingConnections(t *testing.T) {
	t.Setenv(provenswitch.Env, "")
	p := &Proxy{logger: zap.NewNop()}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})

	c1, s1 := net.Pipe()
	defer func() { _ = c1.Close(); _ = s1.Close() }()
	_, tracked := p.acceptedConn(context.Background(), s1)
	if tracked == nil {
		t.Fatal("acceptedConn in MODE_TEST must return trackedConn")
	}
	defer tracked.forget()
	tracked.setTraceDst("10.0.0.5:27017")
	tracked.setTraceStage("mongo_v2")
	rel := tracked.Hold()
	defer rel()

	holders := p.describeClockInFlightHolders(time.Now())
	if len(holders) != 1 {
		t.Fatalf("describeClockInFlightHolders = %v, want 1 entry", holders)
	}
	h := holders[0]
	for _, want := range []string{"stage=mongo_v2", "dst=10.0.0.5:27017", "held=1", "reading=0", "idle=0"} {
		if !strings.Contains(h, want) {
			t.Fatalf("holder description %q missing %q", h, want)
		}
	}
	if n, timedOut := p.WaitProxyInFlight(context.Background(), 30*time.Millisecond); n != 1 || !timedOut {
		t.Fatalf("WaitProxyInFlight = (%d, %v), want (1, true)", n, timedOut)
	}
}

// TestWaitProxyInFlight_MarkIdleIgnoresUntakenSocketBytesAndDropsAtAnswer
// reproduces the exact P13248 B4 failure where an SQS TLS ReceiveMessage
// long-poll called integrations.MarkIdle(ctx) (idle=1) while 24 unread TLS
// bytes remained in the kernel TCP receive buffer (untaken=24), stalling
// WaitProxyInFlight for the full 2s cap, and verifies that non-held calls drop
// out of clock in-flight as soon as their answer is written.
func TestWaitProxyInFlight_MarkIdleIgnoresUntakenSocketBytesAndDropsAtAnswer(t *testing.T) {
	t.Run("mark_idle_with_untaken_socket_bytes_zero_ms", func(t *testing.T) {
		t.Setenv(provenswitch.Env, "")
		p := &Proxy{}
		p.setSession(&agent.Session{Mode: models.MODE_TEST})

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() { _ = ln.Close() }()

		accepted := make(chan net.Conn, 1)
		go func() {
			c, aerr := ln.Accept()
			if aerr == nil {
				accepted <- c
			}
		}()

		client, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = client.Close() }()

		rawSrv := <-accepted
		defer func() { _ = rawSrv.Close() }()

		_, tracked := p.acceptedConn(context.Background(), rawSrv)
		if tracked == nil {
			t.Fatal("acceptedConn in MODE_TEST must return trackedConn")
		}
		defer tracked.forget()

		// Send 64-byte request + 24 extra bytes (like a 24-byte TLS record left
		// unread in the kernel socket while SQS sleeps in MarkIdle).
		req := make([]byte, 64)
		extra := make([]byte, 24)
		if _, err := client.Write(append(req, extra...)); err != nil {
			t.Fatalf("client write: %v", err)
		}

		// Parser reads only the 64-byte request, leaving 24 bytes untaken in
		// the kernel socket buffer, then parks in MarkIdle(ctx).
		buf := make([]byte, 64)
		readTotal := 0
		for readTotal < 64 {
			n, rerr := tracked.Read(buf[readTotal:])
			if rerr != nil {
				t.Fatalf("server read: %v", rerr)
			}
			readTotal += n
		}
		// Give loopback TCP stack a moment so TCP_INFO reflects all 88 received bytes.
		time.Sleep(15 * time.Millisecond)

		relIdle := integrations.MarkIdle(integrations.WithRequestHolder(context.Background(), tracked))
		defer relIdle()

		start := time.Now()
		n, timedOut := p.WaitProxyInFlight(context.Background(), 80*time.Millisecond)
		if n != 1 || !timedOut {
			t.Fatalf("abandoned MarkIdle conn with 24 unread bytes must stay visible (not hidden): got (n=%d timedOut=%v dur=%v), want (1, true)", n, timedOut, time.Since(start))
		}
		// Once the parser consumes the 24-byte close_notify + EOF and exits
		// (forgetting the closed connection), clock in-flight drops to 0 immediately.
		rest := make([]byte, 24)
		for got := 0; got < 24; {
			rn, rerr := tracked.Read(rest[got:])
			if rerr != nil {
				t.Fatalf("drain 24 bytes: %v", rerr)
			}
			got += rn
		}
		tracked.forget()
		start = time.Now()
		n, timedOut = p.WaitProxyInFlight(context.Background(), 250*time.Millisecond)
		if n != 0 || timedOut || time.Since(start) > 50*time.Millisecond {
			t.Fatalf("after draining close_notify and forgetting closed conn: got (n=%d timedOut=%v dur=%v), want (0, false, <50ms)", n, timedOut, time.Since(start))
		}
	})

	t.Run("drops_in_flight_at_answer_write_unless_held", func(t *testing.T) {
		t.Setenv(provenswitch.Env, "")
		p := &Proxy{}
		p.setSession(&agent.Session{Mode: models.MODE_TEST})

		c1, s1 := net.Pipe()
		defer func() { _ = c1.Close(); _ = s1.Close() }()
		_, tracked := p.acceptedConn(context.Background(), s1)
		if tracked == nil {
			t.Fatal("acceptedConn in MODE_TEST must return trackedConn")
		}
		defer tracked.forget()

		// Client writes request; server reads it and has NOT written answer yet.
		go func() {
			_, _ = c1.Write([]byte("REQ1"))
		}()
		buf := make([]byte, 16)
		if _, err := tracked.Read(buf); err != nil {
			t.Fatalf("read REQ1: %v", err)
		}
		if n, timedOut := p.WaitProxyInFlight(context.Background(), 40*time.Millisecond); n != 1 || !timedOut {
			t.Fatalf("before answer write: got (n=%d timedOut=%v), want (1, true)", n, timedOut)
		}

		// Server writes answer WITHOUT re-entering Read() yet: clock counter
		// drops immediately at the answer.
		ansDone := make(chan struct{})
		go func() {
			defer close(ansDone)
			rb := make([]byte, 16)
			_, _ = c1.Read(rb)
		}()
		if _, err := tracked.Write([]byte("RESP1")); err != nil {
			t.Fatalf("write RESP1: %v", err)
		}
		<-ansDone

		start := time.Now()
		n, timedOut := p.WaitProxyInFlight(context.Background(), 250*time.Millisecond)
		elapsed := time.Since(start)
		if n != 0 || timedOut || elapsed > 50*time.Millisecond {
			t.Fatalf("after answer write: got (n=%d timedOut=%v dur=%v), want (0, false, <50ms)", n, timedOut, elapsed)
		}

		// While Hold() is active (e.g. multi-round TLS handshake), a Write()
		// MUST NOT clear in-flight until Hold() is released.
		hsRel := tracked.Hold()
		go func() {
			rb := make([]byte, 16)
			_, _ = c1.Read(rb)
		}()
		if _, err := tracked.Write([]byte("SERVER_HELLO")); err != nil {
			t.Fatalf("write SERVER_HELLO: %v", err)
		}
		if n, timedOut := p.WaitProxyInFlight(context.Background(), 40*time.Millisecond); n != 1 || !timedOut {
			t.Fatalf("held handshake after intermediate write: got (n=%d timedOut=%v), want (1, true)", n, timedOut)
		}
		hsRel()
		if n, timedOut := p.WaitProxyInFlight(context.Background(), 100*time.Millisecond); n != 0 || timedOut {
			t.Fatalf("after handshake release + answered: got (n=%d timedOut=%v), want (0, false)", n, timedOut)
		}
	})
}

func TestWaitIdle_PreJumpWakeCumulativeAndPeerClose(t *testing.T) {
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})

	t.Run("cumulative_jumps_wake_before_app_timeout_and_hold_until_write", func(t *testing.T) {
		c1, s1 := net.Pipe()
		defer func() { _ = c1.Close(); _ = s1.Close() }()
		_, tracked := p.acceptedConn(context.Background(), s1)
		if tracked == nil {
			t.Fatal("acceptedConn in MODE_TEST must return trackedConn")
		}
		defer tracked.forget()

		// Simulate an incoming 20s SQS long-poll request read by parser.
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			buf := make([]byte, 16)
			_, _ = tracked.Read(buf)
		}()
		if _, err := c1.Write([]byte("POLL")); err != nil {
			t.Fatalf("write POLL: %v", err)
		}
		<-readDone

		// Parser enters shared integrations.WaitIdle for 19.5s.
		ctx := integrations.WithRequestHolder(context.Background(), tracked)
		writeGate := make(chan struct{})
		waitRes := make(chan bool, 1)
		go func() {
			early := integrations.WaitIdle(ctx, tracked, 19500*time.Millisecond)
			waitRes <- early
			if !early {
				<-writeGate
				_, _ = tracked.Write([]byte("EMPTY_POLL"))
			}
		}()
		// Allow WaitIdle to register.
		time.Sleep(25 * time.Millisecond)

		// Jump 1 (+10s): remaining 19.5s > 10s, so WaitIdle survives and
		// shifts its virtual deadline down by 10s (to ~9.5s remaining).
		if woke := p.WakeIdleWaitsForJump(10 * time.Second); woke != 0 {
			t.Fatalf("jump 1 (+10s): woke=%d, want 0", woke)
		}
		if n, timedOut := p.WaitProxyInFlight(context.Background(), 50*time.Millisecond); n != 0 || timedOut {
			t.Fatalf("idle poll after non-waking jump 1: got (n=%d timedOut=%v), want (0, false)", n, timedOut)
		}

		// Jump 2 (+12s): cumulative 10s + 12s = 22s >= 19.5s -> MUST wake now!
		if woke := p.WakeIdleWaitsForJump(12 * time.Second); woke != 1 {
			t.Fatalf("jump 2 (+12s): woke=%d, want 1", woke)
		}
		select {
		case early := <-waitRes:
			if early {
				t.Fatal("pre-jump wake returned endedEarly=true, want false so parser writes empty poll")
			}
		case <-time.After(300 * time.Millisecond):
			t.Fatal("WaitIdle did not wake promptly on cumulative jump 2")
		}

		// While the woken parser has not written its response yet, wakingForJump
		// MUST keep WaitProxyInFlight waiting so the jump never races the answer.
		if n := p.clockInFlightPending(); n != 1 {
			t.Fatalf("wakingForJump before Write: clockInFlightPending=%d, want 1", n)
		}

		// Release the parser write and read the response on the client side.
		respCh := make(chan string, 1)
		go func() {
			buf := make([]byte, 32)
			n, _ := c1.Read(buf)
			respCh <- string(buf[:n])
		}()
		close(writeGate)

		start := time.Now()
		if n, timedOut := p.WaitProxyInFlight(context.Background(), 500*time.Millisecond); n != 0 || timedOut {
			t.Fatalf("after woken parser wrote empty poll: got (n=%d timedOut=%v dur=%v), want (0, false)", n, timedOut, time.Since(start))
		}
		if got := <-respCh; got != "EMPTY_POLL" {
			t.Fatalf("client got %q, want EMPTY_POLL", got)
		}
	})

	t.Run("tcp_peer_close_exits_early", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() { _ = ln.Close() }()
		srvCh := make(chan net.Conn, 1)
		go func() {
			if c, aerr := ln.Accept(); aerr == nil {
				srvCh <- c
			}
		}()
		cli, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		srv := <-srvCh
		defer func() { _ = srv.Close() }()

		_, tracked := p.acceptedConn(context.Background(), srv)
		defer tracked.forget()
		ctx := integrations.WithRequestHolder(context.Background(), tracked)

		resCh := make(chan bool, 1)
		go func() {
			resCh <- integrations.WaitIdle(ctx, tracked, 15*time.Second)
		}()
		time.Sleep(25 * time.Millisecond)

		start := time.Now()
		if tc, ok := cli.(*net.TCPConn); ok {
			_ = tc.SetLinger(0)
		}
		_ = cli.Close()
		select {
		case early := <-resCh:
			if !early {
				t.Fatal("TCP peer reset returned endedEarly=false, want true")
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("TCP peer reset took %v, want <500ms", elapsed)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("WaitIdle did not exit promptly after TCP peer reset")
		}
	})
}

// TestWaitProxyInFlightForJump_LongPollStartedDuringWaitGetsEmptyAnswerBeforeJump
// proves INBOX 22:19 #2 (P13256 sole Client.Timeout on post-client-v1-mcp-9):
//  1. When a long poll (integrations.WaitIdle) starts DURING an active
//     WaitProxyInFlight wait (after the entry WakeIdleWaitsForJump already ran),
//     a second pre-return wake inside the same jump wakes it and waits for it
//     to write its recorded empty answer BEFORE returning to the caller.
//  2. A surviving idle wait whose remaining time exceeds jumpDelta is shifted
//     at most ONCE per jump (per-jump jumpSeq), never double-shifted by the
//     pre-return re-wake.
func TestWaitProxyInFlightForJump_LongPollStartedDuringWaitGetsEmptyAnswerBeforeJump(t *testing.T) {
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})

	runJumpWait := func(ctx context.Context, maxWait, jumpDelta time.Duration) (int, bool) {
		if jw, ok := any(p).(interface {
			WaitProxyInFlightForJump(context.Context, time.Duration, time.Duration) (int, bool)
		}); ok {
			return jw.WaitProxyInFlightForJump(ctx, maxWait, jumpDelta)
		}
		// Base behavior on aef0e036aa (routes/scope.go): single entry wake
		// followed by WaitProxyInFlight with no pre-return re-wake.
		p.WakeIdleWaitsForJump(jumpDelta)
		return p.WaitProxyInFlight(ctx, maxWait)
	}

	t.Run("long_poll_started_during_wait_writes_empty_answer_before_jump", func(t *testing.T) {
		// Conn 1: holds an active handshake for 150ms.
		c1, s1 := net.Pipe()
		defer func() { _ = c1.Close(); _ = s1.Close() }()
		_, tracked1 := p.acceptedConn(context.Background(), s1)
		defer tracked1.forget()
		hsRel := tracked1.Hold()
		go func() {
			buf := make([]byte, 16)
			_, _ = tracked1.Read(buf)
		}()

		// Conn 2: represents an SQS ReceiveMessage that starts DURING the wait.
		c2, s2 := net.Pipe()
		defer func() { _ = c2.Close(); _ = s2.Close() }()
		_, tracked2 := p.acceptedConn(context.Background(), s2)
		defer tracked2.forget()

		waitCtx, cancelWait := context.WithCancel(context.Background())
		defer cancelWait()

		gotEmptyBeforeReturn := make(chan string, 1)
		pollDone := make(chan bool, 1)

		// Start the pre-jump wait for a +384s jump (like post-client-v1-mcp-9).
		jumpDone := make(chan struct{})
		var gotN int
		var gotTimedOut bool
		go func() {
			defer close(jumpDone)
			gotN, gotTimedOut = runJumpWait(context.Background(), 2*time.Second, 384*time.Second)
		}()

		// At +40ms (DURING the wait, after entry wake ran), Conn 2 receives a
		// fresh SQS ReceiveMessage and enters WaitIdle(19.5s).
		time.Sleep(40 * time.Millisecond)
		go func() {
			buf := make([]byte, 16)
			_, _ = tracked2.Read(buf)
			ctx2 := integrations.WithRequestHolder(waitCtx, tracked2)
			early := integrations.WaitIdle(ctx2, tracked2, 19500*time.Millisecond)
			if !early {
				_, _ = tracked2.Write([]byte("EMPTY_SQS_POLL"))
			}
			pollDone <- early
		}()
		if _, err := c2.Write([]byte("RECV_MSG")); err != nil {
			t.Fatalf("write RECV_MSG: %v", err)
		}
		go func() {
			buf := make([]byte, 32)
			n, err := c2.Read(buf)
			if err == nil && n > 0 {
				gotEmptyBeforeReturn <- string(buf[:n])
			}
		}()

		// Release Conn 1's handshake at +150ms.
		time.Sleep(110 * time.Millisecond)
		hsRel()

		<-jumpDone
		if gotN != 0 || gotTimedOut {
			t.Fatalf("runJumpWait = (n=%d timedOut=%v), want (0, false)", gotN, gotTimedOut)
		}

		// The empty SQS poll response MUST already be delivered BEFORE the jump proceeds.
		select {
		case resp := <-gotEmptyBeforeReturn:
			if resp != "EMPTY_SQS_POLL" {
				t.Fatalf("got %q, want EMPTY_SQS_POLL", resp)
			}
		case <-time.After(50 * time.Millisecond):
			cancelWait()
			<-pollDone
			t.Fatal("long poll started DURING pre-jump wait did NOT receive its empty answer before jump returned")
		}
		if early := <-pollDone; early {
			t.Fatal("woken long poll returned endedEarly=true, want false")
		}
	})

	t.Run("surviving_poll_is_not_double_shifted_within_one_jump", func(t *testing.T) {
		c1, s1 := net.Pipe()
		defer func() { _ = c1.Close(); _ = s1.Close() }()
		_, tracked1 := p.acceptedConn(context.Background(), s1)
		defer tracked1.forget()
		hsRel := tracked1.Hold()
		go func() {
			buf := make([]byte, 16)
			_, _ = tracked1.Read(buf)
		}()

		c2, s2 := net.Pipe()
		defer func() { _ = c2.Close(); _ = s2.Close() }()
		_, tracked2 := p.acceptedConn(context.Background(), s2)
		defer tracked2.forget()

		waitCtx, cancelWait := context.WithCancel(context.Background())
		defer cancelWait()

		pollDone := make(chan bool, 1)
		go func() {
			ctx2 := integrations.WithRequestHolder(waitCtx, tracked2)
			early := integrations.WaitIdle(ctx2, tracked2, 19500*time.Millisecond)
			if !early {
				_, _ = tracked2.Write([]byte("EMPTY_2"))
			}
			pollDone <- early
		}()
		time.Sleep(25 * time.Millisecond)

		// Jump 1 (+11s) with an 80ms handshake in flight: entry + pre-return
		// passes must NOT double-shift (2 * 11s = 22s >= 19.5s would wrongly wake!).
		go func() {
			time.Sleep(80 * time.Millisecond)
			hsRel()
		}()
		n, timedOut := runJumpWait(context.Background(), 2*time.Second, 11*time.Second)
		if n != 0 || timedOut {
			t.Fatalf("jump 1 (+11s): got (n=%d timedOut=%v), want (0, false)", n, timedOut)
		}
		select {
		case early := <-pollDone:
			t.Fatalf("surviving 19.5s poll was wrongly woken during single +11s jump (double-shifted! early=%v)", early)
		case <-time.After(30 * time.Millisecond):
		}

		// Jump 2 (+11s): cumulative 11s + 11s = 22s >= 19.5s -> MUST wake now.
		respCh := make(chan string, 1)
		go func() {
			buf := make([]byte, 32)
			nr, _ := c2.Read(buf)
			respCh <- string(buf[:nr])
		}()
		n, timedOut = runJumpWait(context.Background(), 2*time.Second, 11*time.Second)
		if n != 0 || timedOut {
			t.Fatalf("jump 2 (+11s): got (n=%d timedOut=%v), want (0, false)", n, timedOut)
		}
		if got := <-respCh; got != "EMPTY_2" {
			t.Fatalf("jump 2 resp = %q, want EMPTY_2", got)
		}
		if early := <-pollDone; early {
			t.Fatal("jump 2 returned endedEarly=true, want false")
		}
	})
}

func makeSelfSignedTLSConfig(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	return &tls.Config{Certificates: []tls.Certificate{cert}}, &tls.Config{InsecureSkipVerify: true}
}

// TestWaitIdle_HalfClosedFIN_StillDeliversFullAnswer proves INBOX 01:59 #3 (e)
// Fix-along 1: a half-closed client (CloseWrite / plain TCP FIN, e.g. Node
// socket.end(req)) waiting on a delay fault MUST NOT cancel WaitIdle early;
// WaitIdle completes (endedEarly=false) and delivers the full response as in
// v3.13.23, while a TCP RST (SetLinger(0)+Close) still cancels promptly.
func TestWaitIdle_HalfClosedFIN_StillDeliversFullAnswer(t *testing.T) {
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	srvCh := make(chan net.Conn, 1)
	go func() {
		if c, aerr := ln.Accept(); aerr == nil {
			srvCh <- c
		}
	}()
	cliRaw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	cli := cliRaw.(*net.TCPConn)
	defer func() { _ = cli.Close() }()
	srv := <-srvCh
	defer func() { _ = srv.Close() }()

	_, tracked := p.acceptedConn(context.Background(), srv)
	defer tracked.forget()
	ctx := integrations.WithRequestHolder(context.Background(), tracked)

	// Client sends request and half-closes its write side (plain TCP FIN).
	if _, err := cli.Write([]byte("REQ")); err != nil {
		t.Fatalf("cli.Write: %v", err)
	}
	if err := cli.CloseWrite(); err != nil {
		t.Fatalf("cli.CloseWrite: %v", err)
	}
	reqBuf := make([]byte, 3)
	if _, err := io.ReadFull(tracked, reqBuf); err != nil {
		t.Fatalf("read REQ: %v", err)
	}

	const delay = 120 * time.Millisecond
	start := time.Now()
	early := integrations.WaitIdle(ctx, tracked, delay)
	elapsed := time.Since(start)
	if early {
		t.Fatalf("half-closed client (plain FIN) wrongly cancelled WaitIdle early after %v", elapsed)
	}
	if elapsed < 80*time.Millisecond {
		t.Fatalf("WaitIdle returned too fast (%v < 80ms) for half-closed client", elapsed)
	}
	const wantResp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK"
	if _, err := tracked.Write([]byte(wantResp)); err != nil {
		t.Fatalf("tracked.Write: %v", err)
	}
	_ = srv.Close()
	got, err := io.ReadAll(cli)
	if err != nil {
		t.Fatalf("cli ReadAll: %v", err)
	}
	if string(got) != wantResp {
		t.Fatalf("half-closed client got %q, want %q", string(got), wantResp)
	}
}

// TestWaitIdle_TLS_DoesNotConsumePipelinedByte proves INBOX 01:59 #3 (e)
// Fix-along 2: WaitIdle over a *tls.Conn MUST NOT read and discard a byte
// from the TLS stream when the client pipelines a subsequent request during
// the delay.
func TestWaitIdle_TLS_DoesNotConsumePipelinedByte(t *testing.T) {
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})
	srvTLS, cliTLS := makeSelfSignedTLSConfig(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	srvCh := make(chan *tls.Conn, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr != nil {
			return
		}
		_, tracked := p.acceptedConn(context.Background(), c)
		tc := tls.Server(tracked, srvTLS)
		if herr := tc.Handshake(); herr == nil {
			srvCh <- tc
		}
	}()

	cliRaw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	cli := tls.Client(cliRaw, cliTLS)
	defer func() { _ = cli.Close() }()
	if err := cli.Handshake(); err != nil {
		t.Fatalf("client TLS handshake: %v", err)
	}
	srv := <-srvCh
	defer func() { _ = srv.Close() }()

	const pipelined = "PIPELINED_NEXT_REQUEST_PAYLOAD"
	go func() {
		time.Sleep(25 * time.Millisecond)
		_, _ = cli.Write([]byte(pipelined))
	}()

	early := integrations.WaitIdle(context.Background(), srv, 90*time.Millisecond)
	if early {
		t.Fatal("WaitIdle over TLS returned endedEarly=true on pipelined client write, want false")
	}

	_ = srv.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, len(pipelined))
	if _, err := io.ReadFull(srv, buf); err != nil {
		t.Fatalf("read pipelined TLS payload after WaitIdle: %v", err)
	}
	if string(buf) != pipelined {
		t.Fatalf("TLS pipelined payload corrupted/truncated: got %q, want %q", string(buf), pipelined)
	}
}

// TestWaitProxyInFlightForJump_TenIdlePollingConns_NoQuiesceStall proves
// INBOX 01:59 #3 (e) Fix-along 3: 10 idle generic/SQL Server connections
// polling Read every 10ms with pending==0 MUST NOT continuously reset the 5ms
// quiesce window and stall WaitProxyInFlightForJump to its maxWait cap.
func TestWaitProxyInFlightForJump_TenIdlePollingConns_NoQuiesceStall(t *testing.T) {
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})

	stopPoll := make(chan struct{})
	var wg sync.WaitGroup
	// 10 idle connections polling Read with 10ms read deadlines (staggered 1ms
	// apart, matching generic/SQL Server decode.go:26 poll loops).
	for i := 0; i < 10; i++ {
		c, s := net.Pipe()
		_, tr := p.acceptedConn(context.Background(), s)
		defer tr.forget()
		defer func() { _ = c.Close(); _ = s.Close() }()
		relIdle := tr.MarkIdle()
		defer relIdle()
		wg.Add(1)
		go func(idx int, conn *trackedConn) {
			defer wg.Done()
			time.Sleep(time.Duration(idx) * time.Millisecond)
			var buf [16]byte
			for {
				select {
				case <-stopPoll:
					return
				default:
				}
				_ = conn.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
				_, _ = conn.Read(buf[:])
			}
		}(i, tr)
	}
	defer func() {
		close(stopPoll)
		wg.Wait()
	}()

	// 1 active call in flight that completes in 20ms, forcing WaitProxyInFlight
	// to enter the post-pending=0 handshakeQuiesce loop.
	cAct, sAct := net.Pipe()
	_, trAct := p.acceptedConn(context.Background(), sAct)
	defer trAct.forget()
	defer func() { _ = cAct.Close(); _ = sAct.Close() }()
	go func() {
		var sink [8]byte
		_, _ = cAct.Read(sink[:])
	}()
	rel := trAct.Hold()
	go func() {
		time.Sleep(20 * time.Millisecond)
		_, _ = trAct.Write([]byte("OK"))
		rel()
	}()

	start := time.Now()
	n, timedOut := p.WaitProxyInFlightForJump(context.Background(), 500*time.Millisecond, 5*time.Second)
	elapsed := time.Since(start)
	if n != 0 || timedOut {
		t.Fatalf("got (n=%d timedOut=%v elapsed=%v), want (0, false, <200ms)", n, timedOut, elapsed)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("10 idle polling conns stalled pre-jump quiesce wait: elapsed=%v (>200ms)", elapsed)
	}
}
