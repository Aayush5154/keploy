package proxy

import (
	"context"
	"net"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent"
	"go.keploy.io/server/v3/pkg/models"
)

func TestWaitProxyInFlight_HeldHandshakeAndIdleAndCap(t *testing.T) {
	p := &Proxy{}
	p.setSession(&agent.Session{Mode: models.MODE_TEST})

	if !p.tracksInFlight() {
		t.Fatalf("MODE_TEST must track accepted connections for pre-jump in-flight wait even when KEPLOY_PROVEN is unset")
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
	defer p.inflight.forget(tracked)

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
			p.inflight.forget(it)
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
		p.inflight.forget(consumerTracked)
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
