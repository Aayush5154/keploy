package proxy

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.keploy.io/server/v3/pkg/agent"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/util"
	"go.keploy.io/server/v3/pkg/matcher/learn"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

// The proxy's share of a test's end count, under the proven switch, and of a
// settled read of a test's misses for an agent started settling reads (design
// v14 §5.2; release1-cut §5.1 item 5). Once every connection the kernel
// completed to the proxy has been accepted (the agent's ProxyConns), the
// test's calls can still be in the proxy's hands in two ways:
//
//   - bytes the application sent that the proxy has not read: they wait in
//     an accepted socket, or a read has taken them from it and not returned
//     them yet (untaken);
//   - a request the proxy read and has not answered: the connection's handler
//     is working on it, not waiting for the application's next bytes.
//
// inflight keeps every accepted connection and tells, by events and counts
// only, when none holds either: a connection is settled when its handler is
// blocked reading it, or waits out an answer the dependency held idle
// (integrations.MarkIdle: a long poll that has caught up with the
// recording), its parser holds no request it read (integrations.HoldRequest:
// a parser that reads ahead is blocked reading while it still holds one), and
// no byte the application sent on it is untaken. Each change of a
// connection's state (a read begins or returns, a request is held or
// released, a mark that it cannot tell, or that it waits idle, is set or
// released, the connection closes) wakes whoever waits on Changed, so a wait
// never polls a clock. Progress, for
// the agent's watchdog, counts only the changes that move work: a read that
// returns bytes or ends the connection, a hold, a release, a mark or its
// release, an accept, a close. A read that waited out its deadline with
// nothing (a parser polling an idle connection) is no progress.
type idleWaitEntry struct {
	tc          *trackedConn
	deadline    time.Time
	wake        func()
	lastJumpSeq uint64
}

// proxyJumpSeq numbers pre-jump wake passes so re-running wakeIdleWaitsForJumpSeq
// before WaitProxyInFlightForJump returns wakes idle waits started during the
// wait without ever double-shifting surviving waits within the same jump.
var proxyJumpSeq atomic.Uint64

type inflight struct {
	mu    sync.Mutex
	conns map[*trackedConn]struct{}
	// sig is closed, and replaced, at every change.
	sig chan struct{}
	// progress counts the changes that move work, anywhere.
	progress atomic.Uint64
	// ids numbers the connections kept, for PendingProgress.
	ids atomic.Uint64
	// idleWaits tracks active idle dependency-time waits (RegisterIdleWait) so
	// WakeIdleWaitsForJump can synchronously wake those whose remaining delay
	// falls within an upcoming monotonic clock jump.
	idleWaitSeq uint64
	idleWaits   map[uint64]idleWaitEntry
}

// trackedConn is an accepted connection inflight keeps: its reads tell when
// its handler waits for the application.
type trackedConn struct {
	net.Conn
	t *inflight
	// id names it in PendingProgress.
	id uint64
	// progress counts what moved its own work: bytes read, a request held
	// or released, its close.
	progress atomic.Uint64
	// mu orders each change of reading, held, unknownFor, idle, delivered
	// and eof against the reads of them (view): a parser hands a request
	// from one to another (taken, then returned; busy, then held, then
	// reading on; busy, then marked, then reading on; marked, then busy;
	// busy, then idle, then busy), so no order of separate reads sees every
	// hand-off.
	mu sync.Mutex
	// reading counts the reads in progress: one is the handler waiting for
	// the application's next bytes.
	reading atomic.Int32
	// held counts the requests its parser read and holds, not yet answered
	// (Hold).
	held atomic.Int32
	// holdSeq numbers the holds its parser has taken (Hold), and holding is
	// the numbers of those not yet released; under mu. A parser that
	// answers several requests at once (HTTP/2's streams) releases each by
	// its own request, so a scope tells its own from those it read later
	// (scope.holds).
	holdSeq uint64
	holding map[uint64]struct{}
	// began and beganSeq are what its reads had delivered, and holdSeq, as
	// its latest read began with its close not begun (hasBegun: one has).
	// A parser reads on only once it holds each request it read, so every
	// request read from the bytes delivered before that read began was held
	// by then, numbered beganSeq or lower. waiting is the scopes' bounds
	// (holdBound) its reads have not yet begun past the cut of; under mu.
	began, beganSeq uint64
	hasBegun        bool
	waiting         []boundWait
	// floor is the holds its parser had taken by the time its reads reached
	// the cut of the latest test window's begin (inflight.beginWindow), or,
	// where one read spans that cut, as that read began (boundWait):
	// requests whose opening it read from bytes received before that window
	// began (an HTTP/2 or gRPC stream held from its opening frame), which a
	// scope cut later leaves out (holdBound.floor). nil: no window began
	// while it was kept, so each of its holds is of a request opened since.
	// Under mu.
	floor *holdBound
	// worker is the test worker's keploy instance the kernel stamped the
	// connection with, plus one, once its handler has read its pairing
	// (setWorker); 0 while it has not. Only its own worker's window begins
	// and scopes move or wait for it (inflight.of).
	worker atomic.Uint64
	// delivered counts the bytes its reads have returned, and eof says one
	// returned the end of the stream: changed with reading as a read
	// returns, under mu (returned), so a view never sees a read done whose
	// bytes it does not count, or bytes counted whose read is still in
	// progress.
	delivered atomic.Uint64
	eof       atomic.Bool
	// raw reads how many bytes the socket has received (untaken); nil for
	// a conn with no socket under it.
	raw syscall.RawConn
	// base is what the platform reads, as c is kept and before its handler
	// runs, that its later counts of what the socket received are taken
	// from (sockBase.read; on macOS, the application's first sequence
	// number).
	base sockBase
	// forgotten: its handler is done with it (forget).
	forgotten atomic.Bool
	// beforeClose, when set (by the accept, before the handler runs), runs
	// once as Close begins, while the socket can still be read
	// (pairbytes.go).
	beforeClose func()
	// pairUse, when set (by the accept, before the handler runs), counts
	// each read of it that moved bytes, and each write of bytes as it
	// begins, for the paired connection it is (pairedConn.used); pairRead,
	// set with it, counts the bytes its reads returned (pairedConn.read);
	// pairHoldPastFIN registers a handler's past-FIN hold so PairedBytesDrain
	// can release it once the application has stopped.
	pairUse         *atomic.Uint64
	pairRead        *atomic.Uint64
	pairHoldPastFIN func(func()) func()
	closeOnce       sync.Once
	// closing: its Close has begun. A read from then on is the close's own
	// (pairClosing reads through the TLS layer what the socket holds) or one
	// the close is ending, never its handler waiting for the application:
	// until its handler is done (forget), and its miss filed, it holds work.
	closing atomic.Bool
	// tlsLayer is the TLS layer the proxy serves the connection over, once
	// its handshake is done (HoldTLSLayer); nil for a plain one. Its close
	// reads through it what the socket still holds (pairClosing).
	tlsLayer atomic.Pointer[tls.Conn]
	// unknown names the protocol of a parser serving it that reads ahead
	// and does not mark what it holds (integrations.HoldsUnknown): whether
	// it holds a request cannot be told.
	unknown atomic.Pointer[string]
	// unknownFor counts the marks its parser holds that what it holds cannot
	// be told for now (MarkUnknown), and unknownWhat names the protocol of
	// the latest.
	unknownFor  atomic.Int32
	unknownWhat atomic.Pointer[string]
	// idle counts the marks its parser holds that it waits out an answer the
	// dependency held idle (MarkIdle): while one stands, a handler that is
	// not reading is no work of keploy's.
	idle atomic.Int32
	// settled is what its reads had delivered the last time its handler
	// held no request it read (as a read began, or a mark changed, with no
	// request held, its close not begun, and a read in progress or an idle
	// mark standing: busy's rule with nothing untaken), settledMarks
	// whether an unknown mark stood then, and hasSettled whether that ever
	// happened; under mu. A settle's scope reads them (scope): a handler
	// that went back to reading after its reads delivered every byte the
	// scope waits for had answered them, even when the application's next
	// request is already in the socket and no later view sees it idle.
	settled      uint64
	settledMarks bool
	hasSettled   bool
	// lost is the cut a settle's watchdog gave up at (scope.GiveUp): the
	// work up to it was charged to that settle, and no later scope waits
	// for it while its handler has not passed it (scope.leftOut); hasLost
	// says one stands. charged is how far its received bytes have been
	// charged to a test since (scope.Behind): from lost on, the calls the
	// application queued behind the lost work. Under mu.
	lost, charged uint64
	hasLost       bool
	// lostBound is the holds the work given up at lost covers (holdBound):
	// the bound of the settle that gave up; under mu.
	lostBound *holdBound
	// lostHolds are the holds a settle's watchdog gave up on where its cut
	// covered only those (scope.GiveUp on a bounded view): a parser that
	// holds each request until it answers it and reads on (HTTP/2's and
	// gRPC's streams) tells every later request apart, so no later scope
	// counts these (scopedView) and none leaves the connection out. Each
	// leaves as it is released; under mu.
	lostHolds map[uint64]struct{}
	// flights, under the proven switch, is the learn step's tracker its
	// requests are told to (learn.Flight): a read that returns bytes while
	// none is aloft lifts one (flight), and the first write after it lands
	// it, or ends it untold (EndUntold) if that write fails; its half-close
	// or its close, with it still aloft, ends it untold. Set when it is kept
	// (trackTold), before anything reads it; nil, nothing is told. fmu
	// orders the lift against the landing: a handler may read and write
	// from two goroutines. grounded: its close began, and no read lifts one
	// again (the close's own reads, pairClosing, are no request).
	flights  *learn.Tracker
	fmu      sync.Mutex
	flight   *learn.Flight
	grounded bool
	// hangUps counts the holds on a client's hang-up not yet told
	// (HoldHangUp): on a TLS handshake keploy makes over it, or while a
	// watch tells its going on to the app its call is live to.
	hangUps atomic.Int32
	// hangUpTold: its handler has told its client's hang-up on to the app
	// its call was live to (HangUpTold); under mu.
	hangUpTold bool
	// rxTracker, attached in MODE_TEST by newArrivalConn, asks Read to use
	// SO_TIMESTAMPNS/recvmsg on the first read of each request so the kernel
	// receive timestamp is stored in lastRxAt without bypassing inflight
	// tracking.
	rxTracker atomic.Pointer[arrivalTracker]
	lastRxAt  atomic.Int64

	// Diagnostic metadata for pre-jump in-flight wait logging (zero
	// allocation on the hot path; read only when a jump waits >=100ms or
	// hits the maxWait cap).
	acceptedAt   time.Time
	lastActiveAt atomic.Int64
	traceDst     atomic.Pointer[string]
	traceStage   atomic.Pointer[string]
	// answered is true once Write writes non-empty answer bytes for the latest
	// request on c, and cleared when Read returns new request bytes or Hold is
	// taken. Used only by clockBusyAt so clock pre-jump waits drop a non-held
	// call immediately at the answer without waiting for the parser loop to
	// re-enter Read.
	answered atomic.Bool
	// wakingForJump is true from the moment WakeIdleWaitsForJump wakes an
	// active idle wait on c until c writes its answer (or fails/closes), so
	// WaitProxyInFlight waits for the woken parser to emit its empty/delayed
	// answer before the monotonic clock jumps.
	wakingForJump atomic.Bool
}

func (c *trackedConn) attachRxTracker(a *arrivalTracker) {
	if c == nil || !rxTimestampsSupported || c.raw == nil {
		return
	}
	c.rxTracker.Store(a)
}

func (c *trackedConn) takeRxTimestamp() time.Time {
	if c == nil {
		return time.Time{}
	}
	if ns := c.lastRxAt.Swap(0); ns > 0 {
		return time.Unix(0, ns)
	}
	return time.Time{}
}

// track keeps conn, and returns it wrapped so its reads are seen.
func (t *inflight) track(conn net.Conn) *trackedConn { return t.trackTold(conn, nil) }

// trackTold is track of a connection whose requests are told to flights
// (trackedConn.flights; nil, to none).
func (t *inflight) trackTold(conn net.Conn, flights *learn.Tracker) *trackedConn {
	now := time.Now()
	tc := &trackedConn{Conn: conn, t: t, id: t.ids.Add(1), flights: flights, acceptedAt: now}
	tc.lastActiveAt.Store(now.UnixNano())
	initStage := "accepted"
	tc.traceStage.Store(&initStage)
	if sc, ok := conn.(syscall.Conn); ok {
		if raw, err := sc.SyscallConn(); err == nil {
			tc.raw = raw
			tc.base.read(raw)
		}
	}
	t.mu.Lock()
	if t.conns == nil {
		t.conns = map[*trackedConn]struct{}{}
	}
	t.conns[tc] = struct{}{}
	t.mu.Unlock()
	t.changed()
	return tc
}

// setWorker notes the test worker's keploy instance the kernel stamped tc
// with (0: none), read from its pairing.
func (tc *trackedConn) setWorker(instance uint32) {
	if tc != nil {
		tc.worker.Store(uint64(instance) + 1)
	}
}

// of is the connections kept now that are worker's: every one for worker 0
// (a run of one test process, whose windows are the run's). For a test
// worker, those its kernel stamp names, and, with unread, those whose
// pairing its handler has not read yet: a scope waits for one of those,
// which may be the worker's, where a window's begin leaves its cut alone,
// since moving it could take another worker's requests out of that
// worker's window.
func (t *inflight) of(worker uint32, unread bool) []*trackedConn {
	t.mu.Lock()
	defer t.mu.Unlock()
	conns := make([]*trackedConn, 0, len(t.conns))
	for tc := range t.conns {
		if worker != 0 {
			w := tc.worker.Load()
			if w != uint64(worker)+1 && (w != 0 || !unread) {
				continue
			}
		}
		conns = append(conns, tc)
	}
	return conns
}

// forget drops tc: its handler is done with it, and has filed whatever miss
// it returned (the proxy files it before the handler is done).
func (t *inflight) forget(tc *trackedConn) {
	if tc == nil || !tc.forgotten.CompareAndSwap(false, true) {
		return
	}
	tc.wakingForJump.Store(false)
	t.mu.Lock()
	delete(t.conns, tc)
	for id, e := range t.idleWaits {
		if e.tc == tc {
			delete(t.idleWaits, id)
		}
	}
	t.mu.Unlock()
	t.changed()
}

// forget drops tc from whichever inflight tracker owns it (p.inflight or
// p.clockInFlight).
func (tc *trackedConn) forget() {
	if tc != nil && tc.t != nil {
		tc.t.forget(tc)
	}
}

// changed is a change that moves work: progress, and a wake-up.
func (t *inflight) changed() {
	t.progress.Add(1)
	t.wake()
}

// wake wakes whoever waits on Changed, with no progress.
func (t *inflight) wake() {
	t.mu.Lock()
	if t.sig != nil {
		close(t.sig)
		t.sig = nil
	}
	t.mu.Unlock()
}

// Changed returns a channel that is closed at the next change. Take it before
// reading the state it guards.
func (t *inflight) Changed() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sig == nil {
		t.sig = make(chan struct{})
	}
	return t.sig
}

// Pending is how many accepted connections still hold work: untaken bytes,
// and, when answers is set (a replay, whose every answer is the proxy's own
// work), a request read and not yet answered: its handler is not blocked
// reading, or its parser holds one (Hold). In a record a request waits for
// its real server, which the end never waits on (verify-v14 M2): only untaken
// bytes count there.
func (t *inflight) Pending(answers bool) int {
	t.mu.Lock()
	conns := make([]*trackedConn, 0, len(t.conns))
	for tc := range t.conns {
		conns = append(conns, tc)
	}
	t.mu.Unlock()
	n := 0
	for _, tc := range conns {
		if tc.forgotten.Load() {
			continue
		}
		if tc.pending(answers) {
			n++
		}
	}
	return n
}

// pending reports whether c still holds work (Pending): its counts at one
// instant (view), then its socket (untaken), as State reads it.
func (c *trackedConn) pending(answers bool) bool {
	return c.busyAt(c.view(), answers)
}

// busyAt is busy for c's counts at one instant (v), read before its socket
// (untaken, hungUp). One whose client's hang-up was told on (HangUpTold)
// holds none.
func (c *trackedConn) busyAt(v connView, answers bool) bool {
	if v.hangUpTold {
		return false
	}
	return busy(c.untaken(v), answers, v.reading, v.held, v.idle, c.closing.Load()) || c.hungUp(v)
}

// busy is the rule Pending, State and PendingProgress read a connection by:
// it holds work when bytes the application sent on it are untaken, or, in a
// replay (answers), when its parser holds a request it read, its close has
// begun (closing: until its handler is done its miss may still be filed), or
// its handler is neither blocked reading nor waiting out an idle answer
// (MarkIdle). An idle mark never covers a close.
func busy(untaken uint64, answers bool, reading, held, idle int32, closing bool) bool {
	return untaken > 0 || (answers && (held > 0 || closing || (reading == 0 && idle == 0)))
}

// State is Pending and Unknown read as one view: how many accepted
// connections still hold work, and the protocols of those whose parser does
// not say, or says it cannot tell for now, what they hold (Unknown). A wait
// that read the two apart could see a connection unknown and not pending, then
// known and not pending, while between the reads its parser ended the state
// it could not tell (a moreToCome group's last frame read) and went on
// answering: neither read sees it pending, and the wait would call it
// settled. Within a connection, separate reads in any order miss a hand-off
// (busy to held to reading on, busy to marked, marked to busy): its counts
// are read at one instant (view), then its socket (untaken).
func (t *inflight) State(answers bool) (pending int, unknown []string) {
	t.mu.Lock()
	conns := make([]*trackedConn, 0, len(t.conns))
	for tc := range t.conns {
		conns = append(conns, tc)
	}
	t.mu.Unlock()
	seen := map[string]bool{}
	for _, tc := range conns {
		if tc.forgotten.Load() {
			continue
		}
		// The counts at one instant (view), then the socket (untaken): a
		// read that has taken a request from the socket counts as reading
		// until it returns, so the socket alone, or the counts alone, miss
		// it. Then the parser the proxy noted, which it notes before that
		// parser's first read (servedBy).
		v := tc.view()
		if tc.busyAt(v, answers) {
			pending++
		}
		if answers {
			if p := tc.unknown.Load(); p != nil {
				seen[*p] = true
			}
			if v.marks > 0 {
				if p := tc.unknownWhat.Load(); p != nil {
					seen[*p] = true
				}
			}
		}
	}
	if len(seen) > 0 {
		unknown = make([]string, 0, len(seen))
		for p := range seen {
			unknown = append(unknown, p)
		}
		sort.Strings(unknown)
	}
	return pending, unknown
}

// PendingProgress is, for each connection that holds work now (Pending), the
// count of what moved its own work: a wait whose pending connections' counts
// do not move is stuck, whatever moves elsewhere.
func (t *inflight) PendingProgress(answers bool) map[uint64]uint64 {
	t.mu.Lock()
	conns := make([]*trackedConn, 0, len(t.conns))
	for tc := range t.conns {
		conns = append(conns, tc)
	}
	t.mu.Unlock()
	out := map[uint64]uint64{}
	for _, tc := range conns {
		if tc.forgotten.Load() {
			continue
		}
		if tc.pending(answers) {
			out[tc.id] = tc.progress.Load()
		}
	}
	return out
}

// Unknown are the protocols of the connections, still kept, whose parser
// reads ahead and does not say which requests it holds, or says that for now
// it cannot tell (MarkUnknown): whether they hold one cannot be told, in a
// replay (answers). Sorted, each once.
func (t *inflight) Unknown(answers bool) []string {
	if !answers {
		return nil
	}
	t.mu.Lock()
	seen := map[string]bool{}
	for tc := range t.conns {
		if tc.forgotten.Load() {
			continue
		}
		if p := tc.unknown.Load(); p != nil {
			seen[*p] = true
		}
		if tc.unknownFor.Load() > 0 {
			if p := tc.unknownWhat.Load(); p != nil {
				seen[*p] = true
			}
		}
	}
	t.mu.Unlock()
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// servedBy notes the parser that serves c in a replay: one that reads ahead
// and does not mark what it holds leaves c's requests unknown.
func (c *trackedConn) servedBy(t integrations.IntegrationType, parser any) {
	if !integrations.HoldsUnknown(t, parser) {
		return
	}
	name := string(t)
	c.unknown.Store(&name)
	c.t.changed()
}

// flights is the learn step's tracker an accepted connection tells its
// requests to (learn.Flight), under the proven switch; nil without it.
func (p *Proxy) flights() *learn.Tracker {
	if !provenswitch.On() {
		return nil
	}
	return p.learnTracker
}

// Progress is the count of changes so far.
func (t *inflight) Progress() uint64 { return t.progress.Load() }

func (c *trackedConn) Read(b []byte) (int, error) {
	c.beginRead()
	c.t.wake()
	var (
		n    int
		err  error
		rxAt time.Time
	)
	if rxTimestampsSupported && len(b) > 0 {
		if at := c.rxTracker.Load(); at != nil && at.wantKernelRxAt() && c.raw != nil {
			n, rxAt, err = readRawConnWithRxTimestamp(c.raw, b)
			if n > 0 && !rxAt.IsZero() {
				c.lastRxAt.Store(rxAt.UnixNano())
			}
		} else {
			n, err = c.Conn.Read(b)
		}
	} else {
		n, err = c.Conn.Read(b)
	}
	if n > 0 {
		c.lift()
		c.noteUse()
		if c.pairRead != nil {
			c.pairRead.Add(uint64(n))
		}
	}
	c.returned(n, errors.Is(err, io.EOF))
	if n == 0 && (err == nil || isTimeout(err) || errors.Is(err, io.EOF)) {
		// Nothing came: a deadline waited out by a parser polling an idle
		// connection, or the end of one it reads again. No work moved.
		c.t.wake()
	} else {
		c.moved()
	}
	return n, err
}

// Write lands the request in flight (learn.Flight) before the answer's
// first bytes go out: the application cannot send the next request on
// what it read before the landing, on this connection or another, so a
// request that waited for the answer is never read as one aloft with it.
// A landing write that fails ends that request untold instead
// (learn.Flight.EndUntold): the application was not given its answer, so no
// serve in it is read as one it had before a later request. A later write that fails ends nothing: c cannot tell the rest of
// an answer from a write after it (the next request's, TLS's close_notify
// once the application read its answer and hung up), and a request whose
// answer is cut after its first write stays landed.
func (c *trackedConn) Write(b []byte) (int, error) {
	var f *learn.Flight
	if len(b) > 0 {
		f = c.land()
		// Counted before the bytes go out, as the landing is: the
		// application may read them, and its test end, before this
		// goroutine runs again (pairedConn.usedSinceEnd).
		c.noteUse()
	}
	n, err := c.Conn.Write(b)
	if err != nil {
		f.EndUntold()
		if c.t != nil && c.wakingForJump.Swap(false) {
			c.t.wake()
		}
	} else if n > 0 && c.t != nil {
		wasWaking := c.wakingForJump.Swap(false)
		if !c.answered.Swap(true) || wasWaking {
			c.t.wake()
		}
	}
	return n, err
}

// noteUse counts a read of c that moved bytes, or a write of bytes as it
// begins (pairUse).
func (c *trackedConn) noteUse() {
	if c.pairUse != nil {
		c.pairUse.Add(1)
	}
}

// lift is a read of c that returned bytes: the start of a request in
// flight, unless one is aloft (learn.Tracker.Lift).
func (c *trackedConn) lift() {
	if c.flights == nil {
		return
	}
	c.fmu.Lock()
	if c.flight == nil && !c.grounded {
		c.flight = c.flights.Lift()
	}
	c.fmu.Unlock()
}

// InFlight implements integrations.FlightCarrier: c's request aloft now, nil
// with none, or told to no tracker.
func (c *trackedConn) InFlight() *learn.Flight {
	if c.flights == nil {
		return nil
	}
	c.fmu.Lock()
	defer c.fmu.Unlock()
	return c.flight
}

var _ integrations.FlightCarrier = (*trackedConn)(nil)

// land ends c's request in flight, if one is aloft, as its answer starts
// to go out (learn.Flight.Land), and returns it; nil with none aloft.
func (c *trackedConn) land() *learn.Flight {
	if c.flights == nil {
		return nil
	}
	c.fmu.Lock()
	f := c.flight
	c.flight = nil
	c.fmu.Unlock()
	f.Land()
	return f
}

// endUntold ends c's request in flight, if one is aloft, as one keploy
// writes no answer to (learn.Flight.EndUntold): c closes, or half-closes,
// before its answer starts. ground too stops any later read lifting one.
func (c *trackedConn) endUntold(ground bool) {
	if c.flights == nil {
		return
	}
	c.fmu.Lock()
	f := c.flight
	c.flight = nil
	c.grounded = c.grounded || ground
	c.fmu.Unlock()
	f.EndUntold()
}

// beginRead counts a read of c in progress, and notes what c's reads had
// delivered and the holds its parser had taken as it began (began). It fixes
// each bound waiting for a read to begin past its cut (boundWait): a scope's
// at the holds taken by now, and a window's floor at the holds taken by now
// if the reads so far end at its cut, else (the read before this one spans
// it) at those taken as that read began.
func (c *trackedConn) beginRead() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reading.Add(1)
	if !c.closing.Load() {
		d, spannedFrom := c.delivered.Load(), c.beganSeq
		c.began, c.beganSeq, c.hasBegun = d, c.holdSeq, true
		kept := c.waiting[:0]
		for _, w := range c.waiting {
			switch {
			case d < w.cut:
				kept = append(kept, w)
			case w.floor && d > w.cut:
				w.b.seq, w.b.fixed = spannedFrom, true
			default:
				w.b.seq, w.b.fixed = c.holdSeq, true
			}
		}
		clear(c.waiting[len(kept):])
		c.waiting = kept
	}
	c.noteSettled()
}

// count changes one of c's counts under c.mu (view).
func (c *trackedConn) count(n *atomic.Int32, delta int32) {
	c.mu.Lock()
	n.Add(delta)
	c.noteSettled()
	c.mu.Unlock()
}

// noteSettled notes, under c.mu, what c's reads have delivered when its
// handler holds no request it read (settled).
func (c *trackedConn) noteSettled() {
	if c.held.Load() == 0 && !c.closing.Load() && (c.reading.Load() > 0 || c.idle.Load() > 0) {
		c.settled, c.settledMarks, c.hasSettled = c.delivered.Load(), c.unknownFor.Load() > 0, true
	}
}

// returned is a read of c returning n bytes, and the end of the stream when
// eof: what it delivered is counted as it stops counting as a read in
// progress, at one instant (view).
func (c *trackedConn) returned(n int, eof bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n > 0 {
		c.delivered.Add(uint64(n))
		c.answered.Store(false)
		c.wakingForJump.Store(false)
		c.lastActiveAt.Store(time.Now().UnixNano())
	}
	if eof {
		c.eof.Store(true)
	}
	c.reading.Add(-1)
}

// connView is c's counts at one instant (view).
type connView struct {
	// reading, held, marks and idle are its reads in progress, held
	// requests, unknown marks and idle marks.
	reading, held, marks, idle int32
	// delivered is what its reads have returned, and eof whether one
	// returned the end of the stream.
	delivered uint64
	eof       bool
	// hangUps are its holds on a client's hang-up not yet told (HoldHangUp),
	// and hangUpTold whether one was told on to the app (HangUpTold).
	hangUps    int32
	hangUpTold bool
	// settled, settledMarks and hasSettled are its last note of holding
	// no request (trackedConn.settled).
	settled      uint64
	settledMarks bool
	hasSettled   bool
	// bounded: held counts only the holds a scope's cut covers (scopedView).
	bounded bool
	// answered: Write wrote non-empty answer bytes since the latest request read.
	answered bool
}

// view is c's counts, read at one instant.
func (c *trackedConn) view() connView {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.viewLocked()
}

func (c *trackedConn) viewLocked() connView {
	return connView{
		reading: c.reading.Load(), held: c.held.Load(), marks: c.unknownFor.Load(), idle: c.idle.Load(),
		delivered: c.delivered.Load(), eof: c.eof.Load(), hangUps: c.hangUps.Load(), hangUpTold: c.hangUpTold,
		settled: c.settled, settledMarks: c.settledMarks, hasSettled: c.hasSettled,
		answered: c.answered.Load(),
	}
}

// HoldHangUp implements pTls.HangUpHolder and util.HangUpTeller: until
// release, c holds work whenever its client is gone and the hang-up is not
// yet told (hungUp), in a record as in a replay. A test's end waits for it by
// events: release, as every change of c's, wakes whoever waits on Changed.
func (c *trackedConn) HoldHangUp() (release func()) {
	c.count(&c.hangUps, 1)
	c.t.changed()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.count(&c.hangUps, -1)
			c.moved()
		})
	}
}

// HangUpTold implements util.HangUpTeller: c's handler has told its
// client's hang-up on to the app its call was live to (the HTTP/1 ingress's
// watch of a live call's client), once c's socket held nothing but the
// client's end: every byte the client sent before it was read. What c holds
// from then on, the client's end and the app's answer no one is there to
// take, is no test's work: the exchange is not recorded and nothing asserts
// its answer, so a test's end that waited on it would prove nothing, and an
// app that ignores its client's going (a long poll quiet until its own
// timeout, a handler deaf to its request's context) would hold that end for
// good. c holds no work from then on (busyAt, scope.holds), in a record as in
// a replay, as a record's settle, which reads only untaken bytes, already
// held none for a client whose FIN its socket shows.
func (c *trackedConn) HangUpTold() {
	c.mu.Lock()
	c.hangUpTold = true
	c.mu.Unlock()
	c.moved()
}

// hungUp reports whether c, holding a client's hang-up not yet told (v's
// hangUps), shows its client gone: a read returned the end of the stream
// (v's eof), or its socket, read after v, has received the client's FIN or
// a reset (clientGone) -- one a read in progress may already have taken,
// its goroutine not run since. The socket not to be asked (its handler has
// closed it) shows nothing: that close follows the hang-up's telling, or is
// keploy's own.
func (c *trackedConn) hungUp(v connView) bool {
	if v.hangUps == 0 {
		return false
	}
	if v.eof {
		return true
	}
	if c.raw == nil {
		return false
	}
	_, state, ok := c.socketCounts(v)
	return ok && clientGone(state)
}

// holdBound is which of a connection's holds a scope's cut covers: those
// numbered seq or lower, once fixed. It is fixed as the first read of the
// connection begins with its reads past the cut (began): every request read
// from the bytes up to the cut was held by then. A hold taken later is of
// bytes received after the cut: a request the application made after the
// settle began, on a connection that answers several at once (HTTP/2's
// streams), which the settle does not wait for. Where one read spans the cut,
// a request from its bytes after the cut is held by then too, and the settle
// waits for it as well (boundWait). Under the connection's mu.
//
// floor, when set, is the connection's bound at the latest window's begin
// as the scope was cut (trackedConn.floor): the holds numbered floor.seq or
// lower are of requests opened before the test's window began, which are
// not the test's, and the scope leaves them out; a request read in the read
// that spans the window's begin is not under it. It is fixed by the time the
// scope's own bound is (its cut is no later), and while it is not, none is
// left out.
type holdBound struct {
	seq   uint64
	fixed bool
	floor *holdBound
}

// covers is whether hold seq is one b covers, b fixed: numbered b.seq or
// lower, and above its floor once that is fixed.
func (b *holdBound) covers(seq uint64) bool {
	var lo uint64
	if f := b.floor; f != nil && f.fixed {
		lo = f.seq
	}
	return lo < seq && seq <= b.seq
}

// boundWait is a bound its connection fixes as a read begins past cut
// (beginRead). A scope's bound (floor false) is fixed at the holds its
// parser had taken by then: every request read from the bytes up to the cut
// was held by then, and so may be one read with them from bytes after it
// (one read spans the cut), which the scope then waits for too. A window's
// floor (floor true) leaves out what it covers, so where one read spans its
// cut it is fixed at the holds taken as that read began: each was read from
// bytes before the cut. A stream whose opening frame was in that read, sent
// before the window began or after, is then the window's.
type boundWait struct {
	cut   uint64
	b     *holdBound
	floor bool
}

// cutNow is c's cut for a scope that begins now (what its socket has
// received), and the bound of the holds that cover it: fixed now if a read
// began at the cut and none has returned bytes since, else as the first read
// that begins past it does (beginRead).
func (c *trackedConn) cutNow() (cut uint64, b *holdBound) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cut = c.received(c.viewLocked())
	b = c.boundLocked(cut, false)
	b.floor = c.floor
	return cut, b
}

// boundLocked is, under c.mu, the bound of the holds that cover what c's
// socket had received at cut (cutNow), or a window's floor (boundWait).
func (c *trackedConn) boundLocked(cut uint64, floor bool) *holdBound {
	b := &holdBound{}
	if c.hasBegun && c.began >= cut {
		b.seq, b.fixed = c.beganSeq, true
	} else {
		c.waiting = append(c.waiting, boundWait{cut: cut, b: b, floor: floor})
	}
	return b
}

// beginWindow cuts, on every connection kept now, where a test's window
// begins (trackedConn.floor): a scope cut from now on leaves out the holds
// its parser had taken by the time its reads passed what its socket has
// received now, until the next window begins.
func (t *inflight) beginWindow(worker uint32) {
	for _, c := range t.of(worker, false) {
		c.mu.Lock()
		c.floor = c.boundLocked(c.received(c.viewLocked()), true)
		c.mu.Unlock()
	}
}

// scopedView is c's counts at one instant, its held count only the holds b
// covers once b is fixed: those above its floor (holdBound.floor).
func (c *trackedConn) scopedView(b *holdBound) connView {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.viewLocked()
	if b != nil && b.fixed {
		var n int32
		for seq := range c.holding {
			if _, lost := c.lostHolds[seq]; !lost && b.covers(seq) {
				n++
			}
		}
		v.held, v.bounded = n, true
	}
	return v
}

// moved is a change that moved c's own work: progress for c, and for all.
func (c *trackedConn) moved() {
	c.progress.Add(1)
	c.t.changed()
}

// Hold marks a request c's parser read and holds, not yet answered
// (integrations.RequestHolder); release unmarks it, once.
func (c *trackedConn) Hold() (release func()) {
	c.mu.Lock()
	c.holdSeq++
	seq := c.holdSeq
	if c.holding == nil {
		c.holding = map[uint64]struct{}{}
	}
	c.holding[seq] = struct{}{}
	c.held.Add(1)
	c.lastActiveAt.Store(time.Now().UnixNano())
	c.noteSettled()
	c.mu.Unlock()
	c.moved()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			delete(c.holding, seq)
			delete(c.lostHolds, seq)
			c.held.Add(-1)
			c.noteSettled()
			c.mu.Unlock()
			c.moved()
		})
	}
}

// MarkUnknown marks that, until release, whether c's parser holds a request
// cannot be told (integrations.UnknownMarker): a test's end that finds the
// mark leaves the test not verified, and does not wait for it. release
// unmarks it, once.
func (c *trackedConn) MarkUnknown(protocol string) (release func()) {
	c.unknownWhat.Store(&protocol)
	c.count(&c.unknownFor, 1)
	c.moved()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.count(&c.unknownFor, -1)
			c.moved()
		})
	}
}

// MarkIdle marks that, until release, c's parser waits out an answer the
// dependency held idle (integrations.IdleMarker): its handler, not reading,
// is no work of keploy's, and a test's end does not wait for it. release
// unmarks it, once.
func (c *trackedConn) MarkIdle() (release func()) {
	c.count(&c.idle, 1)
	c.moved()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.count(&c.idle, -1)
			c.moved()
		})
	}
}

// HoldPastFIN implements integrations.PastFINHolder: for a paired connection,
// it registers cancel so PairedBytesDrain ends a hold past the application's
// FIN once the application has stopped.
func (c *trackedConn) HoldPastFIN(cancel func()) (release func()) {
	if c.pairHoldPastFIN != nil {
		return c.pairHoldPastFIN(cancel)
	}
	return func() {}
}

// SyscallConn is the socket under c (syscall.Conn), for what reads the
// kernel's state of it (util.ReceivedNothing) or peeks at it (MSG_PEEK): c
// reads and writes through its own methods only. Nothing may take bytes from
// the socket through it: what c's reads do not return stays untaken, and c
// holds work, until the connection closes.
func (c *trackedConn) SyscallConn() (syscall.RawConn, error) {
	if c.raw == nil {
		return nil, errors.New("no socket under this connection")
	}
	return c.raw, nil
}

// Close closes the connection; it is kept until its handler is done
// (forget). A request still aloft is given no answer (endUntold), and no
// read lifts one again. A parser that closes the connection and then
// returns its miss (SQS's) has not filed the miss yet: until the proxy
// files it, the connection holds the test's work, as a handler not blocked
// reading does.
func (c *trackedConn) Close() error {
	c.endUntold(true)
	c.closing.Store(true)
	if c.beforeClose != nil {
		c.closeOnce.Do(c.beforeClose)
	}
	err := c.Conn.Close()
	c.moved()
	return err
}

// HoldTLSLayer keeps the TLS layer the proxy serves c over
// (pTls.TLSLayerHolder), for its close.
func (c *trackedConn) HoldTLSLayer(l *tls.Conn) { c.tlsLayer.Store(l) }

// CloseWrite forwards a half-close to the conn underneath: a request
// still aloft is given no answer on c (endUntold). A conn underneath that
// cannot half-close says so (util.ErrCannotHalfClose).
func (c *trackedConn) CloseWrite() error {
	c.endUntold(false)
	return util.CloseWriteIfPossible(c.Conn)
}

// NetConn is the conn c reads and writes through (the *tls.Conn convention),
// for what sets its socket's options or half-closes it. Nothing may read
// through it: a byte read past c's own Read stays untaken, and c holds work,
// until the connection closes.
func (c *trackedConn) NetConn() net.Conn { return c.Conn }

// untaken is how many bytes the application has sent on c that none of
// c's reads had returned by v (c's counts at one instant, read before it):
// those its socket holds, and those a read in progress has taken from it and
// not returned (its system call done, its goroutine not run since, which on a
// loaded host is as long as the scheduler makes it). The socket alone does not
// show those, and the counts show their read as one waiting for the
// application. They are what the socket has received in all (the kernel's
// count, read after v, so a read that returns between the two counts as
// untaken, never as neither: tcpi_bytes_received on Linux, the distance its
// next expected sequence number has come on macOS, socketCounts) less what v
// says the reads returned. Either count takes the application's FIN as one:
// it is taken off once the socket is in a state only a FIN it received leads
// to, or closed (reset, or closed as its FIN_WAIT2, CLOSING or LAST_ACK
// ended) after a read returned the stream's end (finCounted). In
// TCP_CLOSE with no end returned the kernel's counts do not tell the FIN from
// a byte (a TLS layer stops reading at the close_notify before it), so it
// counts as one until a read returns it or the handler closes the
// connection. An urgent byte (MSG_OOB), which no read returns, counts so too,
// until the connection closes. 0 for a conn with no socket under it, or whose
// socket its handler has closed (it cannot be asked).
func (c *trackedConn) untaken(v connView) uint64 {
	return c.received(v) - v.delivered
}

// received is how many bytes of the application's c's socket has received,
// its FIN not counted, and never fewer than c's reads delivered (v); what
// they delivered for a conn with no socket under it, or whose socket its
// handler has closed (untaken).
func (c *trackedConn) received(v connView) uint64 {
	if c.raw == nil {
		return v.delivered
	}
	received, state, ok := c.socketCounts(v)
	if !ok {
		return v.delivered
	}
	if finCounted(state, v.eof) && received > 0 {
		received--
	}
	return max(received, v.delivered)
}

// scope is a settle's share of the connections: those kept when it began
// (inflight.scope), each with the bytes its socket had received then (its
// cut), until its handler has taken them and, in a replay, answered them.
// It began once every byte the settle waits for was received (the agent's
// first wait), so a connection's cut covers them. A connection accepted
// after it began is not in it, and bytes one receives after it began are
// not the settle's: a handler whose reads delivered its cut and that then
// held no request (trackedConn.settled) had answered all of them, however
// soon the application's next request arrived. On one that answers several
// requests at once (HTTP/2's streams), they are the requests its parser held
// by the time a read of it began past its cut (holdBound), each until it is
// answered, whatever later requests it holds, less those it had held by the
// time its reads passed the latest test window's begin (holdBound.floor:
// streams opened before the test began, still sending or not, are not the
// test's). So a settle waits for work
// that only shrinks, never for an application that keeps calling, on new
// connections or on the ones it kept.
type scope struct {
	t  *inflight
	mu sync.Mutex
	// left maps each connection not yet seen done to its cut.
	left map[*trackedConn]uint64
	// unknown names the protocols of the connections seen done while their
	// parser could not say what it held (State's unknown).
	unknown map[string]bool
	// behind maps each connection it leaves out (leftOut) that has received
	// bytes past what was charged to a test (trackedConn.charged) to its
	// cut (Behind).
	behind map[*trackedConn]uint64
	// bounds maps each connection in left to the holds its cut covers
	// (holdBound).
	bounds map[*trackedConn]*holdBound
}

// scope begins a scope with every connection of worker's kept now
// (inflight.of, unread ones included), each cut at what its socket has
// received.
func (t *inflight) scope(worker uint32) *scope {
	conns := t.of(worker, true)
	left := make(map[*trackedConn]uint64, len(conns))
	bounds := make(map[*trackedConn]*holdBound, len(conns))
	for _, tc := range conns {
		left[tc], bounds[tc] = tc.cutNow()
	}
	return &scope{t: t, left: left, unknown: map[string]bool{}, behind: map[*trackedConn]uint64{}, bounds: bounds}
}

// leftOut is whether the scope leaves tc out, under s.mu: a settle's
// watchdog gave up on it (GiveUp) and its handler has not passed what it
// held then, so no work on it can settle; that work was charged to the
// settle that gave up. One that has received bytes past what was charged
// (calls the application queued behind the lost work) is noted in behind.
// One whose handler has passed it is waited for again from here, cut at the
// scope's cut.
func (s *scope) leftOut(tc *trackedConn, cut uint64, answers bool) bool {
	tc.mu.Lock()
	lost, has, charged, lb := tc.lost, tc.hasLost, tc.charged, tc.lostBound
	tc.mu.Unlock()
	if !has {
		return false
	}
	if held, _, _ := s.holds(tc, lost, answers, lb); !held {
		tc.mu.Lock()
		if tc.hasLost && tc.lost == lost {
			tc.hasLost = false
		}
		tc.mu.Unlock()
		delete(s.behind, tc)
		return false
	}
	if cut > charged {
		s.behind[tc] = cut
	}
	return true
}

// GiveUp gives up, for the settle whose watchdog found them stuck, on each
// connection named (PendingProgress's ids) that still holds the scope's
// work: that work, up to its cut, is charged to the settle (its test is not
// verified, with the words returned, one per connection, saying what it
// held), and no later scope waits for it while its handler has not passed
// it (leftOut). On one whose holds the cut covers are fixed (holdBound) and
// that holds only those, it gives up on those holds alone (lostHolds): the
// requests its parser holds later are told apart from them, so a later
// scope waits for its own, each until it is answered, and is not charged
// for the lost ones (Behind).
func (s *scope) GiveUp(ids []uint64, answers bool) []string {
	want := make(map[uint64]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for tc, cut := range s.left {
		if !want[tc.id] || tc.forgotten.Load() || s.leftOut(tc, cut, answers) {
			continue
		}
		b := s.bounds[tc]
		held, _, v := s.holds(tc, cut, answers, b)
		if !held {
			continue
		}
		out = append(out, tc.name()+", which held "+heldWords(tc, v, cut, answers))
		holdsOnly := v.bounded && v.held > 0 && !tc.hungUp(v)
		tc.mu.Lock()
		if holdsOnly {
			tc.loseHoldsLocked(b)
		} else {
			tc.lost, tc.charged, tc.hasLost, tc.lostBound = cut, max(tc.charged, cut), true, b
		}
		tc.mu.Unlock()
	}
	sort.Strings(out)
	return out
}

// loseHoldsLocked notes, under c.mu, each hold b covers that c still holds
// as given up on (lostHolds).
func (c *trackedConn) loseHoldsLocked(b *holdBound) {
	for seq := range c.holding {
		if b.covers(seq) {
			if c.lostHolds == nil {
				c.lostHolds = map[uint64]struct{}{}
			}
			c.lostHolds[seq] = struct{}{}
		}
	}
}

// Behind is, for each connection the scope left out (leftOut) that has
// received bytes past what was charged to a test, words saying so: calls
// the application queued behind the lost work, which keploy cannot tell
// were answered. charge charges them, up to the scope's cut: a test's end
// calls it, as the test is not verified with them; a begin leaves them to
// the next end.
func (s *scope) Behind() (conns []string, charge func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.behind) == 0 {
		return nil, func() {}
	}
	cuts := make(map[*trackedConn]uint64, len(s.behind))
	for tc, cut := range s.behind {
		cuts[tc] = cut
		tc.mu.Lock()
		charged := tc.charged
		tc.mu.Unlock()
		conns = append(conns, fmt.Sprintf("%s received %d byte(s) after keploy gave up on it, queued behind what it held then: keploy cannot tell whether the calls in them were answered", tc.name(), cut-min(cut, charged)))
	}
	sort.Strings(conns)
	return conns, func() {
		for tc, cut := range cuts {
			tc.mu.Lock()
			tc.charged = max(tc.charged, cut)
			tc.mu.Unlock()
		}
	}
}

// name names tc in a settle's words: its number and the application's end.
func (c *trackedConn) name() string {
	if c.Conn == nil {
		return fmt.Sprintf("connection %d", c.id)
	}
	return fmt.Sprintf("connection %d from %s", c.id, c.RemoteAddr())
}

// heldWords says what tc, seen in v, holds of a scope's work cut at cut.
func heldWords(tc *trackedConn, v connView, cut uint64, answers bool) string {
	if v.delivered < cut {
		return fmt.Sprintf("%d byte(s) the application had sent that its handler had not read", cut-v.delivered)
	}
	var what []string
	if v.held > 0 {
		what = append(what, fmt.Sprintf("%d request(s) its parser had read and not answered", v.held))
	}
	if tc.closing.Load() {
		what = append(what, "a close its handler was not done with")
	}
	if tc.hungUp(v) {
		what = append(what, "its client's hang-up its handler had not told")
	}
	if answers && !v.bounded && v.reading == 0 && v.idle == 0 {
		what = append(what, "a request its handler had read and not answered (it had not gone back to reading)")
	}
	if len(what) == 0 {
		return "work keploy could not name"
	}
	return strings.Join(what, ", and ")
}

// holds is whether tc still holds the scope's work, cut its cut: bytes up
// to it its reads have not delivered, its client's hang-up its handler has
// not told (hungUp, in a record as in a replay: the losses the test's end
// reads include it), or, in a replay, a request read from them not
// answered. Its handler answered them once, after its reads
// delivered them, it held no request (settled). Once a read began past the
// cut (b fixed: holdBound), what its parser read up to the cut was held by
// then: it holds the scope's work while it holds any of those holds, and
// what it reads or holds after them is not the scope's (a nil b: none is
// fixed). Else its view now
// is read by busy's rule with the bytes after cut left out. marked: an
// unknown mark stood when it was found holding none. v is the view read.
func (s *scope) holds(tc *trackedConn, cut uint64, answers bool, b *holdBound) (held, marked bool, v connView) {
	v = tc.scopedView(b)
	if v.hangUpTold {
		// Its client's hang-up was told on: what it holds is no test's
		// (HangUpTold).
		return false, false, v
	}
	if v.delivered < cut || tc.hungUp(v) {
		return true, false, v
	}
	if !answers {
		return false, false, v
	}
	if v.hasSettled && v.settled >= cut {
		return false, v.settledMarks, v
	}
	if v.bounded {
		return v.held > 0, v.marks > 0, v
	}
	return busy(0, answers, v.reading, v.held, v.idle, tc.closing.Load()), v.marks > 0, v
}

// State is inflight.State over the scope's connections not yet seen done;
// it drops each it sees done now (or forgotten), noting, in a replay, the
// protocol of one whose parser could not say what it held. unknown is every
// protocol noted so far. One it leaves out (leftOut) is not pending.
func (s *scope) State(answers bool) (pending int, unknown []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for tc, cut := range s.left {
		if tc.forgotten.Load() {
			delete(s.left, tc)
			delete(s.behind, tc)
			delete(s.bounds, tc)
			continue
		}
		if s.leftOut(tc, cut, answers) {
			continue
		}
		held, marked, _ := s.holds(tc, cut, answers, s.bounds[tc])
		if held {
			pending++
			continue
		}
		if answers {
			if p := tc.unknown.Load(); p != nil {
				s.unknown[*p] = true
			}
			if marked {
				if p := tc.unknownWhat.Load(); p != nil {
					s.unknown[*p] = true
				}
			}
		}
		delete(s.left, tc)
		delete(s.bounds, tc)
	}
	if len(s.unknown) > 0 {
		unknown = make([]string, 0, len(s.unknown))
		for p := range s.unknown {
			unknown = append(unknown, p)
		}
		sort.Strings(unknown)
	}
	return pending, unknown
}

// PendingProgress is inflight.PendingProgress over the scope's connections
// that still hold its work, those it leaves out (leftOut) not among them.
// One whose holds the cut covers are fixed (holdBound) moves only as those
// are released: what moves its later requests, which the scope does not
// wait for, does not move its work.
func (s *scope) PendingProgress(answers bool) map[uint64]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[uint64]uint64{}
	for tc, cut := range s.left {
		if tc.forgotten.Load() || s.leftOut(tc, cut, answers) {
			continue
		}
		held, _, v := s.holds(tc, cut, answers, s.bounds[tc])
		switch {
		case !held:
		case v.bounded:
			out[tc.id] = uint64(v.held)
		default:
			out[tc.id] = tc.progress.Load()
		}
	}
	return out
}

// InFlightScope implements agent.InFlightScoper.
func (p *Proxy) InFlightScope() agent.InFlightScope { return p.inflight.scope(0) }

// InFlightScopeOf implements agent.InFlightWorkerScoper.
func (p *Proxy) InFlightScopeOf(instance uint32) agent.InFlightScope {
	return p.inflight.scope(instance)
}

// InFlightBeginWindowOf implements agent.InFlightWorkerScoper.
func (p *Proxy) InFlightBeginWindowOf(instance uint32) { p.inflight.beginWindow(instance) }

// InFlightBeginWindow implements agent.InFlightWindower.
func (p *Proxy) InFlightBeginWindow() { p.inflight.beginWindow(0) }

// InFlightChanged implements agent.InFlightReader.
func (p *Proxy) InFlightChanged() <-chan struct{} { return p.inflight.Changed() }

// InFlightState implements agent.InFlightReader.
func (p *Proxy) InFlightState(answers bool) (pending int, unknown []string) {
	return p.inflight.State(answers)
}

// InFlightPendingProgress implements agent.InFlightReader.
func (p *Proxy) InFlightPendingProgress(answers bool) map[uint64]uint64 {
	return p.inflight.PendingProgress(answers)
}

// RegisterIdleWait implements integrations.IdleJumpWaiter: it records an
// active idle wait expiring at deadline so WakeIdleWaitsForJump can wake the
// parser right before a monotonic clock jump whose advance reaches deadline.
func (c *trackedConn) RegisterIdleWait(deadline time.Time, wake func()) (unregister func()) {
	if c == nil || c.t == nil || wake == nil || c.forgotten.Load() {
		return func() {}
	}
	t := c.t
	t.mu.Lock()
	if c.forgotten.Load() {
		t.mu.Unlock()
		return func() {}
	}
	t.idleWaitSeq++
	id := t.idleWaitSeq
	if t.idleWaits == nil {
		t.idleWaits = make(map[uint64]idleWaitEntry, 4)
	}
	t.idleWaits[id] = idleWaitEntry{tc: c, deadline: deadline, wake: wake}
	t.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			delete(t.idleWaits, id)
			t.mu.Unlock()
		})
	}
}

func (t *inflight) wakeIdleWaitsForJumpSeq(delta time.Duration, seq uint64) int {
	if delta <= 0 {
		return 0
	}
	now := time.Now()
	t.mu.Lock()
	var toWake []func()
	for id, e := range t.idleWaits {
		if e.tc == nil || e.tc.forgotten.Load() {
			delete(t.idleWaits, id)
			continue
		}
		if seq != 0 && e.lastJumpSeq == seq {
			continue
		}
		if e.deadline.Sub(now) <= delta {
			e.tc.wakingForJump.Store(true)
			delete(t.idleWaits, id)
			toWake = append(toWake, e.wake)
		} else {
			// Virtual time is advancing by delta: shift the remaining virtual
			// deadline down once per jump (guarded by lastJumpSeq) so a
			// subsequent jump wakes the wait before the application's own
			// timeout expires cumulatively.
			e.deadline = e.deadline.Add(-delta)
			e.lastJumpSeq = seq
			t.idleWaits[id] = e
		}
	}
	t.mu.Unlock()
	for _, fn := range toWake {
		fn()
	}
	if len(toWake) > 0 {
		t.wake()
	}
	return len(toWake)
}

func (p *Proxy) wakeIdleWaitsForJumpSeq(delta time.Duration, seq uint64) int {
	if delta <= 0 {
		return 0
	}
	return p.inflight.wakeIdleWaitsForJumpSeq(delta, seq) + p.clockInFlight.wakeIdleWaitsForJumpSeq(delta, seq)
}

// WakeIdleWaitsForJump implements agent.ProxyIdleJumpWaker: synchronously wakes
// active idle dependency waits (SQS empty polls, Redis XREAD BLOCK, HTTP
// FaultDelay, etc.) whose remaining delay falls within delta, keeping them
// counted as clock in-flight until they write their answer before the jump.
func (p *Proxy) WakeIdleWaitsForJump(delta time.Duration) int {
	if delta <= 0 {
		return 0
	}
	return p.wakeIdleWaitsForJumpSeq(delta, proxyJumpSeq.Add(1))
}

var (
	_ agent.InFlightReader          = (*Proxy)(nil)
	_ agent.InFlightScoper          = (*Proxy)(nil)
	_ agent.InFlightWindower        = (*Proxy)(nil)
	_ agent.ProxyInFlightWaiter     = (*Proxy)(nil)
	_ agent.ProxyInFlightJumpWaiter = (*Proxy)(nil)
	_ agent.ProxyIdleJumpWaker      = (*Proxy)(nil)
	_ integrations.RequestHolder    = (*trackedConn)(nil)
	_ integrations.UnknownMarker    = (*trackedConn)(nil)
	_ integrations.IdleMarker       = (*trackedConn)(nil)
	_ integrations.IdleJumpWaiter   = (*trackedConn)(nil)
	_ syscall.Conn                  = (*trackedConn)(nil)
	_ util.HangUpTeller             = (*trackedConn)(nil)
)

// tracksClockInFlight reports whether accepted connections not kept in
// p.inflight should be tracked in the clock's own counter (p.clockInFlight).
// True only in replay (MODE_TEST), so pre-jump clock waits see active
// handshakes and unanswered calls across every protocol while p.inflight stays
// untouched when KEPLOY_PROVEN is unset.
func (p *Proxy) tracksClockInFlight() bool {
	rule := p.getSession()
	return rule != nil && rule.Mode == models.MODE_TEST
}

// clockBusyAt reports whether c holds an active handshake or unanswered call
// that a monotonic clock jump must wait for. Unlike proven-mode busyAt, a
// non-held single-request connection drops out of clock in-flight as soon as
// its answer is written (v.answered == true) until new request bytes arrive or
// Hold is taken; untaken socket bytes stay visible so abandoned peer-closed
// connections are surfaced rather than hidden.
func (c *trackedConn) clockBusyAt(v connView) bool {
	if v.hangUpTold {
		return false
	}
	if v.held > 0 || c.closing.Load() || c.wakingForJump.Load() {
		return true
	}
	if c.untaken(v) > 0 || c.hungUp(v) {
		return true
	}
	if v.idle > 0 || v.answered {
		return false
	}
	return v.reading == 0
}

func (t *inflight) clockPending() int {
	t.mu.Lock()
	conns := make([]*trackedConn, 0, len(t.conns))
	for tc := range t.conns {
		conns = append(conns, tc)
	}
	t.mu.Unlock()
	n := 0
	for _, tc := range conns {
		if tc.forgotten.Load() {
			continue
		}
		if tc.clockBusyAt(tc.view()) {
			n++
		}
	}
	return n
}

// clockInFlightPending reports the total active handshakes and unanswered calls
// across p.inflight (when kept) and p.clockInFlight (the clock's own counter
// when KEPLOY_PROVEN is unset).
func (p *Proxy) clockInFlightPending() int {
	return p.inflight.clockPending() + p.clockInFlight.clockPending()
}

func (tc *trackedConn) setTraceDst(dst string) {
	if tc == nil || dst == "" {
		return
	}
	tc.traceDst.Store(&dst)
}

func (tc *trackedConn) setTraceStage(stage string) {
	if tc == nil || stage == "" {
		return
	}
	tc.traceStage.Store(&stage)
}

func (t *inflight) describePending(now time.Time) []string {
	t.mu.Lock()
	conns := make([]*trackedConn, 0, len(t.conns))
	for tc := range t.conns {
		conns = append(conns, tc)
	}
	t.mu.Unlock()
	var out []string
	for _, tc := range conns {
		if tc.forgotten.Load() {
			continue
		}
		v := tc.view()
		if !tc.clockBusyAt(v) {
			continue
		}
		stage := "unknown"
		if s := tc.traceStage.Load(); s != nil && *s != "" {
			stage = *s
		}
		dst := ""
		if d := tc.traceDst.Load(); d != nil {
			dst = *d
		}
		unk := ""
		if p := tc.unknown.Load(); p != nil {
			unk = *p
		} else if v.marks > 0 {
			if p := tc.unknownWhat.Load(); p != nil {
				unk = *p
			}
		}
		connAge := now.Sub(tc.acceptedAt).Truncate(time.Millisecond)
		busyAge := time.Duration(0)
		if ns := tc.lastActiveAt.Load(); ns > 0 {
			busyAge = now.Sub(time.Unix(0, ns)).Truncate(time.Millisecond)
		}
		untaken := tc.untaken(v)
		hungUp := tc.hungUp(v)
		out = append(out, fmt.Sprintf("id=%d stage=%s dst=%s connAge=%s busyAge=%s reading=%d held=%d idle=%d closing=%t untaken=%d delivered=%d hungUp=%t unk=%s",
			tc.id, stage, dst, connAge, busyAge, v.reading, v.held, v.idle, tc.closing.Load(), untaken, v.delivered, hungUp, unk))
	}
	sort.Strings(out)
	return out
}

func (p *Proxy) describeClockInFlightHolders(now time.Time) []string {
	h1 := p.inflight.describePending(now)
	h2 := p.clockInFlight.describePending(now)
	if len(h1) == 0 {
		return h2
	}
	if len(h2) == 0 {
		return h1
	}
	out := make([]string, 0, len(h1)+len(h2))
	out = append(out, h1...)
	out = append(out, h2...)
	return out
}

// WaitProxyInFlight waits until no accepted proxy connection has an active
// handshake or unanswered request (inFlight == 0), bounded by maxWait.
func (p *Proxy) WaitProxyInFlight(ctx context.Context, maxWait time.Duration) (int, bool) {
	return p.WaitProxyInFlightForJump(ctx, maxWait, 0)
}

// WaitProxyInFlightForJump implements agent.ProxyInFlightJumpWaiter: when
// jumpDelta > 0 it allocates a single per-jump sequence, wakes active idle
// waits whose remaining delay falls within jumpDelta on entry, waits until no
// accepted connection is in flight (plus a 5ms quiescence window for
// multi-round handshakes), and re-checks for any new idle waits that started
// DURING the wait right before returning (0, false) so those waits also emit
// their recorded empty/delayed answers before the monotonic clock jumps.
func (p *Proxy) WaitProxyInFlightForJump(ctx context.Context, maxWait, jumpDelta time.Duration) (int, bool) {
	started := time.Now()
	var jumpSeq uint64
	if jumpDelta > 0 {
		jumpSeq = proxyJumpSeq.Add(1)
		p.wakeIdleWaitsForJumpSeq(jumpDelta, jumpSeq)
	}
	pending := p.clockInFlightPending()
	if pending == 0 || maxWait <= 0 {
		if pending == 0 && jumpDelta > 0 && maxWait > 0 {
			if p.wakeIdleWaitsForJumpSeq(jumpDelta, jumpSeq) > 0 {
				pending = p.clockInFlightPending()
			}
		}
		if pending == 0 || maxWait <= 0 {
			return pending, pending > 0
		}
	}
	initialHolders := p.describeClockInFlightHolders(started)
	logWait := func(finalPending int, timedOut bool) (int, bool) {
		if timedOut && jumpDelta > 0 {
			p.wakeIdleWaitsForJumpSeq(jumpDelta, jumpSeq)
		}
		waited := time.Since(started)
		if p.logger != nil && (timedOut || waited >= 100*time.Millisecond) {
			holders := initialHolders
			if timedOut {
				holders = p.describeClockInFlightHolders(time.Now())
			}
			p.logger.Warn("clock pre-jump in-flight wait held by connection(s)",
				zap.Int("pending", finalPending),
				zap.Bool("timedOut", timedOut),
				zap.Duration("waited", waited),
				zap.Strings("holders", holders),
			)
		}
		return finalPending, timedOut
	}
	deadline := started.Add(maxWait)
	const handshakeQuiesce = 5 * time.Millisecond
	for {
		for {
			ch1 := p.inflight.Changed()
			ch2 := p.clockInFlight.Changed()
			pending = p.clockInFlightPending()
			if pending == 0 {
				break
			}
			rem := time.Until(deadline)
			if rem <= 0 {
				return logWait(pending, true)
			}
			timer := time.NewTimer(rem)
			select {
			case <-ctx.Done():
				timer.Stop()
				pending = p.clockInFlightPending()
				return logWait(pending, pending > 0)
			case <-ch1:
				timer.Stop()
			case <-ch2:
				timer.Stop()
			case <-timer.C:
				pending = p.clockInFlightPending()
				return logWait(pending, pending > 0)
			}
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			if jumpDelta > 0 {
				p.wakeIdleWaitsForJumpSeq(jumpDelta, jumpSeq)
			}
			return logWait(0, false)
		}
		q := handshakeQuiesce
		if rem < q {
			q = rem
		}
		// Anchor quiesceEnd so idle polling Reads (e.g. generic/SQL Server
		// 10ms read deadlines that call c.t.wake() while pending stays 0) do
		// not continuously reset the 5ms silence window to maxWait.
		quiesceEnd := time.Now().Add(q)
		for {
			ch1 := p.inflight.Changed()
			ch2 := p.clockInFlight.Changed()
			pending = p.clockInFlightPending()
			if pending > 0 {
				break
			}
			qrem := time.Until(quiesceEnd)
			if qrem <= 0 {
				if jumpDelta > 0 && p.wakeIdleWaitsForJumpSeq(jumpDelta, jumpSeq) > 0 {
					break
				}
				return logWait(0, false)
			}
			timer := time.NewTimer(qrem)
			select {
			case <-ctx.Done():
				timer.Stop()
				pending = p.clockInFlightPending()
				return logWait(pending, pending > 0)
			case <-ch1:
				timer.Stop()
			case <-ch2:
				timer.Stop()
			case <-timer.C:
				pending = p.clockInFlightPending()
				if pending > 0 {
					break
				}
				// Re-check for any idle wait (e.g. a fresh SQS ReceiveMessage)
				// that started during the wait after the entry wake ran; if one
				// wakes now, loop once more to wait for its answer Write.
				if jumpDelta > 0 && p.wakeIdleWaitsForJumpSeq(jumpDelta, jumpSeq) > 0 {
					break
				}
				return logWait(0, false)
			}
		}
	}
}

// keepsConnections reports whether the accept keeps each connection it hands
// over (inflight.track), so a test's end, or a read of its misses, can tell
// when none holds its calls: under the proven switch; and with it off, for an
// agent started for a run that learns noise (settleReads) whose calls are
// counted from the proxy's start (CountedFromStart). One whose calls cannot be
// counted settles no read, so it keeps none, as before.
func (p *Proxy) keepsConnections() bool {
	return provenswitch.On() || p.settleReads && p.countedFromStart.Load()
}
