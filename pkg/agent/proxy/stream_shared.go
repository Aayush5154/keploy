package proxy

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.keploy.io/server/v3/pkg/models"
)

const (
	// sharedStreamFirstChunk is the initial progressive chunk size for
	// giant-cohort off-heap streaming (64 -> 128 -> 256 -> 512 -> 1024 -> 2048).
	sharedStreamFirstChunk = 64

	// sharedStreamMaxChunkCap caps progressive growth when callers pass a large
	// or default chunkSize.
	sharedStreamMaxChunkCap = 2048

	// defaultGlobalOffHeapStreamBudgetBytes caps total decoded off-heap stream
	// bytes held simultaneously across the whole process.
	defaultGlobalOffHeapStreamBudgetBytes int64 = 32 << 20

	// defaultPerKeyOffHeapStreamBudgetBytes caps decoded off-heap stream bytes
	// held simultaneously for a single (kind, key) cohort across the process.
	defaultPerKeyOffHeapStreamBudgetBytes int64 = 8 << 20

	// minOffHeapStreamBudgetBytes prevents GOMEMLIMIT auto-scaling from
	// clamping the stream budget below one small progressive batch.
	minOffHeapStreamBudgetBytes int64 = 4 << 20

	// defaultOffHeapStreamMaxWait bounds every wait inside off-heap streaming
	// so no caller or producer can ever wait without an end.
	defaultOffHeapStreamMaxWait = 5 * time.Second
)

var (
	// ErrOffHeapStreamWaitTimeout is returned when an off-heap stream exceeds
	// its bounded wait budget (global byte budget or producer stall).
	ErrOffHeapStreamWaitTimeout = errors.New("off-heap stream: bounded wait exceeded")

	errSharedStreamStopped = errors.New("off-heap stream: stopped")
)

// offHeapStreamBudget enforces a process-wide decoded-bytes cap and a per-key
// decoded-bytes cap across all concurrent off-heap cohort streams.
//
// Lock ordering: leaf mutex (never calls external code or acquires window/tree
// locks while holding b.mu).
type offHeapStreamBudget struct {
	mu              sync.Mutex
	overrideGlobal  int64
	overridePerKey  int64
	overrideMaxWait time.Duration
	globalInUse     int64
	globalPeak      int64
	perKeyInUse     map[string]int64
	perKeyPeak      map[string]int64
	notifyCh        chan struct{}
}

func newOffHeapStreamBudget() *offHeapStreamBudget {
	return &offHeapStreamBudget{
		perKeyInUse: make(map[string]int64),
		perKeyPeak:  make(map[string]int64),
		notifyCh:    make(chan struct{}),
	}
}

var globalOffHeapStreamBudget = newOffHeapStreamBudget()

func (b *offHeapStreamBudget) limitsLocked() (globalLim, keyLim int64) {
	if b.overrideGlobal > 0 {
		globalLim = b.overrideGlobal
	} else {
		globalLim = defaultGlobalOffHeapStreamBudgetBytes
		if ml := debug.SetMemoryLimit(-1); ml > 0 && ml < (1<<60) {
			if eighth := ml / 8; eighth < globalLim {
				globalLim = eighth
			}
			if globalLim < minOffHeapStreamBudgetBytes {
				globalLim = minOffHeapStreamBudgetBytes
			}
		}
	}
	if b.overridePerKey > 0 {
		keyLim = b.overridePerKey
	} else {
		keyLim = defaultPerKeyOffHeapStreamBudgetBytes
		if half := globalLim / 2; half < keyLim {
			keyLim = half
		}
		if keyLim < 1<<20 {
			keyLim = 1 << 20
		}
	}
	if keyLim > globalLim {
		keyLim = globalLim
	}
	return globalLim, keyLim
}

func (b *offHeapStreamBudget) maxWait() time.Duration {
	b.mu.Lock()
	d := b.overrideMaxWait
	b.mu.Unlock()
	if d > 0 {
		return d
	}
	return defaultOffHeapStreamMaxWait
}

func (b *offHeapStreamBudget) perKeyLimit() int64 {
	b.mu.Lock()
	_, kLim := b.limitsLocked()
	b.mu.Unlock()
	return kLim
}

func (b *offHeapStreamBudget) wakeLocked() {
	close(b.notifyCh)
	b.notifyCh = make(chan struct{})
}

// acquire reserves want decoded bytes under both the process-wide and per-key
// caps. Forward progress is guaranteed: when nothing is currently held for
// either the process or key, a single oversized batch proceeds immediately so
// a large recording can never deadlock a small cap.
func (b *offHeapStreamBudget) acquire(ctx context.Context, key string, want int64, stopCh <-chan struct{}, maxWait time.Duration) (int64, error) {
	if want <= 0 {
		want = 1
	}
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	select {
	case <-stopCh:
		return 0, errSharedStreamStopped
	default:
	}
	if maxWait <= 0 {
		maxWait = b.maxWait()
	}
	var timer *time.Timer
	var timerCh <-chan time.Time
	defer func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	}()

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	for {
		b.mu.Lock()
		gLim, kLim := b.limitsLocked()
		curKey := b.perKeyInUse[key]
		canProceed := (b.globalInUse == 0 && curKey == 0) ||
			(b.globalInUse+want <= gLim && curKey+want <= kLim)
		if canProceed {
			b.globalInUse += want
			if b.globalInUse > b.globalPeak {
				b.globalPeak = b.globalInUse
			}
			nk := curKey + want
			b.perKeyInUse[key] = nk
			if nk > b.perKeyPeak[key] {
				b.perKeyPeak[key] = nk
			}
			b.mu.Unlock()
			return want, nil
		}
		waitCh := b.notifyCh
		b.mu.Unlock()

		if timer == nil {
			timer = time.NewTimer(maxWait)
			timerCh = timer.C
		}
		select {
		case <-waitCh:
		case <-stopCh:
			return 0, errSharedStreamStopped
		case <-ctxDone:
			return 0, ctx.Err()
		case <-timerCh:
			return 0, ErrOffHeapStreamWaitTimeout
		}
	}
}

// adjust reconciles a pre-decode byte reservation with the actual estimated
// decoded size of the produced chunk.
func (b *offHeapStreamBudget) adjust(key string, reserved, actual int64) int64 {
	if actual < 0 {
		actual = 0
	}
	delta := actual - reserved
	if delta == 0 {
		return actual
	}
	b.mu.Lock()
	b.globalInUse += delta
	if b.globalInUse < 0 {
		b.globalInUse = 0
	}
	if b.globalInUse > b.globalPeak {
		b.globalPeak = b.globalInUse
	}
	nk := b.perKeyInUse[key] + delta
	if nk <= 0 {
		delete(b.perKeyInUse, key)
	} else {
		b.perKeyInUse[key] = nk
		if nk > b.perKeyPeak[key] {
			b.perKeyPeak[key] = nk
		}
	}
	if delta < 0 {
		b.wakeLocked()
	}
	b.mu.Unlock()
	return actual
}

// release returns held decoded bytes to both the process-wide and per-key
// budgets and wakes any blocked producers.
func (b *offHeapStreamBudget) release(key string, held int64) {
	if held <= 0 {
		return
	}
	b.mu.Lock()
	b.globalInUse -= held
	if b.globalInUse < 0 {
		b.globalInUse = 0
	}
	nk := b.perKeyInUse[key] - held
	if nk <= 0 {
		delete(b.perKeyInUse, key)
	} else {
		b.perKeyInUse[key] = nk
	}
	b.wakeLocked()
	b.mu.Unlock()
}

func (b *offHeapStreamBudget) globalInUseBytes() int64 {
	b.mu.Lock()
	v := b.globalInUse
	b.mu.Unlock()
	return v
}

func (b *offHeapStreamBudget) snapshotPeaks() (globalInUse, globalPeak int64, perKeyPeak map[string]int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := make(map[string]int64, len(b.perKeyPeak))
	for k, v := range b.perKeyPeak {
		cp[k] = v
	}
	return b.globalInUse, b.globalPeak, cp
}

func (b *offHeapStreamBudget) resetPeaks() {
	b.mu.Lock()
	b.globalPeak = b.globalInUse
	clear(b.perKeyPeak)
	for k, v := range b.perKeyInUse {
		b.perKeyPeak[k] = v
	}
	b.mu.Unlock()
}

// setOffHeapStreamBudgetForTest overrides the process-wide and per-key stream
// byte caps and maxWait for deterministic unit tests, returning a restore func.
func setOffHeapStreamBudgetForTest(globalCap, perKeyCap int64, maxWait time.Duration) func() {
	b := globalOffHeapStreamBudget
	b.mu.Lock()
	prevG, prevK, prevW := b.overrideGlobal, b.overridePerKey, b.overrideMaxWait
	b.overrideGlobal = globalCap
	b.overridePerKey = perKeyCap
	b.overrideMaxWait = maxWait
	b.globalPeak = b.globalInUse
	clear(b.perKeyPeak)
	b.wakeLocked()
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		b.overrideGlobal = prevG
		b.overridePerKey = prevK
		b.overrideMaxWait = prevW
		b.wakeLocked()
		b.mu.Unlock()
	}
}

// sharedStreamKey uniquely identifies a cohort walk that concurrent callers
// can share without altering Q17 candidate visibility or order.
type sharedStreamKey struct {
	setGen uint64
	pubGen uint64
	kind   models.Kind
	keys   string
	scope  string
	phase  string
}

func canonicalSharedKeys(keys []string) string {
	if len(keys) == 0 {
		return ""
	}
	if len(keys) == 1 {
		return keys[0]
	}
	cp := make([]string, 0, len(keys))
	for _, k := range keys {
		if k != "" {
			cp = append(cp, k)
		}
	}
	if len(cp) <= 1 {
		if len(cp) == 1 {
			return cp[0]
		}
		return ""
	}
	slices.Sort(cp)
	cp = slices.Compact(cp)
	return strings.Join(cp, "\x1f")
}

func fingerprintUint32s(idxs []uint32) string {
	if len(idxs) == 0 {
		return "empty"
	}
	h := fnv.New64a()
	var buf [4]byte
	for _, v := range idxs {
		binary.LittleEndian.PutUint32(buf[:], v)
		_, _ = h.Write(buf[:])
	}
	return fmt.Sprintf("n=%d:%d:%d:%x", len(idxs), idxs[0], idxs[len(idxs)-1], h.Sum64())
}

// progressiveChunkSize returns the step-th progressive batch size:
// 64 -> 128 -> 256 -> 512 -> 1024 -> 2048, capped by maxChunk.
func progressiveChunkSize(step, maxChunk int) int {
	if maxChunk <= 0 {
		maxChunk = sharedStreamMaxChunkCap
	}
	if maxChunk > sharedStreamMaxChunkCap {
		maxChunk = sharedStreamMaxChunkCap
	}
	size := sharedStreamFirstChunk
	if step > 0 {
		shift := step
		if shift > 5 {
			shift = 5
		}
		size = sharedStreamFirstChunk << shift
	}
	if size > maxChunk {
		size = maxChunk
	}
	if size < 1 {
		size = 1
	}
	return size
}

// sharedStreamChunk holds one immutable decoded chunk ref-counted across the
// producer ring and all subscribers currently visiting it. When refs hits 0,
// its bytes are immediately returned to globalOffHeapStreamBudget.
type sharedStreamChunk[T any] struct {
	seq       int
	items     []T
	estBytes  int64
	budgetKey string
	budget    *offHeapStreamBudget
	refs      atomic.Int32
}

func (c *sharedStreamChunk[T]) release() {
	if c == nil {
		return
	}
	if c.refs.Add(-1) == 0 {
		c.items = nil
		if c.budget != nil && c.estBytes > 0 {
			c.budget.release(c.budgetKey, c.estBytes)
		}
	}
}

type sharedStreamSub struct {
	nextSeq int
}

// sharedOffHeapStream coordinates one producer goroutine fanning out
// progressively sized chunks to all concurrent subscribers sharing key.
type sharedOffHeapStream[T any] struct {
	hub       *sharedOffHeapStreamHub[T]
	key       sharedStreamKey
	budgetKey string
	budget    *offHeapStreamBudget
	maxWait   time.Duration

	stopCh   chan struct{}
	stopOnce sync.Once

	mu        sync.Mutex
	subs      map[*sharedStreamSub]struct{}
	chunks    []*sharedStreamChunk[T]
	baseSeq   int
	ringBytes int64
	done      bool
	stopped   bool
	err       error
	notifyCh  chan struct{}
}

func (s *sharedOffHeapStream[T]) wakeLocked() {
	close(s.notifyCh)
	s.notifyCh = make(chan struct{})
}

func (s *sharedOffHeapStream[T]) signalStop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
}

func (s *sharedOffHeapStream[T]) isStopped() bool {
	select {
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

func (s *sharedOffHeapStream[T]) minSubSeqLocked() int {
	if len(s.subs) == 0 {
		return s.baseSeq + len(s.chunks)
	}
	first := true
	minSeq := 0
	for sub := range s.subs {
		if first || sub.nextSeq < minSeq {
			minSeq = sub.nextSeq
			first = false
		}
	}
	return minSeq
}

// evictConsumedLocked drops leading ring chunks already claimed by every
// active subscriber so their bytes return to the global budget immediately.
func (s *sharedOffHeapStream[T]) evictConsumedLocked() []*sharedStreamChunk[T] {
	if len(s.chunks) == 0 {
		return nil
	}
	minSeq := s.minSubSeqLocked()
	var drop []*sharedStreamChunk[T]
	for len(s.chunks) > 0 && s.baseSeq < minSeq {
		c := s.chunks[0]
		s.chunks[0] = nil
		s.chunks = s.chunks[1:]
		s.baseSeq++
		s.ringBytes -= c.estBytes
		if s.ringBytes < 0 {
			s.ringBytes = 0
		}
		drop = append(drop, c)
	}
	return drop
}

// evictOldestForBudgetLocked drops the oldest ring chunk (even if a slow
// straggler hasn't read it yet) when memory pressure requires space so fast
// subscribers and other streams never stall behind one slow caller.
func (s *sharedOffHeapStream[T]) evictOldestForBudgetLocked(maxRingBytes int64) []*sharedStreamChunk[T] {
	drop := s.evictConsumedLocked()
	for len(s.chunks) > 0 && s.ringBytes > maxRingBytes {
		c := s.chunks[0]
		s.chunks[0] = nil
		s.chunks = s.chunks[1:]
		s.baseSeq++
		s.ringBytes -= c.estBytes
		if s.ringBytes < 0 {
			s.ringBytes = 0
		}
		drop = append(drop, c)
	}
	if len(drop) > 0 {
		s.wakeLocked()
	}
	return drop
}

func releaseChunks[T any](chunks []*sharedStreamChunk[T]) {
	for _, c := range chunks {
		c.release()
	}
}

func (s *sharedOffHeapStream[T]) detach(sub *sharedStreamSub) {
	var drop []*sharedStreamChunk[T]
	shouldUnregister := false
	s.mu.Lock()
	delete(s.subs, sub)
	if len(s.subs) == 0 {
		s.stopped = true
		shouldUnregister = true
		drop = append(drop, s.chunks...)
		s.chunks = nil
		s.ringBytes = 0
		s.wakeLocked()
	} else {
		drop = s.evictConsumedLocked()
		if len(drop) > 0 {
			s.wakeLocked()
		}
	}
	s.mu.Unlock()

	if shouldUnregister {
		s.signalStop()
		s.hub.unregister(s.key, s)
	}
	releaseChunks(drop)
}

func (s *sharedOffHeapStream[T]) cancel() {
	var drop []*sharedStreamChunk[T]
	s.mu.Lock()
	s.stopped = true
	drop = append(drop, s.chunks...)
	s.chunks = nil
	s.ringBytes = 0
	s.wakeLocked()
	s.mu.Unlock()
	s.signalStop()
	releaseChunks(drop)
}

// sharedStreamProducer emits progressive chunks of type T to emitChunk.
// Returning stop=true or err!=nil terminates the producer cleanly.
type sharedStreamProducer[T any] func(
	stopCh <-chan struct{},
	emit func(items []T, estBytes int64) (keepGoing bool, err error),
	acquire func(wantBytes int64) (int64, error),
	adjust func(reserved, actual int64) int64,
	release func(held int64),
) error

// sharedOffHeapStreamHub owns the active singleflight streams for one window
// instance. Safe for zero-value use (lazy map init).
type sharedOffHeapStreamHub[T any] struct {
	mu     sync.Mutex
	active map[sharedStreamKey]*sharedOffHeapStream[T]
}

func (h *sharedOffHeapStreamHub[T]) unregister(key sharedStreamKey, s *sharedOffHeapStream[T]) {
	h.mu.Lock()
	if h.active[key] == s {
		delete(h.active, key)
	}
	h.mu.Unlock()
}

// cancelAll stops every active stream on this hub (called on window reset /
// generation bump so stale producers terminate immediately).
func (h *sharedOffHeapStreamHub[T]) cancelAll() {
	h.mu.Lock()
	var list []*sharedOffHeapStream[T]
	for k, s := range h.active {
		list = append(list, s)
		delete(h.active, k)
	}
	h.mu.Unlock()
	for _, s := range list {
		s.cancel()
	}
}

// run joins an active shared stream for key (when chunk 0 is still available
// so no prefix is skipped) or starts one, then streams chunks to visit until
// EOF, visit returns false, ctx is cancelled, or maxWait elapses.
//
// If a slow subscriber falls behind ring eviction, it detaches cleanly and
// restarts once from its own fresh shared stream at the next offset without
// blocking fast siblings.
func (h *sharedOffHeapStreamHub[T]) run(
	ctx context.Context,
	key sharedStreamKey,
	callerMaxChunk int,
	produce sharedStreamProducer[T],
	visit func(chunk []T) bool,
) (stopped bool, err error) {
	if visit == nil {
		return false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return true, ctx.Err()
	}
	budget := globalOffHeapStreamBudget
	maxWait := budget.maxWait()
	budgetKey := string(key.kind) + "\x00" + key.keys

	// deliveredCount tracks how many items have already been delivered to this
	// caller in case a slow caller falls behind ring eviction and transparently
	// resumes from a fresh stream without duplicating earlier items.
	deliveredCount := 0
	const maxFallBehindRetries = 2
	for attempt := 0; attempt <= maxFallBehindRetries; attempt++ {
		s, sub := h.attachOrStart(key, budgetKey, budget, maxWait, produce)
		var fellBehind bool
		stopped, fellBehind, err = s.consume(ctx, sub, callerMaxChunk, &deliveredCount, visit)
		if !fellBehind {
			return stopped, err
		}
		if ctx != nil && ctx.Err() != nil {
			return true, ctx.Err()
		}
	}
	return false, ErrOffHeapStreamWaitTimeout
}

func (h *sharedOffHeapStreamHub[T]) attachOrStart(
	key sharedStreamKey,
	budgetKey string,
	budget *offHeapStreamBudget,
	maxWait time.Duration,
	produce sharedStreamProducer[T],
) (*sharedOffHeapStream[T], *sharedStreamSub) {
	sub := &sharedStreamSub{nextSeq: 0}

	h.mu.Lock()
	if h.active == nil {
		h.active = make(map[sharedStreamKey]*sharedOffHeapStream[T])
	}
	if cur := h.active[key]; cur != nil {
		cur.mu.Lock()
		// Join only while chunk 0 is still in the ring and the stream is active
		// so every subscriber observes the exact full prefix from item 0.
		if !cur.stopped && cur.baseSeq == 0 && (len(cur.subs) > 0 || !cur.done) {
			cur.subs[sub] = struct{}{}
			cur.mu.Unlock()
			h.mu.Unlock()
			return cur, sub
		}
		cur.mu.Unlock()
	}

	s := &sharedOffHeapStream[T]{
		hub:       h,
		key:       key,
		budgetKey: budgetKey,
		budget:    budget,
		maxWait:   maxWait,
		stopCh:    make(chan struct{}),
		subs:      map[*sharedStreamSub]struct{}{sub: {}},
		notifyCh:  make(chan struct{}),
	}
	h.active[key] = s
	h.mu.Unlock()

	go s.runProducer(produce)
	return s, sub
}

func (s *sharedOffHeapStream[T]) runProducer(produce sharedStreamProducer[T]) {
	nextSeq := 0
	defer func() {
		if r := recover(); r != nil {
			s.mu.Lock()
			if s.err == nil {
				s.err = fmt.Errorf("off-heap stream producer panic: %v", r)
			}
			s.mu.Unlock()
		}
		var drop []*sharedStreamChunk[T]
		s.mu.Lock()
		s.done = true
		// Keep chunks until active subscribers finish or detach; if none remain,
		// release immediately.
		if len(s.subs) == 0 || s.stopped {
			drop = append(drop, s.chunks...)
			s.chunks = nil
			s.ringBytes = 0
		}
		s.wakeLocked()
		s.mu.Unlock()
		s.hub.unregister(s.key, s)
		releaseChunks(drop)
	}()

	// waitForRingSpace backpressures the producer when the ring already holds
	// >= maxRing decoded bytes of chunks that active subscribers have not yet
	// consumed, rather than evicting unread chunks out from under normal
	// subscribers. Bounded by s.maxWait so a stalled subscriber can never block
	// fast siblings indefinitely.
	waitForRingSpace := func(wantBytes int64) error {
		maxRing := s.budget.perKeyLimit() / 2
		if maxRing < 256<<10 {
			maxRing = 256 << 10
		}
		var timer *time.Timer
		var timerCh <-chan time.Time
		defer func() {
			if timer != nil {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			}
		}()
		for {
			s.mu.Lock()
			if s.stopped || len(s.subs) == 0 {
				s.mu.Unlock()
				return errSharedStreamStopped
			}
			drop := s.evictConsumedLocked()
			canEmit := len(s.chunks) == 0 || s.ringBytes+wantBytes <= maxRing
			waitCh := s.notifyCh
			s.mu.Unlock()
			releaseChunks(drop)
			if canEmit {
				return nil
			}
			if timer == nil {
				timer = time.NewTimer(s.maxWait)
				timerCh = timer.C
			}
			select {
			case <-waitCh:
			case <-s.stopCh:
				return errSharedStreamStopped
			case <-timerCh:
				// Bounded wait elapsed: evict oldest unread chunk so fast
				// siblings are never starved behind a stalled subscriber.
				s.mu.Lock()
				evicted := s.evictOldestForBudgetLocked(maxRing / 2)
				s.mu.Unlock()
				releaseChunks(evicted)
				return nil
			}
		}
	}

	acquire := func(wantBytes int64) (int64, error) {
		if err := waitForRingSpace(wantBytes); err != nil {
			return 0, err
		}
		return s.budget.acquire(context.Background(), s.budgetKey, wantBytes, s.stopCh, s.maxWait)
	}
	adjust := func(reserved, actual int64) int64 {
		return s.budget.adjust(s.budgetKey, reserved, actual)
	}
	release := func(held int64) {
		s.budget.release(s.budgetKey, held)
	}

	emit := func(items []T, estBytes int64) (bool, error) {
		if len(items) == 0 {
			if estBytes > 0 {
				release(estBytes)
			}
			return !s.isStopped(), nil
		}
		c := &sharedStreamChunk[T]{
			seq:       nextSeq,
			items:     items,
			estBytes:  estBytes,
			budgetKey: s.budgetKey,
			budget:    s.budget,
		}
		c.refs.Store(1) // ring ownership
		nextSeq++

		var drop []*sharedStreamChunk[T]
		s.mu.Lock()
		if s.stopped || len(s.subs) == 0 {
			s.mu.Unlock()
			c.release()
			return false, nil
		}
		s.chunks = append(s.chunks, c)
		s.ringBytes += estBytes
		drop = s.evictConsumedLocked()
		s.wakeLocked()
		s.mu.Unlock()
		releaseChunks(drop)
		return true, nil
	}

	if err := produce(s.stopCh, emit, acquire, adjust, release); err != nil && !errors.Is(err, errSharedStreamStopped) {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
	}
}

func (s *sharedOffHeapStream[T]) consume(
	ctx context.Context,
	sub *sharedStreamSub,
	callerMaxChunk int,
	deliveredCount *int,
	visit func(chunk []T) bool,
) (stopped bool, fellBehind bool, err error) {
	defer s.detach(sub)

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	// Track items seen in this stream attempt so a fall-behind retry skips
	// items already delivered in an earlier attempt.
	seenInAttempt := 0

	for {
		if ctx != nil && ctx.Err() != nil {
			return true, false, ctx.Err()
		}

		var chunk *sharedStreamChunk[T]
		var drop []*sharedStreamChunk[T]
		var waitCh chan struct{}
		var streamDone bool
		var streamErr error

		s.mu.Lock()
		if sub.nextSeq < s.baseSeq {
			s.mu.Unlock()
			return false, true, nil
		}
		idx := sub.nextSeq - s.baseSeq
		if idx < len(s.chunks) {
			chunk = s.chunks[idx]
			chunk.refs.Add(1)
			sub.nextSeq++
			drop = s.evictConsumedLocked()
			if len(drop) > 0 {
				s.wakeLocked()
			}
			s.mu.Unlock()
		} else if s.done {
			streamDone = true
			streamErr = s.err
			s.mu.Unlock()
		} else if s.stopped {
			streamDone = true
			streamErr = s.err
			s.mu.Unlock()
		} else {
			waitCh = s.notifyCh
			s.mu.Unlock()
		}

		releaseChunks(drop)

		if chunk != nil {
			keep := deliverSharedChunk(ctx, chunk.items, callerMaxChunk, &seenInAttempt, deliveredCount, visit)
			chunk.release()
			if !keep {
				if ctx != nil && ctx.Err() != nil {
					return true, false, ctx.Err()
				}
				return true, false, nil
			}
			continue
		}
		if streamDone {
			return false, false, streamErr
		}

		// Bounded wait for the producer to emit the next chunk or finish.
		timer := time.NewTimer(s.maxWait)
		select {
		case <-waitCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-ctxDone:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return true, false, ctx.Err()
		case <-timer.C:
			return false, false, ErrOffHeapStreamWaitTimeout
		}
	}
}

func deliverSharedChunk[T any](
	ctx context.Context,
	items []T,
	callerMaxChunk int,
	seenInAttempt *int,
	deliveredCount *int,
	visit func(chunk []T) bool,
) bool {
	if len(items) == 0 {
		return true
	}
	skip := 0
	if *seenInAttempt < *deliveredCount {
		rem := *deliveredCount - *seenInAttempt
		if rem >= len(items) {
			*seenInAttempt += len(items)
			return true
		}
		skip = rem
		*seenInAttempt += rem
	}
	sub := items[skip:]
	*seenInAttempt += len(sub)
	if callerMaxChunk > 0 && len(sub) > callerMaxChunk {
		for off := 0; off < len(sub); off += callerMaxChunk {
			if ctx != nil && ctx.Err() != nil {
				return false
			}
			end := off + callerMaxChunk
			if end > len(sub) {
				end = len(sub)
			}
			*deliveredCount += end - off
			if !visit(sub[off:end]) {
				return false
			}
		}
		return true
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	*deliveredCount += len(sub)
	return visit(sub)
}

func estimateDecodedMocksChunkBytes(chunk []*models.Mock) int64 {
	var total int64
	for _, mk := range chunk {
		total += estimateDecodedMockBytes(mk)
	}
	return total
}

func estimateDecodedBackgroundChunkBytes(chunk []models.BackgroundRecording) int64 {
	var total int64
	for _, rec := range chunk {
		total += estimateDecodedMockBytes(rec.Mock) + 64
	}
	return total
}
