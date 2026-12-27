package integrations

import "sync/atomic"

// ExactWalkStopInput captures the invariants required to decide whether an
// exact-match candidate visited during a matcher walk cannot be outranked by
// any subsequent recording in the same walk.
//
// The contract is fail-closed: every boolean precondition defaults to false
// (keep walking). CanStopExactWalk returns true (safe to stop immediately)
// only when every required invariant holds and no forbidding flag is set.
type ExactWalkStopInput struct {
	// ExactMatch must be true only when the candidate matches the live call in
	// every compared field, including marked/noise-checked fields and protocol
	// attributes, never a drifted, fuzzy, or partial fallback.
	ExactMatch bool

	// Unused must be true when the candidate has not yet been marked used in
	// the store or the parser's replay/outside ledgers. When Unused is false
	// (a used recording), CanStopExactWalk returns true only if
	// AllUnusedExhausted is also true and no later tie-breaker is active.
	Unused bool

	// AllUnusedExhausted must be true only when the walk has already proved
	// that no unvisited unused recording of equal or better scope remains
	// later in this walk (for example, WalkExactKey finished its unused pass
	// or ExactKeyCursor reached the end of the slice and the walk is now
	// visiting used recordings in winning order).
	AllUnusedExhausted bool

	// BestScope must be true only when no later recording in this walk can
	// occupy a strictly higher-priority scope or rank (for example the open
	// test's own window/mapping, or the minimum achievable present-pause /
	// outside-gap rank).
	BestScope bool

	// RecordedOrder must be true only when the walk visits candidates in
	// canonical winning order for the current pass (recorded order for unused
	// or first-wins passes, or newest-first for used outside-read passes) so
	// ties at BestScope keep the first recording met.
	RecordedOrder bool

	// LoginSatisfied must be true only when no later recording can improve
	// login, database, user, or auth/header preference rank for this call.
	LoginSatisfied bool

	// ConnectionSatisfied must be true only when no later recording can
	// improve connection, transaction, or stream binding affinity (for example
	// bound connection and transaction state already agree, or no binding rule
	// applies).
	ConnectionSatisfied bool

	// WholeWalkRequired, when true, forbids early stopping because the caller
	// explicitly requested an unaccelerated full walk (for diagnostics,
	// probing, or fast-vs-full differential oracles).
	WholeWalkRequired bool

	// LaterTieBreakerActive, when true, forbids early stopping because a later
	// equal recording of the same scope could still win via a non-first-wins
	// tie-breaker inside this walk (such as newest timestamp among used reads
	// when walking oldest-first, closest clock distance accumulated in the
	// loop, or higher header-value preference score).
	LaterTieBreakerActive bool
}

// CanStopExactWalk reports whether no later recording in the current walk can
// beat the candidate described by in.
//
// Parsers call this function at their exact-match door for both unused and
// used recordings (inside a test and in pauses) instead of maintaining
// per-protocol early-stop heuristics. Returning true guarantees that stopping
// the walk immediately yields the same winner as completing the full walk.
func CanStopExactWalk(in ExactWalkStopInput) bool {
	if !in.ExactMatch || !in.BestScope || !in.RecordedOrder {
		return false
	}
	if !in.Unused && !in.AllUnusedExhausted {
		return false
	}
	if !in.LoginSatisfied || !in.ConnectionSatisfied {
		return false
	}
	if in.WholeWalkRequired || in.LaterTieBreakerActive {
		return false
	}
	return true
}

// ExactKeyCursor tracks the monotonic prefix of permanently-used recordings
// for one exact-match key within a single staging generation or snapshot.
//
// Invariant: for every index j < Load(), the item at j has already been
// observed permanently used in the current staging generation (call Reset or
// discard the cursor on restage/rewind). Callers start their walk at
// FirstUnused so repeated or concurrent calls never walk past thousands of
// already-used equal recordings.
//
// The zero value is ready to use and safe for concurrent callers.
type ExactKeyCursor struct {
	next atomic.Int64
}

// Load returns the current cached cursor index (>= 0).
func (c *ExactKeyCursor) Load() int {
	if c == nil {
		return 0
	}
	v := c.next.Load()
	if v < 0 {
		return 0
	}
	return int(v)
}

// Reset rewinds the cursor to 0. Call only when the cursor's slice is replaced
// or a staging generation resets.
func (c *ExactKeyCursor) Reset() {
	if c == nil {
		return
	}
	c.next.Store(0)
}

// FirstUnused returns the smallest index i in [0, n] for which isUsed(i) is
// false (or n when every entry is used), advancing the cursor monotonically
// past any permanently-used prefix in amortized O(1) time.
//
// isUsed must reflect permanent consumption in the current generation (never
// per-call skips such as login, header, or transaction mismatch).
func (c *ExactKeyCursor) FirstUnused(n int, isUsed func(idx int) bool) int {
	if n <= 0 {
		return 0
	}
	start := 0
	if c != nil {
		if v := int(c.next.Load()); v > 0 {
			start = v
		}
		if start > n {
			start = n
		}
	}
	if isUsed == nil {
		return start
	}
	i := start
	for i < n && isUsed(i) {
		i++
	}
	if c != nil && i > start {
		c.advanceTo(i)
	}
	return i
}

// MarkUsedAt hints that the item at idx was just permanently consumed in the
// store. It advances the cursor from idx to idx+1 using compare-and-swap only
// when idx is at the front of the unused suffix, so out-of-order claims (after
// temporarily skipping an earlier unused item for a per-call rule) never hide
// earlier unconsumed items.
func (c *ExactKeyCursor) MarkUsedAt(idx int) {
	if c == nil || idx < 0 {
		return
	}
	c.next.CompareAndSwap(int64(idx), int64(idx+1))
}

func (c *ExactKeyCursor) advanceTo(target int) {
	t := int64(target)
	for {
		cur := c.next.Load()
		if cur >= t {
			return
		}
		if c.next.CompareAndSwap(cur, t) {
			return
		}
	}
}

// ExactKeyUsedOrder controls whether and in what order WalkExactKey visits
// used recordings after every unused recording for the key has been exhausted.
type ExactKeyUsedOrder uint8

const (
	// UsedNone skips used recordings altogether (standard inside an open test
	// where consumed per-test recordings are not re-served).
	UsedNone ExactKeyUsedOrder = iota

	// UsedRecordedOrder visits used recordings from index 0 to len(items)-1.
	UsedRecordedOrder

	// UsedNewestFirst visits used recordings from len(items)-1 down to 0 so
	// an outside read whose slice is in chronological recorded order meets
	// the newest used recording first and can stop on the first hit.
	// If items are not sorted chronologically, the caller must set
	// LaterTieBreakerActive=true in CanStopExactWalk.
	UsedNewestFirst
)

// WalkExactKey walks equal-key recordings in two phases:
//
//  1. Unused phase: starting at cur.FirstUnused (or 0 when wholeWalk is true
//     or cur is nil), visits each unused item in recorded order with
//     unused=true, allUnusedExhausted=false.
//  2. Used phase (only if phase 1 did not stop and usedOrder != UsedNone):
//     visits used items in usedOrder with unused=false,
//     allUnusedExhausted=true.
//
// Walking stops immediately when visit returns true (typically the result of
// CanStopExactWalk). When wholeWalk is true, cur is neither read nor mutated,
// letting differential tests compare fast cursor+early-stop walks against
// unaccelerated full walks.
func WalkExactKey[T any](
	cur *ExactKeyCursor,
	items []T,
	isUsed func(T) bool,
	usedOrder ExactKeyUsedOrder,
	wholeWalk bool,
	visit func(item T, idx int, unused bool, allUnusedExhausted bool) (stop bool),
) {
	if visit == nil || len(items) == 0 {
		return
	}
	if isUsed == nil {
		isUsed = func(T) bool { return false }
	}

	start := 0
	if !wholeWalk && cur != nil {
		start = cur.FirstUnused(len(items), func(i int) bool { return isUsed(items[i]) })
	}
	for i := start; i < len(items); i++ {
		if isUsed(items[i]) {
			continue
		}
		if visit(items[i], i, true, false) {
			return
		}
	}

	switch usedOrder {
	case UsedRecordedOrder:
		for i := 0; i < len(items); i++ {
			if !isUsed(items[i]) {
				continue
			}
			if visit(items[i], i, false, true) {
				return
			}
		}
	case UsedNewestFirst:
		for i := len(items) - 1; i >= 0; i-- {
			if !isUsed(items[i]) {
				continue
			}
			if visit(items[i], i, false, true) {
				return
			}
		}
	}
}
