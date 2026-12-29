package dynamicval

// DefaultRepeatValueMaxDistinct caps how many distinct keys RepeatValueTracker
// retains in memory while scanning recordings of a single write shape.
// 65,536 covers 30k-recording shapes without overflow while bounding worst-case
// build-time scratch memory.
const DefaultRepeatValueMaxDistinct = 65536

// RepeatValueKind classifies a write-shape field or slot from the values
// observed across all recordings of that shape.
type RepeatValueKind uint8

const (
	// RepeatValueUnclassified means no recorded values were observed for the
	// slot, so the repeat-value rule does not apply.
	RepeatValueUnclassified RepeatValueKind = iota

	// RepeatValueAnswerHasData means the shape's recorded answers carry data
	// rather than bare receipts. The app-made-per-start rule never confirms a
	// new live value when the answer carries data.
	RepeatValueAnswerHasData

	// RepeatValueAppMadePerStart means either only one distinct value appeared
	// across all recordings of this bare-receipt slot (even if recorded just
	// once, such as a single startup registration) OR every distinct recorded
	// value occurred at least twice across recordings (zero singletons: for
	// example, a repeating boot ID, two or more pods, or a restart during
	// recording). A new live value is app-made and may be confirmed where
	// bare-receipt write rules confirm.
	RepeatValueAppMadePerStart

	// RepeatValueCustomerRef means multiple distinct values appeared in this
	// bare-receipt slot, at least one repeated across recordings, and at least
	// one other occurred only once (a singleton). The slot holds a
	// customer/reference value and a never-recorded live value must be refused.
	RepeatValueCustomerRef

	// RepeatValueAllDistinct means multiple distinct values appeared across
	// recordings and none of them repeated (every recording carried a
	// different value). The repeat-value guard does not refuse; callers fall
	// through to their existing per-call new-value write rules.
	RepeatValueAllDistinct
)

// String returns a short ASCII name for k.
func (k RepeatValueKind) String() string {
	switch k {
	case RepeatValueUnclassified:
		return "unclassified"
	case RepeatValueAnswerHasData:
		return "answer_has_data"
	case RepeatValueAppMadePerStart:
		return "app_made_per_start"
	case RepeatValueCustomerRef:
		return "customer_ref"
	case RepeatValueAllDistinct:
		return "all_distinct"
	default:
		return "unknown"
	}
}

// RepeatValueAction is the replay decision for a live value against a
// write-shape slot's recorded value distribution.
type RepeatValueAction uint8

const (
	// RepeatValueActionAsBefore means the repeat-value rule does not intervene
	// for this differing/unclassified place (for example, an all-distinct place
	// with a new live value, a data-bearing answer, or an unclassified slot).
	// Callers continue with their existing matching and bare-receipt write
	// rules.
	RepeatValueActionAsBefore RepeatValueAction = iota

	// RepeatValueActionConfirmAppMade means the bare-receipt slot carried only
	// one distinct value across all recordings (even once) or every distinct
	// recorded value occurred at least twice, so the new live value is app-made
	// per start and may be confirmed where bare-receipt write rules confirm.
	RepeatValueActionConfirmAppMade

	// RepeatValueActionRefuse means the live value was never recorded at a
	// customer/reference slot (mixed repeating + singleton values) and must be
	// refused.
	RepeatValueActionRefuse

	// RepeatValueActionRecorded means the live value was already recorded at
	// this slot. It behaves as today on its own and does not count against
	// confirming other differing app-made places in CombineRepeatValueActions.
	RepeatValueActionRecorded
)

// String returns a short ASCII name for a.
func (a RepeatValueAction) String() string {
	switch a {
	case RepeatValueActionAsBefore:
		return "as_before"
	case RepeatValueActionConfirmAppMade:
		return "confirm_app_made"
	case RepeatValueActionRefuse:
		return "refuse"
	case RepeatValueActionRecorded:
		return "recorded"
	default:
		return "unknown"
	}
}

// ClassifyRepeatValueSummary classifies a write-shape slot from its
// cross-recording value distribution:
//   - totalRecordings: number of recordings of the shape that carried a value
//     in this slot.
//   - distinctValues: number of distinct values seen across those recordings.
//   - repeatedDistinct: number of distinct values that appeared in at least
//     two recordings (so distinctValues - repeatedDistinct is the number of
//     values that appeared only once).
//   - answerHasData: true when the shape's recorded answers carry data rather
//     than bare receipts.
//
// Rule (bare receipts only; answerHasData == true never confirms):
//   - Only ONE distinct value across all recordings (even if recorded just
//     once) OR every distinct value occurs at least twice (repeatedDistinct >=
//     distinctValues, zero singletons): RepeatValueAppMadePerStart (confirm).
//   - Multiple distinct values where none repeats (repeatedDistinct == 0):
//     RepeatValueAllDistinct (as before).
//   - Multiple distinct values where at least one repeats AND at least one
//     occurs only once: RepeatValueCustomerRef (refuse never-recorded live
//     values).
//
// Value format (number, UUID, string), recording set size, list form, and
// other varying fields (such as request_id) do not alter the classification.
func ClassifyRepeatValueSummary(totalRecordings, distinctValues, repeatedDistinct int, answerHasData bool) RepeatValueKind {
	if answerHasData {
		return RepeatValueAnswerHasData
	}
	if totalRecordings <= 0 || distinctValues <= 0 {
		return RepeatValueUnclassified
	}
	if distinctValues == 1 || repeatedDistinct >= distinctValues {
		return RepeatValueAppMadePerStart
	}
	if repeatedDistinct <= 0 {
		return RepeatValueAllDistinct
	}
	return RepeatValueCustomerRef
}

// DecideRepeatValueFromKind maps a slot's RepeatValueKind and whether the live
// value appeared in the shape's recordings to a RepeatValueAction.
//
// An answer with data (RepeatValueAnswerHasData) is never confirmed via this
// rule and returns RepeatValueActionAsBefore so existing read/data-answer
// matching continues unchanged.
func DecideRepeatValueFromKind(kind RepeatValueKind, liveInRecorded bool) RepeatValueAction {
	if kind == RepeatValueAnswerHasData {
		return RepeatValueActionAsBefore
	}
	if liveInRecorded {
		return RepeatValueActionRecorded
	}
	switch kind {
	case RepeatValueAppMadePerStart:
		return RepeatValueActionConfirmAppMade
	case RepeatValueCustomerRef:
		return RepeatValueActionRefuse
	default:
		return RepeatValueActionAsBefore
	}
}

// CombineRepeatValueActions combines per-slot RepeatValueAction results for a
// single multi-field write.
//
// Precedence:
//  1. Any RepeatValueActionRefuse refuses the write.
//  2. Otherwise, RepeatValueActionConfirmAppMade is returned ONLY when at least
//     one place is RepeatValueActionConfirmAppMade AND no differing place is
//     RepeatValueActionAsBefore (a place whose live value was already recorded,
//     RepeatValueActionRecorded, does not count against confirming).
//  3. Otherwise, RepeatValueActionAsBefore (for example, a new pod ID beside a
//     new unrecorded order ID or request ID stays AsBefore so existing per-call
//     write rules decide).
func CombineRepeatValueActions(actions ...RepeatValueAction) RepeatValueAction {
	hasConfirm := false
	hasAsBefore := false
	for _, a := range actions {
		switch a {
		case RepeatValueActionRefuse:
			return RepeatValueActionRefuse
		case RepeatValueActionConfirmAppMade:
			hasConfirm = true
		case RepeatValueActionAsBefore:
			hasAsBefore = true
		case RepeatValueActionRecorded:
			// Already-recorded slot value does not count against confirming.
		}
	}
	if hasConfirm && !hasAsBefore {
		return RepeatValueActionConfirmAppMade
	}
	return RepeatValueActionAsBefore
}

// ClassifyRepeatValues classifies a write-shape slot from the slice of values
// recorded across all recordings of the shape (one element per recording).
func ClassifyRepeatValues(recorded []string, answerHasData bool) RepeatValueKind {
	kind, _ := classifyRepeatValuesWithKnown(recorded, "", false, answerHasData)
	return kind
}

// DecideRepeatValue classifies a write-shape slot from recorded (one element
// per recording) and returns the replay action for live.
func DecideRepeatValue(recorded []string, live string, answerHasData bool) RepeatValueAction {
	kind, liveKnown := classifyRepeatValuesWithKnown(recorded, live, true, answerHasData)
	return DecideRepeatValueFromKind(kind, liveKnown)
}

func classifyRepeatValuesWithKnown(recorded []string, live string, checkLive bool, answerHasData bool) (RepeatValueKind, bool) {
	if answerHasData {
		if checkLive {
			for _, v := range recorded {
				if v == live {
					return RepeatValueAnswerHasData, true
				}
			}
		}
		return RepeatValueAnswerHasData, false
	}
	n := len(recorded)
	if n == 0 {
		return RepeatValueUnclassified, false
	}
	// Fast path for the common single-value case (zero heap allocations).
	first := recorded[0]
	liveKnown := checkLive && first == live
	allSame := true
	for i := 1; i < n; i++ {
		v := recorded[i]
		if checkLive && v == live {
			liveKnown = true
		}
		if v != first {
			allSame = false
			break
		}
	}
	if allSame {
		repeated := 0
		if n >= 2 {
			repeated = 1
		}
		return ClassifyRepeatValueSummary(n, 1, repeated, false), liveKnown
	}

	counts := make(map[string]uint8, min(n, 64))
	repeated := 0
	for _, v := range recorded {
		if checkLive && v == live {
			liveKnown = true
		}
		switch counts[v] {
		case 0:
			counts[v] = 1
		case 1:
			counts[v] = 2
			repeated++
		}
	}
	return ClassifyRepeatValueSummary(n, len(counts), repeated, false), liveKnown
}

type repeatValueKey struct {
	hi uint64
	lo uint64
}

func repeatValueStringKey(s string) repeatValueKey {
	const (
		fnvOffset64 uint64 = 14695981039346656037
		fnvPrime64  uint64 = 1099511628211
		altOffset64 uint64 = 0x9e3779b97f4a7c15
	)
	hi := fnvOffset64
	lo := altOffset64 ^ uint64(len(s))
	for i := 0; i < len(s); i++ {
		hi ^= uint64(s[i])
		hi *= fnvPrime64
		lo ^= uint64(s[len(s)-1-i])
		lo *= fnvPrime64
	}
	return repeatValueKey{hi: hi, lo: lo}
}

func repeatValueHashKey(h uint64) repeatValueKey {
	return repeatValueKey{hi: h}
}

// RepeatValueTracker streams slot values across all recordings of a write shape
// without retaining raw strings in memory. The zero value is ready to use with
// DefaultRepeatValueMaxDistinct and performs zero heap allocations when all
// recordings carry a single scalar value.
//
// A tracker instance must use either the string methods (Observe /
// ObserveRecording) or the hash methods (ObserveHash / ObserveRecordingHashes)
// consistently.
type RepeatValueTracker struct {
	maxDistinct      int
	totalRecordings  int
	distinctValues   int
	repeatedDistinct int
	hasFirst         bool
	firstKey         repeatValueKey
	firstCount       uint8
	overflow         bool
	counts           map[repeatValueKey]uint8
}

// NewRepeatValueTracker returns a tracker with distinct-key tracking capped at
// maxDistinct (defaulting to DefaultRepeatValueMaxDistinct when <= 0).
func NewRepeatValueTracker(maxDistinct int) *RepeatValueTracker {
	if maxDistinct <= 0 {
		maxDistinct = DefaultRepeatValueMaxDistinct
	}
	return &RepeatValueTracker{maxDistinct: maxDistinct}
}

func (t *RepeatValueTracker) limit() int {
	if t.maxDistinct <= 0 {
		return DefaultRepeatValueMaxDistinct
	}
	return t.maxDistinct
}

// Observe records a single scalar value from one recording of the shape.
func (t *RepeatValueTracker) Observe(val string) {
	t.totalRecordings++
	t.observeKey(repeatValueStringKey(val))
}

// ObserveHash records a single pre-hashed scalar value from one recording of
// the shape.
func (t *RepeatValueTracker) ObserveHash(h uint64) {
	t.totalRecordings++
	t.observeKey(repeatValueHashKey(h))
}

// ObserveRecording records a list of values from a single recording of the
// shape, deduplicating values that appear multiple times inside the same
// recording so only cross-recording repetition counts. An empty call is a
// no-op.
func (t *RepeatValueTracker) ObserveRecording(vals ...string) {
	if len(vals) == 0 {
		return
	}
	if len(vals) == 1 {
		t.Observe(vals[0])
		return
	}
	t.totalRecordings++
	if len(vals) <= 8 {
		var seen [8]repeatValueKey
		n := 0
		for _, v := range vals {
			k := repeatValueStringKey(v)
			dup := false
			for i := 0; i < n; i++ {
				if seen[i] == k {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			seen[n] = k
			n++
			t.observeKey(k)
		}
		return
	}
	seen := make(map[repeatValueKey]struct{}, len(vals))
	for _, v := range vals {
		k := repeatValueStringKey(v)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		t.observeKey(k)
	}
}

// ObserveRecordingHashes is the pre-hashed equivalent of ObserveRecording.
func (t *RepeatValueTracker) ObserveRecordingHashes(hashes ...uint64) {
	if len(hashes) == 0 {
		return
	}
	if len(hashes) == 1 {
		t.ObserveHash(hashes[0])
		return
	}
	t.totalRecordings++
	if len(hashes) <= 8 {
		var seen [8]repeatValueKey
		n := 0
		for _, h := range hashes {
			k := repeatValueHashKey(h)
			dup := false
			for i := 0; i < n; i++ {
				if seen[i] == k {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			seen[n] = k
			n++
			t.observeKey(k)
		}
		return
	}
	seen := make(map[repeatValueKey]struct{}, len(hashes))
	for _, h := range hashes {
		k := repeatValueHashKey(h)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		t.observeKey(k)
	}
}

func (t *RepeatValueTracker) observeKey(k repeatValueKey) {
	if !t.hasFirst {
		t.hasFirst = true
		t.firstKey = k
		t.firstCount = 1
		t.distinctValues = 1
		return
	}
	if t.counts == nil {
		if k == t.firstKey {
			if t.firstCount == 1 {
				t.firstCount = 2
				t.repeatedDistinct = 1
			}
			return
		}
		lim := t.limit()
		if lim < 2 {
			t.overflow = true
			t.distinctValues++
			return
		}
		t.counts = make(map[repeatValueKey]uint8, 4)
		t.counts[t.firstKey] = t.firstCount
		t.counts[k] = 1
		t.distinctValues = 2
		return
	}
	if c, exists := t.counts[k]; exists {
		if c == 1 {
			t.counts[k] = 2
			t.repeatedDistinct++
		}
		return
	}
	if len(t.counts) < t.limit() {
		t.counts[k] = 1
		t.distinctValues++
		return
	}
	t.overflow = true
	t.distinctValues++
}

// Classify returns the RepeatValueKind for all recordings observed so far
// without allocating a known-value snapshot.
func (t *RepeatValueTracker) Classify(answerHasData bool) RepeatValueKind {
	if t == nil {
		return ClassifyRepeatValueSummary(0, 0, 0, answerHasData)
	}
	return ClassifyRepeatValueSummary(t.totalRecordings, t.distinctValues, t.repeatedDistinct, answerHasData)
}

// Summary freezes the tracker's current classification into an immutable
// RepeatValueSummary safe for concurrent read-only replay queries. Scratch maps
// for data-bearing or unclassified shapes are not retained.
func (t *RepeatValueTracker) Summary(answerHasData bool) RepeatValueSummary {
	if t == nil {
		return RepeatValueSummary{
			Kind: ClassifyRepeatValueSummary(0, 0, 0, answerHasData),
		}
	}
	kind := t.Classify(answerHasData)
	s := RepeatValueSummary{
		Kind:               kind,
		TotalRecordings:    t.totalRecordings,
		DistinctValues:     t.distinctValues,
		RepeatedDistinct:   t.repeatedDistinct,
		KnownSetIncomplete: t.overflow,
	}
	if !t.hasFirst || kind == RepeatValueAnswerHasData || kind == RepeatValueUnclassified {
		if t.counts != nil {
			s.KnownSetIncomplete = true
		}
		return s
	}
	if t.counts == nil {
		s.hasKnownFirst = true
		s.knownFirst = t.firstKey
		return s
	}
	known := make(map[repeatValueKey]struct{}, len(t.counts))
	for k := range t.counts {
		known[k] = struct{}{}
	}
	s.knownSet = known
	return s
}

// RepeatValueSummary is an immutable, concurrency-safe snapshot produced by
// RepeatValueTracker.Summary.
type RepeatValueSummary struct {
	Kind               RepeatValueKind
	TotalRecordings    int
	DistinctValues     int
	RepeatedDistinct   int
	KnownSetIncomplete bool

	hasKnownFirst bool
	knownFirst    repeatValueKey
	knownSet      map[repeatValueKey]struct{}
}

// Known reports whether live appeared in the retained recorded keys, and
// whether the answer is authoritative (complete == true). When known is true,
// the value was definitely recorded even if KnownSetIncomplete is true.
func (s RepeatValueSummary) Known(live string) (known bool, complete bool) {
	return s.knownKey(repeatValueStringKey(live))
}

// KnownHash is the pre-hashed equivalent of Known.
func (s RepeatValueSummary) KnownHash(h uint64) (known bool, complete bool) {
	return s.knownKey(repeatValueHashKey(h))
}

func (s RepeatValueSummary) knownKey(k repeatValueKey) (known bool, complete bool) {
	if s.hasKnownFirst {
		if k == s.knownFirst {
			return true, true
		}
		return false, !s.KnownSetIncomplete
	}
	if s.knownSet != nil {
		if _, ok := s.knownSet[k]; ok {
			return true, true
		}
		return false, !s.KnownSetIncomplete
	}
	return false, !s.KnownSetIncomplete && s.TotalRecordings == 0
}

// DecideLiveKnown returns the replay action when the caller already determined
// whether the live value exists in the shape's recorded set (for example, via a
// protocol-level recorded-value index).
func (s RepeatValueSummary) DecideLiveKnown(liveInRecorded bool) RepeatValueAction {
	return DecideRepeatValueFromKind(s.Kind, liveInRecorded)
}

// DecideLive returns the replay action for live using the summary's retained
// recorded keys. If KnownSetIncomplete is true and live is not in the retained
// set, customer-ref summaries fail closed (refuse); callers with a full
// disk/index lookup may check KnownSetIncomplete and call DecideLiveKnown
// instead.
func (s RepeatValueSummary) DecideLive(live string) RepeatValueAction {
	if s.Kind == RepeatValueAnswerHasData || s.Kind == RepeatValueUnclassified {
		return RepeatValueActionAsBefore
	}
	known, _ := s.Known(live)
	return DecideRepeatValueFromKind(s.Kind, known)
}

// DecideLiveHash is the pre-hashed equivalent of DecideLive.
func (s RepeatValueSummary) DecideLiveHash(h uint64) RepeatValueAction {
	if s.Kind == RepeatValueAnswerHasData || s.Kind == RepeatValueUnclassified {
		return RepeatValueActionAsBefore
	}
	known, _ := s.KnownHash(h)
	return DecideRepeatValueFromKind(s.Kind, known)
}
