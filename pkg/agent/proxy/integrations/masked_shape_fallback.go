package integrations

import (
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

// DeliveredFakesReader is an optional MockMemDb capability exposing the bounded
// set of fake personal-data values delivered to the currently open test by
// masked dependency answers. Every MockMemDb wrapper that forwards matching
// queries (heldScope, scopedMockDb) must forward it using its own test/worker
// scope so concurrent workers never observe each other's delivered fakes.
type DeliveredFakesReader interface {
	DeliveredPIIMaskedFakes() *mocknoise.DeliveredFakes
}

// DeliveredPIIMaskedFakes returns the open test's DeliveredFakes tracker, or
// nil when db does not expose one or no masked answer has been delivered to
// this test/worker scope.
func DeliveredPIIMaskedFakes(db MockMemDb) *mocknoise.DeliveredFakes {
	if db == nil {
		return nil
	}
	r, ok := db.(DeliveredFakesReader)
	if !ok {
		return nil
	}
	df := r.DeliveredPIIMaskedFakes()
	if df == nil || !df.HasAny() {
		return nil
	}
	return df
}

// ClearIDEntry represents a single (field, value) clear-text scalar extracted
// from a request (including array elements under canonical "[]" field keys).
type ClearIDEntry struct {
	Field string
	Value string
}

// SelectOwnMaskedShapeFallbackWithLookup implements the bounded masked-answer
// fallback after exact matching and delivered-fake diff matching miss, using an
// O(1) caller-supplied lookup function (such as a singleflight-shared set index)
// to test whether a clear-text value appears in this call shape:
//   - Runs ONLY inside an open test (never outside tests) and ONLY when at
//     least one masked answer has already been delivered to THIS test scope.
//   - Considers ONLY ownUnusedInOrder (the open test's own not-yet-used
//     recordings of the same call shape, in recorded order). Never returns a
//     recording belonging to another test or an already-used recording.
//   - Clear-text ID guard (no hardcoded field-name list): for every non-empty
//     (field, val) in liveClearIDs that is NOT itself a delivered fake, if
//     isRecordedInShape(field, val) is true (including on another test's
//     recording), then ONLY an own unused recording carrying that exact
//     (field, val) may be selected; otherwise the call is refused. Values
//     recorded nowhere in this shape (such as newly generated app IDs or
//     derived/cut values from a masked answer) are never refused by field name.
func SelectOwnMaskedShapeFallbackWithLookup(
	db MockMemDb,
	liveClearIDs []ClearIDEntry,
	ownUnusedInOrder []*models.Mock,
	isRecordedInShape func(field, val string) bool,
	extractClearIDs func(*models.Mock) []ClearIDEntry,
) (*models.Mock, bool) {
	return SelectOwnMaskedShapeFallbackWithJudge(
		db,
		liveClearIDs,
		ownUnusedInOrder,
		isRecordedInShape,
		extractClearIDs,
		nil,
	)
}

// SelectOwnMaskedShapeFallbackWithJudge is like
// SelectOwnMaskedShapeFallbackWithLookup and accepts an optional protocol
// judge callback (defaulting to dynamicval.MatchValueVerdict when nil).
// A live value recorded in this shape (isRecordedInShape == true) must match
// the candidate's recorded value literally unless the judge explicitly rules
// the pair non-different (never refusing what dynamicval accepts).
func SelectOwnMaskedShapeFallbackWithJudge(
	db MockMemDb,
	liveClearIDs []ClearIDEntry,
	ownUnusedInOrder []*models.Mock,
	isRecordedInShape func(field, val string) bool,
	extractClearIDs func(*models.Mock) []ClearIDEntry,
	judge func(field, recVal, liveVal string) dynamicval.Verdict,
) (*models.Mock, bool) {
	fakes := DeliveredPIIMaskedFakes(db)
	if fakes == nil || len(ownUnusedInOrder) == 0 {
		return nil, false
	}
	if IsOutsideTest(db) {
		return nil, false
	}

	var required []ClearIDEntry
	if len(liveClearIDs) > 0 && isRecordedInShape != nil {
		for _, e := range liveClearIDs {
			if e.Field == "" || e.Value == "" {
				continue
			}
			if fakes.ContainsLiveFake(e.Value) {
				continue
			}
			if isRecordedInShape(e.Field, e.Value) {
				required = append(required, e)
			}
		}
	}

	for _, cand := range ownUnusedInOrder {
		if cand == nil {
			continue
		}
		// Never select a start-up, outside-every-test, foreign-test, or
		// already-used recording: only the open test's own unused recordings
		// are eligible, each at most once.
		if IsOutsideEveryTestRecording(db, cand) || MappedToOtherTest(db, cand.Name) {
			continue
		}
		if o, ok := db.(TestOwner); ok && !o.OwnedByOpenTest(cand) {
			continue
		}
		if IsRecordingUsed(db, cand) {
			continue
		}
		if len(required) > 0 && extractClearIDs != nil {
			recEntries := extractClearIDs(cand)
			matched := true
			for _, want := range required {
				if !clearIDEntriesMatchOne(recEntries, want, judge) {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
		}
		return cand, true
	}
	return nil, false
}

func clearIDEntriesMatchOne(have []ClearIDEntry, want ClearIDEntry, judge func(field, recVal, liveVal string) dynamicval.Verdict) bool {
	if len(have) == 0 {
		return false
	}
	for _, h := range have {
		if h.Field != want.Field {
			continue
		}
		if h.Value == want.Value {
			return true
		}
		// Only allow an explicitly non-Different protocol judge override when
		// the caller supplied one; by default a value recorded in this shape
		// (e.g. another customer's recorded ID or UUID) requires exact equality.
		if judge != nil && judge(want.Field, h.Value, want.Value) == dynamicval.VerdictAppMinted {
			return true
		}
	}
	return false
}

// SelectOwnMaskedShapeFallback is the convenience wrapper over
// SelectOwnMaskedShapeFallbackWithLookup for callers holding a small in-memory
// slice of allShapeMocks. Each mock in allShapeMocks is extracted once (never
// per field).
func SelectOwnMaskedShapeFallback(
	db MockMemDb,
	liveClearIDs map[string]string,
	ownUnusedInOrder []*models.Mock,
	allShapeMocks []*models.Mock,
	extractClearIDs func(*models.Mock) map[string]string,
) (*models.Mock, bool) {
	if len(ownUnusedInOrder) == 0 {
		return nil, false
	}
	liveList := make([]ClearIDEntry, 0, len(liveClearIDs))
	for k, v := range liveClearIDs {
		liveList = append(liveList, ClearIDEntry{Field: k, Value: v})
	}
	var recorded map[ClearIDEntry]struct{}
	if len(liveList) > 0 && extractClearIDs != nil && len(allShapeMocks) > 0 {
		recorded = make(map[ClearIDEntry]struct{}, len(allShapeMocks)*2)
		for _, m := range allShapeMocks {
			if m == nil {
				continue
			}
			for k, v := range extractClearIDs(m) {
				if k != "" && v != "" {
					recorded[ClearIDEntry{Field: k, Value: v}] = struct{}{}
				}
			}
		}
	}
	lookup := func(field, val string) bool {
		if len(recorded) == 0 {
			return false
		}
		_, ok := recorded[ClearIDEntry{Field: field, Value: val}]
		return ok
	}
	extractList := func(m *models.Mock) []ClearIDEntry {
		if extractClearIDs == nil {
			return nil
		}
		kv := extractClearIDs(m)
		out := make([]ClearIDEntry, 0, len(kv))
		for k, v := range kv {
			out = append(out, ClearIDEntry{Field: k, Value: v})
		}
		return out
	}
	return SelectOwnMaskedShapeFallbackWithLookup(db, liveList, ownUnusedInOrder, lookup, extractList)
}
