package integrations

import (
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

// SelectOwnMaskedShapeFallback implements the bounded masked-answer fallback
// after exact matching and delivered-fake diff matching miss:
//   - Runs ONLY inside an open test (never outside tests) and ONLY when at
//     least one masked answer has already been delivered to THIS test scope.
//   - Considers ONLY ownUnusedInOrder (the open test's own not-yet-used
//     recordings of the same call shape, in recorded order). Never returns a
//     recording belonging to another test or an already-used recording.
//   - Clear-text ID guard: for every non-empty (field, liveVal) in liveClearIDs
//     that is NOT itself a delivered fake, if liveVal appears at field in ANY
//     recording of this shape in allShapeMocks (including other tests'
//     recordings), then ONLY an own unused recording carrying that exact
//     (field == liveVal) may be selected; if none exists, the call is refused.
//   - Returns the first surviving recording in recorded order.
func SelectOwnMaskedShapeFallback(
	db MockMemDb,
	liveClearIDs map[string]string,
	ownUnusedInOrder []*models.Mock,
	allShapeMocks []*models.Mock,
	extractClearIDs func(*models.Mock) map[string]string,
) (*models.Mock, bool) {
	fakes := DeliveredPIIMaskedFakes(db)
	if fakes == nil || len(ownUnusedInOrder) == 0 {
		return nil, false
	}
	if IsOutsideTest(db) {
		return nil, false
	}

	// Build required exact clear-text ID constraints: any clear-text ID in the
	// live call that is NOT a delivered fake and IS recorded in this shape
	// locks matching to recordings with that exact ID value.
	var requiredIDs map[string]string
	if len(liveClearIDs) > 0 && extractClearIDs != nil {
		for field, liveVal := range liveClearIDs {
			if field == "" || liveVal == "" {
				continue
			}
			if fakes.ContainsLiveFake(liveVal) {
				continue
			}
			if clearIDRecordedInShape(field, liveVal, allShapeMocks, extractClearIDs) {
				if requiredIDs == nil {
					requiredIDs = make(map[string]string, len(liveClearIDs))
				}
				requiredIDs[field] = liveVal
			}
		}
	}

	for _, cand := range ownUnusedInOrder {
		if cand == nil {
			continue
		}
		if MappedToOtherTest(db, cand.Name) {
			continue
		}
		if len(requiredIDs) > 0 {
			recIDs := extractClearIDs(cand)
			matchedAll := true
			for field, wantVal := range requiredIDs {
				if recIDs[field] != wantVal {
					matchedAll = false
					break
				}
			}
			if !matchedAll {
				continue
			}
		}
		return cand, true
	}
	return nil, false
}

func clearIDRecordedInShape(
	field, liveVal string,
	allShapeMocks []*models.Mock,
	extractClearIDs func(*models.Mock) map[string]string,
) bool {
	for _, m := range allShapeMocks {
		if m == nil {
			continue
		}
		ids := extractClearIDs(m)
		if ids[field] == liveVal {
			return true
		}
	}
	return false
}
