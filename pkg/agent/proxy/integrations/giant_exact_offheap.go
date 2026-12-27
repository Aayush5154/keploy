package integrations

import (
	"time"

	"go.keploy.io/server/v3/pkg/models"
)

// GiantExactOffHeapRequest configures SelectGiantExactOffHeap, the shared
// O(1)-decode selector for deferred giant exact cohorts (> 4,096 equal
// recordings kept on disk by ExactPoolWindow / UnfilteredWindow).
//
// Invariants preserved relative to the full in-memory walk:
//   - Order: an open test's own recordings come before outside recordings;
//     outside a test, present-pause unused recordings come first in recorded
//     order, then other-pause unused recordings in recorded order, then
//     already-used recordings (latest-first when WantLatestUsed is true).
//   - Eligibility: IsAppStartHidden, Match, and OwnerFilter are all consulted
//     BEFORE stopping the walk; a recording that fails any check never ends
//     the walk.
//   - Residency: at most ChunkSize recordings are decoded per step, and when
//     AdmitWinner is true ONLY the single winning mock is admitted via
//     AdmitWindowMock.
type GiantExactOffHeapRequest struct {
	// Keys lists the exact cohort keys to inspect (typically one exact-call
	// key). SelectGiantExactOffHeap is a no-op when no key is a deferred giant
	// cohort and OpenTestOwn/ResidentCandidates are empty.
	Keys []string

	// ChunkSize caps how many off-heap recordings are decoded per batch.
	// Defaults to 8 when <= 0.
	ChunkSize int

	// UnusedOnly skips tier-2 (already-used) recordings completely (for writes).
	UnusedOnly bool

	// WantLatestUsed walks tier-2 (already-used) recordings in reverse recorded
	// order so repeating the latest used recording decodes O(1) entries instead
	// of scanning the entire giant cohort forward.
	WantLatestUsed bool

	// AdmitWinner admits ONLY the selected off-heap winner into resident memory
	// via AdmitWindowMock before returning. Leave false during dry probes.
	AdmitWinner bool

	// OpenTestOwn holds the open test's own resident candidates (when a test
	// window is open). Evaluated strictly BEFORE any outside/off-heap recording.
	OpenTestOwn []*models.Mock

	// ResidentCandidates holds any already-resident outside/pool candidates for
	// the same exact key so the selector preserves exact recorded order across
	// mixed resident + off-heap cohorts.
	ResidentCandidates []*models.Mock

	// IsUsed reports whether mock name is already used/spent/claimed. Evaluated
	// on compact index metadata BEFORE decoding off-heap mocks.
	IsUsed func(name string) bool

	// Match reports whether candidate m fits the live request (exact payload,
	// headers, login, authority, hooks). A candidate with Match(m) == false
	// never stops the walk.
	Match func(m *models.Mock) bool

	// OwnerFilter is an optional owner-isolation predicate (e.g. wrapping
	// FilterOutsideFieldOwners) evaluated on matching candidates BEFORE
	// stopping the walk. When decided == true, only candidates with fits[i]
	// remain eligible; if none survive, the walk continues.
	OwnerFilter func(cands []*models.Mock) (fits []bool, decided bool)

	// Claim optionally claims a winning candidate atomically (e.g. under 200
	// concurrent callers). If Claim returns false, the walk continues to the
	// next fitting candidate without stopping.
	Claim func(m *models.Mock) bool

	// Earlier reports whether a precedes b in canonical recorded order.
	// Defaults to ReqTimestampMock / PlaceOf / SortOrder / Name order.
	Earlier func(a, b *models.Mock) bool
}

// GiantExactOffHeapResult reports the recording selected by
// SelectGiantExactOffHeap.
type GiantExactOffHeapResult struct {
	Mock       *models.Mock
	Found      bool
	UsedRepeat bool
	FromOwn    bool
	FromDisk   bool
}

type giantAppStartHiddenChecker interface {
	IsAppStartHidden(mk *models.Mock) bool
}

func giantIsAppStartHidden(db MockMemDb, mk *models.Mock) bool {
	if db == nil || mk == nil {
		return false
	}
	if c, ok := db.(giantAppStartHiddenChecker); ok && c.IsAppStartHidden(mk) {
		return true
	}
	type baseProvider interface{ BaseMockDb() MockMemDb }
	if bp, ok := db.(baseProvider); ok {
		if b := bp.BaseMockDb(); b != nil && b != db {
			return giantIsAppStartHidden(b, mk)
		}
	}
	return false
}

func giantDefaultEarlier(a, b *models.Mock) bool {
	if a == nil {
		return false
	}
	if b == nil {
		return true
	}
	pa, pb := models.PlaceOf(a), models.PlaceOf(b)
	if !pa.Equal(pb) {
		if pa.IsZero() {
			return false
		}
		if pb.IsZero() {
			return true
		}
		return pa.Before(pb)
	}
	if a.TestModeInfo.SortOrder != b.TestModeInfo.SortOrder {
		return a.TestModeInfo.SortOrder < b.TestModeInfo.SortOrder
	}
	return a.Name < b.Name
}

func giantPauseIndexForNano(sched *models.WindowSchedule, placeTsNano int64) (int, bool) {
	if sched == nil || sched.Len() == 0 || placeTsNano == 0 {
		return 0, false
	}
	return sched.CurrentIndex(time.Unix(0, placeTsNano)) + 1, true
}

func giantFilterCandidates(db MockMemDb, cands []*models.Mock, req *GiantExactOffHeapRequest) []*models.Mock {
	if len(cands) == 0 {
		return nil
	}
	var matched []*models.Mock
	for _, m := range cands {
		if m == nil {
			continue
		}
		if giantIsAppStartHidden(db, m) {
			continue
		}
		if req.Match != nil && !req.Match(m) {
			continue
		}
		matched = append(matched, m)
	}
	if len(matched) == 0 || req.OwnerFilter == nil {
		return matched
	}
	fits, decided := req.OwnerFilter(matched)
	if !decided || len(fits) != len(matched) {
		return matched
	}
	kept := matched[:0]
	for i, m := range matched {
		if fits[i] {
			kept = append(kept, m)
		}
	}
	return kept
}

// SelectGiantExactOffHeap selects the exact winning recording from a deferred
// giant off-heap cohort (and any open-test own / resident candidates for the
// same key) in O(1) disk decodes while preserving full-walk order, owner
// filtering, and app-start hiding.
func SelectGiantExactOffHeap(db MockMemDb, kind models.Kind, req GiantExactOffHeapRequest) (GiantExactOffHeapResult, error) {
	if db == nil {
		return GiantExactOffHeapResult{}, nil
	}
	earlier := req.Earlier
	if earlier == nil {
		earlier = giantDefaultEarlier
	}
	isUsed := func(name string) bool {
		return name != "" && req.IsUsed != nil && req.IsUsed(name)
	}

	// Rule (a): an open test's own recordings ALWAYS precede outside/off-heap
	// recordings.
	if len(req.OpenTestOwn) > 0 {
		ownFits := giantFilterCandidates(db, req.OpenTestOwn, &req)
		var bestOwn *models.Mock
		for _, m := range ownFits {
			if isUsed(m.Name) {
				continue
			}
			if bestOwn == nil || earlier(m, bestOwn) {
				bestOwn = m
			}
		}
		if bestOwn != nil {
			if req.Claim == nil || req.Claim(bestOwn) {
				return GiantExactOffHeapResult{Mock: bestOwn, Found: true, FromOwn: true}, nil
			}
			// If claim raced, retry remaining unused own candidates in order.
			for _, m := range ownFits {
				if m == bestOwn || isUsed(m.Name) {
					continue
				}
				if req.Claim(m) {
					return GiantExactOffHeapResult{Mock: m, Found: true, FromOwn: true}, nil
				}
			}
		}
	}

	curPause, sched, hasSched := CurrentPauseIndex(db)
	inOpenTest := false
	if sv, ok := SequenceViewOf(db); ok && sv.Test != "" {
		inOpenTest = true
	}

	// Note: ExactPoolWindow.streamOffHeapCohortOrderedIn already skips
	// later-pause non-reusable LifetimePerTest entries at app start before
	// decoding from disk (0 gob decodes), while keeping LifetimeSession,
	// protocol-phase, OpenAtStop, and reusable-worker recordings visible in
	// Tier 1 so startonlylater / outsideold remain served.
	classifyPlace := func(name string, placeTsNano int64) int8 {
		if isUsed(name) {
			if req.UnusedOnly {
				return -1
			}
			return 2
		}
		if !inOpenTest && hasSched {
			if rp, placed := giantPauseIndexForNano(sched, placeTsNano); placed {
				if rp == curPause {
					return 0
				}
				return 1
			}
		}
		return 0
	}

	// Partition any already-resident outside candidates by the exact same tier
	// function so mixed resident + off-heap cohorts preserve identical order.
	var resT0, resT1, resT2 []*models.Mock
	if len(req.ResidentCandidates) > 0 {
		resFits := giantFilterCandidates(db, req.ResidentCandidates, &req)
		for _, m := range resFits {
			var placeNano int64
			if p := models.PlaceOf(m); !p.IsZero() {
				placeNano = p.UnixNano()
			}
			switch classifyPlace(m.Name, placeNano) {
			case 0:
				resT0 = append(resT0, m)
			case 1:
				resT1 = append(resT1, m)
			case 2:
				resT2 = append(resT2, m)
			}
		}
	}

	pickBestFromSlice := func(cands []*models.Mock, latest bool) *models.Mock {
		var best *models.Mock
		for _, m := range cands {
			if best == nil {
				best = m
				continue
			}
			if latest {
				if earlier(best, m) {
					best = m
				}
			} else if earlier(m, best) {
				best = m
			}
		}
		return best
	}

	bestResT0 := pickBestFromSlice(resT0, false)
	bestResT1 := pickBestFromSlice(resT1, false)
	bestResT2 := pickBestFromSlice(resT2, req.WantLatestUsed)

	hasGiant := len(req.Keys) > 0 && HasDeferredGiantCohort(db, kind, req.Keys...)
	if !hasGiant {
		// No deferred giant off-heap cohort: resolve purely from resident tiers
		// using the exact same priority order.
		for _, tier := range []struct {
			cands  []*models.Mock
			used   bool
			latest bool
		}{
			{resT0, false, false},
			{resT1, false, false},
			{resT2, true, req.WantLatestUsed},
		} {
			for len(tier.cands) > 0 {
				pick := pickBestFromSlice(tier.cands, tier.latest)
				if pick == nil {
					break
				}
				if req.Claim == nil || req.Claim(pick) {
					return GiantExactOffHeapResult{Mock: pick, Found: true, UsedRepeat: tier.used}, nil
				}
				next := tier.cands[:0]
				for _, c := range tier.cands {
					if c != pick {
						next = append(next, c)
					}
				}
				tier.cands = next
			}
		}
		return GiantExactOffHeapResult{}, nil
	}

	chunkSize := req.ChunkSize
	if chunkSize <= 0 {
		chunkSize = 8
	}

	var (
		diskT0   *models.Mock
		diskT1   *models.Mock
		diskT2   *models.Mock
		winner   *models.Mock
		winUsed  bool
		fromDisk bool
	)

	tryClaim := func(m *models.Mock) bool {
		return m != nil && (req.Claim == nil || req.Claim(m))
	}

	// Stream off-heap tiers lazily: tier 0 (present pause unused), then tier 1
	// (other pause unused), then tier 2 (used; reverse if WantLatestUsed).
	// Stop immediately on the first fitting, claimable candidate in the highest
	// non-empty tier, comparing against any resident candidate of that tier so
	// resident + off-heap order always matches the full walk.
	err := StreamWindowOffHeapCohortOrdered(db, kind, req.Keys, chunkSize, req.WantLatestUsed, classifyPlace, func(tier int8, chunk []*models.Mock) bool {
		// Before entering tier 1, if tier 0 already had a resident winner, stop
		// immediately without decoding tier 1.
		if tier >= 1 && bestResT0 != nil && winner == nil {
			if tryClaim(bestResT0) {
				winner = bestResT0
				return false
			}
			bestResT0 = nil
		}
		// Before entering tier 2, if tier 1 already had a resident winner, stop
		// immediately without decoding tier 2.
		if tier >= 2 && bestResT1 != nil && winner == nil {
			if tryClaim(bestResT1) {
				winner = bestResT1
				return false
			}
			bestResT1 = nil
		}

		fits := giantFilterCandidates(db, chunk, &req)
		if len(fits) == 0 {
			return true
		}
		for _, m := range fits {
			switch tier {
			case 0:
				if bestResT0 != nil && earlier(bestResT0, m) {
					if tryClaim(bestResT0) {
						winner = bestResT0
						return false
					}
					bestResT0 = nil
				}
				if tryClaim(m) {
					diskT0 = m
					winner = m
					fromDisk = true
					return false
				}
			case 1:
				if bestResT1 != nil && earlier(bestResT1, m) {
					if tryClaim(bestResT1) {
						winner = bestResT1
						return false
					}
					bestResT1 = nil
				}
				if tryClaim(m) {
					diskT1 = m
					winner = m
					fromDisk = true
					return false
				}
			default:
				if bestResT2 != nil {
					resWins := earlier(bestResT2, m)
					if req.WantLatestUsed {
						resWins = earlier(m, bestResT2)
					}
					if resWins && tryClaim(bestResT2) {
						winner = bestResT2
						winUsed = true
						return false
					}
					if resWins {
						bestResT2 = nil
					}
				}
				if tryClaim(m) {
					diskT2 = m
					winner = m
					winUsed = true
					fromDisk = true
					return false
				}
			}
		}
		return true
	})
	if err != nil {
		return GiantExactOffHeapResult{}, err
	}
	_ = diskT0
	_ = diskT1
	_ = diskT2

	// If off-heap stream ended with no disk winner in higher tiers, check any
	// remaining resident tier winners in strict priority order.
	if winner == nil {
		for _, cand := range []struct {
			m    *models.Mock
			used bool
		}{
			{bestResT0, false},
			{bestResT1, false},
			{bestResT2, true},
		} {
			if cand.m != nil && tryClaim(cand.m) {
				winner = cand.m
				winUsed = cand.used
				break
			}
		}
	}
	if winner == nil {
		return GiantExactOffHeapResult{}, nil
	}
	if req.AdmitWinner && fromDisk {
		if admitErr := AdmitWindowMock(db, winner); admitErr != nil {
			return GiantExactOffHeapResult{}, admitErr
		}
	}
	return GiantExactOffHeapResult{
		Mock:       winner,
		Found:      true,
		UsedRepeat: winUsed,
		FromDisk:   fromDisk,
	}, nil
}
