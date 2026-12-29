package integrations

import (
	"strings"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

// LearnedMarkMatchKind classifies how a candidate recording matches a live call
// with respect to learned request noise marks.
type LearnedMarkMatchKind uint8

const (
	// LearnedMarkNoMatch means the candidate does not match the live call even
	// when its learned noise marks and masked-place allowances are applied.
	LearnedMarkNoMatch LearnedMarkMatchKind = iota

	// LearnedMarkUnmarkedMatch means every readable non-masked place on the
	// candidate equals the live call without relying on any learned noise mark.
	// A learned mark on a masked or derived-fake place changes nothing.
	LearnedMarkUnmarkedMatch

	// LearnedMarkOnlyByMark means the candidate matches the live call only
	// because a learned noise mark excused at least one differing readable
	// non-masked place.
	LearnedMarkOnlyByMark
)

// LearnedMarkCandidate pairs an unused candidate recording with its
// LearnedMarkMatchKind for SelectByLearnedMarkPrecedence.
type LearnedMarkCandidate struct {
	Mock *models.Mock
	Kind LearnedMarkMatchKind
}

// SelectByLearnedMarkPrecedence implements the shared four-part learned-mark
// precedence rule over unused candidates and full-set unmarked presence:
//
//  1. Every unused candidate that equals the call without relying on a learned
//     mark on a non-masked place (LearnedMarkUnmarkedMatch) wins first, in
//     caller order. Only when none exists may a mark-only candidate
//     (LearnedMarkOnlyByMark) be considered.
//  2. If ANY recording in the set (used up or unused, including the open
//     test's own recordings) equals the call without relying on a learned
//     mark on a non-masked place (anyUnmarkedInSet == true), then a mark-only
//     candidate is never selected (returns nil, false).
//  3. A learned mark on a place that is masked anyway changes nothing: both
//     marked and unmarked recordings of the same customer classify as
//     LearnedMarkUnmarkedMatch under ClassifyLearnedMarkMatch.
//  4. When a live call carries a fresh value (such as a new request ID) at a
//     marked place recorded nowhere in the set, anyUnmarkedInSet is false and
//     the mark-only candidate is selected in caller order.
func SelectByLearnedMarkPrecedence(
	unused []LearnedMarkCandidate,
	anyUnmarkedInSet bool,
) (*models.Mock, bool) {
	var firstMarkOnly *models.Mock
	for _, c := range unused {
		if c.Mock == nil {
			continue
		}
		switch c.Kind {
		case LearnedMarkUnmarkedMatch:
			return c.Mock, true
		case LearnedMarkOnlyByMark:
			if firstMarkOnly == nil {
				firstMarkOnly = c.Mock
			}
		}
	}
	if firstMarkOnly == nil || anyUnmarkedInSet {
		return nil, false
	}
	return firstMarkOnly, true
}

// ClassifyLearnedMarkMatch classifies whether recEntries matches liveEntries
// without relying on learned marks (LearnedMarkUnmarkedMatch), only by relying
// on a learned mark in learnedMarks (LearnedMarkOnlyByMark), or not at all
// (LearnedMarkNoMatch).
//
// Places whose live value is a delivered fake or derived from one (when fakes
// is non-nil) or where isMaskedPlace(field) returns true are treated as masked
// places: a learned mark on a masked place changes nothing, so a marked and an
// unmarked recording of the same customer both classify as
// LearnedMarkUnmarkedMatch. Works identically with or without masks.
func ClassifyLearnedMarkMatch(
	liveEntries []ClearIDEntry,
	recEntries []ClearIDEntry,
	learnedMarks map[string][]string,
	fakes *mocknoise.DeliveredFakes,
	isMaskedPlace func(field string) bool,
) LearnedMarkMatchKind {
	if len(liveEntries) == 0 && len(recEntries) == 0 {
		return LearnedMarkUnmarkedMatch
	}
	recByField := make(map[string][]string, len(recEntries))
	for _, re := range recEntries {
		if re.Field == "" {
			continue
		}
		recByField[re.Field] = append(recByField[re.Field], re.Value)
	}
	liveByField := make(map[string][]string, len(liveEntries))
	for _, le := range liveEntries {
		if le.Field == "" {
			continue
		}
		liveByField[le.Field] = append(liveByField[le.Field], le.Value)
	}

	usedNonMaskedMark := false

	for field, liveVals := range liveByField {
		recVals, exists := recByField[field]
		if stringSlicesMatchBag(liveVals, recVals) {
			continue
		}
		if isMaskedClearField(field, liveVals, fakes, isMaskedPlace) {
			continue
		}
		if !exists {
			if fieldHasLearnedMark(learnedMarks, field) {
				usedNonMaskedMark = true
				continue
			}
			return LearnedMarkNoMatch
		}
		if fieldHasLearnedMark(learnedMarks, field) {
			usedNonMaskedMark = true
			continue
		}
		return LearnedMarkNoMatch
	}

	// Check recorded fields absent from live: an omitted non-masked field is
	// excused only if marked (or masked).
	for field := range recByField {
		if _, present := liveByField[field]; present {
			continue
		}
		if isMaskedPlace != nil && isMaskedPlace(field) {
			continue
		}
		if fieldHasLearnedMark(learnedMarks, field) {
			usedNonMaskedMark = true
			continue
		}
		return LearnedMarkNoMatch
	}

	if usedNonMaskedMark {
		return LearnedMarkOnlyByMark
	}
	return LearnedMarkUnmarkedMatch
}

// SelectByLearnedMarkPrecedenceWithSet evaluates unused candidates and the
// full set of recordings (allSetMocks, explicitly including the open test's
// own recordings, whether used up or still unused) with
// ClassifyLearnedMarkMatch and applies SelectByLearnedMarkPrecedence.
//
// Callers that also maintain an out-of-slice set index (for example disk-backed
// recordings of other tests) may pass hasUnmarkedElsewhere to signal an
// unmarked match anywhere else in the set without scanning allSetMocks twice.
func SelectByLearnedMarkPrecedenceWithSet(
	liveEntries []ClearIDEntry,
	unused []*models.Mock,
	allSetMocks []*models.Mock,
	fakes *mocknoise.DeliveredFakes,
	extract func(*models.Mock) []ClearIDEntry,
	learnedMarksOf func(*models.Mock) map[string][]string,
	isMaskedPlace func(field string) bool,
	hasUnmarkedElsewhere func() bool,
) (*models.Mock, bool) {
	if len(unused) == 0 || extract == nil {
		return nil, false
	}
	marksOf := func(m *models.Mock) map[string][]string {
		if learnedMarksOf != nil {
			return learnedMarksOf(m)
		}
		if m == nil {
			return nil
		}
		return m.Spec.ReqBodyNoise
	}

	cands := make([]LearnedMarkCandidate, 0, len(unused))
	anyUnmarkedUnused := false
	for _, m := range unused {
		if m == nil {
			continue
		}
		kind := ClassifyLearnedMarkMatch(liveEntries, extract(m), marksOf(m), fakes, isMaskedPlace)
		if kind == LearnedMarkUnmarkedMatch {
			anyUnmarkedUnused = true
		}
		cands = append(cands, LearnedMarkCandidate{Mock: m, Kind: kind})
	}
	if anyUnmarkedUnused {
		return SelectByLearnedMarkPrecedence(cands, true)
	}

	// No unused unmarked candidate: check whether ANY recording in the set
	// (including the open test's own already-used recordings) matches unmarked.
	anyUnmarkedInSet := false
	for _, m := range allSetMocks {
		if m == nil {
			continue
		}
		if ClassifyLearnedMarkMatch(liveEntries, extract(m), marksOf(m), fakes, isMaskedPlace) == LearnedMarkUnmarkedMatch {
			anyUnmarkedInSet = true
			break
		}
	}
	if !anyUnmarkedInSet && hasUnmarkedElsewhere != nil && hasUnmarkedElsewhere() {
		anyUnmarkedInSet = true
	}
	return SelectByLearnedMarkPrecedence(cands, anyUnmarkedInSet)
}

func isMaskedClearField(
	field string,
	liveVals []string,
	fakes *mocknoise.DeliveredFakes,
	isMaskedPlace func(field string) bool,
) bool {
	if isMaskedPlace != nil && isMaskedPlace(field) {
		return true
	}
	if fakes == nil || !fakes.HasAny() || len(liveVals) == 0 {
		return false
	}
	for _, v := range liveVals {
		if v == "" {
			continue
		}
		if !fakes.ContainsLiveFake(v) && !fakes.IsDerivedFromLiveFake(v) {
			return false
		}
	}
	return true
}

func fieldHasLearnedMark(marks map[string][]string, field string) bool {
	if len(marks) == 0 || field == "" {
		return false
	}
	if _, ok := marks[field]; ok {
		return true
	}
	if strings.HasPrefix(field, "body.") {
		bare := strings.TrimPrefix(field, "body.")
		if _, ok := marks[bare]; ok {
			return true
		}
	} else {
		if _, ok := marks["body."+field]; ok {
			return true
		}
	}
	// Strip array suffix "[]" for JSON array field marks.
	if strings.Contains(field, "[]") {
		noArr := strings.ReplaceAll(field, "[]", "")
		if _, ok := marks[noArr]; ok {
			return true
		}
		if strings.HasPrefix(noArr, "body.") {
			if _, ok := marks[strings.TrimPrefix(noArr, "body.")]; ok {
				return true
			}
		} else {
			if _, ok := marks["body."+noArr]; ok {
				return true
			}
		}
	}
	return false
}

func stringSlicesMatchBag(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	if len(a) == 1 {
		return a[0] == b[0]
	}
	counts := make(map[string]int, len(a))
	for _, s := range a {
		counts[s]++
	}
	for _, s := range b {
		n := counts[s]
		if n == 0 {
			return false
		}
		if n == 1 {
			delete(counts, s)
		} else {
			counts[s] = n - 1
		}
	}
	return len(counts) == 0
}
