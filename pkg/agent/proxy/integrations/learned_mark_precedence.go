package integrations

import (
	"sort"
	"strings"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

// LearnedMarkMatchKind classifies how a candidate recording matches a live call
// with respect to learned request noise marks.
type LearnedMarkMatchKind uint8

const (
	// LearnedMarkNoMatch means the candidate does not match the live call even
	// when its learned noise marks and masked-place allowances are applied, or
	// a learned mark on a repeating customer field was refused by Rule 5.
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

// SelectByLearnedMarkPrecedence implements the shared learned-mark precedence
// rule over unused candidates and full-set unmarked presence:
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

// IsLearnedMarkRule5Exempt reports whether a differing value pair at a
// learned-marked field is exempt from Rule 5 refusal:
//   - a masked place (isMaskedPlace or delivered/derived fake),
//   - an integer of up to 4 digits,
//   - a boolean/toggle flag value,
//   - a moved clock timestamp, date, or measured runtime value.
//
// Noise configured by the user in keploy.yml or the console is never governed
// by Rules 1 to 5 and is excluded by callers before consulting this helper.
func IsLearnedMarkRule5Exempt(
	field, recVal, liveVal string,
	fakes *mocknoise.DeliveredFakes,
	isMaskedPlace func(string) bool,
	recordedAt, now time.Time,
	mockReplay bool,
	clockPin *dynamicval.ClockZonePin,
) bool {
	if isMaskedPlace != nil && isMaskedPlace(field) {
		return true
	}
	if liveVal != "" && fakes != nil && fakes.HasAny() &&
		(fakes.ContainsLiveFake(liveVal) || fakes.IsDerivedFromLiveFake(liveVal)) {
		return true
	}
	if isUpTo4DigitNumber(liveVal) && (recVal == "" || isUpTo4DigitNumber(recVal)) {
		return true
	}
	if isLearnedMarkFlag(liveVal) && (recVal == "" || isLearnedMarkFlag(recVal)) {
		return true
	}
	if recVal != "" && liveVal != "" &&
		isMaskedClockOrMeasuredDiff(field, recVal, liveVal, recordedAt, now, mockReplay, clockPin) {
		return true
	}
	return false
}

// LearnedMarkRule5Lookup caches whole-shape field repeat statistics for one
// live call so multiple candidates and differing fields evaluate Rule 5 in O(1)
// per field without repeated set scans. An incomplete statistic never refuses.
type LearnedMarkRule5Lookup struct {
	db            MockMemDb
	kind          models.Kind
	extract       func(*models.Mock) []ClearIDEntry
	fakes         *mocknoise.DeliveredFakes
	isMaskedPlace func(string) bool
	now           time.Time
	mockReplay    bool
	clockPin      *dynamicval.ClockZonePin

	useWholeSet  bool
	incomplete   bool
	wholeShapes  map[string]map[string]maskedFieldSummary
	wholeVisited map[maskedValueHash]struct{}

	inMemBuilt  bool
	inMemMocks  []*models.Mock
	inMemShapes map[string]map[string]maskedFieldSummary
}

// NewLearnedMarkRule5Lookup constructs a Rule 5 lookup for kind over db (using
// the per-(store, setGen, kind) cached whole-shape summary when db supports
// RecordedSetRanger, or shapeMocks for in-memory stores).
func NewLearnedMarkRule5Lookup(
	db MockMemDb,
	kind models.Kind,
	shapeMocks []*models.Mock,
	extract func(*models.Mock) []ClearIDEntry,
	fakes *mocknoise.DeliveredFakes,
	isMaskedPlace func(string) bool,
) *LearnedMarkRule5Lookup {
	l := &LearnedMarkRule5Lookup{
		db:            db,
		kind:          kind,
		extract:       extract,
		fakes:         fakes,
		isMaskedPlace: isMaskedPlace,
		now:           AppClockNow(db, time.Now()),
		mockReplay:    MockReplaySession(db),
		clockPin:      dynamicValClockZonePin(db),
	}
	if extract == nil {
		l.incomplete = true
		return l
	}
	l.inMemMocks = shapeMocks
	if hasKindRecordedSetRanger(db) {
		l.useWholeSet = true
		shapes, visitedNames, incomplete := getOrBuildWholeShapeRepeatSummaries(db, kind, extract)
		if incomplete || shapes == nil {
			l.incomplete = true
		} else {
			l.wholeShapes = shapes
			l.wholeVisited = visitedNames
		}
		return l
	}
	return l
}

// RefusesField reports whether Rule 5 forbids a learned mark on candidate from
// excusing recVal -> liveVal at field. Returns false whenever values match,
// the field/value pair is exempt, statistics are incomplete, every recording
// carries a distinct value (request ID), or all recordings carry one single
// value (app-made constant). Returns true only when complete whole-shape
// statistics show two or more distinct values with at least one repeat
// (a repeating customer/entity field).
func (l *LearnedMarkRule5Lookup) RefusesField(candidate *models.Mock, field, recVal, liveVal string) bool {
	if l == nil || l.incomplete || candidate == nil || field == "" || recVal == liveVal {
		return false
	}
	if IsLearnedMarkRule5Exempt(
		field, recVal, liveVal,
		l.fakes, l.isMaskedPlace,
		mockRecordedTime(candidate), l.now, l.mockReplay, l.clockPin,
	) {
		return false
	}
	// Rule 6: on a learned-marked compound field (customer + request ID in one
	// field), strip structured ID pieces and compare the rest. Rest equal counts
	// as equal without a mark; rest different is never excused by the mark.
	// Rest empty (only an ID) falls through as before.
	if applies, restEqual := learnedMarkRestCompare([]string{liveVal}, []string{recVal}); applies {
		return !restEqual
	}
	entries := l.extract(candidate)
	sk, known := maskedFallbackShapeKeyOf(candidate, entries)
	if !known {
		return false
	}
	var fm map[string]maskedFieldSummary
	if l.useWholeSet {
		fm = l.wholeShapes[sk]
		if fm == nil {
			// Fail closed ONLY on a proven wiring/extractor mismatch where
			// candidate WAS visited by the whole-set scan yet its current
			// shapeKey is absent. If candidate was staged outside the ranged
			// set (e.g. ServeExactTest outside SetRecordedOfKind), fall back
			// to the local in-memory summary rather than refusing valid own
			// recordings.
			if candidate.Name != "" && l.wholeVisited != nil {
				if _, wasRanged := l.wholeVisited[hashMaskedFieldValue(candidate.Name)]; wasRanged {
					return true
				}
			}
			l.ensureInMemShapes()
			fm = l.inMemShapes[sk]
			if fm == nil {
				return false
			}
		}
	} else {
		l.ensureInMemShapes()
		fm = l.inMemShapes[sk]
		if fm == nil {
			return false
		}
	}
	sum, ok := lookupFieldSummaryNormalized(fm, field)
	return ok && sum.shouldRefuse()
}

func (l *LearnedMarkRule5Lookup) ensureInMemShapes() {
	if l.inMemBuilt {
		return
	}
	l.inMemBuilt = true
	if len(l.inMemMocks) == 0 || l.extract == nil {
		return
	}
	builders := make(map[string]map[string]*maskedFieldRepeatTracker, 4)
	seenPtr := make(map[*models.Mock]struct{}, len(l.inMemMocks))
	seenName := make(map[string]struct{}, len(l.inMemMocks))
	for _, m := range l.inMemMocks {
		if m == nil {
			continue
		}
		if l.kind != "" && m.Kind != "" && m.Kind != l.kind {
			continue
		}
		if _, dup := seenPtr[m]; dup {
			continue
		}
		if m.Name != "" {
			if _, dup := seenName[m.Name]; dup {
				continue
			}
			seenName[m.Name] = struct{}{}
		}
		seenPtr[m] = struct{}{}
		ents := l.extract(m)
		if len(ents) == 0 {
			continue
		}
		sk, known := maskedFallbackShapeKeyOf(m, ents)
		if !known {
			continue
		}
		ft := builders[sk]
		if ft == nil {
			ft = make(map[string]*maskedFieldRepeatTracker, 4)
			builders[sk] = ft
		}
		observeEntriesIntoTrackersWithOwner(ents, nil, ft, maskedMockOwnerTestKey(l.db, m))
	}
	out := make(map[string]map[string]maskedFieldSummary, len(builders))
	for sk, ft := range builders {
		fm := make(map[string]maskedFieldSummary, len(ft))
		for field, tr := range ft {
			fm[field] = tr.summary()
		}
		out[sk] = fm
	}
	l.inMemShapes = out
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
	kind, _ := ClassifyLearnedMarkMatchDetailed(liveEntries, recEntries, learnedMarks, fakes, isMaskedPlace, nil)
	return kind
}

// ClassifyLearnedMarkMatchDetailed extends ClassifyLearnedMarkMatch by
// returning the sorted list of non-masked fields whose differing value relied
// on a learned mark and optionally rejecting any learned-marked field refused
// by refuseLearnedField (Rule 5).
func ClassifyLearnedMarkMatchDetailed(
	liveEntries []ClearIDEntry,
	recEntries []ClearIDEntry,
	learnedMarks map[string][]string,
	fakes *mocknoise.DeliveredFakes,
	isMaskedPlace func(field string) bool,
	refuseLearnedField func(field, recVal, liveVal string) bool,
) (LearnedMarkMatchKind, []string) {
	if len(liveEntries) == 0 && len(recEntries) == 0 {
		return LearnedMarkUnmarkedMatch, nil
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

	var usedMarkFields []string

	for field, liveVals := range liveByField {
		recVals, exists := recByField[field]
		if stringSlicesMatchBag(liveVals, recVals) {
			continue
		}
		if isMaskedClearField(field, liveVals, fakes, isMaskedPlace) {
			continue
		}
		if !fieldHasLearnedMark(learnedMarks, field) {
			return LearnedMarkNoMatch, nil
		}
		// Rule 6: for a field with a learned mark, strip structured ID pieces
		// and compare the rest. Rest equal counts as equal without a mark
		// (Rules 1 and 2); rest different is not excused by the mark; rest
		// empty (only an ID) behaves as before.
		if applies, restEqual := learnedMarkRestCompare(liveVals, recVals); applies {
			if restEqual {
				continue
			}
			return LearnedMarkNoMatch, nil
		}
		if refuseLearnedField != nil {
			recSample := ""
			if exists && len(recVals) > 0 {
				recSample = recVals[0]
			}
			for _, lv := range liveVals {
				if exists && sliceContainsString(recVals, lv) {
					continue
				}
				if refuseLearnedField(field, recSample, lv) {
					return LearnedMarkNoMatch, nil
				}
			}
		}
		usedMarkFields = append(usedMarkFields, field)
	}

	// Check recorded fields absent from live: an omitted non-masked field is
	// excused only if marked (or masked).
	for field, recVals := range recByField {
		if _, present := liveByField[field]; present {
			continue
		}
		if isMaskedPlace != nil && isMaskedPlace(field) {
			continue
		}
		if !fieldHasLearnedMark(learnedMarks, field) {
			return LearnedMarkNoMatch, nil
		}
		if refuseLearnedField != nil && len(recVals) > 0 {
			if refuseLearnedField(field, recVals[0], "") {
				return LearnedMarkNoMatch, nil
			}
		}
		usedMarkFields = append(usedMarkFields, field)
	}

	if len(usedMarkFields) > 0 {
		sort.Strings(usedMarkFields)
		return LearnedMarkOnlyByMark, usedMarkFields
	}
	return LearnedMarkUnmarkedMatch, nil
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
	winners := filterByLearnedMarkPrecedence(
		nil, false, liveEntries, unused, allSetMocks, fakes,
		extract, learnedMarksOf, isMaskedPlace, hasUnmarkedElsewhere,
	)
	if len(winners) == 0 {
		return nil, false
	}
	return winners[0], true
}

// SelectByLearnedMarkPrecedenceWithRule5 enforces all five learned-mark rules:
//   - Rule 1: unused candidates needing no learned mark (or strictly fewer
//     learned-marked fields) win before mark-only candidates.
//   - Rule 2: if ANY recording in allSetMocks (including spent own recordings
//     of the open test) or hasUnmarkedElsewhere matched without needing a
//     learned mark (or with a strict subset of a candidate's marked fields),
//     the mark-only candidate is refused.
//   - Rule 3: learned marks on masked places change nothing.
//   - Rule 4: fresh values at request-ID or single-value app-made learned
//     marks remain allowed when Rule 2 does not block them.
//   - Rule 5: values differing at a learned-marked repeating customer field
//     across the whole shape are refused (using up nothing), while <=4-digit
//     numbers, flags, clocks/dates, measured values, user noise, and incomplete
//     statistics never refuse.
func SelectByLearnedMarkPrecedenceWithRule5(
	db MockMemDb,
	liveEntries []ClearIDEntry,
	unused []*models.Mock,
	allSetMocks []*models.Mock,
	fakes *mocknoise.DeliveredFakes,
	extract func(*models.Mock) []ClearIDEntry,
	learnedMarksOf func(*models.Mock) map[string][]string,
	isMaskedPlace func(field string) bool,
	hasUnmarkedElsewhere func() bool,
) (*models.Mock, bool) {
	winners := FilterByLearnedMarkPrecedenceWithRule5(
		db, liveEntries, unused, allSetMocks, fakes,
		extract, learnedMarksOf, isMaskedPlace, hasUnmarkedElsewhere,
	)
	if len(winners) == 0 {
		return nil, false
	}
	return winners[0], true
}

// FilterByLearnedMarkPrecedenceWithRule5 returns all surviving unused
// candidates in the highest-precedence non-blocked tier under Rules 1 to 5,
// preserving caller order.
func FilterByLearnedMarkPrecedenceWithRule5(
	db MockMemDb,
	liveEntries []ClearIDEntry,
	unused []*models.Mock,
	allSetMocks []*models.Mock,
	fakes *mocknoise.DeliveredFakes,
	extract func(*models.Mock) []ClearIDEntry,
	learnedMarksOf func(*models.Mock) map[string][]string,
	isMaskedPlace func(field string) bool,
	hasUnmarkedElsewhere func() bool,
) []*models.Mock {
	return filterByLearnedMarkPrecedence(
		db, true, liveEntries, unused, allSetMocks, fakes,
		extract, learnedMarksOf, isMaskedPlace, hasUnmarkedElsewhere,
	)
}

func filterByLearnedMarkPrecedence(
	db MockMemDb,
	applyRule5 bool,
	liveEntries []ClearIDEntry,
	unused []*models.Mock,
	allSetMocks []*models.Mock,
	fakes *mocknoise.DeliveredFakes,
	extract func(*models.Mock) []ClearIDEntry,
	learnedMarksOf func(*models.Mock) map[string][]string,
	isMaskedPlace func(field string) bool,
	hasUnmarkedElsewhere func() bool,
) []*models.Mock {
	if len(unused) == 0 || extract == nil {
		return nil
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

	var rule5 *LearnedMarkRule5Lookup
	if applyRule5 {
		var kind models.Kind
		for _, m := range unused {
			if m != nil && m.Kind != "" {
				kind = m.Kind
				break
			}
		}
		shapeHints := allSetMocks
		if len(shapeHints) == 0 {
			shapeHints = unused
		}
		rule5 = NewLearnedMarkRule5Lookup(db, kind, shapeHints, extract, fakes, isMaskedPlace)
	}

	type evaluated struct {
		mock   *models.Mock
		kind   LearnedMarkMatchKind
		fields []string
	}
	var unmarked []*models.Mock
	var marked []evaluated

	for _, m := range unused {
		if m == nil {
			continue
		}
		var refuseFn func(field, recVal, liveVal string) bool
		if rule5 != nil {
			cand := m
			refuseFn = func(field, recVal, liveVal string) bool {
				return rule5.RefusesField(cand, field, recVal, liveVal)
			}
		}
		kind, usedFields := ClassifyLearnedMarkMatchDetailed(
			liveEntries, extract(m), marksOf(m), fakes, isMaskedPlace, refuseFn,
		)
		switch kind {
		case LearnedMarkUnmarkedMatch:
			unmarked = append(unmarked, m)
		case LearnedMarkOnlyByMark:
			marked = append(marked, evaluated{mock: m, kind: kind, fields: usedFields})
		}
	}

	// Rule 1: unmarked matches always win over mark-only matches.
	if len(unmarked) > 0 {
		return unmarked
	}
	if len(marked) == 0 {
		return nil
	}

	// Rule 2: collect all matching recordings across allSetMocks (including
	// spent own recordings of the open test) so any recording matching without
	// a learned mark, or with a strict subset of a candidate's marked fields,
	// blocks the mark-only candidate.
	anyUnmarkedInSet := false
	var setMarkedSubsets [][]string
	for _, m := range allSetMocks {
		if m == nil {
			continue
		}
		var refuseFn func(field, recVal, liveVal string) bool
		if rule5 != nil {
			cand := m
			refuseFn = func(field, recVal, liveVal string) bool {
				return rule5.RefusesField(cand, field, recVal, liveVal)
			}
		}
		kind, usedFields := ClassifyLearnedMarkMatchDetailed(
			liveEntries, extract(m), marksOf(m), fakes, isMaskedPlace, refuseFn,
		)
		switch kind {
		case LearnedMarkUnmarkedMatch:
			anyUnmarkedInSet = true
		case LearnedMarkOnlyByMark:
			setMarkedSubsets = append(setMarkedSubsets, usedFields)
		}
		if anyUnmarkedInSet {
			break
		}
	}
	if !anyUnmarkedInSet && hasUnmarkedElsewhere != nil && hasUnmarkedElsewhere() {
		anyUnmarkedInSet = true
	}
	if anyUnmarkedInSet {
		return nil
	}

	// Filter out any candidate dominated by a strict subset in either unused
	// marked candidates or allSetMocks (e.g. a spent recording that matched
	// customer literally and only needed a mark on request_id blocks a free
	// recording needing marks on both customer and request_id).
	var surviving []evaluated
	minFields := -1
	for i, c := range marked {
		dominated := false
		for j, other := range marked {
			if i == j {
				continue
			}
			if isStrictSortedSubset(other.fields, c.fields) {
				dominated = true
				break
			}
		}
		if !dominated {
			for _, sf := range setMarkedSubsets {
				if isStrictSortedSubset(sf, c.fields) {
					dominated = true
					break
				}
			}
		}
		if dominated {
			continue
		}
		if minFields < 0 || len(c.fields) < minFields {
			minFields = len(c.fields)
		}
		surviving = append(surviving, c)
	}
	if len(surviving) == 0 {
		return nil
	}
	out := make([]*models.Mock, 0, len(surviving))
	for _, c := range surviving {
		if len(c.fields) == minFields {
			out = append(out, c.mock)
		}
	}
	return out
}

func isStrictSortedSubset(sub, sup []string) bool {
	if len(sub) >= len(sup) {
		return false
	}
	i := 0
	for j := 0; j < len(sup) && i < len(sub); j++ {
		if sub[i] == sup[j] {
			i++
		} else if sub[i] < sup[j] {
			return false
		}
	}
	return i == len(sub)
}

func lookupFieldSummaryNormalized(fm map[string]maskedFieldSummary, field string) (maskedFieldSummary, bool) {
	if len(fm) == 0 || field == "" {
		return maskedFieldSummary{}, false
	}
	if sum, ok := fm[field]; ok {
		return sum, true
	}
	candidates := normalizedLearnedFieldNames(field)
	for _, c := range candidates {
		if sum, ok := fm[c]; ok {
			return sum, true
		}
	}
	return maskedFieldSummary{}, false
}

func normalizedLearnedFieldNames(field string) []string {
	var out []string
	add := func(s string) {
		if s != "" && s != field {
			out = append(out, s)
		}
	}
	if strings.HasPrefix(field, "url.path.") {
		add("path." + strings.TrimPrefix(field, "url.path."))
	} else if strings.HasPrefix(field, "url.query.") {
		add("query." + strings.TrimPrefix(field, "url.query."))
	} else if strings.HasPrefix(field, "body.") {
		add(strings.TrimPrefix(field, "body."))
	} else if !strings.HasPrefix(field, "path.") && !strings.HasPrefix(field, "query.") && !strings.HasPrefix(field, "header.") {
		add("body." + field)
	}
	if strings.Contains(field, "[]") {
		noArr := strings.ReplaceAll(field, "[]", "")
		add(noArr)
		if strings.HasPrefix(noArr, "body.") {
			add(strings.TrimPrefix(noArr, "body."))
		} else {
			add("body." + noArr)
		}
	}
	return out
}

func isUpTo4DigitNumber(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	if s[0] == '-' || s[0] == '+' {
		s = s[1:]
	}
	if len(s) == 0 || len(s) > 4 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isLearnedMarkFlag(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "false", "yes", "no", "on", "off", "y", "n", "t", "f", "0", "1":
		return true
	default:
		return false
	}
}

func sliceContainsString(xs []string, target string) bool {
	for _, x := range xs {
		if x == target {
			return true
		}
	}
	return false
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
	if strings.HasPrefix(field, "path.") {
		if _, ok := marks["url."+field]; ok {
			return true
		}
	} else if strings.HasPrefix(field, "query.") {
		if _, ok := marks["url."+field]; ok {
			return true
		}
	}
	if strings.HasPrefix(field, "body.") {
		bare := strings.TrimPrefix(field, "body.")
		if _, ok := marks[bare]; ok {
			return true
		}
	} else if !strings.HasPrefix(field, "path.") && !strings.HasPrefix(field, "query.") && !strings.HasPrefix(field, "header.") {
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

// learnedMarkRestCompare implements Rule 6 for a learned-marked field:
// it strips structured request-ID tokens (UUID, ULID, ObjectID, KSUID,
// 16..32-char hex ID) via dynamicval.StripStructuredIDs. When at least one
// value on either side carries both a structured ID and non-empty remaining
// text ("rest"), applies is true and equal reports whether the multisets of
// remaining rests match. When no value has a non-empty rest (no ID present, or
// only bare IDs with empty rest), applies is false so callers keep existing
// Rules 1 to 5 behaviour unchanged.
func learnedMarkRestCompare(liveVals, recVals []string) (applies bool, equal bool) {
	if len(liveVals) == 0 || len(recVals) == 0 {
		return false, false
	}
	hasCompound := false
	normalize := func(vs []string) []string {
		out := make([]string, len(vs))
		for i, v := range vs {
			rest, hadID := dynamicval.StripStructuredIDs(v)
			if hadID {
				if rest != "" {
					hasCompound = true
				}
				out[i] = rest
			} else {
				out[i] = strings.TrimSpace(v)
			}
		}
		return out
	}
	liveRests := normalize(liveVals)
	recRests := normalize(recVals)
	if !hasCompound {
		return false, false
	}
	return true, stringSlicesMatchBag(liveRests, recRests)
}
