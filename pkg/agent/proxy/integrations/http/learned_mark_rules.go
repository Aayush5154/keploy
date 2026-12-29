package http

import (
	"context"
	"regexp"
	"sort"
	"strings"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/util"
	"go.keploy.io/server/v3/pkg/matcher"
	"go.keploy.io/server/v3/pkg/models"
)

// httpLearnedMarkContext caches per-call inputs for enforcing Rules 1 to 5
// across HTTP/1.1 learned ReqBodyNoise paths without repeated store walks.
type httpLearnedMarkContext struct {
	liveEntries []integrations.ClearIDEntry
	liveByField map[string][]string
	fakes       *mocknoise.DeliveredFakes
	rule5       *integrations.LearnedMarkRule5Lookup
	allOpen     []*models.Mock
	openByMock  map[*models.Mock]map[string][]string
}

func (h *HTTP) newHTTPLearnedMarkContext(
	input *req,
	live destination,
	db integrations.MockMemDb,
	extra []*models.Mock,
	isUserExcused func(field string) bool,
) *httpLearnedMarkContext {
	liveEntries := extractHTTPClearValuesFromInput(input)
	liveByField := clearEntriesByField(liveEntries)
	fakes := integrations.DeliveredPIIMaskedFakes(db)
	allOpen := httpAllOpenTestRecordingsSameRoute(db, input, live, extra)
	rule5 := integrations.NewLearnedMarkRule5Lookup(
		db, models.HTTP, allOpen, extractHTTPClearValuesFromMock, fakes, isUserExcused,
	)
	return &httpLearnedMarkContext{
		liveEntries: liveEntries,
		liveByField: liveByField,
		fakes:       fakes,
		rule5:       rule5,
		allOpen:     allOpen,
	}
}

func clearEntriesByField(entries []integrations.ClearIDEntry) map[string][]string {
	if len(entries) == 0 {
		return nil
	}
	out := make(map[string][]string, len(entries))
	for _, e := range entries {
		if e.Field == "" {
			continue
		}
		out[e.Field] = append(out[e.Field], e.Value)
	}
	return out
}

func (c *httpLearnedMarkContext) fieldsOf(m *models.Mock) map[string][]string {
	if m == nil {
		return nil
	}
	if c.openByMock == nil {
		c.openByMock = make(map[*models.Mock]map[string][]string, len(c.allOpen))
	}
	if f, ok := c.openByMock[m]; ok {
		return f
	}
	f := clearEntriesByField(extractHTTPClearValuesFromMock(m))
	c.openByMock[m] = f
	return f
}

// httpAllOpenTestRecordingsSameRoute gathers all recordings of the open test
// (both unused and already spent) plus extra candidates on the same HTTP
// method, destination, and path segment count so Rule 2 always observes spent
// own recordings even when whole-set statistics are unavailable.
func httpAllOpenTestRecordingsSameRoute(
	db integrations.MockMemDb,
	input *req,
	live destination,
	extra []*models.Mock,
) []*models.Mock {
	if input == nil {
		return extra
	}
	liveSegs := 0
	if input.url != nil {
		liveSegs = segmentCount(input.url.Path)
	}
	var out []*models.Mock
	seenPtr := make(map[*models.Mock]struct{}, len(extra)+8)
	seenName := make(map[string]struct{}, len(extra)+8)
	addSlice := func(ms []*models.Mock) {
		for _, m := range ms {
			if m == nil || m.Kind != models.HTTP || m.Spec.HTTPReq == nil || hasVariables(m) {
				continue
			}
			if _, dup := seenPtr[m]; dup {
				continue
			}
			if m.Name != "" {
				if _, dup := seenName[m.Name]; dup {
					continue
				}
			}
			if string(m.Spec.HTTPReq.Method) != input.method {
				continue
			}
			if !sameDestination(live, recordedDestination(m)) {
				continue
			}
			rp, _ := recordedStrictURL(m)
			if input.url != nil && segmentCount(rp) != liveSegs {
				continue
			}
			seenPtr[m] = struct{}{}
			if m.Name != "" {
				seenName[m.Name] = struct{}{}
			}
			out = append(out, m)
		}
	}
	if ol, ok := db.(integrations.OwnedLister); ok && ol != nil {
		if _, owned, has := ol.OwnedRecordings(); has && len(owned) > 0 {
			addSlice(owned)
		}
	}
	if consumed, ok := integrations.ConsumedInCallView(db); ok && len(consumed) > 0 {
		addSlice(consumed)
	}
	if rp, ok := db.(integrations.RunPlacer); ok && rp != nil {
		addSlice(rp.OpenTestRecordings())
	}
	addSlice(extra)
	return out
}

func httpUserNoiseCoversFieldForLearn(field string, n learnNoise) bool {
	if field == "" {
		return false
	}
	switch {
	case strings.HasPrefix(field, "body."):
		return userBodyLookupHasField(n.body, strings.TrimPrefix(field, "body."))
	case strings.HasPrefix(field, "path.") || strings.HasPrefix(field, "url.path."):
		return len(n.url) > 0
	case strings.HasPrefix(field, "query.") || strings.HasPrefix(field, "url.query."):
		return len(n.url) > 0
	case strings.HasPrefix(field, "header."):
		return n.headers[strings.ToLower(strings.TrimPrefix(field, "header."))]
	default:
		return userBodyLookupHasField(n.body, field)
	}
}

func httpUserNoiseCoversFieldForStrict(field, recVal, liveVal string, n strictNoise) bool {
	if field == "" {
		return false
	}
	switch {
	case strings.HasPrefix(field, "body."):
		return userBodyLookupCoversPair(n.body, strings.TrimPrefix(field, "body."), recVal, liveVal)
	case strings.HasPrefix(field, "path.") || strings.HasPrefix(field, "url.path."):
		return len(n.url) > 0 && (recVal == "" || maskURLNoise(recVal, n.url) == maskURLNoise(liveVal, n.url))
	case strings.HasPrefix(field, "query.") || strings.HasPrefix(field, "url.query."):
		return len(n.url) > 0 && (recVal == "" || maskURLNoise(recVal, n.url) == maskURLNoise(liveVal, n.url))
	case strings.HasPrefix(field, "header."):
		lk := strings.ToLower(strings.TrimPrefix(field, "header."))
		if n.header[lk] && !defaultAutoFlakyHeaders[lk] && !isNonRankingHeader(lk) {
			return true
		}
		if pats := n.headerPats[lk]; len(pats) > 0 {
			return compiledRegexesCoverPair(pats, recVal, liveVal)
		}
		return false
	default:
		return userBodyLookupCoversPair(n.body, field, recVal, liveVal)
	}
}

func userBodyLookupHasField(body matcher.NoiseLookup, stripped string) bool {
	if body.Empty() || stripped == "" {
		return false
	}
	if _, _, noisy := body.Entry(stripped); noisy {
		return true
	}
	norm := normalizeIndexedArrayPath(stripped)
	if norm != stripped {
		if _, _, noisy := body.Entry(norm); noisy {
			return true
		}
	}
	for cur := norm; ; {
		dot := strings.LastIndexByte(cur, '.')
		if dot <= 0 {
			break
		}
		cur = cur[:dot]
		if _, pats, noisy := body.Entry(cur); noisy && len(pats) == 0 {
			return true
		}
	}
	return false
}

func userBodyLookupCoversPair(body matcher.NoiseLookup, stripped, recVal, liveVal string) bool {
	if body.Empty() || stripped == "" {
		return false
	}
	norm := normalizeIndexedArrayPath(stripped)
	if body.Covers(stripped, recVal, false) && body.Covers(stripped, liveVal, false) {
		return true
	}
	if norm != stripped && body.Covers(norm, recVal, false) && body.Covers(norm, liveVal, false) {
		return true
	}
	if _, pats, noisy := body.Entry(stripped); noisy && len(pats) == 0 {
		return true
	}
	if norm != stripped {
		if _, pats, noisy := body.Entry(norm); noisy && len(pats) == 0 {
			return true
		}
	}
	for cur := norm; ; {
		dot := strings.LastIndexByte(cur, '.')
		if dot <= 0 {
			break
		}
		cur = cur[:dot]
		if _, pats, noisy := body.Entry(cur); noisy && len(pats) == 0 {
			return true
		}
	}
	return false
}

func compiledRegexesCoverPair(pats []*regexp.Regexp, recVal, liveVal string) bool {
	if len(pats) == 0 {
		return false
	}
	recOK := recVal == ""
	liveOK := liveVal == ""
	for _, re := range pats {
		if re == nil {
			continue
		}
		if !recOK && re.MatchString(recVal) {
			recOK = true
		}
		if !liveOK && re.MatchString(liveVal) {
			liveOK = true
		}
		if recOK && liveOK {
			return true
		}
	}
	return recOK && liveOK
}

// filterLearnedGroupByRules1To5 enforces Rules 1 to 5 over the candidates
// returned by learnedGroupForReplay in learnedMatchOf:
//   - Rule 1: unmarked matches (or strictly fewer learned-marked diffs) beat
//     candidates relying on a learned mark on a non-masked field.
//   - Rule 2: any recording in the open test (including spent own recordings)
//     matching without the learned mark blocks mark-only candidates.
//   - Rule 3: learned marks on masked places or user-configured noise change
//     nothing.
//   - Rule 4: fresh request IDs / app-made single values remain allowed.
//   - Rule 5: repeating multi-distinct customer fields at a learned mark are
//     refused, using up nothing.
func (h *HTTP) filterLearnedGroupByRules1To5(
	ctx context.Context,
	input *req,
	group []*models.Mock,
	db integrations.MockMemDb,
	n learnNoise,
) []*models.Mock {
	if len(group) == 0 || input == nil {
		return group
	}
	anyLearned := false
	for _, m := range group {
		if m != nil && len(m.Spec.ReqBodyNoise) > 0 {
			anyLearned = true
			break
		}
	}
	if !anyLearned {
		return group
	}

	live := liveDestination(ctx, input)
	liveEntries := extractHTTPClearValuesFromInput(input)
	fakes := integrations.DeliveredPIIMaskedFakes(db)
	allOpen := httpAllOpenTestRecordingsSameRoute(db, input, live, group)
	isUserExcused := func(field string) bool {
		return httpUserNoiseCoversFieldForLearn(field, n)
	}
	return integrations.FilterByLearnedMarkPrecedenceWithRule5(
		db,
		liveEntries,
		group,
		allOpen,
		fakes,
		extractHTTPClearValuesFromMock,
		nil,
		isUserExcused,
		nil,
	)
}

func canonicalClearFieldNameForNoiseKey(key string) string {
	switch {
	case strings.HasPrefix(key, "url.path."):
		return "path." + strings.TrimPrefix(key, "url.path.")
	case strings.HasPrefix(key, "url.query."):
		return "query." + strings.TrimPrefix(key, "url.query.")
	case strings.HasPrefix(key, "body.") || strings.HasPrefix(key, "path.") || strings.HasPrefix(key, "query.") || strings.HasPrefix(key, "header."):
		return key
	default:
		return "body." + key
	}
}

func mockWithoutReqBodyNoise(m *models.Mock) *models.Mock {
	if m == nil || len(m.Spec.ReqBodyNoise) == 0 {
		return m
	}
	mc := *m
	mc.Spec.ReqBodyNoise = nil
	return &mc
}

func mockWithEffectiveReqBodyNoise(m *models.Mock, learned map[string][]string) *models.Mock {
	if m == nil {
		return nil
	}
	if len(learned) == 0 && len(m.Spec.ReqBodyNoise) == 0 {
		return m
	}
	mc := *m
	mc.Spec.ReqBodyNoise = learned
	return &mc
}

// filterLearnedNoiseMapForCandidate strips from learned (m.Spec.ReqBodyNoise
// merged with callKindNoise) any learned-mark key that Rules 1, 2, or 5 forbid
// on candidate m for this live call. User-configured noise in n is never
// altered.
func (h *HTTP) filterLearnedNoiseMapForCandidate(
	m *models.Mock,
	learned map[string][]string,
	n strictNoise,
	lctx *httpLearnedMarkContext,
) map[string][]string {
	if m == nil || len(learned) == 0 || lctx == nil {
		return learned
	}
	recByField := lctx.fieldsOf(m)
	if len(recByField) == 0 && len(lctx.liveByField) == 0 {
		return learned
	}

	var mockNC *util.NoiseChecker
	if len(m.Noise) > 0 {
		mockNC = util.NewNoiseChecker(m.Noise)
	}

	// Compute m's differing non-masked, non-user-noised clear fields once if
	// needed for Rule 2 subset dominance checks.
	var candDiffFields []string
	candDiffComputed := false
	getCandDiffFields := func() []string {
		if !candDiffComputed {
			candDiffComputed = true
			candDiffFields = diffClearFieldsAgainstLive(lctx.liveByField, recByField, lctx.fakes, n, mockNC)
		}
		return candDiffFields
	}

	var out map[string][]string
	droppedAny := false
	for key := range learned {
		field := canonicalClearFieldNameForNoiseKey(key)
		liveVals := lctx.liveByField[field]
		recVals := recByField[field]
		if equalStringBag(liveVals, recVals) {
			continue
		}
		// Never alter fields already covered by user-configured noise.
		recSample := ""
		if len(recVals) > 0 {
			recSample = recVals[0]
		}
		liveSample := ""
		if len(liveVals) > 0 {
			liveSample = liveVals[0]
		}
		if httpUserNoiseCoversFieldForStrict(field, recSample, liveSample, n) {
			continue
		}
		if isLiveValsMaskedOrObfuscated(liveVals, lctx.fakes, mockNC) {
			continue
		}

		// Rule 5: repeating multi-distinct customer field at a learned mark is
		// refused unless exempt or statistics are incomplete.
		blocked := false
		for _, lv := range liveVals {
			if containsStr(recVals, lv) {
				continue
			}
			if lctx.rule5.RefusesField(m, field, recSample, lv) {
				blocked = true
				break
			}
		}
		if !blocked && len(liveVals) == 0 && recSample != "" {
			if lctx.rule5.RefusesField(m, field, recSample, "") {
				blocked = true
			}
		}

		// Rule 1 & Rule 2: if ANY recording on this route (including spent own
		// recordings of the open test) matches live on field literally while
		// having a strict subset of candidate m's differing clear fields, then
		// m may not use a learned mark on field.
		if !blocked {
			mDiffs := getCandDiffFields()
			for _, other := range lctx.allOpen {
				if other == nil || other == m {
					continue
				}
				otherFields := lctx.fieldsOf(other)
				if !equalStringBag(liveVals, otherFields[field]) {
					continue
				}
				var otherNC *util.NoiseChecker
				if len(other.Noise) > 0 {
					otherNC = util.NewNoiseChecker(other.Noise)
				}
				otherDiffs := diffClearFieldsAgainstLive(lctx.liveByField, otherFields, lctx.fakes, n, otherNC)
				if strictSortedSubset(otherDiffs, mDiffs) {
					blocked = true
					break
				}
			}
		}

		if blocked {
			if !droppedAny {
				droppedAny = true
				out = make(map[string][]string, len(learned)-1)
				for k2, v2 := range learned {
					if k2 != key {
						out[k2] = v2
					}
				}
			} else {
				delete(out, key)
			}
		}
	}
	if !droppedAny {
		return learned
	}
	return out
}

// filterStrictFitsByLearnedMarkRules filters strict-pass fits that relied on
// learned Spec.ReqBodyNoise (not user-configured noise) through Rules 1 to 5.
func (h *HTTP) filterStrictFitsByLearnedMarkRules(
	ctx context.Context,
	input *req,
	live destination,
	fits []*models.Mock,
	pool []*models.Mock,
	db integrations.MockMemDb,
	n strictNoise,
) []*models.Mock {
	if len(fits) == 0 || input == nil {
		return fits
	}
	anyLearned := false
	for _, fm := range fits {
		if fm != nil && len(fm.Spec.ReqBodyNoise) > 0 {
			anyLearned = true
			break
		}
	}
	if !anyLearned {
		return fits
	}

	isUserExcused := func(field string) bool {
		switch {
		case strings.HasPrefix(field, "body."):
			return userBodyLookupHasField(n.body, strings.TrimPrefix(field, "body."))
		case strings.HasPrefix(field, "path.") || strings.HasPrefix(field, "url.path.") ||
			strings.HasPrefix(field, "query.") || strings.HasPrefix(field, "url.query."):
			return len(n.url) > 0
		case strings.HasPrefix(field, "header."):
			lk := strings.ToLower(strings.TrimPrefix(field, "header."))
			return (n.header[lk] && !defaultAutoFlakyHeaders[lk] && !isNonRankingHeader(lk)) || len(n.headerPats[lk]) > 0
		default:
			return userBodyLookupHasField(n.body, field)
		}
	}
	liveEntries := extractHTTPClearValuesFromInput(input)
	fakes := integrations.DeliveredPIIMaskedFakes(db)
	allOpen := httpAllOpenTestRecordingsSameRoute(db, input, live, pool)

	return integrations.FilterByLearnedMarkPrecedenceWithRule5(
		db,
		liveEntries,
		fits,
		allOpen,
		fakes,
		extractHTTPClearValuesFromMock,
		nil,
		isUserExcused,
		nil,
	)
}

// learnedMarkSingleFitAllowed reports whether strict_index's singleMarkedFast
// shortcut may serve candidate m directly without violating Rules 2 or 5.
func (h *HTTP) learnedMarkSingleFitAllowed(
	ctx context.Context,
	input *req,
	live destination,
	m *models.Mock,
	db integrations.MockMemDb,
	n strictNoise,
) bool {
	if m == nil || len(m.Spec.ReqBodyNoise) == 0 {
		return true
	}
	kept := h.filterStrictFitsByLearnedMarkRules(ctx, input, live, []*models.Mock{m}, nil, db, n)
	return len(kept) == 1 && kept[0] == m
}

func diffClearFieldsAgainstLive(
	liveByField map[string][]string,
	recByField map[string][]string,
	fakes *mocknoise.DeliveredFakes,
	n strictNoise,
	mockNC *util.NoiseChecker,
) []string {
	var diffs []string
	for field, liveVals := range liveByField {
		recVals := recByField[field]
		if equalStringBag(liveVals, recVals) {
			continue
		}
		recSample := ""
		if len(recVals) > 0 {
			recSample = recVals[0]
		}
		liveSample := ""
		if len(liveVals) > 0 {
			liveSample = liveVals[0]
		}
		if httpUserNoiseCoversFieldForStrict(field, recSample, liveSample, n) {
			continue
		}
		if isLiveValsMaskedOrObfuscated(liveVals, fakes, mockNC) {
			continue
		}
		diffs = append(diffs, field)
	}
	for field, recVals := range recByField {
		if _, present := liveByField[field]; present {
			continue
		}
		recSample := ""
		if len(recVals) > 0 {
			recSample = recVals[0]
		}
		if httpUserNoiseCoversFieldForStrict(field, recSample, "", n) {
			continue
		}
		diffs = append(diffs, field)
	}
	sort.Strings(diffs)
	return diffs
}

func isLiveValsMaskedOrObfuscated(liveVals []string, fakes *mocknoise.DeliveredFakes, mockNC *util.NoiseChecker) bool {
	if len(liveVals) == 0 {
		return false
	}
	if fakes != nil && fakes.HasAny() {
		allFake := true
		for _, v := range liveVals {
			if v == "" {
				continue
			}
			if !fakes.ContainsLiveFake(v) && !fakes.IsDerivedFromLiveFake(v) {
				allFake = false
				break
			}
		}
		if allFake {
			return true
		}
	}
	if mockNC != nil {
		allObf := true
		for _, v := range liveVals {
			if v == "" {
				continue
			}
			if !mockNC.IsNoisy(v) {
				allObf = false
				break
			}
		}
		if allObf {
			return true
		}
	}
	return false
}

func equalStringBag(a, b []string) bool {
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

func containsStr(xs []string, target string) bool {
	for _, x := range xs {
		if x == target {
			return true
		}
	}
	return false
}

func strictSortedSubset(sub, sup []string) bool {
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
