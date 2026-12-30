package mocknoise

import (
	"encoding/json"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// AutoLearnedNoiseMetaKey is the per-field metadata key written onto a
// recording when mocknoise.EvaluateLearnGuard approves learning. Older
// versions ignore unknown Spec.Metadata keys; in CI (learning off), MayServe
// still enforces Step 1 (origin) and skips Step 2 (repeats) ONLY for fields
// named in this per-field stamp and present in Spec.ReqBodyNoise.
const AutoLearnedNoiseMetaKey = models.AutoLearnedNoiseMetaKey

const (
	maxLearnValueBytes = 64 * 1024
	maxLearnJSONDepth  = 32
	maxLearnNoticesCap = 4096
)

// LearnScope identifies where in a replay run the live call arrived.
type LearnScope uint8

const (
	// ScopeBeforeFirstTest represents app start before the first test fires.
	// Nothing is ever learned before the first test.
	ScopeBeforeFirstTest LearnScope = iota
	// ScopeOpenTest represents calls inside an active open test window using
	// that open test's own unused recordings.
	ScopeOpenTest
	// ScopePresentPause represents calls in a pause between tests using that
	// pause's own unused recordings (plain-word cross-recording veto stays ON).
	ScopePresentPause
)

// LearnDenyReason is the typed fail-closed reason returned when
// EvaluateLearnGuard denies automatic noise learning.
type LearnDenyReason string

const (
	DenyNone                LearnDenyReason = ""
	DenyOptionOff           LearnDenyReason = "option_off"
	DenyBeforeFirstTest     LearnDenyReason = "before_first_test"
	DenyLearnEnded          LearnDenyReason = "learn_ended"
	DenyMockReplay          LearnDenyReason = "mock_replay"
	DenyOriginIncomplete    LearnDenyReason = "origin_incomplete"
	DenyConcurrentPresent   LearnDenyReason = "concurrent_present"
	DenyNoCandidate         LearnDenyReason = "no_candidate"
	DenyExactOrNewIDExists  LearnDenyReason = "exact_or_newid_exists"
	DenyIdentityOrStructure LearnDenyReason = "identity_or_structure"
	DenyNonComparable       LearnDenyReason = "non_comparable"
	DenyAmbiguousCandidates LearnDenyReason = "ambiguous_candidates"
	DenyForbiddenField      LearnDenyReason = "forbidden_field"
	DenyKnownIDOrStep2      LearnDenyReason = "known_id_or_step2_refused"
	DenyKnownPausePlainWord LearnDenyReason = "known_pause_plain_word"
	DenyKnownStep1Origin    LearnDenyReason = "known_step1_origin"
	DenySwappedPosition     LearnDenyReason = "swapped_position"
	DenyUnsafePathOrValue   LearnDenyReason = "unsafe_path_or_value"
)

// LearnCandidate is one unused own recording of the current open test or
// present pause in recorded order.
type LearnCandidate struct {
	Mock            *models.Mock
	RecordedBody    []byte
	RecordedJSON    *JSONBody
	IdentityChanged bool
	NewIDOnlyMatch  bool
	OtherFieldVals  map[string]string
}

// LearnGuardRequest carries all inputs required to evaluate the shared
// automatic noise-learning rules without importing package integrations
// (zero import cycles).
type LearnGuardRequest struct {
	Engine              *Engine
	Kind                models.Kind
	ShapeKey            string
	SetGen              uint64
	Scope               LearnScope
	LearnEnded          bool
	HasConcurrent       bool
	LiveBody            []byte
	LiveJSON            *JSONBody
	UserNoise           map[string][]string
	Origin              dynamicval.Options
	Inbound             *dynamicval.KnownSet
	KnownInOther        func(chosenMock, val string) bool
	OtherPauseMatch     *models.Mock
	Step2RefusesIDField func(cand *models.Mock, path, recVal, liveVal string) bool
	IsExemptDiff        func(cand *models.Mock, path, recVal, liveVal string) bool
	NormalizePath       func(path string) (string, bool)
	ExtraForbidden      func(path string) bool
	ExtractLeafVals     func(body []byte, paths []string) (map[string]string, bool)
	Candidates          []LearnCandidate
}

// LearnDecision is the fail-closed outcome of EvaluateLearnGuard.
type LearnDecision struct {
	Allowed               bool
	Reason                LearnDenyReason
	Chosen                *models.Mock
	AnswerWithoutLearning *models.Mock
	Drift                 map[string][]string
	SortedPaths           []string
}

type evaluatedLearnCand struct {
	cand       LearnCandidate
	rawToNorm  map[string]string
	normPaths  []string
	recLeaves  map[string][]string
	liveLeaves map[string][]string
	freshDrift map[string][]string
}

// EvaluateLearnGuard enforces all shared automatic noise-learning guards for
// every protocol integration. It is strictly read-only and never mutates any
// mock.
func EvaluateLearnGuard(req LearnGuardRequest) LearnDecision {
	// Option and scope gate (app start learns nothing; strict-only or option-off learns nothing).
	if req.Engine == nil || !req.Engine.DetectionEnabled() || req.Engine.StrictEnabled() {
		return LearnDecision{Reason: DenyOptionOff}
	}
	if req.LearnEnded {
		return LearnDecision{Reason: DenyLearnEnded}
	}
	if req.Origin.MockReplay {
		return LearnDecision{Reason: DenyMockReplay}
	}
	if req.Scope == ScopeBeforeFirstTest {
		return LearnDecision{Reason: DenyBeforeFirstTest}
	}

	// Origin index completeness (fail closed when origin data is incomplete or absent).
	if !req.Origin.OriginIndexComplete() {
		return LearnDecision{Reason: DenyOriginIncomplete}
	}
	if req.Origin.IsKnownValueAt == nil && req.Origin.IsKnownValue == nil &&
		req.Origin.IsInboundFieldValue == nil && req.Inbound == nil {
		return LearnDecision{Reason: DenyOriginIncomplete}
	}

	// Cohort eligibility (deny whole call if any Concurrent sibling-test mock is present).
	if req.HasConcurrent {
		return LearnDecision{Reason: DenyConcurrentPresent}
	}
	if len(req.Candidates) == 0 {
		return LearnDecision{Reason: DenyNoCandidate}
	}
	for _, c := range req.Candidates {
		if c.Mock != nil && c.Mock.TestModeInfo.Concurrent {
			return LearnDecision{Reason: DenyConcurrentPresent}
		}
	}

	// Precedence: if any own unused candidate matches except a new ID, never learn.
	for _, c := range req.Candidates {
		if c.Mock == nil || c.IdentityChanged {
			continue
		}
		if c.NewIDOnlyMatch {
			return LearnDecision{Reason: DenyExactOrNewIDExists}
		}
	}

	liveRaw := req.LiveBody
	if len(liveRaw) == 0 && req.LiveJSON != nil {
		liveRaw = req.LiveJSON.Raw()
	}

	var (
		evaluated      []evaluatedLearnCand
		sawIdentity    bool
		sawNonComp     bool
		sawUnsafePath  bool
		liveLeafCache  map[string][]string
		liveLeafCached bool
	)

	extractLeaves := func(raw []byte, paths []string, isLive bool) (map[string][]string, bool) {
		if req.ExtractLeafVals != nil {
			flat, ok := req.ExtractLeafVals(raw, paths)
			if !ok {
				return nil, false
			}
			multi := make(map[string][]string, len(flat))
			for k, v := range flat {
				multi[k] = []string{v}
			}
			return multi, true
		}
		if isLive && liveLeafCached {
			return liveLeafCache, liveLeafCache != nil
		}
		m, ok := extractJSONLeafValues(raw)
		if isLive {
			liveLeafCache = m
			liveLeafCached = true
		}
		return m, ok
	}

	for _, c := range req.Candidates {
		if c.Mock == nil {
			continue
		}
		if c.IdentityChanged {
			sawIdentity = true
			continue
		}
		recRaw := c.RecordedBody
		if len(recRaw) == 0 && c.RecordedJSON != nil {
			recRaw = c.RecordedJSON.Raw()
		}
		recOK := len(recRaw) > 0
		if !recOK {
			recRaw, recOK = req.Engine.adapter.RecordedBody(c.Mock)
		}
		if !recOK {
			sawNonComp = true
			continue
		}

		// Value-only diff through the shared mocknoise engine.
		drift, comparable := req.Engine.DetectRecorded(c.Mock, recRaw, true, liveRaw, req.UserNoise)
		if !comparable {
			sawNonComp = true
			continue
		}
		if len(drift) == 0 {
			// Exact match (0 drift) on an own unused recording: never learn onto another.
			return LearnDecision{Reason: DenyExactOrNewIDExists}
		}

		rawPaths := make([]string, 0, len(drift))
		for p := range drift {
			rawPaths = append(rawPaths, p)
		}
		sort.Strings(rawPaths)

		recLeaves, recLeavesOK := extractLeaves(recRaw, rawPaths, false)
		liveLeaves, liveLeavesOK := extractLeaves(liveRaw, rawPaths, true)
		if !recLeavesOK || !liveLeavesOK {
			sawNonComp = true
			continue
		}

		stored := req.Engine.adapter.StoredNoise(c.Mock)
		// Defense-in-depth for JSON bodies: cross-check every indexed leaf in
		// recLeaves vs liveLeaves so an unreported array-element diff (e.g.
		// items[0].customer_id differing while items[1].customer_id is equal)
		// is never silently dropped before guard evaluation.
		if req.ExtractLeafVals == nil {
			extraPaths, structMismatch := unreportedJSONLeafDiffs(recLeaves, liveLeaves, rawPaths, stored, req.UserNoise)
			if structMismatch {
				sawIdentity = true
				continue
			}
			if len(extraPaths) > 0 {
				rawPaths = append(rawPaths, extraPaths...)
				sort.Strings(rawPaths)
			}
		}
		rpm := NewRequestPlaceMatcher(c.Mock)
		rawToNorm := make(map[string]string, len(rawPaths))
		freshDrift := make(map[string][]string, len(rawPaths))
		normSet := make(map[string]struct{}, len(rawPaths))
		normPaths := make([]string, 0, len(rawPaths))
		nonExemptCount := 0
		unsafe := false

		for _, rawPath := range rawPaths {
			if rawPath == "" || strings.HasSuffix(rawPath, ".") {
				unsafe = true
				break
			}
			normPath := rawPath
			if req.NormalizePath != nil {
				mapped, ok := req.NormalizePath(rawPath)
				if !ok || mapped == "" || strings.HasSuffix(mapped, ".") {
					unsafe = true
					break
				}
				normPath = mapped
			}
			recVals, okRec := lookupLeafValues(recLeaves, rawPath, normPath)
			liveVals, okLive := lookupLeafValues(liveLeaves, rawPath, normPath)
			if !okRec || !okLive {
				unsafe = true
				break
			}

			// Never learn a masked place (keployPIIFields / keployPIINoise /
			// keployRedaction / Mock.Noise) or an already-exempt diff into ReqBodyNoise.
			if isMaskedPlaceForLearn(rpm, rawPath, normPath, recVals) {
				continue
			}
			if req.IsExemptDiff != nil && allPairsExempt(req.IsExemptDiff, c.Mock, normPath, recVals, liveVals) {
				continue
			}
			nonExemptCount++
			if _, exists := normSet[normPath]; !exists {
				normSet[normPath] = struct{}{}
				normPaths = append(normPaths, normPath)
			}
			rawToNorm[rawPath] = normPath
			if !noiseMapContainsPath(stored, normPath) && !noiseMapContainsPath(req.UserNoise, normPath) {
				freshDrift[normPath] = []string{}
			}
		}
		if unsafe {
			sawUnsafePath = true
			continue
		}
		if nonExemptCount == 0 || len(freshDrift) == 0 {
			// Every differing field was already exempt or already covered by
			// recorded/user noise on this own unused candidate -> no learning needed.
			return LearnDecision{Reason: DenyExactOrNewIDExists}
		}
		sort.Strings(normPaths)
		evaluated = append(evaluated, evaluatedLearnCand{
			cand:       c,
			rawToNorm:  rawToNorm,
			normPaths:  normPaths,
			recLeaves:  recLeaves,
			liveLeaves: liveLeaves,
			freshDrift: freshDrift,
		})
	}

	if len(evaluated) == 0 {
		switch {
		case sawUnsafePath:
			return LearnDecision{Reason: DenyUnsafePathOrValue}
		case sawIdentity:
			return LearnDecision{Reason: DenyIdentityOrStructure}
		case sawNonComp:
			return LearnDecision{Reason: DenyNonComparable}
		default:
			return LearnDecision{Reason: DenyNoCandidate}
		}
	}

	// Strict minimal-diff-set selection and tie refusal.
	minLen := len(evaluated[0].normPaths)
	for _, ev := range evaluated[1:] {
		if len(ev.normPaths) < minLen {
			minLen = len(ev.normPaths)
		}
	}
	var minimal []evaluatedLearnCand
	for _, ev := range evaluated {
		if len(ev.normPaths) == minLen {
			minimal = append(minimal, ev)
		}
	}
	basePaths := minimal[0].normPaths
	for _, ev := range minimal[1:] {
		if !slices.Equal(ev.normPaths, basePaths) {
			return LearnDecision{Reason: DenyAmbiguousCandidates}
		}
	}
	for _, ev := range evaluated {
		if len(ev.normPaths) > minLen && !isSortedStringSubset(basePaths, ev.normPaths) {
			return LearnDecision{Reason: DenyAmbiguousCandidates}
		}
	}

	// Pick first minimal candidate in recorded order (caller consumes each once).
	chosen := minimal[0]

	// Broadened WHO / entity / table / key / path / op field-name denylist.
	for _, p := range chosen.normPaths {
		if IsForbiddenLearnFieldForKind(req.Kind, p) || (req.ExtraForbidden != nil && req.ExtraForbidden(p)) {
			return LearnDecision{Reason: DenyForbiddenField}
		}
	}
	sortedRawPaths := make([]string, 0, len(chosen.rawToNorm))
	for rawP := range chosen.rawToNorm {
		sortedRawPaths = append(sortedRawPaths, rawP)
	}
	sort.Strings(sortedRawPaths)
	for _, rawP := range sortedRawPaths {
		if IsForbiddenLearnFieldForKind(req.Kind, rawP) || (req.ExtraForbidden != nil && req.ExtraForbidden(rawP)) {
			return LearnDecision{Reason: DenyForbiddenField}
		}
	}

	// Value-level checks in deterministic sorted-path order.
	// Pass 1 evaluates all hard safety/identity/origin/ID vetoes across EVERY
	// drifting field before Pass 2 may return AnswerWithoutLearning.
	chosenAt := chosen.cand.Mock.Spec.ReqTimestampMock
	chosenName := chosen.cand.Mock.Name
	type resolvedFieldVals struct {
		rawPath  string
		normPath string
		recVals  []string
		liveVals []string
		hasID    bool
	}
	resolved := make([]resolvedFieldVals, 0, len(sortedRawPaths))
	for _, rawPath := range sortedRawPaths {
		normPath := chosen.rawToNorm[rawPath]
		recVals, okRec := lookupLeafValues(chosen.recLeaves, rawPath, normPath)
		liveVals, okLive := lookupLeafValues(chosen.liveLeaves, rawPath, normPath)
		if !okRec || !okLive {
			return LearnDecision{Reason: DenyUnsafePathOrValue}
		}

		hasID := false
		for _, rv := range recVals {
			if isUnsafeLearnValue(rv) {
				return LearnDecision{Reason: DenyUnsafePathOrValue}
			}
			if isStep1KnownOrigin(req.Origin, req.Inbound, chosenAt, normPath, rv) {
				return LearnDecision{Reason: DenyKnownStep1Origin}
			}
			if LooksLikeIDValue(rv) {
				hasID = true
			}
		}
		for _, lv := range liveVals {
			if isUnsafeLearnValue(lv) {
				return LearnDecision{Reason: DenyUnsafePathOrValue}
			}
			// Same-recording other-position swap veto.
			if isSwappedWithOtherPosition(chosen.cand.OtherFieldVals, chosen.recLeaves, rawPath, normPath, lv) {
				return LearnDecision{Reason: DenySwappedPosition}
			}
			// Symmetric Step 1 origin veto on live value.
			if isStep1KnownOrigin(req.Origin, req.Inbound, chosenAt, normPath, lv) {
				return LearnDecision{Reason: DenyKnownStep1Origin}
			}
			if LooksLikeIDValue(lv) {
				hasID = true
			}
		}

		// Both-sides ID shape check and Step-2 ID cohort veto.
		if hasID {
			if req.KnownInOther == nil && req.Origin.IsKnownRecordedValue == nil {
				return LearnDecision{Reason: DenyOriginIncomplete}
			}
			for _, lv := range liveVals {
				if isKnownInOtherRecording(req.Origin, req.KnownInOther, chosenName, lv) {
					return LearnDecision{Reason: DenyKnownIDOrStep2}
				}
			}
			if req.KnownInOther != nil {
				for _, rv := range recVals {
					if isValKnownInOther(req.KnownInOther, chosenName, rv) {
						return LearnDecision{Reason: DenyKnownIDOrStep2}
					}
				}
			}
			if req.Step2RefusesIDField == nil || anyPairRefusedByStep2(req.Step2RefusesIDField, chosen.cand.Mock, normPath, recVals, liveVals) {
				return LearnDecision{Reason: DenyKnownIDOrStep2}
			}
		}

		resolved = append(resolved, resolvedFieldVals{
			rawPath:  rawPath,
			normPath: normPath,
			recVals:  recVals,
			liveVals: liveVals,
			hasID:    hasID,
		})
	}

	// Pass 2: Pause plain-word cross-recording veto. In a pause there is no
	// inbound request, so keep cross-recording veto ON for plain words too.
	// When another pause recorded that plain word with the same rest
	// (OtherPauseMatch != nil), answer with that recording in both modes
	// without learning or refusing.
	if req.Scope == ScopePresentPause {
		for _, rf := range resolved {
			if rf.hasID {
				continue
			}
			if req.OtherPauseMatch == nil && req.KnownInOther == nil && req.Origin.IsKnownRecordedValue == nil {
				return LearnDecision{Reason: DenyOriginIncomplete}
			}
			knownElsewhere := req.OtherPauseMatch != nil
			if !knownElsewhere {
				for _, lv := range rf.liveVals {
					if isKnownInOtherRecording(req.Origin, req.KnownInOther, chosenName, lv) {
						knownElsewhere = true
						break
					}
				}
			}
			if knownElsewhere {
				return LearnDecision{
					Reason:                DenyKnownPausePlainWord,
					AnswerWithoutLearning: req.OtherPauseMatch,
				}
			}
		}
	}

	return LearnDecision{
		Allowed:     true,
		Reason:      DenyNone,
		Chosen:      chosen.cand.Mock,
		Drift:       chosen.freshDrift,
		SortedPaths: chosen.normPaths,
	}
}

// CloneWithLearnedNoise returns a shallow copy of m carrying the merged
// Spec.ReqBodyNoise and the per-field Spec.Metadata[AutoLearnedNoiseMetaKey]
// stamp. The shared pooled *models.Mock is never mutated in place.
func CloneWithLearnedNoise(m *models.Mock, drift map[string][]string) *models.Mock {
	if m == nil || len(drift) == 0 {
		return m
	}
	cp := *m
	cp.Spec.ReqBodyNoise = MergeLearned(m.Spec.ReqBodyNoise, drift)
	meta := make(map[string]string, len(m.Spec.Metadata)+1)
	maps.Copy(meta, m.Spec.Metadata)
	paths := make([]string, 0, len(drift))
	for k := range drift {
		if t := strings.TrimSpace(k); t != "" {
			paths = append(paths, t)
		}
	}
	sort.Strings(paths)
	meta[AutoLearnedNoiseMetaKey] = models.MergeAutoLearnedNoiseStamp(meta[AutoLearnedNoiseMetaKey], strings.Join(paths, ","))
	cp.Spec.Metadata = meta
	return &cp
}

// HasStampedAutoLearnedNoise reports whether field is explicitly stamped in
// m.Spec.Metadata[AutoLearnedNoiseMetaKey] AND present in m.Spec.ReqBodyNoise.
// Never acts mock-wide: unstamped marks and unrelated fields return
// false so they keep full Step 1 + Step 2 checking in CI.
func HasStampedAutoLearnedNoise(m *models.Mock, field string) bool {
	if m == nil || len(m.Spec.Metadata) == 0 || len(m.Spec.ReqBodyNoise) == 0 {
		return false
	}
	raw := m.Spec.Metadata[AutoLearnedNoiseMetaKey]
	if raw == "" {
		return false
	}
	target := canonicalNoiseFieldKey(field)
	if target == "" {
		return false
	}
	stamped := false
	for _, p := range models.SplitAutoLearnedNoiseStamp(raw) {
		if canonicalNoiseFieldKey(p) == target {
			stamped = true
			break
		}
	}
	if !stamped {
		return false
	}
	for k := range m.Spec.ReqBodyNoise {
		if canonicalNoiseFieldKey(k) == target {
			return true
		}
	}
	return false
}

// IsWHOField reports whether any segment or identifier token of path names a
// WHO, tenant/entity, identity, or credential field (shared single list for
// automatic learning and cross-pause span gating). Structural routing segments
// ("key", "path", "table", "topic", "queue", "op") are NOT WHO fields so
// key/path-carrying protocols can still evaluate non-WHO IDs there while
// IsForbiddenLearnField keeps them blocked from automatic noise learning.
func IsWHOField(path string) bool {
	return pathMatchesFieldSet(path, true, false)
}

// IsForbiddenLearnField reports whether any segment or identifier token of
// path names a WHO, tenant/entity, credential, routing-key, table, path, or
// operation field that automatic noise learning must never mark.
func IsForbiddenLearnField(path string) bool {
	return pathMatchesFieldSet(path, true, true)
}

// IsForbiddenLearnFieldForKind applies IsForbiddenLearnField while permitting
// protocol-specific structural root wrappers that carry user payload fields
// beneath them (specifically Mongo OP_MSG's leading "body.cmd.<rest>" and
// "body.frames.<N>.cmd.<rest>" wrappers, while still blocking "body.cmd"
// itself and any nested "*.cmd" field).
func IsForbiddenLearnFieldForKind(kind models.Kind, path string) bool {
	if kind == models.Mongo {
		path = stripMongoCmdWrapper(path)
	}
	return pathMatchesFieldSet(path, true, true)
}

func stripMongoCmdWrapper(path string) string {
	segs := strings.Split(path, ".")
	if len(segs) < 2 {
		return path
	}
	idx := 0
	firstLower := strings.ToLower(strings.TrimSpace(segs[0]))
	if firstLower == "body" || firstLower == "request" || firstLower == "req" {
		idx = 1
	}
	if idx+1 < len(segs) && strings.EqualFold(strings.TrimSpace(segs[idx]), "frames") && isAllDigitsASCII(strings.TrimSpace(segs[idx+1])) {
		idx += 2
	}
	// Strip ONLY when "cmd" is the immediate wrapper and at least one payload
	// segment follows it (so leaf "body.cmd" and nested "body.cmd.filter.cmd"
	// remain blocked).
	if idx < len(segs)-1 && strings.EqualFold(strings.TrimSpace(segs[idx]), "cmd") {
		out := make([]string, 0, len(segs)-1)
		out = append(out, segs[:idx]...)
		out = append(out, segs[idx+1:]...)
		return strings.Join(out, ".")
	}
	return path
}

func isAllDigitsASCII(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func pathMatchesFieldSet(path string, checkWHO, checkStructural bool) bool {
	if path == "" {
		return false
	}
	for _, rawSeg := range strings.Split(path, ".") {
		seg := strings.TrimSpace(rawSeg)
		if seg == "" {
			continue
		}
		if idx := strings.IndexByte(seg, '['); idx >= 0 {
			seg = seg[:idx]
		}
		seg = strings.Trim(seg, "\"'` ")
		if seg == "" {
			continue
		}
		lower := strings.ToLower(seg)
		if lower == "body" || lower == "request" || lower == "req" || lower == "payload" || lower == "value" || lower == "data" {
			continue
		}
		norm := strings.ReplaceAll(lower, "-", "_")
		tokens := splitFieldNameTokens(seg)
		if checkWHO {
			if dynamicval.IsCredentialFieldName(lower) || dynamicval.IsCredentialHeader(lower) {
				return true
			}
			if _, ok := exactSegmentOnlyWHOSet[norm]; ok {
				return true
			}
			if _, ok := whoLearnFieldSet[norm]; ok {
				return true
			}
			if sing := singularizeFieldToken(norm); sing != norm {
				if _, ok := whoLearnFieldSet[sing]; ok {
					return true
				}
			}
			for _, tok := range tokens {
				if dynamicval.IsCredentialFieldName(tok) || dynamicval.IsCredentialHeader(tok) {
					return true
				}
				if _, ok := whoLearnFieldSet[tok]; ok {
					return true
				}
				if sing := singularizeFieldToken(tok); sing != tok {
					if dynamicval.IsCredentialFieldName(sing) || dynamicval.IsCredentialHeader(sing) {
						return true
					}
					if _, ok := whoLearnFieldSet[sing]; ok {
						return true
					}
				}
			}
		}
		if checkStructural {
			if _, ok := structuralLearnFieldSet[norm]; ok {
				return true
			}
			if sing := singularizeFieldToken(norm); sing != norm {
				if _, ok := structuralLearnFieldSet[sing]; ok {
					return true
				}
			}
			for _, tok := range tokens {
				if _, ok := structuralLearnFieldSet[tok]; ok {
					return true
				}
				if sing := singularizeFieldToken(tok); sing != tok {
					if _, ok := structuralLearnFieldSet[sing]; ok {
						return true
					}
				}
			}
		}
	}
	return false
}

// splitFieldNameTokens splits a field segment on '-', '_', '/', ':' and ASCII
// camelCase boundaries (e.g. "tenantName" -> ["tenant","name"],
// "x-tenant-id" -> ["x","tenant","id"], "customer_name" -> ["customer","name"]).
func splitFieldNameTokens(seg string) []string {
	var out []string
	start := -1
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		isDelim := c == '_' || c == '-' || c == '/' || c == ':'
		if isDelim {
			if start >= 0 {
				out = append(out, strings.ToLower(seg[start:i]))
				start = -1
			}
			continue
		}
		if start < 0 {
			start = i
			continue
		}
		isUpper := c >= 'A' && c <= 'Z'
		prev := seg[i-1]
		prevLower := prev >= 'a' && prev <= 'z'
		prevDigit := prev >= '0' && prev <= '9'
		nextLower := i+1 < len(seg) && seg[i+1] >= 'a' && seg[i+1] <= 'z'
		prevUpper := prev >= 'A' && prev <= 'Z'
		if isUpper && (prevLower || prevDigit || (prevUpper && nextLower)) {
			out = append(out, strings.ToLower(seg[start:i]))
			start = i
		}
	}
	if start >= 0 {
		out = append(out, strings.ToLower(seg[start:]))
	}
	return out
}

// singularizeFieldToken normalizes common English plural field tokens
// (e.g. "customers" -> "customer", "tenants" -> "tenant", "companies" -> "company",
// "entities" -> "entity") so list/array WHO fields are never missed.
func singularizeFieldToken(tok string) string {
	if len(tok) <= 3 {
		return tok
	}
	if strings.HasSuffix(tok, "ies") && len(tok) > 4 {
		return tok[:len(tok)-3] + "y"
	}
	if strings.HasSuffix(tok, "ss") || strings.HasSuffix(tok, "us") || strings.HasSuffix(tok, "is") {
		return tok
	}
	if strings.HasSuffix(tok, "s") {
		return tok[:len(tok)-1]
	}
	return tok
}

func isMaskedPlaceForLearn(rpm *RequestPlaceMatcher, rawPath, normPath string, recVals []string) bool {
	if rpm == nil || !rpm.hasAnyMaskMeta {
		return false
	}
	for _, rv := range recVals {
		if rpm.IsPlaceMasked(normPath, rv) || (rawPath != normPath && rpm.IsPlaceMasked(rawPath, rv)) {
			return true
		}
	}
	return false
}

// unreportedJSONLeafDiffs cross-checks every indexed JSON leaf between
// recLeaves and liveLeaves so any array-element difference missed by an
// upstream differ is surfaced for full guard evaluation.
func unreportedJSONLeafDiffs(recLeaves, liveLeaves map[string][]string, existing []string, stored, userNoise map[string][]string) ([]string, bool) {
	seen := make(map[string]struct{}, len(existing)*2)
	for _, p := range existing {
		seen[p] = struct{}{}
		seen[strings.TrimPrefix(p, "body.")] = struct{}{}
	}
	extraSet := make(map[string]struct{})
	for k, rv := range recLeaves {
		if strings.HasPrefix(k, "body.") || strings.Contains(k, "[]") {
			continue
		}
		lv, ok := liveLeaves[k]
		if !ok {
			return nil, true
		}
		if slices.Equal(rv, lv) {
			continue
		}
		wild := collapseLearnArrayIndices(k)
		if _, has := seen[wild]; has {
			continue
		}
		if _, has := seen["body."+wild]; has {
			continue
		}
		if noiseMapContainsPath(stored, wild) || noiseMapContainsPath(userNoise, wild) {
			continue
		}
		extraSet["body."+wild] = struct{}{}
	}
	for k := range liveLeaves {
		if strings.HasPrefix(k, "body.") || strings.Contains(k, "[]") {
			continue
		}
		if _, ok := recLeaves[k]; !ok {
			return nil, true
		}
	}
	if len(extraSet) == 0 {
		return nil, false
	}
	extra := make([]string, 0, len(extraSet))
	for p := range extraSet {
		extra = append(extra, p)
	}
	sort.Strings(extra)
	return extra, false
}

func collapseLearnArrayIndices(path string) string {
	if !strings.ContainsRune(path, '[') {
		return path
	}
	var b strings.Builder
	b.Grow(len(path))
	for i := 0; i < len(path); i++ {
		if path[i] == '[' {
			j := i + 1
			for j < len(path) && path[j] >= '0' && path[j] <= '9' {
				j++
			}
			if j > i+1 && j < len(path) && path[j] == ']' {
				b.WriteString("[]")
				i = j
				continue
			}
		}
		b.WriteByte(path[i])
	}
	return b.String()
}

// LooksLikeIDValue reports whether v looks like an identifier (contains an
// ASCII digit, '@', UUID shape, or phone shape). Plain words such as "eu",
// "us", "ap", "acme", "globex", "paid", "shipped" return false.
func LooksLikeIDValue(v string) bool {
	s := strings.TrimSpace(v)
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || c == '@' {
			return true
		}
	}
	if len(s) == 36 && s[8] == '-' && s[13] == '-' && s[18] == '-' && s[23] == '-' {
		compact := s[:8] + s[9:13] + s[14:18] + s[19:23] + s[24:]
		if isAllHexASCII(compact) {
			return true
		}
	}
	if len(s) == 32 && isAllHexASCII(s) {
		return true
	}
	return false
}

type learnNoticeKey struct {
	setGen   uint64
	kind     models.Kind
	shapeKey string
	fields   string
}

var (
	learnNoticeMu   sync.Mutex
	learnNoticeSeen = make(map[learnNoticeKey]struct{})
)

// EmitLearnNoticeOnce logs ONE Warn notice per (setGen, kind, shapeKey, fields)
// naming the learned mock and saved field paths, and Debug on repeats.
func EmitLearnNoticeOnce(logger *zap.Logger, setGen uint64, kind models.Kind, shapeKey, mockName string, paths []string) {
	if logger == nil || len(paths) == 0 {
		return
	}
	sorted := append([]string(nil), paths...)
	sort.Strings(sorted)
	key := learnNoticeKey{
		setGen:   setGen,
		kind:     kind,
		shapeKey: shapeKey,
		fields:   strings.Join(sorted, ","),
	}
	learnNoticeMu.Lock()
	if len(learnNoticeSeen) >= maxLearnNoticesCap {
		clear(learnNoticeSeen)
	}
	_, dup := learnNoticeSeen[key]
	if !dup {
		learnNoticeSeen[key] = struct{}{}
	}
	learnNoticeMu.Unlock()

	msg := "mock-noise-detection: learned volatile field(s) onto recording"
	fields := []zap.Field{
		zap.String("kind", string(kind)),
		zap.String("mock", mockName),
		zap.Strings("fields", sorted),
	}
	if !dup {
		logger.Warn(msg, fields...)
		return
	}
	if ce := logger.Check(zap.DebugLevel, msg); ce != nil {
		ce.Write(fields...)
	}
}

// ResetLearnNoticesForTest clears the bounded per-set notice dedup cache.
func ResetLearnNoticesForTest() {
	learnNoticeMu.Lock()
	clear(learnNoticeSeen)
	learnNoticeMu.Unlock()
}

// exactSegmentOnlyWHOSet holds short WHO/auth abbreviations that match only
// when they are the entire normalized segment (avoiding false positives on
// compound names such as timestamp_ns, elapsed_ns, sub_region, pin_count).
var exactSegmentOnlyWHOSet = map[string]struct{}{
	"ns": {}, "sub": {}, "sig": {}, "pin": {}, "sid": {}, "uid": {},
}

var whoLearnFieldSet = map[string]struct{}{
	// WHO / auth / identity / entity nouns.
	"who": {}, "user": {}, "userid": {}, "user_id": {}, "username": {}, "user_name": {},
	"login": {}, "login_id": {}, "auth": {}, "authid": {}, "auth_id": {},
	"actor": {}, "actorid": {}, "actor_id": {}, "caller": {}, "identity": {}, "principal": {},
	"subject": {}, "session_user": {}, "current_user": {},
	"tenant": {}, "tenantid": {}, "tenant_id": {},
	"customer": {}, "customerid": {}, "customer_id": {}, "cust": {}, "custid": {}, "cust_id": {},
	"org": {}, "orgid": {}, "org_id": {}, "organization": {}, "organization_id": {}, "organisation": {}, "organisation_id": {},
	"company": {}, "companyid": {}, "company_id": {}, "corp": {}, "corporation": {},
	"account": {}, "accountid": {}, "account_id": {}, "account_ref": {}, "acct": {}, "acctid": {}, "acct_id": {},
	"entity": {}, "party": {}, "counterparty": {}, "holder": {}, "profile": {},
	"workspace": {}, "workspaceid": {}, "workspace_id": {},
	"client": {}, "clientid": {}, "client_id": {},
	"merchant": {}, "merchantid": {}, "merchant_id": {},
	"partner": {}, "partnerid": {}, "partner_id": {},
	"owner": {}, "ownerid": {}, "owner_id": {},
	"member": {}, "memberid": {}, "member_id": {},
	"project": {}, "projectid": {}, "project_id": {},
	"namespace": {}, "team": {}, "teamid": {}, "team_id": {},
	"group": {}, "groupid": {}, "group_id": {}, "realm": {},
	"shop": {}, "shopid": {}, "shop_id": {}, "store": {}, "storeid": {}, "store_id": {}, "branch": {}, "branch_id": {},
	"seller": {}, "seller_id": {}, "buyer": {}, "buyer_id": {}, "vendor": {}, "vendor_id": {},
	"payer": {}, "payer_id": {}, "payee": {}, "payee_id": {},
	"recipient": {}, "recipient_id": {}, "sender": {}, "sender_id": {},
	"subscriber": {}, "subscriber_id": {}, "brand": {}, "brand_id": {}, "slug": {},
	"email": {}, "e_mail": {}, "phone": {}, "phone_number": {}, "phonenumber": {}, "ssn": {},
	"role": {}, "roles": {}, "role_id": {}, "scope": {}, "scopes": {}, "permission": {}, "permissions": {}, "assertion": {},
	"credential": {}, "credentials": {}, "password": {}, "passwd": {}, "passphrase": {},
	"secret": {}, "api_key": {}, "apikey": {}, "private_key": {},
	"token": {}, "access_token": {}, "refresh_token": {}, "id_token": {}, "auth_token": {},
	"session": {}, "session_id": {}, "sessionid": {}, "cookie": {}, "bearer": {}, "authorization": {},
	"signature": {}, "hmac": {}, "otp": {},
	"x_amz_signature": {}, "x_amz_credential": {}, "x_amz_security_token": {},
}

var structuralLearnFieldSet = map[string]struct{}{
	// Routing / structural identity nouns (learn-only denylist, not WHO)
	"table": {}, "table_name": {}, "tablename": {}, "schema": {}, "database": {}, "db": {}, "collection": {},
	"key": {}, "keyspace": {}, "bucket": {}, "topic": {}, "queue": {}, "queue_url": {}, "queueurl": {}, "queue_name": {}, "queuename": {},
	"path": {}, "znode": {}, "url": {}, "uri": {}, "endpoint": {}, "route": {}, "method": {},
	"operation": {}, "op": {}, "opcode": {}, "command": {}, "cmd": {}, "action": {},
	"acl": {}, "flags": {}, "messagegroupid": {}, "message_group_id": {}, "messagededuplicationid": {}, "message_deduplication_id": {}, "receipthandle": {}, "receipt_handle": {},
}

func isAllHexASCII(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isDigit := c >= '0' && c <= '9'
		isLower := c >= 'a' && c <= 'f'
		isUpper := c >= 'A' && c <= 'F'
		if !isDigit && !isLower && !isUpper {
			return false
		}
	}
	return true
}

func canonicalNoiseFieldKey(field string) string {
	s := strings.ToLower(strings.TrimSpace(field))
	for _, pref := range []string{"req:", "req.", "request.", "body:", "body."} {
		s = strings.TrimPrefix(s, pref)
	}
	s = strings.TrimPrefix(s, "body.")
	return strings.Trim(s, ".")
}

func noiseMapContainsPath(m map[string][]string, path string) bool {
	if len(m) == 0 {
		return false
	}
	if _, ok := m[path]; ok {
		return true
	}
	target := canonicalNoiseFieldKey(path)
	for k := range m {
		if canonicalNoiseFieldKey(k) == target {
			return true
		}
	}
	return false
}

func isSortedStringSubset(sub, sup []string) bool {
	if len(sub) > len(sup) {
		return false
	}
	i, j := 0, 0
	for i < len(sub) && j < len(sup) {
		switch {
		case sub[i] == sup[j]:
			i++
			j++
		case sub[i] > sup[j]:
			j++
		default:
			return false
		}
	}
	return i == len(sub)
}

func isUnsafeLearnValue(v string) bool {
	if len(v) > maxLearnValueBytes || !utf8.ValidString(v) {
		return true
	}
	s := strings.TrimSpace(v)
	if len(s) >= 20 && strings.HasPrefix(s, "eyJ") && strings.Count(s, ".") == 2 {
		return true
	}
	upper := strings.ToUpper(s)
	if strings.Contains(upper, "[REDACTED") || strings.Contains(upper, "KEPLOY_REDACTED") {
		return true
	}
	return false
}

func learnValueForms(v string) []string {
	norm := strings.TrimSpace(v)
	if norm == "" {
		return nil
	}
	lower := strings.ToLower(norm)
	out := []string{norm}
	if lower != norm {
		out = append(out, lower)
	}
	if len(lower) == 36 && lower[8] == '-' && lower[13] == '-' && lower[18] == '-' && lower[23] == '-' {
		compact := lower[:8] + lower[9:13] + lower[14:18] + lower[19:23] + lower[24:]
		if isAllHexASCII(compact) {
			out = append(out, compact)
		}
	}
	return out
}

func isStep1KnownOrigin(opts dynamicval.Options, inbound *dynamicval.KnownSet, chosenAt time.Time, fieldPath, val string) bool {
	forms := learnValueForms(val)
	if len(forms) == 0 {
		return false
	}
	leaf := fieldPath
	if dot := strings.LastIndexByte(leaf, '.'); dot >= 0 {
		leaf = leaf[dot+1:]
	}
	ansAt := chosenAt
	if ansAt.IsZero() {
		ansAt = opts.RecordedAt
	}
	for _, f := range forms {
		if opts.IsKnownValueAt != nil {
			if opts.IsKnownValueAt(f, chosenAt) {
				return true
			}
		} else if opts.IsKnownValue != nil && opts.IsKnownValue(f) {
			return true
		}
		if opts.WasAnsweredBefore != nil && !ansAt.IsZero() && opts.WasAnsweredBefore(f, ansAt) {
			return true
		}
		if opts.IsInboundFieldValue != nil {
			if opts.IsInboundFieldValue(fieldPath, f) || (leaf != "" && leaf != fieldPath && opts.IsInboundFieldValue(leaf, f)) {
				return true
			}
		}
		if inbound != nil {
			if inbound.FromOutside(f) || inbound.HasAnyInboundFieldValue(f) ||
				inbound.HasInboundFieldValue(fieldPath, f) || (leaf != "" && leaf != fieldPath && inbound.HasInboundFieldValue(leaf, f)) {
				return true
			}
		}
	}
	return false
}

func isKnownInOtherRecording(opts dynamicval.Options, knownInOther func(string, string) bool, chosenMock, val string) bool {
	forms := learnValueForms(val)
	if len(forms) == 0 {
		return false
	}
	for _, f := range forms {
		if knownInOther != nil && knownInOther(chosenMock, f) {
			return true
		}
		if opts.IsKnownRecordedValue != nil && opts.IsKnownRecordedValue(f) {
			return true
		}
	}
	return false
}

func isValKnownInOther(knownInOther func(string, string) bool, chosenMock, val string) bool {
	for _, f := range learnValueForms(val) {
		if knownInOther(chosenMock, f) {
			return true
		}
	}
	return false
}

func isSwappedWithOtherPosition(otherVals map[string]string, recLeaves map[string][]string, rawPath, normPath, liveVal string) bool {
	liveNorm := strings.ToLower(strings.TrimSpace(liveVal))
	if liveNorm == "" {
		return false
	}
	canonRaw := canonicalNoiseFieldKey(rawPath)
	canonNorm := canonicalNoiseFieldKey(normPath)
	for k, v := range otherVals {
		ck := canonicalNoiseFieldKey(k)
		if ck == canonRaw || ck == canonNorm {
			continue
		}
		if strings.ToLower(strings.TrimSpace(v)) == liveNorm {
			return true
		}
	}
	if len(recLeaves) > 1 && LooksLikeIDValue(liveVal) {
		for k, vals := range recLeaves {
			ck := canonicalNoiseFieldKey(k)
			if ck == canonRaw || ck == canonNorm {
				continue
			}
			for _, v := range vals {
				if strings.ToLower(strings.TrimSpace(v)) == liveNorm {
					return true
				}
			}
		}
	}
	return false
}

func allPairsExempt(fn func(*models.Mock, string, string, string) bool, cand *models.Mock, normPath string, recVals, liveVals []string) bool {
	if len(recVals) == 0 || len(liveVals) == 0 {
		return false
	}
	if len(recVals) == len(liveVals) {
		for i := range recVals {
			if !fn(cand, normPath, recVals[i], liveVals[i]) {
				return false
			}
		}
		return true
	}
	for _, rv := range recVals {
		for _, lv := range liveVals {
			if !fn(cand, normPath, rv, lv) {
				return false
			}
		}
	}
	return true
}

func anyPairRefusedByStep2(fn func(*models.Mock, string, string, string) bool, cand *models.Mock, normPath string, recVals, liveVals []string) bool {
	if len(recVals) == 0 || len(liveVals) == 0 {
		return true
	}
	if len(recVals) == len(liveVals) {
		for i := range recVals {
			if fn(cand, normPath, recVals[i], liveVals[i]) {
				return true
			}
		}
		return false
	}
	for _, rv := range recVals {
		for _, lv := range liveVals {
			if fn(cand, normPath, rv, lv) {
				return true
			}
		}
	}
	return false
}

func lookupLeafValues(leaves map[string][]string, rawPath, normPath string) ([]string, bool) {
	if len(leaves) == 0 {
		return nil, false
	}
	for _, cand := range []string{
		rawPath,
		strings.TrimPrefix(rawPath, "body."),
		normPath,
		strings.TrimPrefix(normPath, "body."),
	} {
		if vals, ok := leaves[cand]; ok && len(vals) > 0 {
			return vals, true
		}
	}
	return nil, false
}

func extractJSONLeafValues(raw []byte) (map[string][]string, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, false
	}
	out := make(map[string][]string)
	walkJSONLeaves(doc, "", 0, out)
	return out, true
}

func appendLeafValue(out map[string][]string, path, val string) {
	out[path] = append(out[path], val)
	out["body."+path] = append(out["body."+path], val)
}

func walkJSONLeaves(v any, prefix string, depth int, out map[string][]string) {
	if depth > maxLearnJSONDepth {
		return
	}
	switch tv := v.(type) {
	case map[string]any:
		for k, child := range tv {
			next := k
			if prefix != "" {
				next = prefix + "." + k
			}
			walkJSONLeaves(child, next, depth+1, out)
		}
	case []any:
		wildPath := prefix + "[]"
		for i, child := range tv {
			idxPath := prefix + "[" + strconv.Itoa(i) + "]"
			walkJSONLeaves(child, idxPath, depth+1, out)
			walkJSONLeaves(child, wildPath, depth+1, out)
		}
	case string:
		if prefix != "" {
			appendLeafValue(out, prefix, tv)
		}
	case json.Number:
		if prefix != "" {
			appendLeafValue(out, prefix, tv.String())
		}
	case bool:
		if prefix != "" {
			appendLeafValue(out, prefix, strconv.FormatBool(tv))
		}
	case nil:
		if prefix != "" {
			appendLeafValue(out, prefix, "")
		}
	}
}
