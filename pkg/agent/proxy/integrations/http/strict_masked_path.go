package http

import (
	"context"
	"hash/fnv"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/util"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

const (
	piiMetadataKey         = "keployPII"
	piiFieldsMetadataKey   = "keployPIIFields"
	piiNoiseMetadataKey    = "keployPIINoise"
	piiUnmaskedMetadataKey = "keployPIIUnmasked"
	redactionMetadataKey   = "keployRedaction"

	httpMockMaskFlagPII      uint8 = 1 << 0
	httpMockMaskFlagReqNoise uint8 = 1 << 1
	httpMockMaskCacheMax           = 65536
)

var (
	httpMockMaskCachePtr  atomic.Pointer[sync.Map]
	httpMockMaskCacheSize atomic.Int64
)

func init() {
	httpMockMaskCachePtr.Store(&sync.Map{})
}

func httpMockMaskFingerprint(m *models.Mock) [2]uint64 {
	h1 := fnv.New64a()
	h2 := fnv.New64()
	writePair := func(s string) {
		_, _ = h1.Write([]byte(s))
		_, _ = h1.Write([]byte{0})
		_, _ = h2.Write([]byte(s))
		_, _ = h2.Write([]byte{1})
	}
	writePair(m.Name)
	writePair(strconv.Itoa(len(m.Noise)))
	for _, pat := range m.Noise {
		writePair(pat)
	}
	if len(m.Spec.Metadata) > 0 {
		writePair(m.Spec.Metadata[piiMetadataKey])
		writePair(m.Spec.Metadata[piiFieldsMetadataKey])
		writePair(m.Spec.Metadata[redactionMetadataKey])
		writePair(m.Spec.Metadata[piiNoiseMetadataKey])
		writePair(m.Spec.Metadata[piiUnmaskedMetadataKey])
	}
	if m.HasSpilledResponse() {
		writePair("spilled:1")
	} else {
		writePair("spilled:0")
	}
	if r := m.Spec.HTTPReq; r != nil {
		writePair(string(r.Method))
		writePair(r.URL)
		writePair(strconv.Itoa(len(r.Body)))
		if len(r.Body) <= 512 {
			writePair(r.Body)
		} else {
			writePair(r.Body[:256])
			writePair(r.Body[len(r.Body)-256:])
		}
		if len(r.Header) > 0 {
			keys := make([]string, 0, len(r.Header))
			for k := range r.Header {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				writePair(k)
				writePair(r.Header[k])
			}
		}
	}
	if resp := m.Spec.HTTPResp; resp != nil {
		writePair(strconv.Itoa(resp.StatusCode))
		writePair(strconv.Itoa(len(resp.Body)))
		if len(resp.Body) <= 256 {
			writePair(resp.Body)
		} else {
			writePair(resp.Body[:128])
			writePair(resp.Body[len(resp.Body)-128:])
		}
	}
	return [2]uint64{h1.Sum64(), h2.Sum64()}
}

// httpMockAnchoredNoiseHitsRequest reports whether any anchored ^...$ pattern
// in m.Noise matches m.Spec.HTTPReq's URL, URLParams, or Body (ignoring
// request login headers such as Authorization and ignoring HTTPResp). Used
// when Spec.Metadata has no PII/redaction stamp (e.g. URL redaction tests or
// bearer-token-only Noise).
func httpMockAnchoredNoiseHitsRequest(m *models.Mock, anchored []string) bool {
	if m == nil || m.Spec.HTTPReq == nil || len(anchored) == 0 {
		return false
	}
	r := m.Spec.HTTPReq
	nc := util.NewNoiseChecker(anchored)
	if nc == nil {
		return false
	}
	if r.URL != "" {
		if nc.IsNoisyWithin(r.URL) {
			return true
		}
		if u, err := url.Parse(r.URL); err == nil && u != nil {
			if u.Path != "" && nc.IsNoisyWithin(u.Path) {
				return true
			}
			for _, vals := range u.Query() {
				for _, v := range vals {
					if v != "" && nc.IsNoisyWithin(v) {
						return true
					}
				}
			}
		}
	}
	for _, v := range r.URLParams {
		if v != "" && nc.IsNoisyWithin(v) {
			return true
		}
	}
	if r.Body != "" && nc.IsNoisyWithin(r.Body) {
		return true
	}
	return false
}

// httpMockMaskFlags evaluates and memoizes (hasPIIMasks, hasReqNoise) per
// recording fingerprint using a strictly bounded value-keyed map (zero
// *models.Mock pointers retained), so hot call-time loops evaluate each
// recording at most once across all concurrent callers.
func httpMockMaskFlags(m *models.Mock) (bool, bool) {
	if m == nil {
		return false, false
	}
	if len(m.Noise) == 0 {
		md := m.Spec.Metadata
		if len(md) == 0 || (md[piiMetadataKey] == "" && md[piiFieldsMetadataKey] == "" &&
			md[redactionMetadataKey] == "" && md[piiNoiseMetadataKey] == "" && md[piiUnmaskedMetadataKey] == "") {
			return false, false
		}
	}
	fp := httpMockMaskFingerprint(m)
	cache := httpMockMaskCachePtr.Load()
	if v, ok := cache.Load(fp); ok {
		flags := v.(uint8)
		return flags&httpMockMaskFlagPII != 0, flags&httpMockMaskFlagReqNoise != 0
	}
	hasPII := mocknoise.HasMaskedRequestValues(m)
	hasReqNoise := false
	if len(m.Noise) > 0 {
		var anchored []string
		for _, raw := range m.Noise {
			pat := strings.TrimSpace(raw)
			if pat == "" {
				continue
			}
			lk := strings.ToLower(pat)
			if strings.HasPrefix(lk, "header.") || strings.HasPrefix(lk, "response.") || strings.HasPrefix(lk, "resp.") {
				continue
			}
			if len(pat) >= 3 && pat[0] == '^' && pat[len(pat)-1] == '$' {
				anchored = append(anchored, pat)
				continue
			}
			hasReqNoise = true
			break
		}
		if !hasReqNoise && len(anchored) > 0 {
			hasReqNoise = hasPII || httpMockAnchoredNoiseHitsRequest(m, anchored)
		}
	}
	var flags uint8
	if hasPII {
		flags |= httpMockMaskFlagPII
	}
	if hasReqNoise {
		flags |= httpMockMaskFlagReqNoise
	}
	if _, loaded := cache.LoadOrStore(fp, flags); !loaded {
		if httpMockMaskCacheSize.Add(1) > httpMockMaskCacheMax {
			if httpMockMaskCachePtr.CompareAndSwap(cache, &sync.Map{}) {
				httpMockMaskCacheSize.Store(0)
			}
		}
	}
	return hasPII, hasReqNoise
}

// httpMockHasRequestDroppedMask reports whether Spec.Metadata records a
// request-side dropped/unread/offloaded mask that cannot be matched per-slot
// through Mock.Noise alone.
func httpMockHasRequestDroppedMask(md map[string]string) bool {
	if len(md) == 0 {
		return false
	}
	raw := md[piiUnmaskedMetadataKey]
	if strings.TrimSpace(raw) == "" {
		return false
	}
	for _, part := range strings.Split(raw, ",") {
		p := strings.ToLower(strings.TrimSpace(part))
		if p == "" || p == "signed-body" ||
			p == "response-body-unmasked-dropped" ||
			p == "response-header-unmasked-dropped" ||
			p == "grpc-response-body-unmasked-dropped" {
			continue
		}
		if p == "body-ref-offloaded" || strings.HasSuffix(p, "-dropped") || strings.HasSuffix(p, "-unread") {
			return true
		}
	}
	return false
}

// httpMockCanMaskPerSlot reports whether every request-side mask on m is
// represented by exact anchored ^...$ value patterns in m.Noise, so scalar
// ShapeBucket indexing can mark only the masked slot(s) unsafe while keeping
// unmasked sibling identity slots (such as customer_id) indexed for O(1)
// lookup and refusal.
func httpMockCanMaskPerSlot(m *models.Mock) (*util.NoiseChecker, bool) {
	if m == nil || len(m.Noise) == 0 {
		return nil, false
	}
	md := m.Spec.Metadata
	if len(md) > 0 {
		if strings.EqualFold(strings.TrimSpace(md[piiMetadataKey]), "blanked") {
			return nil, false
		}
		if httpMockHasRequestDroppedMask(md) {
			return nil, false
		}
		// Legacy writers could populate keployPIIFields without recording
		// those PII fakes into Mock.Noise (keployPIINoise absent).
		if models.MockHasPIIMaskedValues(m) && strings.TrimSpace(md[piiFieldsMetadataKey]) != "" &&
			strings.TrimSpace(md[piiNoiseMetadataKey]) == "" {
			return nil, false
		}
	}
	hasAnchored := false
	for _, raw := range m.Noise {
		pat := strings.TrimSpace(raw)
		if pat == "" {
			continue
		}
		lk := strings.ToLower(pat)
		if strings.HasPrefix(lk, "header.") || strings.HasPrefix(lk, "response.") || strings.HasPrefix(lk, "resp.") {
			continue
		}
		if len(pat) >= 3 && pat[0] == '^' && pat[len(pat)-1] == '$' {
			hasAnchored = true
			continue
		}
		return nil, false
	}
	if !hasAnchored {
		return nil, false
	}
	return util.NewNoiseChecker(m.Noise), true
}

// mockMadeWithPIIMasking reports whether m has proven masked values in its
// REQUEST (never triggered by a bare keployPII stamp or response-only masks).
func mockMadeWithPIIMasking(m *models.Mock) bool {
	hasPII, _ := httpMockMaskFlags(m)
	return hasPII
}

// httpMockHasRequestNoise reports whether m.Noise can affect request matching.
// Header-only and response-only field paths are ignored, and anchored exact
// value masks (^...$ written by PII masking or secret redaction) return true
// only when mocknoise.HasMaskedRequestValues(m) proves a masked value actually
// appears in the request.
func httpMockHasRequestNoise(m *models.Mock) bool {
	_, hasReqNoise := httpMockMaskFlags(m)
	return hasReqNoise
}

// httpMockNoiseCoversField reports whether m.Noise explicitly names fieldPath
// as a body/query field path (e.g. "body.email" or "email", not an anchored
// ^...$ value pattern).
func httpMockNoiseCoversField(noise []string, fieldPath string) bool {
	if len(noise) == 0 || fieldPath == "" {
		return false
	}
	target := strings.ToLower(strings.TrimSpace(fieldPath))
	bare := strings.TrimPrefix(target, "body.")
	bare = strings.TrimPrefix(bare, "query.")
	for _, raw := range noise {
		pat := strings.TrimSpace(raw)
		if pat == "" || (len(pat) >= 3 && pat[0] == '^' && pat[len(pat)-1] == '$') {
			continue
		}
		lp := strings.ToLower(pat)
		if lp == target || lp == bare || lp == "body."+bare || lp == "body" {
			return true
		}
		lpBare := strings.TrimPrefix(lp, "body.")
		if strings.HasPrefix(bare, lpBare+".") || strings.HasPrefix(bare, lpBare+"[") {
			return true
		}
	}
	return false
}

// httpLegacyPIIFieldsMayCoverSlot reports whether a legacy keployPIIFields
// metadata list (without Mock.Noise) might cover fieldPath. Returns true when
// raw is empty, contains "and more", or matches fieldPath's bare leaf/path.
func httpLegacyPIIFieldsMayCoverSlot(raw, fieldPath string) bool {
	if strings.TrimSpace(raw) == "" {
		return true
	}
	target := strings.ToLower(strings.TrimSpace(fieldPath))
	bare := strings.TrimPrefix(target, "body.")
	bare = strings.TrimPrefix(bare, "query.")
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if strings.EqualFold(p, "and more") {
			return true
		}
		if idx := strings.IndexByte(p, ':'); idx >= 0 {
			p = strings.TrimSpace(p[idx+1:])
		}
		lp := strings.ToLower(p)
		for _, pref := range []string{"request.", "req.", "httpreq.", "http_req."} {
			lp = strings.TrimPrefix(lp, pref)
		}
		lpBare := strings.TrimPrefix(lp, "body.")
		lpBare = strings.TrimPrefix(lpBare, "query.")
		if lp == target || lpBare == bare || strings.HasSuffix(bare, "."+lpBare) {
			return true
		}
	}
	return false
}

func anyMockMayHaveMaskedURL(pool []*models.Mock) bool {
	for _, m := range pool {
		if mockMayHaveMaskedURL(m) {
			return true
		}
	}
	return false
}

// mockMayHaveMaskedURL reports whether m was recorded with PII masking that
// may have altered its URL path or query. Real recorder labels use the form
// "<kind>: <place>" (for example "phone: request.url" or
// "email: request.header.X"), so this fails open (returns true) unless every
// listed entry is a known non-URL location.
func mockMayHaveMaskedURL(m *models.Mock) bool {
	if m == nil || !models.MockHasPIIMaskedValues(m) || !mockMadeWithPIIMasking(m) {
		return false
	}
	fields := strings.TrimSpace(m.Spec.Metadata[piiFieldsMetadataKey])
	if fields == "" {
		if m.Spec.HTTPReq != nil && len(m.Noise) > 0 {
			nc := util.NewNoiseChecker(m.Noise)
			if nc != nil && !nc.IsNoisyWithin(m.Spec.HTTPReq.URL) {
				return false
			}
		}
		return true
	}
	sawEntry := false
	for _, part := range strings.Split(fields, ",") {
		f := strings.ToLower(strings.TrimSpace(part))
		if f == "" {
			continue
		}
		sawEntry = true
		if strings.Contains(f, "...") || strings.Contains(f, "\u2026") || strings.Contains(f, "and more") {
			return true
		}
		if idx := strings.IndexByte(f, ':'); idx >= 0 {
			f = strings.TrimSpace(f[idx+1:])
		}
		if !isKnownNonURLPIIField(f) {
			return true
		}
	}
	return !sawEntry
}

func isKnownNonURLPIIField(f string) bool {
	return f == "request.header" || strings.HasPrefix(f, "request.header.") ||
		f == "request.body" || strings.HasPrefix(f, "request.body.") ||
		f == "request.form" || strings.HasPrefix(f, "request.form.") ||
		f == "response" || strings.HasPrefix(f, "response.") ||
		f == "header" || strings.HasPrefix(f, "header.") ||
		f == "body" || strings.HasPrefix(f, "body.") ||
		f == "resp" || strings.HasPrefix(f, "resp.")
}

// strictMaskedPathUniqueFits runs ONLY after the strict pass finds zero fits
// and ONLY considers unused recordings made with PII masking. One path segment
// OR one query parameter value may differ when everything else (method,
// headers, body, clocks, all other segments and query params) matches
// strictly. Multiple unused look-alike recordings are served in recorded order
// with one per-set notice.
func strictMaskedPathUniqueFits(ctx context.Context, input *req, live destination, pool []*models.Mock, own func(*models.Mock) bool, mockDb integrations.MockMemDb, n strictNoise) ([]*models.Mock, bool, error) {
	if input == nil || input.url == nil {
		return nil, false, nil
	}
	seen := make(map[*models.Mock]struct{}, len(pool))
	var ownFits, otherFits []*models.Mock
	for _, m := range pool {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if m == nil || m.Spec.HTTPReq == nil || !mockMayHaveMaskedURL(m) {
			continue
		}
		if integrations.BorrowedByChangedCall(mockDb, m.Name, dynamicval.VerdictUnclear) || skipLaterPauseConcurrentHTTPWrite(mockDb, input, m) {
			continue
		}
		if _, dup := seen[m]; dup {
			continue
		}
		seen[m] = struct{}{}
		if !strictMaskedPathMatchesMock(ctx, input, live, m, n) {
			continue
		}
		if own != nil && own(m) {
			ownFits = append(ownFits, m)
		} else {
			otherFits = append(otherFits, m)
		}
	}
	active := otherFits
	if len(ownFits) > 0 {
		active = ownFits
	}
	if len(active) == 0 {
		return nil, false, nil
	}
	// Same host always comes first: narrow to same-host fits whenever any exist
	// so two PII-masked recordings on different hosts do not falsely collide.
	if sameHost, _ := partitionByDest(active, live); len(sameHost) > 0 {
		active = sameHost
	}
	if len(active) > 1 {
		sort.SliceStable(active, func(i, j int) bool {
			return recordedBefore(active[i], active[j])
		})
	}
	return active, true, nil
}

func strictMaskedPathMatchesMock(ctx context.Context, input *req, live destination, m *models.Mock, n strictNoise) bool {
	r := m.Spec.HTTPReq
	if r == nil || string(r.Method) != input.method {
		return false
	}
	if len(strictDestinationDiff(live, m)) > 0 {
		return false
	}
	k := newStrictKnown(m, n, nil)
	k.envCtx = ctx
	recPath, recQuery := recordedStrictURL(m)
	livePath, liveQuery := input.url.Path, input.url.Query()
	if len(m.Noise) > 0 && hasURLRedaction() {
		k.recRawPath = rawURLPathOnly(r.URL)
		k.liveRawPath = input.url.EscapedPath()
	}

	pathSegDiffs, pathSameShape, diffRecSeg := countMaskedPathSegmentDiffs(recPath, livePath, n.url)
	if !pathSameShape || pathSegDiffs > 1 {
		return false
	}
	if pathSegDiffs == 1 {
		// When Mock.Noise lists exact masked values, a differing clear-text
		// path segment (e.g. a customer ID) must never be excused as masked
		// unless the recorded segment itself matches a noise mask.
		if len(m.Noise) > 0 && (k.values == nil || !k.values.IsNoisyWithin(diffRecSeg)) {
			return false
		}
		// One path segment differs -> query must match strictly.
		if len(k.queryDiffs(recQuery, liveQuery)) > 0 {
			return false
		}
	} else {
		// Path matched strictly -> require exactly one differing query value
		// (same key set, same arity, no missing or extra query keys).
		diffRecQVal, oneQDiff := exactlyOneQueryValueDiffers(recQuery, liveQuery)
		if !oneQDiff {
			return false
		}
		if len(m.Noise) > 0 && (k.values == nil || !k.values.IsNoisyWithin(diffRecQVal)) {
			return false
		}
	}
	if len(k.headerDiffsWithVerdict(r.Header, input.header, input.sentBody(), k.n.absentVerdictFor(m), liveHost(input))) > 0 {
		return false
	}
	if len(k.bodyDiffs(r, input)) > 0 {
		return false
	}
	return len(k.clockDiffs(ctx, input, m)) == 0
}

func countMaskedPathSegmentDiffs(recPath, livePath string, urlNoise []*regexp.Regexp) (int, bool, string) {
	rSegs := splitCleanPathSegments(maskURLNoise(recPath, urlNoise))
	lSegs := splitCleanPathSegments(maskURLNoise(livePath, urlNoise))
	if len(rSegs) != len(lSegs) {
		return 0, false, ""
	}
	diffs := 0
	diffRecSeg := ""
	for i := range rSegs {
		if rSegs[i] != lSegs[i] {
			diffs++
			diffRecSeg = rSegs[i]
			if diffs > 1 {
				return diffs, true, ""
			}
		}
	}
	return diffs, true, diffRecSeg
}

func splitCleanPathSegments(p string) []string {
	trimmed := strings.TrimPrefix(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

func exactlyOneQueryValueDiffers(recQ, liveQ url.Values) (string, bool) {
	if len(recQ) != len(liveQ) {
		return "", false
	}
	diffs := 0
	diffRecVal := ""
	for k, rv := range recQ {
		lv, ok := liveQ[k]
		if !ok || len(rv) != len(lv) {
			return "", false
		}
		if sameMembers(rv, lv) {
			continue
		}
		if len(rv) != 1 {
			return "", false
		}
		diffs++
		diffRecVal = rv[0]
		if diffs > 1 {
			return "", false
		}
	}
	return diffRecVal, diffs == 1
}

func (h *HTTP) strictServeMaskedPathFits(ctx context.Context, input *req, live destination, fits []*models.Mock, own func(*models.Mock) bool, mockDb integrations.MockMemDb, n strictNoise, statefulMocks bool) (served *models.Mock, answered *answeredSequence, retry bool, err error) {
	fits, outsidePins := filterOutsideToInsideClockFitsWithPins(ctx, input, fits, own, mockDb, n)
	if len(fits) == 0 {
		return nil, nil, false, nil
	}
	fits, _, _ = h.filterLoginWallFits(ctx, input, live, fits, own, mockDb, n)
	if len(fits) == 0 {
		return nil, nil, false, nil
	}
	fits, rollbackHeader, emitHeaderNotice := h.rankHeaderFits(input, live, fits, own, mockDb, n)
	if len(fits) == 0 {
		if rollbackHeader != nil {
			rollbackHeader()
		}
		return nil, nil, false, nil
	}
	member := func(m *models.Mock) bool {
		if hasVariables(m) || string(m.Spec.HTTPReq.Method) != input.method {
			return false
		}
		return strictFitsMock(ctx, input, live, m, n) || strictMaskedPathMatchesMock(ctx, input, live, m, n)
	}
	picked, commit, answered := h.strictCursorPickURL(fits, own, mockDb, statefulMocks, n.url, member)
	if answered != nil {
		if rollbackHeader != nil {
			rollbackHeader()
		}
		return nil, answered, false, nil
	}
	claimCtx := ctx
	if !provenswitch.On() && !integrations.ExactServing(mockDb) && (input.method == "GET" || input.method == "HEAD") && !mockHasDifferingLoginHeader(input, picked, n) {
		claimCtx = context.WithValue(ctx, keepForRepeatsKey{}, true)
	}
	served, claimed, err := h.claim(claimCtx, picked, mockDb, nil, nil)
	if err != nil {
		if rollbackHeader != nil {
			rollbackHeader()
		}
		return nil, nil, false, err
	}
	if !claimed {
		if rollbackHeader != nil {
			rollbackHeader()
		}
		return nil, nil, true, nil
	}
	if n.absent != nil {
		if absentOK := n.absent.AbsentOK(picked); absentOK != nil {
			if keys := excusedAbsentHeadersForStrict(picked, input.header, n.header, n.headerPats, absentOK); len(keys) > 0 {
				n.absent.RecordServedAbsentExcused(picked, keys)
			}
		}
	}
	if n.absentNames != nil {
		if exc := excusedAbsentHeaderNamesForStrict(ctx, picked, input.header, liveHost(input), n.header, n.headerPats, n.absentVerdictFor(picked), n.absentNameOK(), n.effectiveAbsentBucket(ctx)); len(exc) > 0 {
			n.absentNames.RecordExcusedAbsentHeaderNames(picked, exc)
		}
	}
	if commit != nil {
		commit()
	}
	commitOutsideClockPinForServed(mockDb, outsidePins, picked)
	if emitHeaderNotice != nil {
		emitHeaderNotice(served)
	}
	h.emitMaskedPathNoticeOnce(mockDb, input, served)
	recordHTTPMarkedBodyFieldDiffs(mockDb, input, served, n)
	return served, nil, false, nil
}

func (h *HTTP) emitMaskedPathNoticeOnce(mockDb integrations.MockMemDb, input *req, served *models.Mock) {
	mockName := ""
	if served != nil {
		mockName = served.Name
	}
	integrations.RecordUncertainAnswer(mockDb, models.UncertainAnswerNotice{
		Protocol: "http",
		Kind:     integrations.UncertainKindUncomparedPayload,
		MockName: mockName,
		Field:    "url",
		Reason:   integrations.UncertainReasonUncomparedPayload,
	})
	if h.Logger == nil {
		return
	}
	pairs := h.headerPreferencePairsFor(mockDb)
	if pairs == nil {
		return
	}
	route := noticeRouteKey(input, served)
	if pairs.EmitNoticeOnce("masked_path:" + route) {
		h.Logger.Info("http: served PII-masked recording with one differing URL segment or query value",
			zap.String("route", route))
	}
}
