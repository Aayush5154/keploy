package mocknoise

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf16"
	"unsafe"
	"weak"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/util"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
)

const (
	piiUnmaskedMetadataKey    = "keployPIIUnmasked"
	maskedReqCacheShards      = 256
	maskedReqCacheMaxPerShard = 512
)

type maskedReqStamp struct {
	noiseLen   int
	noiseHash  uint64
	metaLen    int
	hasSpilled bool
}

type maskedReqCacheEntry struct {
	val   bool
	stamp maskedReqStamp
}

type maskedReqCacheShard struct {
	mu      sync.RWMutex
	entries map[weak.Pointer[models.Mock]]maskedReqCacheEntry
}

var (
	maskedReqCache        [maskedReqCacheShards]maskedReqCacheShard
	maskedReqFullSearches atomic.Int64
)

func maskedReqShardFor(m *models.Mock) *maskedReqCacheShard {
	h := uint64(uintptr(unsafe.Pointer(m)))
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return &maskedReqCache[h&(maskedReqCacheShards-1)]
}

func makeMaskedReqStamp(m *models.Mock) maskedReqStamp {
	var h uint64 = 14695981039346656037
	for _, pat := range m.Noise {
		for i := 0; i < len(pat); i++ {
			h ^= uint64(pat[i])
			h *= 1099511628211
		}
		h ^= 0xff
		h *= 1099511628211
	}
	return maskedReqStamp{
		noiseLen:   len(m.Noise),
		noiseHash:  h,
		metaLen:    len(m.Spec.Metadata),
		hasSpilled: m.HasSpilledResponse(),
	}
}

// resetMaskedReqCacheForTest clears the in-memory weak-pointer cache and resets
// the full-search counter for deterministic unit tests and benchmarks.
func resetMaskedReqCacheForTest() {
	for i := range maskedReqCache {
		sh := &maskedReqCache[i]
		sh.mu.Lock()
		sh.entries = nil
		sh.mu.Unlock()
	}
	maskedReqFullSearches.Store(0)
}

// HasMaskedRequestValues reports whether m carries evidence that at least one
// value in a COMPARED part of its REQUEST (not solely in its response/answer
// or in an uncompared request header such as Authorization/X-Api-Key) was
// masked, blanked, or dropped.
//
// Replay fast paths, candidate indexes, and quick-refusal guards should
// evaluate HasMaskedRequestValues ONCE per recording when building an index
// and cache the boolean rather than calling it per live request.
//
// Decision rules (direction in doubt always returns true):
//   - If keployPIIUnmasked notes a dropped or unreadable request part (e.g.
//     body-unreadable-dropped, body-too-large-dropped, number-too-large-dropped,
//     form-file-*-dropped, kafka-bytes-dropped, body-ref-offloaded), returns
//     true even when the recording carries only a bare keployPII stamp.
//   - If HasMaskedValues(m) is false (nil, plain, or bare keployPII stamp with
//     no dropped request parts), returns false in O(1) without allocating.
//   - A fail-closed "blanked" stamp returns true.
//   - If keployPIIFields names a compared request field ("request.body.*",
//     "request.url.*", or a compared RequestMeaningHeader under
//     "request.header.*"), returns true. Uncompared request headers such as
//     "request.header.authorization" do not count.
//   - When Mock.Noise is empty, returns false only if keployPIIFields is
//     non-empty and every entry is response-side or an uncompared request
//     header (and no redaction stamp is set); otherwise returns true.
//   - When Mock.Noise is non-empty, each non-empty pattern is checked FIRST
//     against m's compared request fields (including percent/`+`, JSON escapes
//     `\/` and `\uXXXX`, Basic-auth base64, Base64 binary payloads, SQL Server
//     TDS UTF-16LE, Kafka rawBodyB64, and Pulsar JSON payloadData/metadataData).
//     A match in any compared request field returns true. Otherwise, every
//     pattern MUST be accounted for in either an uncompared request header
//     (e.g. Authorization, X-Api-Key, Cookie) or the response (reading a
//     spilled response from disk at most once if not already precomputed); any
//     unaccounted pattern returns true conservatively.
//   - If keployPIIFields has unsided entries (e.g. "email: mysql.email") and
//     Spec.Metadata[PIINoiseMetadataKey] is absent, returns false only when
//     keployPIIFields is not truncated ("and more") and every unsided entry is
//     matched 1-to-1 to its own distinct answer-placed pattern in Mock.Noise.
//     Older recordings that wrote keployPIIFields without PII Noise patterns
//     remain true (in doubt).
//   - Results are precomputed once by DiskMocks before spilling responses and
//     cached per recording (on Mock and in a bounded sharded weak-pointer cache
//     for un-stamped in-memory mocks) so repeated calls across concurrent
//     callers run the full search at most once per recording.
//
// Limitation: PostgreSQL V3 secret redaction redacts bind/literal values
// without writing Mock.Noise or metadata, so HasMaskedRequestValues returns
// false for those recordings. PostgreSQL guards must still consult their
// registered redacted-bind comparison (RegisterPostgresV3RedactedBindEqual)
// before refusing a bind mismatch.
func HasMaskedRequestValues(m *models.Mock) bool {
	if m == nil {
		return false
	}
	if v, ok := m.CachedMaskedRequestValues(); ok {
		return v
	}
	md := m.Spec.Metadata
	if len(md) > 0 {
		if hasDroppedRequestUnmasked(md[piiUnmaskedMetadataKey]) {
			return true
		}
	}
	if !HasMaskedValues(m) {
		return false
	}
	if len(md) > 0 && strings.EqualFold(strings.TrimSpace(md[PIIMetadataKey]), PIIBlankedStamp) {
		return true
	}

	sh := maskedReqShardFor(m)
	wp := weak.Make(m)
	stamp := makeMaskedReqStamp(m)

	sh.mu.RLock()
	if sh.entries != nil {
		if e, ok := sh.entries[wp]; ok && e.stamp == stamp {
			sh.mu.RUnlock()
			return e.val
		}
	}
	sh.mu.RUnlock()

	sh.mu.Lock()
	if sh.entries != nil {
		if e, ok := sh.entries[wp]; ok && e.stamp == stamp {
			sh.mu.Unlock()
			return e.val
		}
	}
	val := computeHasMaskedRequestValues(m)
	if sh.entries == nil {
		sh.entries = make(map[weak.Pointer[models.Mock]]maskedReqCacheEntry, 16)
	} else if len(sh.entries) >= maskedReqCacheMaxPerShard {
		for k := range sh.entries {
			if k.Value() == nil {
				delete(sh.entries, k)
			}
		}
		if len(sh.entries) >= maskedReqCacheMaxPerShard {
			clear(sh.entries)
		}
	}
	sh.entries[wp] = maskedReqCacheEntry{val: val, stamp: stamp}
	sh.mu.Unlock()
	return val
}

func computeHasMaskedRequestValues(m *models.Mock) bool {
	maskedReqFullSearches.Add(1)
	md := m.Spec.Metadata

	parsed := parsePIIFieldsMetadata(md[PIIFieldsMetadataKey])
	if parsed.hasComparedReq {
		return true
	}

	if !hasNonEmptyNoise(m.Noise) {
		if hasRedactionStamp(md) {
			return true
		}
		return !parsed.allNonCompared
	}

	// Look for the masked value FIRST: check every non-empty Noise pattern
	// against compared request fields, then uncompared request headers, then
	// the response (reading a spilled response from disk at most once).
	var (
		spilledLoaded bool
		spilledErr    error
		spilledResp   models.SpilledResponse
		answerPats    []string
	)
	for _, pat := range m.Noise {
		if strings.TrimSpace(pat) == "" {
			continue
		}
		pm := newRequestNoiseMatcher([]string{pat})
		matchedReq, _ := mockRequestMatchesNoise(m, pm)
		if matchedReq {
			return true
		}
		if mockUncomparedHeadersMatchNoise(m, pm) {
			continue
		}
		if m.HasSpilledResponse() {
			if !spilledLoaded {
				spilledResp, _, spilledErr = m.PeekSpilledResponse()
				spilledLoaded = true
			}
			if spilledErr == nil && spilledResponseMatchesNoise(spilledResp, pm) {
				answerPats = append(answerPats, pat)
				continue
			}
		}
		if mockResponseMatchesNoise(m, pm) {
			answerPats = append(answerPats, pat)
			continue
		}
		// Pattern placed in neither request nor answer: fail closed.
		return true
	}

	// Every Noise pattern is placed in the answer or an uncompared header and
	// nowhere in a compared request field. If keployPIIFields has unsided
	// entries and keployPIINoise is absent, verify every unsided entry has its
	// own distinct compatible answer-placed pattern in Noise.
	if models.MockHasPIIMaskedValues(m) && !parsed.allNonCompared && strings.TrimSpace(md[PIINoiseMetadataKey]) == "" {
		if parsed.hasAndMore {
			return true
		}
		if !piiEntriesMatchedByAnswerPatterns(parsed.unsidedKinds, answerPats, hasRedactionStamp(md)) {
			return true
		}
	}
	return false
}

func hasDroppedRequestUnmasked(raw string) bool {
	if strings.TrimSpace(raw) == "" {
		return false
	}
	for _, part := range strings.Split(raw, ",") {
		p := strings.ToLower(strings.TrimSpace(part))
		if p == "" || p == "signed-body" {
			continue
		}
		// Response-only drops do not affect request matching.
		if p == "response-body-unmasked-dropped" || p == "response-header-unmasked-dropped" || p == "grpc-response-body-unmasked-dropped" {
			continue
		}
		if p == "body-ref-offloaded" || strings.HasSuffix(p, "-dropped") || strings.HasSuffix(p, "-unread") {
			return true
		}
	}
	return false
}

// classifyPIIFieldsDirection inspects comma-separated Spec.Metadata[keployPIIFields].
type parsedPIIFields struct {
	hasComparedReq bool
	allNonCompared bool
	hasAndMore     bool
	unsidedKinds   []string
}

// parsePIIFieldsMetadata parses keployPIIFields into direction signals and
// unsided entry kinds. hasComparedReq is true if any entry explicitly names a
// compared request field. allNonCompared is true if there is at least one entry
// and every entry names either a response field or an uncompared request header.
func parsePIIFieldsMetadata(raw string) parsedPIIFields {
	if strings.TrimSpace(raw) == "" {
		return parsedPIIFields{}
	}
	res := parsedPIIFields{allNonCompared: true}
	count := 0
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		count++
		if strings.EqualFold(p, "and more") {
			res.allNonCompared = false
			res.hasAndMore = true
			continue
		}
		kind := ""
		path := p
		if idx := strings.IndexByte(p, ':'); idx >= 0 {
			kind = strings.ToLower(strings.TrimSpace(p[:idx]))
			path = strings.TrimSpace(p[idx+1:])
		}
		lp := stripOptionalProtocolPrefix(strings.ToLower(path))
		switch {
		case hasAnyPrefix(lp, "request.", "req.", "httpreq.", "http_req.", "http2req.", "http2_req.", "grpcreq.", "grpc_req."):
			if hdr, isHdr := extractRequestHeaderFieldName(lp); isHdr {
				if hdr == "" || isComparedRequestHeader(hdr) {
					res.hasComparedReq = true
					res.allNonCompared = false
				}
				continue
			}
			res.hasComparedReq = true
			res.allNonCompared = false
		case hasAnyPrefix(lp, "response.", "resp.", "httpresp.", "http_resp.", "http2resp.", "http2_resp.", "grpcresp.", "grpc_resp."):
			// Explicitly response-side.
		default:
			res.allNonCompared = false
			if kind == "" && isKnownPIIKind(lp) {
				kind = lp
			}
			res.unsidedKinds = append(res.unsidedKinds, kind)
		}
	}
	if count == 0 {
		return parsedPIIFields{}
	}
	return res
}

func stripOptionalProtocolPrefix(lp string) string {
	for _, proto := range []string{
		"http.", "http2.", "grpc.", "kafka.", "redis.", "mongo.", "mysql.",
		"postgres.", "postgresv3.", "pg.", "pulsar.", "sqs.", "zk.", "zookeeper.",
		"aerospike.", "couchbase.", "memcached.", "dns.", "generic.", "sql.",
	} {
		if strings.HasPrefix(lp, proto) {
			return lp[len(proto):]
		}
	}
	return lp
}

func isKnownPIIKind(s string) bool {
	switch s {
	case "email", "phone", "ip", "ipv4", "ipv6", "card", "credit_card",
		"ssn", "aadhaar", "cvv", "pan", "iban", "upi", "bank", "account",
		"passport", "name", "custom":
		return true
	default:
		return false
	}
}

// piiEntriesMatchedByAnswerPatterns checks whether every unsided keployPIIFields
// entry can be paired 1-to-1 with its own distinct compatible pattern placed in
// the response.
func piiEntriesMatchedByAnswerPatterns(unsidedKinds []string, answerPats []string, hasRedaction bool) bool {
	if len(unsidedKinds) == 0 {
		return true
	}
	if len(answerPats) < len(unsidedKinds) {
		return false
	}
	lits := make([]string, len(answerPats))
	litOK := make([]bool, len(answerPats))
	for i, pat := range answerPats {
		lits[i], litOK[i] = unescapeExactNoisePattern(pat)
	}
	assigned := make([]int, len(answerPats))
	for i := range assigned {
		assigned[i] = -1
	}
	var tryAssign func(entry int, seen []bool) bool
	tryAssign = func(entry int, seen []bool) bool {
		kind := unsidedKinds[entry]
		for j := range answerPats {
			if seen[j] || !litOK[j] {
				continue
			}
			if !noiseLiteralMatchesPIIKind(lits[j], kind, hasRedaction) {
				continue
			}
			seen[j] = true
			if assigned[j] == -1 || tryAssign(assigned[j], seen) {
				assigned[j] = entry
				return true
			}
		}
		return false
	}
	for i := range unsidedKinds {
		seen := make([]bool, len(answerPats))
		if !tryAssign(i, seen) {
			return false
		}
	}
	return true
}

// unescapeExactNoisePattern extracts the exact literal value from an anchored
// regexp.QuoteMeta pattern ("^...$"). Returns ok=false for non-anchored or
// unescaped regex metacharacter patterns.
func unescapeExactNoisePattern(pat string) (string, bool) {
	if len(pat) < 2 || pat[0] != '^' || pat[len(pat)-1] != '$' {
		return "", false
	}
	inner := pat[1 : len(pat)-1]
	var b strings.Builder
	b.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == '\\' {
			if i+1 >= len(inner) {
				return "", false
			}
			next := inner[i+1]
			if !strings.ContainsRune(`\.+*?()|[]{}^$`, rune(next)) {
				return "", false
			}
			b.WriteByte(next)
			i++
			continue
		}
		if strings.ContainsRune(`.+*?()|[]{}^$`, rune(c)) {
			return "", false
		}
		b.WriteByte(c)
	}
	if b.Len() == 0 {
		return "", false
	}
	return b.String(), true
}

func noiseLiteralMatchesPIIKind(lit, kind string, hasRedaction bool) bool {
	lit = strings.TrimSpace(lit)
	if lit == "" {
		return false
	}
	switch kind {
	case "email":
		at := strings.IndexByte(lit, '@')
		if at <= 0 || at >= len(lit)-1 || strings.IndexByte(lit[at+1:], '@') >= 0 {
			return false
		}
		dom := lit[at+1:]
		dot := strings.IndexByte(dom, '.')
		return dot > 0 && dot < len(dom)-1
	case "phone":
		digits := 0
		for i := 0; i < len(lit); i++ {
			c := lit[i]
			switch {
			case c >= '0' && c <= '9':
				digits++
			case c == '+' || c == '-' || c == '(' || c == ')' || c == ' ' || c == '.':
			default:
				return false
			}
		}
		return digits >= 7 && digits <= 15
	case "ip", "ipv4", "ipv6":
		if net.ParseIP(lit) != nil {
			return true
		}
		_, _, err := net.ParseCIDR(lit)
		return err == nil
	case "card", "credit_card":
		digits := countOnlyDigitsAndSep(lit, " -")
		return digits >= 13 && digits <= 19
	case "ssn":
		return countOnlyDigitsAndSep(lit, " -") == 9
	case "aadhaar":
		return countOnlyDigitsAndSep(lit, " -") == 12
	case "cvv":
		d := countOnlyDigitsAndSep(lit, "")
		return d == 3 || d == 4
	case "pan":
		if len(lit) != 10 {
			return false
		}
		for i := 0; i < 10; i++ {
			c := lit[i]
			if i < 5 || i == 9 {
				if !isASCIILetter(c) {
					return false
				}
			} else if c < '0' || c > '9' {
				return false
			}
		}
		return true
	case "iban":
		clean := strings.ReplaceAll(strings.ToUpper(lit), " ", "")
		if len(clean) < 15 || len(clean) > 34 {
			return false
		}
		if clean[0] < 'A' || clean[0] > 'Z' || clean[1] < 'A' || clean[1] > 'Z' ||
			clean[2] < '0' || clean[2] > '9' || clean[3] < '0' || clean[3] > '9' {
			return false
		}
		for i := 4; i < len(clean); i++ {
			c := clean[i]
			if (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
				return false
			}
		}
		return true
	case "upi":
		at := strings.IndexByte(lit, '@')
		return at > 0 && at < len(lit)-1 && strings.IndexByte(lit[at+1:], '.') < 0
	case "bank", "account":
		digits := 0
		for i := 0; i < len(lit); i++ {
			c := lit[i]
			if c >= '0' && c <= '9' {
				digits++
			} else if !isASCIILetter(c) && c != '-' && c != ' ' {
				return false
			}
		}
		return digits >= 6
	case "passport":
		if len(lit) < 6 || len(lit) > 12 {
			return false
		}
		digits := 0
		for i := 0; i < len(lit); i++ {
			c := lit[i]
			if c >= '0' && c <= '9' {
				digits++
			} else if !isASCIILetter(c) {
				return false
			}
		}
		return digits >= 1
	case "name":
		hasLetter := false
		for i := 0; i < len(lit); i++ {
			c := lit[i]
			if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') {
				hasLetter = true
			} else if c != ' ' && c != '-' && c != '\'' && c != '.' {
				return false
			}
		}
		return hasLetter
	case "custom", "":
		// Untyped or custom entries cannot be distinguished from secret-redaction
		// patterns when keployRedaction is also present without keployPIINoise.
		return !hasRedaction
	default:
		return !hasRedaction
	}
}

func isASCIILetter(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

func countOnlyDigitsAndSep(s, allowedSep string) int {
	digits := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			digits++
		} else if !strings.ContainsRune(allowedSep, rune(c)) {
			return -1
		}
	}
	return digits
}

func spilledResponseMatchesNoise(sr models.SpilledResponse, m requestNoiseMatcher) bool {
	if sr.HTTP == nil && len(sr.Mongo) == 0 && len(sr.MySQL) == 0 && sr.GRPC == nil {
		return false
	}
	tmp := &models.Mock{
		Spec: models.MockSpec{
			HTTPResp:       sr.HTTP,
			MongoResponses: sr.Mongo,
			MySQLResponses: sr.MySQL,
			GRPCResp:       sr.GRPC,
		},
	}
	return mockResponseMatchesNoise(tmp, m)
}

func hasAnyPrefix(s string, prefixes ...string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

// extractRequestHeaderFieldName checks whether a lowercased keployPIIFields
// path refers to a request header (e.g. "request.header.authorization",
// "req.headers.x-api-key") and returns the header name ("" if unspecified).
func extractRequestHeaderFieldName(lp string) (string, bool) {
	for _, p := range []string{
		"request.header.", "request.headers.",
		"req.header.", "req.headers.",
		"httpreq.header.", "httpreq.headers.",
		"http_req.header.", "http_req.headers.",
		"http2req.header.", "http2req.headers.",
		"http2_req.header.", "http2_req.headers.",
		"grpcreq.header.", "grpcreq.headers.",
		"grpc_req.header.", "grpc_req.headers.",
	} {
		if strings.HasPrefix(lp, p) {
			return strings.TrimSpace(lp[len(p):]), true
		}
	}
	for _, exact := range []string{
		"request.header", "request.headers",
		"req.header", "req.headers",
		"httpreq.header", "httpreq.headers",
		"http_req.header", "http_req.headers",
		"http2req.header", "http2req.headers",
		"http2_req.header", "http2_req.headers",
		"grpcreq.header", "grpcreq.headers",
		"grpc_req.header", "grpc_req.headers",
	} {
		if lp == exact {
			return "", true
		}
	}
	return "", false
}

// requestNoiseMatcher tests whether any Mock.Noise pattern appears inside a
// request's or response's text or wire bytes. Anchored exact-literal patterns
// (^QuoteMeta$) run via direct substring matching without compiling regexes;
// non-literal regex patterns fall back to util.NoiseChecker.IsNoisyWithin.
type requestNoiseMatcher struct {
	literals    []string
	jsonEscaped []string
	regex       *util.NoiseChecker
}

func newRequestNoiseMatcher(patterns []string) requestNoiseMatcher {
	var m requestNoiseMatcher
	var regexPats []string
	for _, pat := range patterns {
		if strings.TrimSpace(pat) == "" {
			continue
		}
		if lit, ok := extractAnchoredLiteral(pat); ok {
			m.literals = append(m.literals, lit)
			if strings.ContainsAny(lit, "\"\\<>&\n\r\t") {
				if b, err := json.Marshal(lit); err == nil && len(b) >= 2 {
					esc := string(b[1 : len(b)-1])
					if esc != lit {
						m.jsonEscaped = append(m.jsonEscaped, esc)
					}
				}
			}
			continue
		}
		regexPats = append(regexPats, pat)
	}
	if len(regexPats) > 0 {
		m.regex = util.NewNoiseChecker(regexPats)
	}
	return m
}

// extractAnchoredLiteral decodes an exact anchored regex of the form
// ^<regexp.QuoteMeta(lit)>$ back to lit. Returns ("", false) for any pattern
// containing unescaped regex metacharacters or non-QuoteMeta escapes (such as
// \d, \s, \w).
func extractAnchoredLiteral(pat string) (string, bool) {
	if len(pat) < 3 || pat[0] != '^' || pat[len(pat)-1] != '$' {
		return "", false
	}
	bs := 0
	for i := len(pat) - 2; i >= 1 && pat[i] == '\\'; i-- {
		bs++
	}
	if bs%2 == 1 {
		return "", false
	}
	inner := pat[1 : len(pat)-1]
	var b strings.Builder
	b.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == '\\' {
			if i+1 >= len(inner) {
				return "", false
			}
			next := inner[i+1]
			if !isQuoteMetaByte(next) {
				return "", false
			}
			b.WriteByte(next)
			i++
			continue
		}
		if isQuoteMetaByte(c) {
			return "", false
		}
		b.WriteByte(c)
	}
	if b.Len() == 0 {
		return "", false
	}
	return b.String(), true
}

func isQuoteMetaByte(c byte) bool {
	switch c {
	case '\\', '.', '+', '*', '?', '(', ')', '|', '[', ']', '{', '}', '^', '$':
		return true
	}
	return false
}

func (m requestNoiseMatcher) matches(s string) bool {
	if s == "" {
		return false
	}
	for _, lit := range m.literals {
		if strings.Contains(s, lit) {
			return true
		}
	}
	for _, esc := range m.jsonEscaped {
		if strings.Contains(s, esc) {
			return true
		}
	}
	if m.regex != nil && m.regex.IsNoisyWithin(s) {
		return true
	}
	return false
}

// matchesEncodedText checks s as-is plus decoded forms written by HTTP forms,
// JSON encoders (PHP/Guzzle `\/`, Gson `\u003d`), and Basic-auth base64.
func (m requestNoiseMatcher) matchesEncodedText(s string) bool {
	if s == "" {
		return false
	}
	if m.matches(s) {
		return true
	}
	if strings.IndexByte(s, '\\') >= 0 {
		if unesc, ok := unescapeJSONText(s); ok && m.matches(unesc) {
			return true
		}
	}
	if strings.IndexByte(s, '%') >= 0 || strings.IndexByte(s, '+') >= 0 {
		if u, err := url.QueryUnescape(s); err == nil && u != s && m.matches(u) {
			return true
		}
		if u, err := url.PathUnescape(s); err == nil && u != s && m.matches(u) {
			return true
		}
	}
	if m.matchesBasicAuthIn(s) {
		return true
	}
	return false
}

// unescapeJSONText expands common JSON string escapes (\/, \", \\, \n, \r, \t,
// \uXXXX including UTF-16 surrogate pairs) in s when at least one escape
// exists. Leaves non-JSON backslashes intact.
func unescapeJSONText(s string) (string, bool) {
	if strings.IndexByte(s, '\\') < 0 {
		return "", false
	}
	var b strings.Builder
	b.Grow(len(s))
	changed := false
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' || i+1 >= len(s) {
			b.WriteByte(s[i])
			continue
		}
		switch s[i+1] {
		case '/':
			b.WriteByte('/')
			i++
			changed = true
		case '"':
			b.WriteByte('"')
			i++
			changed = true
		case '\\':
			b.WriteByte('\\')
			i++
			changed = true
		case 'n':
			b.WriteByte('\n')
			i++
			changed = true
		case 'r':
			b.WriteByte('\r')
			i++
			changed = true
		case 't':
			b.WriteByte('\t')
			i++
			changed = true
		case 'b':
			b.WriteByte('\b')
			i++
			changed = true
		case 'f':
			b.WriteByte('\f')
			i++
			changed = true
		case 'u':
			if i+5 < len(s) {
				if r1, ok := parseHex4(s[i+2 : i+6]); ok {
					if utf16.IsSurrogate(r1) && i+11 < len(s) && s[i+6] == '\\' && s[i+7] == 'u' {
						if r2, ok2 := parseHex4(s[i+8 : i+12]); ok2 {
							b.WriteRune(utf16.DecodeRune(r1, r2))
							i += 11
							changed = true
							continue
						}
					}
					b.WriteRune(r1)
					i += 5
					changed = true
					continue
				}
			}
			b.WriteByte(s[i])
		default:
			b.WriteByte(s[i])
		}
	}
	if !changed {
		return "", false
	}
	return b.String(), true
}

func parseHex4(s string) (rune, bool) {
	if len(s) != 4 {
		return 0, false
	}
	var v rune
	for i := 0; i < 4; i++ {
		c := s[i]
		var d rune
		switch {
		case c >= '0' && c <= '9':
			d = rune(c - '0')
		case c >= 'a' && c <= 'f':
			d = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = rune(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

func (m requestNoiseMatcher) matchesBasicAuthIn(s string) bool {
	if len(s) < 10 {
		return false
	}
	lower := strings.ToLower(s)
	for off := 0; off < len(lower); {
		idx := strings.Index(lower[off:], "basic ")
		if idx < 0 {
			return false
		}
		pos := off + idx + len("basic ")
		for pos < len(s) && s[pos] == ' ' {
			pos++
		}
		end := pos
		for end < len(s) && isBase64Char(s[end]) {
			end++
		}
		if end-pos >= 4 {
			if raw, ok := decodeBase64Payload(s[pos:end]); ok && m.matches(string(raw)) {
				return true
			}
		}
		if end <= pos {
			off = pos + 1
		} else {
			off = end
		}
	}
	return false
}

func isBase64Char(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '+' || c == '/' || c == '=' || c == '-' || c == '_'
}

func (m requestNoiseMatcher) matchesBytes(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	if m.matchesEncodedText(string(raw)) {
		return true
	}
	// Protocols such as SQL Server TDS encode request strings in UTF-16LE.
	if bytes.IndexByte(raw, 0) >= 0 {
		for _, lit := range m.literals {
			if utf16le := encodeUTF16LE(lit); len(utf16le) > 0 && bytes.Contains(raw, utf16le) {
				return true
			}
		}
	}
	return false
}

func encodeUTF16LE(s string) []byte {
	if s == "" {
		return nil
	}
	u := utf16.Encode([]rune(s))
	out := make([]byte, len(u)*2)
	for i, v := range u {
		out[2*i] = byte(v)
		out[2*i+1] = byte(v >> 8)
	}
	return out
}

func (m requestNoiseMatcher) matchesURL(raw string) bool {
	return m.matchesEncodedText(raw)
}

// isComparedRequestHeader reports whether header name k is compared by value
// by HTTP/1.1, HTTP/2, or gRPC request matchers (RequestMeaningHeaders plus
// RequestTenantHeaders such as X-Tenant / X-Tenant-Id). Uncompared auth and
// transport headers such as Authorization, X-Api-Key, and Cookie return false.
func isComparedRequestHeader(k string) bool {
	return models.IsRequestMeaningHeader(k) || models.IsTenantWallHeader(k)
}

func (m requestNoiseMatcher) matchesComparedHeaderValues(headers map[string]string) bool {
	for k, v := range headers {
		if isComparedRequestHeader(k) && m.matchesEncodedText(v) {
			return true
		}
	}
	return false
}

func (m requestNoiseMatcher) matchesUncomparedHeaderValues(headers map[string]string) bool {
	for k, v := range headers {
		if !isComparedRequestHeader(k) && m.matchesEncodedText(v) {
			return true
		}
	}
	return false
}

func (m requestNoiseMatcher) matchesMapValues(kv map[string]string) bool {
	for _, v := range kv {
		if m.matchesEncodedText(v) {
			return true
		}
	}
	return false
}

func (m requestNoiseMatcher) matchesAny(v any) bool {
	if v == nil {
		return false
	}
	switch x := v.(type) {
	case string:
		return m.matchesEncodedText(x)
	case []byte:
		return len(x) > 0 && m.matchesBytes(x)
	case int:
		return m.matches(strconv.Itoa(x))
	case int8:
		return m.matches(strconv.FormatInt(int64(x), 10))
	case int16:
		return m.matches(strconv.FormatInt(int64(x), 10))
	case int32:
		return m.matches(strconv.FormatInt(int64(x), 10))
	case int64:
		return m.matches(strconv.FormatInt(x, 10))
	case uint:
		return m.matches(strconv.FormatUint(uint64(x), 10))
	case uint8:
		return m.matches(strconv.FormatUint(uint64(x), 10))
	case uint16:
		return m.matches(strconv.FormatUint(uint64(x), 10))
	case uint32:
		return m.matches(strconv.FormatUint(uint64(x), 10))
	case uint64:
		return m.matches(strconv.FormatUint(x, 10))
	case float32:
		return m.matches(strconv.FormatFloat(float64(x), 'f', -1, 32))
	case float64:
		return m.matches(strconv.FormatFloat(x, 'f', -1, 64))
	case bool:
		return m.matches(strconv.FormatBool(x))
	case models.PostgresV3Cell:
		return m.matchesAny(x.Value)
	case *models.PostgresV3Cell:
		return x != nil && m.matchesAny(x.Value)
	case models.PostgresV3CellRaw:
		return len(x.Bytes) > 0 && m.matchesBytes(x.Bytes)
	case *models.PostgresV3CellRaw:
		return x != nil && len(x.Bytes) > 0 && m.matchesBytes(x.Bytes)
	case []any:
		for _, elem := range x {
			if m.matchesAny(elem) {
				return true
			}
		}
		return false
	case map[string]any:
		for k, elem := range x {
			if m.matchesEncodedText(k) || m.matchesAny(elem) {
				return true
			}
		}
		return false
	case fmt.Stringer:
		return m.matchesEncodedText(x.String())
	default:
		if m.matchesReflect(x, 0) {
			return true
		}
		return m.matchesEncodedText(fmt.Sprint(x))
	}
}

func (m requestNoiseMatcher) matchesReflect(v any, depth int) bool {
	if v == nil || depth > 8 {
		return false
	}
	switch x := v.(type) {
	case string:
		return m.matchesEncodedText(x)
	case []byte:
		return len(x) > 0 && m.matchesBytes(x)
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.String:
		return m.matchesEncodedText(rv.String())
	case reflect.Slice, reflect.Array:
		if rv.Type().Elem().Kind() == reflect.Uint8 && rv.Kind() == reflect.Slice {
			b := rv.Bytes()
			return len(b) > 0 && m.matchesBytes(b)
		}
		for i := 0; i < rv.Len(); i++ {
			if m.matchesReflect(rv.Index(i).Interface(), depth+1) {
				return true
			}
		}
		return false
	case reflect.Map:
		iter := rv.MapRange()
		for iter.Next() {
			if m.matchesReflect(iter.Key().Interface(), depth+1) || m.matchesReflect(iter.Value().Interface(), depth+1) {
				return true
			}
		}
		return false
	case reflect.Struct:
		for i := 0; i < rv.NumField(); i++ {
			f := rv.Field(i)
			if !f.CanInterface() {
				continue
			}
			if m.matchesReflect(f.Interface(), depth+1) {
				return true
			}
		}
		return false
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return m.matches(strconv.FormatInt(rv.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return m.matches(strconv.FormatUint(rv.Uint(), 10))
	default:
		return false
	}
}

func mockRequestMatchesNoise(mock *models.Mock, m requestNoiseMatcher) (matched, inspectable bool) {
	s := &mock.Spec

	if s.HTTPReq != nil {
		inspectable = true
		if httpReqMatchesNoise(s.HTTPReq, m) {
			return true, true
		}
	}
	if s.HTTP2Req != nil {
		inspectable = true
		if http2ReqMatchesNoise(s.HTTP2Req, m) {
			return true, true
		}
	}
	if s.GRPCReq != nil {
		inspectable = true
		if grpcReqMatchesNoise(s.GRPCReq, m) {
			return true, true
		}
	}
	if len(s.MySQLRequests) > 0 {
		inspectable = true
		if mysqlReqsMatchNoise(s.MySQLRequests, m) {
			return true, true
		}
	}
	if s.PostgresV3 != nil {
		inspectable = true
		if postgresV3ReqMatchesNoise(s.PostgresV3, m) {
			return true, true
		}
	}
	if len(s.PostgresRequestsV2) > 0 {
		inspectable = true
		for i := range s.PostgresRequestsV2 {
			for j := range s.PostgresRequestsV2[i].Packets {
				pkt := &s.PostgresRequestsV2[i].Packets[j]
				if m.matchesMapValues(pkt.Meta) || m.matchesReflect(pkt.Message, 0) {
					return true, true
				}
			}
		}
	}
	if len(s.MongoRequests) > 0 {
		inspectable = true
		if mongoReqsMatchNoise(s.MongoRequests, m) {
			return true, true
		}
	}
	if s.DNSReq != nil {
		inspectable = true
		if m.matchesEncodedText(s.DNSReq.Name) {
			return true, true
		}
	}
	if len(s.GenericRequests) > 0 {
		inspectable = true
		if genericPayloadsMatchNoise(s.GenericRequests, m) {
			return true, true
		}
	}
	return false, inspectable
}

func mockUncomparedHeadersMatchNoise(mock *models.Mock, m requestNoiseMatcher) bool {
	s := &mock.Spec
	if s.HTTPReq != nil && m.matchesUncomparedHeaderValues(s.HTTPReq.Header) {
		return true
	}
	if s.HTTP2Req != nil && m.matchesUncomparedHeaderValues(s.HTTP2Req.Headers) {
		return true
	}
	if s.GRPCReq != nil && m.matchesUncomparedHeaderValues(s.GRPCReq.Headers.OrdinaryHeaders) {
		return true
	}
	return false
}

func mockResponseMatchesNoise(mock *models.Mock, m requestNoiseMatcher) bool {
	s := &mock.Spec

	if s.HTTPResp != nil {
		if m.matchesMapValues(s.HTTPResp.Header) || m.matchesEncodedText(s.HTTPResp.Body) || m.matchesBytes(s.HTTPResp.BodyRaw) {
			return true
		}
	}
	if s.HTTP2Resp != nil {
		if m.matchesMapValues(s.HTTP2Resp.Headers) || m.matchesMapValues(s.HTTP2Resp.Trailers) || m.matchesEncodedText(s.HTTP2Resp.Body) {
			return true
		}
	}
	if s.GRPCResp != nil {
		if m.matchesMapValues(s.GRPCResp.Headers.PseudoHeaders) ||
			m.matchesMapValues(s.GRPCResp.Headers.OrdinaryHeaders) ||
			m.matchesMapValues(s.GRPCResp.Trailers.PseudoHeaders) ||
			m.matchesMapValues(s.GRPCResp.Trailers.OrdinaryHeaders) ||
			m.matchesEncodedText(s.GRPCResp.Body.DecodedData) {
			return true
		}
		for i := range s.GRPCResp.AdditionalMessages {
			if m.matchesEncodedText(s.GRPCResp.AdditionalMessages[i].DecodedData) {
				return true
			}
		}
	}
	for i := range s.MySQLResponses {
		resp := &s.MySQLResponses[i]
		if m.matchesMapValues(resp.Meta) || m.matchesEncodedText(resp.Payload) {
			return true
		}
		switch msg := resp.Message.(type) {
		case nil:
		case *mysql.TextResultSet:
			for _, row := range msg.Rows {
				if row == nil {
					continue
				}
				for j := range row.Values {
					if m.matchesAny(row.Values[j].Value) {
						return true
					}
				}
			}
		case *mysql.BinaryProtocolResultSet:
			for _, row := range msg.Rows {
				if row == nil {
					continue
				}
				for j := range row.Values {
					if m.matchesAny(row.Values[j].Value) {
						return true
					}
				}
			}
		default:
			if m.matchesReflect(msg, 0) {
				return true
			}
		}
	}
	if s.PostgresV3 != nil {
		if s.PostgresV3.Query != nil && s.PostgresV3.Query.Response != nil {
			r := s.PostgresV3.Query.Response
			if m.matchesEncodedText(r.CommandComplete) {
				return true
			}
			for _, row := range r.Rows {
				for i := range row {
					if m.matchesAny(row[i].Value) {
						return true
					}
				}
			}
			if r.Error != nil && m.matchesReflect(r.Error, 0) {
				return true
			}
			if r.CopyOut != nil && m.matchesReflect(r.CopyOut, 0) {
				return true
			}
		}
		if s.PostgresV3.Data != nil && m.matchesReflect(s.PostgresV3.Data, 0) {
			return true
		}
		if s.PostgresV3.Catalog != nil && m.matchesReflect(s.PostgresV3.Catalog, 0) {
			return true
		}
		if s.PostgresV3.Generator != nil && m.matchesReflect(s.PostgresV3.Generator, 0) {
			return true
		}
	}
	for i := range s.PostgresResponsesV2 {
		resp := &s.PostgresResponsesV2[i]
		if m.matchesEncodedText(resp.Payload) {
			return true
		}
		for j := range resp.Packets {
			pkt := &resp.Packets[j]
			if m.matchesMapValues(pkt.Meta) || m.matchesReflect(pkt.Message, 0) {
				return true
			}
		}
	}
	for i := range s.MongoResponses {
		switch msg := s.MongoResponses[i].Message.(type) {
		case nil:
		case *models.MongoOpMessage:
			for _, sec := range msg.Sections {
				if m.matchesEncodedText(sec) {
					return true
				}
			}
		case *models.MongoOpReply:
			for _, doc := range msg.Documents {
				if m.matchesEncodedText(doc) {
					return true
				}
			}
		default:
			if m.matchesReflect(msg, 0) {
				return true
			}
		}
	}
	if s.DNSResp != nil {
		for _, a := range s.DNSResp.Answers {
			if m.matchesEncodedText(a) {
				return true
			}
		}
		for _, a := range s.DNSResp.Ns {
			if m.matchesEncodedText(a) {
				return true
			}
		}
		for _, a := range s.DNSResp.Extra {
			if m.matchesEncodedText(a) {
				return true
			}
		}
	}
	if len(s.GenericResponses) > 0 && genericPayloadsMatchNoise(s.GenericResponses, m) {
		return true
	}
	return false
}

func httpReqMatchesNoise(req *models.HTTPReq, m requestNoiseMatcher) bool {
	if m.matchesURL(req.URL) || m.matchesComparedHeaderValues(req.Header) || m.matchesEncodedText(req.Body) || m.matchesEncodedText(req.Binary) {
		return true
	}
	if req.Body == "" && req.BodyRef.Path != "" {
		return true
	}
	for k, v := range req.URLParams {
		if m.matchesURL(k) || m.matchesURL(v) {
			return true
		}
	}
	if len(req.BodyRaw) > 0 {
		if m.matchesBytes(req.BodyRaw) {
			return true
		}
		if req.Body == "" && hasContentEncoding(req.Header) {
			return true
		}
	}
	for i := range req.Form {
		if m.matchesEncodedText(req.Form[i].Key) {
			return true
		}
		for _, v := range req.Form[i].Values {
			if m.matchesEncodedText(v) {
				return true
			}
		}
		for _, fc := range req.Form[i].FileContents {
			if len(fc) > 0 && m.matchesBytes(fc) {
				return true
			}
		}
	}
	return false
}

func hasContentEncoding(headers map[string]string) bool {
	for k, v := range headers {
		if strings.EqualFold(k, "Content-Encoding") && strings.TrimSpace(v) != "" && !strings.EqualFold(strings.TrimSpace(v), "identity") {
			return true
		}
	}
	return false
}

func http2ReqMatchesNoise(req *models.HTTP2Req, m requestNoiseMatcher) bool {
	return m.matchesURL(req.URL) || m.matchesEncodedText(req.Authority) || m.matchesComparedHeaderValues(req.Headers) || m.matchesEncodedText(req.Body)
}

func grpcReqMatchesNoise(req *models.GrpcReq, m requestNoiseMatcher) bool {
	if m.matchesMapValues(req.Headers.PseudoHeaders) || m.matchesComparedHeaderValues(req.Headers.OrdinaryHeaders) {
		return true
	}
	if m.matchesEncodedText(req.Body.DecodedData) {
		return true
	}
	for i := range req.AdditionalMessages {
		if m.matchesEncodedText(req.AdditionalMessages[i].DecodedData) {
			return true
		}
	}
	return false
}

func mysqlReqsMatchNoise(reqs []mysql.Request, m requestNoiseMatcher) bool {
	for i := range reqs {
		b := &reqs[i].PacketBundle
		if m.matchesMapValues(b.Meta) {
			return true
		}
		switch msg := b.Message.(type) {
		case nil:
		case *mysql.QueryPacket:
			if m.matchesEncodedText(msg.Query) || m.matchesEncodedText(msg.LegacyQuery) {
				return true
			}
			for j := range msg.Parameters {
				if m.matchesEncodedText(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case mysql.QueryPacket:
			if m.matchesEncodedText(msg.Query) || m.matchesEncodedText(msg.LegacyQuery) {
				return true
			}
			for j := range msg.Parameters {
				if m.matchesEncodedText(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case *mysql.StmtPreparePacket:
			if m.matchesEncodedText(msg.Query) {
				return true
			}
		case mysql.StmtPreparePacket:
			if m.matchesEncodedText(msg.Query) {
				return true
			}
		case *mysql.StmtExecutePacket:
			for j := range msg.Parameters {
				if m.matchesEncodedText(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case mysql.StmtExecutePacket:
			for j := range msg.Parameters {
				if m.matchesEncodedText(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case *mysql.StmtSendLongDataPacket:
			if len(msg.Data) > 0 && m.matchesBytes(msg.Data) {
				return true
			}
		case mysql.StmtSendLongDataPacket:
			if len(msg.Data) > 0 && m.matchesBytes(msg.Data) {
				return true
			}
		case *mysql.LocalInFileRequestPacket:
			if m.matchesEncodedText(msg.Filename) {
				return true
			}
		case mysql.LocalInFileRequestPacket:
			if m.matchesEncodedText(msg.Filename) {
				return true
			}
		case *mysql.InitDBPacket:
			if m.matchesEncodedText(msg.Schema) {
				return true
			}
		case mysql.InitDBPacket:
			if m.matchesEncodedText(msg.Schema) {
				return true
			}
		case *mysql.StmtFetchPacket, mysql.StmtFetchPacket,
			*mysql.StmtClosePacket, mysql.StmtClosePacket,
			*mysql.StmtResetPacket, mysql.StmtResetPacket,
			*mysql.QuitPacket, mysql.QuitPacket,
			*mysql.StatisticsPacket, mysql.StatisticsPacket,
			*mysql.DebugPacket, mysql.DebugPacket,
			*mysql.PingPacket, mysql.PingPacket,
			*mysql.ResetConnectionPacket, mysql.ResetConnectionPacket,
			*mysql.SetOptionPacket, mysql.SetOptionPacket,
			*mysql.SSLRequestPacket, mysql.SSLRequestPacket:
			// Control packets carry no user payload values.
		case *mysql.HandshakeResponse41Packet, mysql.HandshakeResponse41Packet,
			*mysql.AuthSwitchResponsePacket, mysql.AuthSwitchResponsePacket,
			*mysql.AuthMoreDataPacket, mysql.AuthMoreDataPacket,
			*mysql.AuthNextFactorPacket, mysql.AuthNextFactorPacket,
			*mysql.ChangeUserPacket, mysql.ChangeUserPacket:
			if m.matchesReflect(msg, 0) {
				return true
			}
		default:
			// Unknown request message type: fail closed so masks are not missed.
			return true
		}
	}
	return false
}

func postgresV3ReqMatchesNoise(spec *models.PostgresV3Spec, m requestNoiseMatcher) bool {
	if spec.Query != nil {
		q := spec.Query
		if m.matchesEncodedText(q.SQLNormalized) {
			return true
		}
		for _, rel := range q.Relations {
			if m.matchesEncodedText(rel) {
				return true
			}
		}
		for i := range q.BindValues {
			if m.matchesAny(q.BindValues[i].Value) {
				return true
			}
		}
		for i := range q.Literals {
			if m.matchesAny(q.Literals[i].Value) {
				return true
			}
		}
	}
	if spec.Session != nil {
		if m.matchesMapValues(spec.Session.ParameterStatus) {
			return true
		}
	}
	// Catalog, Data, and Generator carry server-side snapshots rather than
	// client request values; Query.Response is intentionally excluded.
	return false
}

func mongoReqsMatchNoise(reqs []models.MongoRequest, m requestNoiseMatcher) bool {
	for i := range reqs {
		switch msg := reqs[i].Message.(type) {
		case nil:
		case *models.MongoOpMessage:
			for _, sec := range msg.Sections {
				if m.matchesEncodedText(sec) {
					return true
				}
			}
		case *models.MongoOpQuery:
			if m.matchesEncodedText(msg.FullCollectionName) || m.matchesEncodedText(msg.Query) || m.matchesEncodedText(msg.ReturnFieldsSelector) {
				return true
			}
		case *models.MongoOpUpdate:
			if m.matchesEncodedText(msg.FullCollectionName) || m.matchesEncodedText(msg.Selector) || m.matchesEncodedText(msg.Update) {
				return true
			}
		case *models.MongoOpInsert:
			if m.matchesEncodedText(msg.FullCollectionName) {
				return true
			}
			for _, doc := range msg.Documents {
				if m.matchesEncodedText(doc) {
					return true
				}
			}
		case *models.MongoOpDelete:
			if m.matchesEncodedText(msg.FullCollectionName) || m.matchesEncodedText(msg.Selector) {
				return true
			}
		case *models.MongoOpGetMore:
			if m.matchesEncodedText(msg.FullCollectionName) {
				return true
			}
		case *models.MongoOpKillCursors:
			// Cursor IDs only.
		default:
			// Compressed or unknown Mongo request op: fail closed.
			return true
		}
	}
	return false
}

func genericPayloadsMatchNoise(payloads []models.Payload, m requestNoiseMatcher) bool {
	for i := range payloads {
		for j := range payloads[i].Message {
			msg := &payloads[i].Message[j]
			if msg.Data == "" {
				continue
			}
			if m.matchesEncodedText(msg.Data) {
				return true
			}
			if strings.Contains(msg.Data, `"rawBodyB64"`) && jsonBase64FieldMatches(msg.Data, `"rawBodyB64"`, m) {
				return true
			}
			if strings.Contains(msg.Data, `"payloadData"`) && jsonBase64FieldMatches(msg.Data, `"payloadData"`, m) {
				return true
			}
			if strings.Contains(msg.Data, `"metadataData"`) && jsonBase64FieldMatches(msg.Data, `"metadataData"`, m) {
				return true
			}
			if msg.Type != "String" && msg.Type != "string" && msg.Type != "json" && msg.Type != "JSON" {
				if raw, ok := decodeBase64Payload(msg.Data); ok && m.matchesBytes(raw) {
					return true
				}
			}
		}
	}
	return false
}

func decodeBase64Payload(s string) ([]byte, bool) {
	if raw, err := base64.StdEncoding.DecodeString(s); err == nil {
		return raw, true
	}
	if raw, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		return raw, true
	}
	if raw, err := base64.URLEncoding.DecodeString(s); err == nil {
		return raw, true
	}
	if raw, err := base64.RawURLEncoding.DecodeString(s); err == nil {
		return raw, true
	}
	return nil, false
}

func jsonBase64FieldMatches(doc, key string, m requestNoiseMatcher) bool {
	for off := 0; off < len(doc); {
		idx := strings.Index(doc[off:], key)
		if idx < 0 {
			return false
		}
		pos := off + idx + len(key)
		rest := doc[pos:]
		colon := strings.IndexByte(rest, ':')
		if colon < 0 {
			return false
		}
		afterColon := rest[colon+1:]
		openQuote := strings.IndexByte(afterColon, '"')
		if openQuote < 0 || strings.TrimSpace(afterColon[:openQuote]) != "" {
			off = pos
			continue
		}
		valStart := openQuote + 1
		end := strings.IndexByte(afterColon[valStart:], '"')
		if end < 0 {
			return false
		}
		b64 := afterColon[valStart : valStart+end]
		if raw, ok := decodeBase64Payload(b64); ok && m.matchesBytes(raw) {
			return true
		}
		off = pos + colon + 1 + valStart + end + 1
	}
	return false
}
