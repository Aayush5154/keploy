package integrations

import (
	"strings"
	"unicode/utf8"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
)

// ResponseEchoDiff represents one recorded-vs-live differing request value for
// checking whether a recorded response repeats/echoes another request's ID.
type ResponseEchoDiff struct {
	Field          string
	Rec            string
	Live           string
	LiveCandidates []string
}

// IsResponseEchoCounterField reports whether fieldPath names a monotonic
// sequence, counter, retry, or pagination field whose appearance in a response
// should not trigger entity-echo refusal.
func IsResponseEchoCounterField(fieldPath string) bool {
	leaf := strings.ToLower(strings.TrimSpace(fieldPath))
	if dot := strings.LastIndexByte(leaf, '.'); dot >= 0 {
		leaf = leaf[dot+1:]
	}
	if br := strings.IndexByte(leaf, '['); br >= 0 {
		leaf = leaf[:br]
	}
	switch leaf {
	case "count", "cnt", "seq", "sequence", "attempt", "attempts",
		"retry", "retries", "jobs", "total", "size", "length", "len",
		"offset", "cursor", "step", "tick":
		return true
	}
	return false
}

// IsResponseEchoNonEntityEphemeralField reports whether fieldPath names a
// non-entity transport/ephemeral field (header or request/trace/CSRF/token
// field) whose appearance in a response should not trigger entity-echo refusal.
func IsResponseEchoNonEntityEphemeralField(fieldPath string) bool {
	p := strings.ToLower(strings.TrimSpace(fieldPath))
	if p == "" {
		return false
	}
	if strings.HasPrefix(p, "header.") {
		return true
	}
	leaf := p
	if dot := strings.LastIndexByte(leaf, '.'); dot >= 0 {
		leaf = leaf[dot+1:]
	}
	if br := strings.IndexByte(leaf, '['); br >= 0 {
		leaf = leaf[:br]
	}
	switch leaf {
	case "nonce", "request_id", "requestid", "req_id", "reqid",
		"trace_id", "traceid", "correlation_id", "correlationid",
		"csrf", "csrf_token", "client_secret", "clientsecret",
		"refresh_token", "access_token":
		return true
	}
	return false
}

func trimEchoQuote(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return strings.TrimSpace(s[1 : len(s)-1])
	}
	return s
}

// ResponseEchoesNonClockRecordedDiff reports whether responseBody contains any
// differing non-clock recorded request value from diffs (for example
// "wrote-<rec-uuid>" or "own-<rec-uuid>").
//
// Counter fields, non-entity ephemeral fields, and clock-shifted date/timestamp
// pairs (dynamicval.SameClockDistance) are skipped so a mixed date+UUID call
// whose response echoes only the date stays served while one echoing the
// differing UUID or entity ID is refused.
func ResponseEchoesNonClockRecordedDiff(responseBody string, diffs []ResponseEchoDiff, opts dynamicval.Options) bool {
	if responseBody == "" || len(diffs) == 0 {
		return false
	}
	for _, d := range diffs {
		if IsResponseEchoCounterField(d.Field) || IsResponseEchoNonEntityEphemeralField(d.Field) {
			continue
		}
		fieldOpts := opts
		fieldOpts.FieldName = d.Field
		if d.Field == "path" {
			rSegs := strings.Split(strings.Trim(trimEchoQuote(d.Rec), "/"), "/")
			lSegs := strings.Split(strings.Trim(trimEchoQuote(d.Live), "/"), "/")
			for i := 0; i < len(rSegs); i++ {
				seg := strings.TrimSpace(rSegs[i])
				if len(seg) < 2 {
					continue
				}
				liveSeg := ""
				if i < len(lSegs) {
					liveSeg = strings.TrimSpace(lSegs[i])
					if seg == liveSeg {
						continue
					}
					if liveSeg != "" && dynamicval.SameClockDistance(seg, liveSeg, fieldOpts) {
						continue
					}
				}
				if strings.Contains(responseBody, seg) {
					return true
				}
			}
			continue
		}
		rec := trimEchoQuote(d.Rec)
		live := trimEchoQuote(d.Live)
		if len(rec) < 2 || rec == live {
			continue
		}
		if live != "" && dynamicval.SameClockDistance(rec, live, fieldOpts) {
			continue
		}
		if live == "" && len(d.LiveCandidates) > 0 {
			clockMatched := false
			for _, lc := range d.LiveCandidates {
				lc = trimEchoQuote(lc)
				if lc != "" && dynamicval.SameClockDistance(rec, lc, fieldOpts) {
					clockMatched = true
					break
				}
			}
			if clockMatched {
				continue
			}
		}
		if strings.Contains(responseBody, rec) {
			return true
		}
	}
	return false
}

func isRawEchoTokenDelim(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n', '"', '\'', ',', '{', '}', '[', ']', ';', '=', '(', ')', '&', '?':
		return true
	}
	return false
}

func splitRawEchoTokens(raw []byte, maxToks int) []string {
	if len(raw) == 0 || !utf8.Valid(raw) {
		return nil
	}
	var out []string
	i := 0
	for i < len(raw) {
		for i < len(raw) && isRawEchoTokenDelim(raw[i]) {
			i++
		}
		if i >= len(raw) {
			break
		}
		start := i
		for i < len(raw) && !isRawEchoTokenDelim(raw[i]) {
			i++
		}
		tok := string(raw[start:i])
		if len(tok) >= 2 {
			out = append(out, tok)
			if len(out) >= maxToks {
				break
			}
		}
	}
	return out
}

func looksLikeUniqueEchoIDToken(s string) bool {
	if len(s) < 8 {
		return false
	}
	hasDigit := false
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			hasDigit = true
			break
		}
	}
	return hasDigit
}

// ExtractRawTextResponseEchoDiffs extracts differing token pairs from two raw
// UTF-8 request payloads for ResponseEchoesNonClockRecordedDiff.
func ExtractRawTextResponseEchoDiffs(recRaw, liveRaw []byte) []ResponseEchoDiff {
	const maxBytes = 64 * 1024
	const maxToks = 256
	if len(recRaw) == 0 || len(liveRaw) == 0 || len(recRaw) > maxBytes || len(liveRaw) > maxBytes {
		return nil
	}
	recToks := splitRawEchoTokens(recRaw, maxToks)
	liveToks := splitRawEchoTokens(liveRaw, maxToks)
	if len(recToks) == 0 || len(liveToks) == 0 {
		return nil
	}
	liveSet := make(map[string]struct{}, len(liveToks))
	for _, t := range liveToks {
		liveSet[t] = struct{}{}
	}
	recSet := make(map[string]struct{}, len(recToks))
	for _, t := range recToks {
		recSet[t] = struct{}{}
	}
	var recOnly, liveOnly []string
	for _, t := range recToks {
		if _, ok := liveSet[t]; !ok {
			recOnly = append(recOnly, t)
		}
	}
	if len(recOnly) == 0 {
		return nil
	}
	for _, t := range liveToks {
		if _, ok := recSet[t]; !ok {
			liveOnly = append(liveOnly, t)
		}
	}
	if len(recToks) == len(liveToks) {
		var diffs []ResponseEchoDiff
		aligned := true
		for i := range recToks {
			if recToks[i] == liveToks[i] {
				continue
			}
			_, recInLive := liveSet[recToks[i]]
			_, liveInRec := recSet[liveToks[i]]
			if recInLive || liveInRec {
				aligned = false
				break
			}
			diffs = append(diffs, ResponseEchoDiff{Rec: recToks[i], Live: liveToks[i]})
		}
		if aligned {
			return diffs
		}
	}
	if len(recOnly) == 1 && len(liveOnly) == 1 {
		return []ResponseEchoDiff{{Rec: recOnly[0], Live: liveOnly[0]}}
	}
	var diffs []ResponseEchoDiff
	for _, t := range recOnly {
		if looksLikeUniqueEchoIDToken(t) {
			diffs = append(diffs, ResponseEchoDiff{Rec: t, LiveCandidates: liveOnly})
		}
	}
	return diffs
}
