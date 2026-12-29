package mocknoise

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf16"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/util"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
)

const piiUnmaskedMetadataKey = "keployPIIUnmasked"

// HasMaskedRequestValues reports whether m carries evidence that at least one
// value in its REQUEST (not solely in its response/answer) was masked or
// blanked. Replay fast paths, candidate indexes, and quick-refusal guards
// should ask HasMaskedRequestValues instead of HasMaskedValues so recordings
// that only carry a bare keployPII stamp or response-only masks (such as an
// email or name in a SELECT result row) stay on the fast path.
//
// Decision rules:
//   - If HasMaskedValues(m) is false (nil, plain, or bare keployPII stamp),
//     returns false in O(1) without allocating.
//   - A fail-closed "blanked" stamp or a dropped numeric overflow returns true.
//   - If keployPIIFields explicitly names a request field ("request.*" /
//     "req.*"), returns true.
//   - When Mock.Noise is non-empty (modern PII masking and secret redaction
//     write every masked value into Mock.Noise), returns true iff at least one
//     Mock.Noise entry matches m's request fields/bytes across all protocol
//     kinds (HTTP, HTTP/2, gRPC, MySQL, PostgresV3, PostgresV2, MongoDB, DNS,
//     and Generic/Redis/Kafka/Aerospike/Couchbase/Memcached/Pulsar/SQS/
//     SQLServer/ZooKeeper GenericRequests, including Base64 binary frames and
//     Kafka rawBodyB64). Response fields are never scanned.
//   - When Mock.Noise is empty (legacy keployPIIFields-only recording or a
//     keployRedaction stamp without Mock.Noise), returns false only if
//     keployPIIFields is non-empty and every entry carries an explicit
//     response-only prefix ("response.*" / "resp.*"); otherwise returns true
//     conservatively because non-HTTP field lists (e.g. "email: mysql.email")
//     and redaction stamps do not separate request from response without
//     Mock.Noise.
func HasMaskedRequestValues(m *models.Mock) bool {
	if !HasMaskedValues(m) {
		return false
	}
	md := m.Spec.Metadata
	if len(md) > 0 {
		if strings.EqualFold(strings.TrimSpace(md[PIIMetadataKey]), PIIBlankedStamp) {
			return true
		}
		if strings.Contains(md[piiUnmaskedMetadataKey], "number-too-large-dropped") {
			return true
		}
	}

	hasReqField, allRespFields := classifyPIIFieldsDirection(md[PIIFieldsMetadataKey])
	if hasReqField {
		return true
	}

	if !hasNonEmptyNoise(m.Noise) {
		// No Mock.Noise patterns to test against request bytes: only an
		// explicitly response-only keployPIIFields list (with no redaction
		// stamp) can prove the request is unmasked.
		if red := strings.TrimSpace(md[RedactionMetadataKey]); red != "" && !strings.EqualFold(red, "none") {
			return true
		}
		return !allRespFields
	}

	matcher := newRequestNoiseMatcher(m.Noise)
	matched, inspectable := mockRequestMatchesNoise(m, matcher)
	if matched {
		return true
	}
	if !inspectable {
		// Mock carried Mock.Noise but no inspectable request container; trust
		// explicit response-only keployPIIFields if present, else fail closed.
		return !allRespFields
	}
	return false
}

func classifyPIIFieldsDirection(raw string) (hasReq, allResp bool) {
	if strings.TrimSpace(raw) == "" {
		return false, false
	}
	count := 0
	allResp = true
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		count++
		if strings.EqualFold(p, "and more") {
			allResp = false
			continue
		}
		if idx := strings.IndexByte(p, ':'); idx >= 0 {
			p = strings.TrimSpace(p[idx+1:])
		}
		lp := strings.ToLower(p)
		switch {
		case hasAnyPrefix(lp, "request.", "req.", "httpreq.", "http_req.", "http2req.", "http2_req.", "grpcreq.", "grpc_req."):
			hasReq = true
			allResp = false
		case hasAnyPrefix(lp, "response.", "resp.", "httpresp.", "http_resp.", "http2resp.", "http2_resp.", "grpcresp.", "grpc_resp."):
			// Explicitly response-side.
		default:
			allResp = false
		}
	}
	if count == 0 {
		return false, false
	}
	return hasReq, allResp
}

func hasAnyPrefix(s string, prefixes ...string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

// requestNoiseMatcher tests whether any Mock.Noise pattern appears inside a
// request's text or wire bytes. Anchored exact-literal patterns (^QuoteMeta$)
// run via direct substring matching without compiling regexes; non-literal
// regex patterns fall back to util.NoiseChecker.IsNoisyWithin.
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
	// Ensure the trailing '$' is not escaped by an odd run of backslashes.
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

func (m requestNoiseMatcher) matchesBytes(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	if m.matches(string(raw)) {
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
	if raw == "" {
		return false
	}
	if m.matches(raw) {
		return true
	}
	if strings.IndexByte(raw, '%') >= 0 {
		if u, err := url.QueryUnescape(raw); err == nil && u != raw && m.matches(u) {
			return true
		}
		if u, err := url.PathUnescape(raw); err == nil && u != raw && m.matches(u) {
			return true
		}
	}
	return false
}

func (m requestNoiseMatcher) matchesMapValues(kv map[string]string) bool {
	for _, v := range kv {
		if m.matches(v) {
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
		return m.matches(x)
	case []byte:
		return len(x) > 0 && m.matches(string(x))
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
		return len(x.Bytes) > 0 && m.matches(string(x.Bytes))
	case *models.PostgresV3CellRaw:
		return x != nil && len(x.Bytes) > 0 && m.matches(string(x.Bytes))
	case []any:
		for _, elem := range x {
			if m.matchesAny(elem) {
				return true
			}
		}
		return false
	case map[string]any:
		for k, elem := range x {
			if m.matches(k) || m.matchesAny(elem) {
				return true
			}
		}
		return false
	case fmt.Stringer:
		return m.matches(x.String())
	default:
		return m.matches(fmt.Sprint(x))
	}
}

func (m requestNoiseMatcher) matchesReflect(v any, depth int) bool {
	if v == nil || depth > 8 {
		return false
	}
	switch x := v.(type) {
	case string:
		return m.matches(x)
	case []byte:
		return len(x) > 0 && m.matches(string(x))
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
		return m.matches(rv.String())
	case reflect.Slice, reflect.Array:
		if rv.Type().Elem().Kind() == reflect.Uint8 && rv.Kind() == reflect.Slice {
			b := rv.Bytes()
			return len(b) > 0 && m.matches(string(b))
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
		if m.matches(s.DNSReq.Name) {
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

func httpReqMatchesNoise(req *models.HTTPReq, m requestNoiseMatcher) bool {
	if m.matchesURL(req.URL) || m.matchesMapValues(req.Header) || m.matches(req.Body) || m.matches(req.Binary) {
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
		if m.matches(string(req.BodyRaw)) {
			return true
		}
		if req.Body == "" && hasContentEncoding(req.Header) {
			return true
		}
	}
	for i := range req.Form {
		if m.matches(req.Form[i].Key) {
			return true
		}
		for _, v := range req.Form[i].Values {
			if m.matches(v) {
				return true
			}
		}
		for _, fc := range req.Form[i].FileContents {
			if len(fc) > 0 && m.matches(string(fc)) {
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
	return m.matchesURL(req.URL) || m.matches(req.Authority) || m.matchesMapValues(req.Headers) || m.matches(req.Body)
}

func grpcReqMatchesNoise(req *models.GrpcReq, m requestNoiseMatcher) bool {
	if m.matchesMapValues(req.Headers.PseudoHeaders) || m.matchesMapValues(req.Headers.OrdinaryHeaders) {
		return true
	}
	if m.matches(req.Body.DecodedData) {
		return true
	}
	for i := range req.AdditionalMessages {
		if m.matches(req.AdditionalMessages[i].DecodedData) {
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
			if m.matches(msg.Query) || m.matches(msg.LegacyQuery) {
				return true
			}
			for j := range msg.Parameters {
				if m.matches(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case mysql.QueryPacket:
			if m.matches(msg.Query) || m.matches(msg.LegacyQuery) {
				return true
			}
			for j := range msg.Parameters {
				if m.matches(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case *mysql.StmtPreparePacket:
			if m.matches(msg.Query) {
				return true
			}
		case mysql.StmtPreparePacket:
			if m.matches(msg.Query) {
				return true
			}
		case *mysql.StmtExecutePacket:
			for j := range msg.Parameters {
				if m.matches(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case mysql.StmtExecutePacket:
			for j := range msg.Parameters {
				if m.matches(msg.Parameters[j].Name) || m.matchesAny(msg.Parameters[j].Value) {
					return true
				}
			}
		case *mysql.StmtSendLongDataPacket:
			if len(msg.Data) > 0 && m.matches(string(msg.Data)) {
				return true
			}
		case mysql.StmtSendLongDataPacket:
			if len(msg.Data) > 0 && m.matches(string(msg.Data)) {
				return true
			}
		case *mysql.LocalInFileRequestPacket:
			if m.matches(msg.Filename) {
				return true
			}
		case *mysql.InitDBPacket:
			if m.matches(msg.Schema) {
				return true
			}
		case *mysql.StmtFetchPacket, *mysql.StmtClosePacket, *mysql.StmtResetPacket,
			*mysql.QuitPacket, *mysql.StatisticsPacket, *mysql.DebugPacket,
			*mysql.PingPacket, *mysql.ResetConnectionPacket, *mysql.SetOptionPacket,
			*mysql.SSLRequestPacket:
			// Control packets carry no user payload values.
		case *mysql.HandshakeResponse41Packet, *mysql.AuthSwitchResponsePacket,
			*mysql.AuthMoreDataPacket, *mysql.AuthNextFactorPacket, *mysql.ChangeUserPacket:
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
		if m.matches(q.SQLNormalized) {
			return true
		}
		for _, rel := range q.Relations {
			if m.matches(rel) {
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
				if m.matches(sec) {
					return true
				}
			}
		case *models.MongoOpQuery:
			if m.matches(msg.FullCollectionName) || m.matches(msg.Query) || m.matches(msg.ReturnFieldsSelector) {
				return true
			}
		case *models.MongoOpUpdate:
			if m.matches(msg.FullCollectionName) || m.matches(msg.Selector) || m.matches(msg.Update) {
				return true
			}
		case *models.MongoOpInsert:
			if m.matches(msg.FullCollectionName) {
				return true
			}
			for _, doc := range msg.Documents {
				if m.matches(doc) {
					return true
				}
			}
		case *models.MongoOpDelete:
			if m.matches(msg.FullCollectionName) || m.matches(msg.Selector) {
				return true
			}
		case *models.MongoOpGetMore:
			if m.matches(msg.FullCollectionName) {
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
			if m.matches(msg.Data) {
				return true
			}
			if msg.Type != "String" && msg.Type != "string" {
				if raw, ok := decodeBase64Payload(msg.Data); ok && m.matchesBytes(raw) {
					return true
				}
			} else if strings.Contains(msg.Data, `"rawBodyB64"`) {
				if b64, ok := extractJSONStringField(msg.Data, `"rawBodyB64"`); ok {
					if raw, ok := decodeBase64Payload(b64); ok && m.matchesBytes(raw) {
						return true
					}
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
	return nil, false
}

func extractJSONStringField(doc, quotedKey string) (string, bool) {
	idx := strings.Index(doc, quotedKey)
	if idx < 0 {
		return "", false
	}
	rest := doc[idx+len(quotedKey):]
	colon := strings.IndexByte(rest, ':')
	if colon < 0 {
		return "", false
	}
	rest = strings.TrimSpace(rest[colon+1:])
	if len(rest) < 2 || rest[0] != '"' {
		return "", false
	}
	end := strings.IndexByte(rest[1:], '"')
	if end < 0 {
		return "", false
	}
	return rest[1 : 1+end], true
}
