package models

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func makeValidRawURLToken(rng *rand.Rand, typeTag, keyID string, payloadLen int) string {
	if payloadLen < minEncEnvelopeBytes {
		payloadLen = minEncEnvelopeBytes
	}
	raw := make([]byte, payloadLen)
	for i := range raw {
		raw[i] = byte(rng.Intn(256))
	}
	b64 := base64.RawURLEncoding.EncodeToString(raw)
	if typeTag == "" {
		return "ENC:" + keyID + ":" + b64
	}
	return "ENC:" + typeTag + ":" + keyID + ":" + b64
}

func makeValidStdLegacyToken(rng *rand.Rand, keyID string, payloadLen int) string {
	if payloadLen < minEncEnvelopeBytes {
		payloadLen = minEncEnvelopeBytes
	}
	raw := make([]byte, payloadLen)
	for i := range raw {
		raw[i] = byte(rng.Intn(256))
	}
	// Guarantee at least one '+' or '/' in StdEncoding so legacy alphabet is exercised.
	raw[0] = 0xfb
	raw[1] = 0xff
	raw[2] = 0xfe
	b64 := base64.StdEncoding.EncodeToString(raw)
	return "ENC:" + keyID + ":" + b64
}

func isValidRefEncToken(s string) bool {
	if !strings.HasPrefix(s, "ENC:") {
		return false
	}
	rest := s[4:]
	parts := strings.SplitN(rest, ":", 3)
	var b64 string
	switch {
	case len(parts) == 3 && isEncTypeTagBytes([]byte(parts[0])):
		b64 = parts[2]
	case len(parts) >= 2:
		b64 = parts[1]
	default:
		return false
	}
	if dec, err := base64.RawURLEncoding.DecodeString(b64); err == nil && len(dec) >= minEncEnvelopeBytes {
		return true
	}
	if dec, err := base64.StdEncoding.DecodeString(b64); err == nil && len(dec) >= minEncEnvelopeBytes {
		return true
	}
	return false
}

// collectReferenceTokens mirrors enterprise/pkg/secret/replay_batch.go
// collectMockTokens for HTTP (URL path segments, URL query, headers, JSON/XML/
// SQL/form/plain bodies) and gRPC text payloads so randomized parity tests
// verify extractRawPrefetchCarrier misses zero tokens across all encodings.
func collectReferenceTokens(m *Mock) map[string]struct{} {
	got := make(map[string]struct{})
	addExact := func(v string) {
		if isValidRefEncToken(v) {
			got[v] = struct{}{}
		}
	}
	addText := func(s string) {
		b := []byte(s)
		for i := 0; i < len(b); {
			idx := strings.Index(s[i:], "ENC:")
			if idx < 0 {
				break
			}
			start := i + idx
			if end, ok := matchRawEncTokenEnd(b, start); ok {
				addExact(s[start:end])
				i = end
			} else {
				i = start + 4
			}
		}
	}
	var walkJSON func(v interface{})
	walkJSON = func(v interface{}) {
		switch x := v.(type) {
		case string:
			addExact(x)
		case map[string]interface{}:
			for _, elem := range x {
				walkJSON(elem)
			}
		case []interface{}:
			for _, elem := range x {
				walkJSON(elem)
			}
		}
	}
	addBody := func(body string) {
		if body == "" {
			return
		}
		if isValidRefEncToken(body) && !strings.ContainsAny(body, "\r\n") {
			addExact(body)
			return
		}
		if strings.Contains(body, "ENC:") {
			var parsed interface{}
			if err := json.Unmarshal([]byte(body), &parsed); err == nil {
				walkJSON(parsed)
				return
			}
			addText(body)
			return
		}
		if strings.Contains(body, "ENC%3A") && strings.Contains(body, "=") {
			for _, pair := range strings.Split(body, "&") {
				eq := strings.IndexByte(pair, '=')
				if eq < 0 {
					continue
				}
				if dec, err := url.QueryUnescape(pair[eq+1:]); err == nil {
					addExact(dec)
				}
			}
		}
	}
	if m.Spec.HTTPReq != nil {
		for _, v := range m.Spec.HTTPReq.Header {
			addExact(v)
		}
		if u, err := ParseRequestURL(m.Spec.HTTPReq.URL); err == nil {
			for _, seg := range strings.Split(u.Path, "/") {
				addExact(seg)
			}
			for _, vals := range u.Query() {
				for _, v := range vals {
					addExact(v)
				}
			}
		}
		addBody(m.Spec.HTTPReq.Body)
	}
	if m.Spec.HTTPResp != nil {
		for _, v := range m.Spec.HTTPResp.Header {
			addExact(v)
		}
		addBody(m.Spec.HTTPResp.Body)
	}
	if m.Spec.GRPCReq != nil {
		for _, v := range m.Spec.GRPCReq.Headers.OrdinaryHeaders {
			addExact(v)
		}
		addText(m.Spec.GRPCReq.Body.DecodedData)
	}
	return got
}

func carrierTokenSet(carrier *Mock) map[string]struct{} {
	got := make(map[string]struct{})
	if carrier != nil && carrier.Spec.HTTPReq != nil {
		for _, v := range carrier.Spec.HTTPReq.Header {
			got[v] = struct{}{}
		}
	}
	return got
}

// TestExtractRawPrefetchCarrier_MidPathURLSegment pins B1: a sealed secret in
// the middle of a URL path (/v1/sessions/ENC:.../orders or .../api where the
// trailing segment has 4-byte-aligned base64 length) must be extracted cleanly
// without swallowing "/orders" or "/api".
func TestExtractRawPrefetchCarrier_MidPathURLSegment(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	// Construct an alphanumeric-only 40-char RawURLEncoding payload (30 raw bytes
	// of 0x00 -> "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA") followed by "/api"
	// (4 chars, so concatenated length 44 is valid StdEncoding!) AND "/orders".
	alnum30 := strings.Repeat("A", 40)
	tokAlnum := "ENC:string:k_prod:" + alnum30
	tokRandom := makeValidRawURLToken(rng, "string", "k_prod", 48)
	tokQuery := makeValidRawURLToken(rng, "string", "k_query", 36)

	for _, tc := range []struct {
		name    string
		rawURL  string
		wantTok []string
	}{
		{
			name:    "mid_path_orders",
			rawURL:  "http://svc.internal/v1/sessions/" + tokRandom + "/orders",
			wantTok: []string{tokRandom},
		},
		{
			name:    "mid_path_alnum_4byte_aligned_api",
			rawURL:  "http://svc.internal/v1/sessions/" + tokAlnum + "/api",
			wantTok: []string{tokAlnum},
		},
		{
			name:    "mid_path_plus_pct_query",
			rawURL:  "http://svc.internal/v1/sessions/" + tokRandom + "/orders?token=" + url.QueryEscape(tokQuery) + "&limit=10",
			wantTok: []string{tokRandom, tokQuery},
		},
		{
			name:    "pct_encoded_mid_path",
			rawURL:  "http://svc.internal/v1/sessions/" + url.QueryEscape(tokRandom) + "/orders",
			wantTok: []string{tokRandom},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &Mock{
				Name: tc.name,
				Kind: HTTP,
				Spec: MockSpec{
					HTTPReq: &HTTPReq{Method: "GET", URL: tc.rawURL},
				},
			}
			raw, err := yaml.Marshal(m)
			if err != nil {
				t.Fatalf("yaml.Marshal: %v", err)
			}
			got := carrierTokenSet(extractRawPrefetchCarrier(m, raw))
			if len(got) != len(tc.wantTok) {
				t.Fatalf("extracted %d tokens %v, want %d %v", len(got), got, len(tc.wantTok), tc.wantTok)
			}
			for _, w := range tc.wantTok {
				if _, ok := got[w]; !ok {
					t.Fatalf("missing expected token %q; got=%v", w, got)
				}
			}
		})
	}
}

// TestExtractRawPrefetchCarrier_RandomParityWithCollectMockTokens generates
// 200 seeded random mocks mixing URL path segments, URL queries, form bodies,
// JSON bodies (including ENC:-shaped JSON keys), XML bodies, SQL text, HTTP
// headers, gRPC text, legacy StdEncoding tokens, and invalid stray ENC: text,
// marshals each to YAML, and asserts extractRawPrefetchCarrier matches the
// reference collectMockTokens set on every mock.
func TestExtractRawPrefetchCarrier_RandomParityWithCollectMockTokens(t *testing.T) {
	rng := rand.New(rand.NewSource(20261230))
	typeTags := []string{"string", "number", "boolean", "null", ""}
	suffixSegs := []string{"orders", "api", "v2/items", "profile.json", "check?a=1"}

	for i := 0; i < 200; i++ {
		keyID := fmt.Sprintf("key_%d", rng.Intn(5))
		tag := typeTags[rng.Intn(len(typeTags))]
		newTok := func() string {
			if rng.Intn(6) == 0 {
				return makeValidStdLegacyToken(rng, keyID, 28+rng.Intn(40))
			}
			return makeValidRawURLToken(rng, tag, keyID, 28+rng.Intn(40))
		}

		var rawURL string
		switch rng.Intn(5) {
		case 0:
			segTok := makeValidRawURLToken(rng, tag, keyID, 28+rng.Intn(32))
			rawURL = fmt.Sprintf("http://svc.local/v1/sessions/%s/%s", segTok, suffixSegs[rng.Intn(len(suffixSegs))])
		case 1:
			qTok := newTok()
			rawURL = fmt.Sprintf("http://svc.local/v1/items?auth=%s&page=%d", url.QueryEscape(qTok), i)
		case 2:
			segTok := makeValidRawURLToken(rng, tag, keyID, 28+rng.Intn(24))
			qTok := makeValidRawURLToken(rng, tag, keyID, 28+rng.Intn(24))
			rawURL = fmt.Sprintf("http://svc.local/u/%s/orders?sig=%s&mode=fast", segTok, url.QueryEscape(qTok))
		case 3:
			rawURL = fmt.Sprintf("http://svc.local/v1/plain/%d?note=ENC:not_a_token", i)
		default:
			rawURL = fmt.Sprintf("http://svc.local/v1/items/%d", i)
		}

		hdr := map[string]string{"X-Req-ID": fmt.Sprintf("req-%d", i)}
		if rng.Intn(2) == 0 {
			hdr["X-Secret"] = newTok()
		}

		var body string
		switch rng.Intn(6) {
		case 0: // JSON with encrypted values + an ENC:-shaped JSON key that must be skipped
			encKey := makeValidRawURLToken(rng, "string", "k_key", 32)
			obj := map[string]interface{}{
				"secret": newTok(),
				"nested": []interface{}{newTok(), "ENC:short:bad"},
				encKey:   "value-under-enc-key",
			}
			b, _ := json.Marshal(obj)
			body = string(b)
		case 1: // URL-encoded form body
			body = fmt.Sprintf("grant_type=client_credentials&client_secret=%s&scope=read", url.QueryEscape(newTok()))
		case 2: // XML body
			body = fmt.Sprintf("<envelope><token>%s</token><note>ENC:bogus</note><sig>%s</sig></envelope>", newTok(), newTok())
		case 3: // SQL text body
			body = fmt.Sprintf("INSERT INTO audit(id, secret, note) VALUES (%d, '%s', 'ENC:foo:bar')", i, newTok())
		case 4: // Whole-body single token
			body = newTok()
		default: // Plain text without secrets
			body = fmt.Sprintf("plain payload %d ENC:invalid:short", i)
		}

		m := &Mock{
			Name: fmt.Sprintf("rand-parity-%03d", i),
			Kind: HTTP,
			Spec: MockSpec{
				HTTPReq: &HTTPReq{
					Method: "POST",
					URL:    rawURL,
					Header: hdr,
					Body:   body,
				},
				HTTPResp: &HTTPResp{
					StatusCode: 200,
					Header:     map[string]string{"X-Resp-Tok": newTok()},
					Body:       fmt.Sprintf(`{"ok":true,"echo":"%s"}`, newTok()),
				},
			},
		}
		if rng.Intn(4) == 0 {
			m.Spec.GRPCReq = &GrpcReq{
				Headers: GrpcHeaders{OrdinaryHeaders: map[string]string{"authorization": newTok()}},
				Body:    GrpcLengthPrefixedMessage{DecodedData: "secret=" + newTok() + ";ok=1"},
			}
		}

		rawYAML, err := yaml.Marshal(m)
		if err != nil {
			t.Fatalf("seed %d yaml.Marshal: %v", i, err)
		}
		want := collectReferenceTokens(m)
		got := carrierTokenSet(extractRawPrefetchCarrier(m, rawYAML))

		for tok := range want {
			if _, ok := got[tok]; !ok {
				t.Fatalf("mock %d (%s): raw scan MISSED token %q\nurl=%s\nbody=%s\ngot=%v", i, m.Name, tok, rawURL, body, got)
			}
		}
		for tok := range got {
			if _, ok := want[tok]; !ok {
				t.Fatalf("mock %d (%s): raw scan emitted unexpected token %q\nurl=%s\nbody=%s\nwant=%v", i, m.Name, tok, rawURL, body, want)
			}
		}
	}
}
