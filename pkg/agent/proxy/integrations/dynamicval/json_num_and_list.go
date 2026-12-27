package dynamicval

import (
	"encoding/json"
	"math/big"
	"sort"
	"strconv"
	"strings"
)

// isValidJSONNumber reports whether s matches the RFC 8259 JSON number grammar
// with zero heap allocations.
func isValidJSONNumber(s string) bool {
	n := len(s)
	if n == 0 {
		return false
	}
	i := 0
	if s[i] == '-' {
		i++
		if i == n {
			return false
		}
	}
	if s[i] == '0' {
		i++
		if i < n && s[i] >= '0' && s[i] <= '9' {
			return false
		}
	} else if s[i] >= '1' && s[i] <= '9' {
		i++
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < n && s[i] == '.' {
		i++
		if i == n || s[i] < '0' || s[i] > '9' {
			return false
		}
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		if i == n || s[i] < '0' || s[i] > '9' {
			return false
		}
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	return i == n
}

// CanonicalJSONNumber converts any valid RFC 8259 JSON number string into a
// unique canonical decimal representation so mathematically equal JSON numbers
// (such as "1", "1.0", "1.00", "1e0", "10e-1", or "-0" and "0.0") produce the
// exact same string without float64 precision loss or big.Rat exponent DoS.
func CanonicalJSONNumber(s string) (string, bool) {
	if !isValidJSONNumber(s) {
		return "", false
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	}
	intStart := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	intPart := s[intStart:i]

	var fracPart string
	if i < len(s) && s[i] == '.' {
		i++
		fracStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		fracPart = s[fracStart:i]
	}

	var expNeg bool
	var expDigits string
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			expNeg = s[i] == '-'
			i++
		}
		expDigits = strings.TrimLeft(s[i:], "0")
	}

	// Build significand digits without leading or trailing zeros.
	leadZeros := 0
	foundNonZero := false
	var sigBuf []byte
	if fracPart == "" {
		// Fast path: intPart only.
		for k := 0; k < len(intPart); k++ {
			if !foundNonZero && intPart[k] == '0' {
				leadZeros++
				continue
			}
			foundNonZero = true
		}
		if !foundNonZero {
			return "0", true
		}
		sigStr := strings.TrimRight(intPart[leadZeros:], "0")
		sigBuf = []byte(sigStr)
	} else {
		allLen := len(intPart) + len(fracPart)
		sigBuf = make([]byte, 0, allLen)
		for k := 0; k < len(intPart); k++ {
			c := intPart[k]
			if !foundNonZero && c == '0' {
				leadZeros++
				continue
			}
			foundNonZero = true
			sigBuf = append(sigBuf, c)
		}
		for k := 0; k < len(fracPart); k++ {
			c := fracPart[k]
			if !foundNonZero && c == '0' {
				leadZeros++
				continue
			}
			foundNonZero = true
			sigBuf = append(sigBuf, c)
		}
		if !foundNonZero {
			return "0", true
		}
		end := len(sigBuf)
		for end > 0 && sigBuf[end-1] == '0' {
			end--
		}
		sigBuf = sigBuf[:end]
	}

	// Exact scientific exponent (decimal point placed right after sigBuf[0]):
	// sciExp = (len(intPart) - leadZeros - 1) + expVal.
	baseShift := int64(len(intPart) - leadZeros - 1)
	var sciExp int64
	var bigExp *big.Int
	if expDigits == "" {
		sciExp = baseShift
	} else if len(expDigits) <= 15 {
		v, err := strconv.ParseInt(expDigits, 10, 64)
		if err != nil {
			return "", false
		}
		if expNeg {
			v = -v
		}
		sciExp = baseShift + v
	} else {
		e, ok := new(big.Int).SetString(expDigits, 10)
		if !ok {
			return "", false
		}
		if expNeg {
			e.Neg(e)
		}
		e.Add(e, big.NewInt(baseShift))
		if e.IsInt64() {
			sciExp = e.Int64()
		} else {
			bigExp = e
		}
	}

	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	if bigExp == nil && sciExp >= 0 && sciExp < 20 && int64(len(sigBuf)-1) <= sciExp {
		b.Write(sigBuf)
		for k := int64(len(sigBuf) - 1); k < sciExp; k++ {
			b.WriteByte('0')
		}
		return b.String(), true
	}
	if bigExp == nil && sciExp >= -4 && sciExp < 20 {
		if sciExp >= 0 {
			split := int(sciExp) + 1
			b.Write(sigBuf[:split])
			b.WriteByte('.')
			b.Write(sigBuf[split:])
		} else {
			b.WriteString("0.")
			for k := int64(0); k < -sciExp-1; k++ {
				b.WriteByte('0')
			}
			b.Write(sigBuf)
		}
		return b.String(), true
	}
	b.WriteByte(sigBuf[0])
	if len(sigBuf) > 1 {
		b.WriteByte('.')
		b.Write(sigBuf[1:])
	}
	b.WriteByte('e')
	if bigExp != nil {
		b.WriteString(bigExp.String())
	} else {
		b.WriteString(strconv.FormatInt(sciExp, 10))
	}
	return b.String(), true
}

// JSONNumbersEqual reports whether two RFC 8259 JSON number strings represent
// the exact same mathematical value (e.g. "1" and "1.0", "-0" and "0.0",
// "10e-1" and "1").
func JSONNumbersEqual(a, b string) bool {
	if a == b {
		return isValidJSONNumber(a)
	}
	ca, okA := CanonicalJSONNumber(a)
	if !okA {
		return false
	}
	cb, okB := CanonicalJSONNumber(b)
	return okB && ca == cb
}

// JSONNumberValuesEqual reports whether two json.Number values represent the
// exact same mathematical JSON number.
func JSONNumberValuesEqual(a, b json.Number) bool {
	return JSONNumbersEqual(a.String(), b.String())
}

func anchorScalarKeyAndText(v any) (key string, rawText string, ok bool) {
	switch tv := v.(type) {
	case nil:
		return "0:", "", true
	case bool:
		if tv {
			return "b:1", "true", true
		}
		return "b:0", "false", true
	case string:
		return "s:" + tv, tv, true
	case json.Number:
		s := tv.String()
		if canon, valid := CanonicalJSONNumber(s); valid {
			return "n:" + canon, s, true
		}
		return "n:" + s, s, true
	case float64:
		s := strconv.FormatFloat(tv, 'g', -1, 64)
		if canon, valid := CanonicalJSONNumber(s); valid {
			return "n:" + canon, s, true
		}
		return "n:" + s, s, true
	case int64:
		s := strconv.FormatInt(tv, 10)
		return "n:" + s, s, true
	case int:
		s := strconv.Itoa(tv)
		return "n:" + s, s, true
	default:
		return "", "", false
	}
}

// AnchorPartitionJSONObjects pairs unordered JSON object array elements in O(n)
// by exact-matching static scalar anchor keys (canonicalizing JSON numbers via
// CanonicalJSONNumber so 1 matches 1.0) whenever len(remR) == len(remL) >= 2.
//
// Only unique 1-to-1 exact-key matches are returned in pairs; any unmatched or
// duplicate-keyed indices are returned in leftR/leftL for standard evaluation
// or bounded bipartite matching. When len(leftR) still exceeds 64, outlierR and
// outlierL (indices into leftR / leftL, or -1 if none) identify the first
// element whose static scalar value appears strictly more often on one side so
// an O(n) witness scan immediately catches a single really-different item even
// in a 1,000-item homogeneous array.
func AnchorPartitionJSONObjects(
	rv, lv []any,
	remR, remL []int,
	skipKey func(key, val string) bool,
) (pairs [][2]int, leftR, leftL []int, outlierR, outlierL int) {
	outlierR, outlierL = -1, -1
	if len(remR) != len(remL) || len(remR) < 2 {
		return nil, remR, remL, -1, -1
	}
	firstMap, ok := rv[remR[0]].(map[string]any)
	if !ok || len(firstMap) == 0 {
		return nil, remR, remL, -1, -1
	}
	for _, ri := range remR {
		if _, ok := rv[ri].(map[string]any); !ok {
			return nil, remR, remL, -1, -1
		}
	}
	for _, li := range remL {
		if _, ok := lv[li].(map[string]any); !ok {
			return nil, remR, remL, -1, -1
		}
	}

	// Deterministic sorted list of candidate scalar keys present on rv[remR[0]].
	candKeys := make([]string, 0, len(firstMap))
	for fk, fv := range firstMap {
		_, rawText, isSc := anchorScalarKeyAndText(fv)
		if !isSc {
			continue
		}
		if skipKey != nil && skipKey(fk, rawText) {
			continue
		}
		candKeys = append(candKeys, fk)
	}
	sort.Strings(candKeys)
	if len(candKeys) == 0 {
		return nil, remR, remL, -1, -1
	}

	curR, curL := remR, remL

	// Pass 1: single static scalar key with the highest count of 1-to-1 unique matches.
	bestKey := ""
	bestUnique := 0
	for _, fk := range candKeys {
		recCnt := make(map[string]int, len(curR))
		liveCnt := make(map[string]int, len(curL))
		allPresent := true
		for _, ri := range curR {
			val, exists := rv[ri].(map[string]any)[fk]
			if !exists {
				allPresent = false
				break
			}
			kStr, rawText, isSc := anchorScalarKeyAndText(val)
			if !isSc || (skipKey != nil && skipKey(fk, rawText)) {
				allPresent = false
				break
			}
			recCnt[kStr]++
		}
		if !allPresent {
			continue
		}
		for _, li := range curL {
			val, exists := lv[li].(map[string]any)[fk]
			if !exists {
				allPresent = false
				break
			}
			kStr, rawText, isSc := anchorScalarKeyAndText(val)
			if !isSc || (skipKey != nil && skipKey(fk, rawText)) {
				allPresent = false
				break
			}
			liveCnt[kStr]++
		}
		if !allPresent {
			continue
		}
		uniqueMatches := 0
		for vKey, rc := range recCnt {
			if rc == 1 && liveCnt[vKey] == 1 {
				uniqueMatches++
			}
		}
		if uniqueMatches > bestUnique {
			bestUnique = uniqueMatches
			bestKey = fk
			if bestUnique == len(curR) {
				break
			}
		}
	}

	if bestKey != "" && bestUnique > 0 {
		recIdx := make(map[string]int, len(curR))
		recCnt := make(map[string]int, len(curR))
		liveIdx := make(map[string]int, len(curL))
		liveCnt := make(map[string]int, len(curL))
		for pos, ri := range curR {
			kStr, _, _ := anchorScalarKeyAndText(rv[ri].(map[string]any)[bestKey])
			recCnt[kStr]++
			recIdx[kStr] = pos
		}
		for pos, li := range curL {
			kStr, _, _ := anchorScalarKeyAndText(lv[li].(map[string]any)[bestKey])
			liveCnt[kStr]++
			liveIdx[kStr] = pos
		}
		usedR := make([]bool, len(curR))
		usedL := make([]bool, len(curL))
		pairs = make([][2]int, 0, bestUnique)
		for pos, ri := range curR {
			kStr, _, _ := anchorScalarKeyAndText(rv[ri].(map[string]any)[bestKey])
			if recCnt[kStr] == 1 && liveCnt[kStr] == 1 {
				lPos := liveIdx[kStr]
				pairs = append(pairs, [2]int{ri, curL[lPos]})
				usedR[pos] = true
				usedL[lPos] = true
			}
		}
		nextR := make([]int, 0, len(curR)-len(pairs))
		nextL := make([]int, 0, len(curL)-len(pairs))
		for pos, ri := range curR {
			if !usedR[pos] {
				nextR = append(nextR, ri)
			}
		}
		for pos, li := range curL {
			if !usedL[pos] {
				nextL = append(nextL, li)
			}
		}
		curR, curL = nextR, nextL
	}

	// Pass 2: composite static scalar key when >64 items still remain (e.g.,
	// objects uniquely keyed by (group, seq) rather than a single field).
	if len(curR) > 64 && len(candKeys) >= 2 {
		overlapKeys := make([]string, 0, len(candKeys))
		for _, fk := range candKeys {
			recVals := make(map[string]struct{}, len(curR))
			allPresent := true
			for _, ri := range curR {
				val, exists := rv[ri].(map[string]any)[fk]
				if !exists {
					allPresent = false
					break
				}
				kStr, rawText, isSc := anchorScalarKeyAndText(val)
				if !isSc || (skipKey != nil && skipKey(fk, rawText)) {
					allPresent = false
					break
				}
				recVals[kStr] = struct{}{}
			}
			if !allPresent || len(recVals) < 2 {
				continue
			}
			hasOverlap := false
			for _, li := range curL {
				val, exists := lv[li].(map[string]any)[fk]
				if !exists {
					allPresent = false
					break
				}
				kStr, rawText, isSc := anchorScalarKeyAndText(val)
				if !isSc || (skipKey != nil && skipKey(fk, rawText)) {
					allPresent = false
					break
				}
				if _, ok := recVals[kStr]; ok {
					hasOverlap = true
				}
			}
			if allPresent && hasOverlap {
				overlapKeys = append(overlapKeys, fk)
			}
		}
		if len(overlapKeys) >= 2 {
			buildComp := func(m map[string]any) string {
				var sb strings.Builder
				for i, fk := range overlapKeys {
					if i > 0 {
						sb.WriteByte(0)
					}
					kStr, _, _ := anchorScalarKeyAndText(m[fk])
					sb.WriteString(kStr)
				}
				return sb.String()
			}
			recCnt := make(map[string]int, len(curR))
			liveCnt := make(map[string]int, len(curL))
			livePos := make(map[string]int, len(curL))
			rComp := make([]string, len(curR))
			for pos, ri := range curR {
				ck := buildComp(rv[ri].(map[string]any))
				rComp[pos] = ck
				recCnt[ck]++
			}
			for pos, li := range curL {
				ck := buildComp(lv[li].(map[string]any))
				liveCnt[ck]++
				livePos[ck] = pos
			}
			usedR := make([]bool, len(curR))
			usedL := make([]bool, len(curL))
			compMatched := 0
			for pos, ri := range curR {
				ck := rComp[pos]
				if recCnt[ck] == 1 && liveCnt[ck] == 1 {
					lp := livePos[ck]
					pairs = append(pairs, [2]int{ri, curL[lp]})
					usedR[pos] = true
					usedL[lp] = true
					compMatched++
				}
			}
			if compMatched > 0 {
				nextR := make([]int, 0, len(curR)-compMatched)
				nextL := make([]int, 0, len(curL)-compMatched)
				for pos, ri := range curR {
					if !usedR[pos] {
						nextR = append(nextR, ri)
					}
				}
				for pos, li := range curL {
					if !usedL[pos] {
						nextL = append(nextL, li)
					}
				}
				curR, curL = nextR, nextL
			}
		}
	}

	// Pass 3: when >64 items still remain (unbucketable/homogeneous items),
	// locate the first static-scalar outlier on either side so the caller's
	// O(n) witness check catches a single really-different element at any index.
	if len(curR) > 64 {
		for _, fk := range candKeys {
			recCnt := make(map[string]int, len(curR))
			liveCnt := make(map[string]int, len(curL))
			rVals := make([]string, len(curR))
			lVals := make([]string, len(curL))
			allPresent := true
			for pos, ri := range curR {
				val, exists := rv[ri].(map[string]any)[fk]
				if !exists {
					allPresent = false
					break
				}
				kStr, rawText, isSc := anchorScalarKeyAndText(val)
				if !isSc || (skipKey != nil && skipKey(fk, rawText)) {
					allPresent = false
					break
				}
				rVals[pos] = kStr
				recCnt[kStr]++
			}
			if !allPresent {
				continue
			}
			for pos, li := range curL {
				val, exists := lv[li].(map[string]any)[fk]
				if !exists {
					allPresent = false
					break
				}
				kStr, rawText, isSc := anchorScalarKeyAndText(val)
				if !isSc || (skipKey != nil && skipKey(fk, rawText)) {
					allPresent = false
					break
				}
				lVals[pos] = kStr
				liveCnt[kStr]++
			}
			if !allPresent {
				continue
			}
			// Only inspect keys that actually share at least one value between
			// rec and live (skipping keys whose values all moved, like timestamps
			// or fresh UUIDs).
			hasShared := false
			for k := range recCnt {
				if liveCnt[k] > 0 {
					hasShared = true
					break
				}
			}
			if !hasShared {
				continue
			}
			for pos, k := range rVals {
				if liveCnt[k] == 0 {
					outlierR = pos
					break
				}
			}
			for pos, k := range lVals {
				if recCnt[k] == 0 {
					outlierL = pos
					break
				}
			}
			if outlierR >= 0 || outlierL >= 0 {
				break
			}
		}
	}

	return pairs, curR, curL, outlierR, outlierL
}
