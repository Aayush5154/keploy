package generic

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"unicode/utf16"

	"go.keploy.io/server/v3/pkg"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// tryGenericMaskedOwnFallback implements the shared bounded Tier (c) fallback
// for Generic and SQL Server (TDS) calls after exact matching and delivered-fake
// diff matching miss inside an open test that has already received a masked
// dependency answer:
//   - Considers ONLY the open test's own unused recordings of the same call
//     shape (same frame count, same TDS packet type / SQL statement skeleton /
//     JSON top-level key set / text command verb), in recorded order, each once.
//   - Enforces the clear-text ID guard via
//     integrations.SelectOwnMaskedShapeFallbackWithLookup (no field-name list).
//   - Claims via consumeOwnAndRecordLive so a subsequent equal read hits
//     findAnsweredOwnEqual (Door b), and emits RecordUncertainAnswer.
func tryGenericMaskedOwnFallback(
	ctx context.Context,
	logger *zap.Logger,
	reqBuff [][]byte,
	mockDb integrations.MockMemDb,
) (bool, []models.Payload, error) {
	fakes := integrations.DeliveredPIIMaskedFakes(mockDb)
	if fakes == nil || !fakes.HasAny() || len(reqBuff) == 0 {
		return false, nil, nil
	}
	if integrations.IsOutsideTest(mockDb) || integrations.OutsideTestView(mockDb) {
		return false, nil, nil
	}
	if !genericExactMatching(mockDb) {
		return false, nil, nil
	}

	filtered, err := mockDb.GetPerTestMocksInWindow()
	if err != nil || len(filtered) == 0 {
		return false, nil, err
	}

	liveRaw := joinGenericFrames(reqBuff)
	liveShape := genericMaskedShapeOf(len(reqBuff), liveRaw)
	if liveShape == "" {
		return false, nil, nil
	}
	liveJSONKeys, liveIsJSON := genericTopLevelJSONKeys(liveRaw)

	var allSameShape []*models.Mock
	var ownUnused []*models.Mock
	for _, m := range filtered {
		if m == nil || m.Kind != models.GENERIC || len(m.Spec.GenericRequests) == 0 {
			continue
		}
		recFrames := genericMockRequestFrames(m)
		if len(recFrames) != len(reqBuff) {
			continue
		}
		recRaw := joinGenericFrames(recFrames)
		if genericMaskedShapeOf(len(recFrames), recRaw) != liveShape {
			continue
		}
		if liveIsJSON {
			recKeys, recIsJSON := genericTopLevelJSONKeys(recRaw)
			if !recIsJSON || !genericSortedSubset(liveJSONKeys, recKeys) {
				continue
			}
		}
		allSameShape = append(allSameShape, m)
		if !integrations.OwnedByOpenTest(mockDb, m) || integrations.MappedToOtherTest(mockDb, m.Name) {
			continue
		}
		if isGenericMockAlreadyConsumedInTest(mockDb, m) {
			continue
		}
		ownUnused = append(ownUnused, m)
	}
	if len(ownUnused) == 0 {
		return false, nil, nil
	}

	liveEntries := extractGenericClearEntries(liveRaw)
	recorded := make(map[integrations.ClearIDEntry]struct{}, len(allSameShape)*4)
	for _, m := range allSameShape {
		for _, e := range extractGenericClearEntriesFromMock(m) {
			if e.Field != "" && e.Value != "" {
				recorded[e] = struct{}{}
			}
		}
	}
	lookup := func(field, val string) bool {
		_, hit := recorded[integrations.ClearIDEntry{Field: field, Value: val}]
		return hit
	}

	picked, ok := integrations.SelectOwnMaskedShapeFallbackWithLookup(
		mockDb,
		liveEntries,
		ownUnused,
		lookup,
		extractGenericClearEntriesFromMock,
	)
	if !ok || picked == nil {
		return false, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}

	serving := integrations.ServingIn(ctx, mockDb)
	responseMock := make([]models.Payload, len(picked.Spec.GenericResponses))
	copy(responseMock, picked.Spec.GenericResponses)
	updatedMock := *picked
	updatedMock.TestModeInfo.IsFiltered = false
	updatedMock.TestModeInfo.SortOrder = pkg.GetNextSortNum()
	reqKey := sentKey(reqBuff)
	if !consumeOwnAndRecordLive(serving, mockDb, picked, &updatedMock, false, false, reqBuff, reqKey) {
		return false, nil, nil
	}
	stateServed(ctx, picked, reqBuff)
	integrations.RecordUncertainAnswer(mockDb, models.UncertainAnswerNotice{
		Protocol: "generic",
		Kind:     integrations.UncertainKindChangedValue,
		MockName: updatedMock.Name,
		Field:    liveShape,
		Reason:   integrations.UncertainReasonChangingValue,
	})
	if logger != nil {
		logger.Debug("generic masked-answer own fallback matched",
			zap.String("Mock", updatedMock.Name),
			zap.String("shape", liveShape))
	}
	return true, responseMock, nil
}

func isGenericMockAlreadyConsumedInTest(mockDb integrations.MockMemDb, m *models.Mock) bool {
	if m == nil {
		return true
	}
	if sr, ok := mockDb.(integrations.SpentReader); ok && sr.Spent(m) {
		return true
	}
	if st, epoch, _, _ := getGenericDynamicEcho(mockDb); st != nil && m.Name != "" {
		if st.isWholeOwnConsumed(epoch, m.Name) {
			return true
		}
	}
	return false
}

func genericMockRequestFrames(m *models.Mock) [][]byte {
	if m == nil || len(m.Spec.GenericRequests) == 0 {
		return nil
	}
	var frames [][]byte
	for i := range m.Spec.GenericRequests {
		for j := range m.Spec.GenericRequests[i].Message {
			frames = append(frames, decodeGenericPayloadBytes(m.Spec.GenericRequests[i].Message[j]))
		}
	}
	return frames
}

func decodeGenericPayloadBytes(msg models.OutputBinary) []byte {
	if msg.Type == "binary" || msg.Type == "base64" {
		if b, err := base64.StdEncoding.DecodeString(msg.Data); err == nil {
			return b
		}
	}
	return []byte(msg.Data)
}

func joinGenericFrames(frames [][]byte) []byte {
	if len(frames) == 1 {
		return frames[0]
	}
	total := 0
	for _, f := range frames {
		total += len(f)
	}
	out := make([]byte, 0, total)
	for _, f := range frames {
		out = append(out, f...)
	}
	return out
}

func genericMaskedShapeOf(frameCount int, raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	// TDS SQL Batch (0x01) or RPC (0x03): key by packet type + SQL skeleton.
	if len(raw) >= 8 && (raw[0] == 0x01 || raw[0] == 0x03) && raw[1] <= 0x01 {
		if sqlText := extractTDSSQLText(raw); sqlText != "" {
			return fmt.Sprintf("tds:%d:%d:%s", raw[0], frameCount, genericSQLSkeleton(sqlText))
		}
		return fmt.Sprintf("tds:%d:%d", raw[0], frameCount)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		if _, ok := genericTopLevelJSONKeys(trimmed); ok {
			return fmt.Sprintf("json:%d", frameCount)
		}
	}
	s := string(trimmed)
	if upper := strings.ToUpper(s); strings.HasPrefix(upper, "SELECT ") ||
		strings.HasPrefix(upper, "INSERT ") ||
		strings.HasPrefix(upper, "UPDATE ") ||
		strings.HasPrefix(upper, "DELETE ") {
		return fmt.Sprintf("sql:%d:%s", frameCount, genericSQLSkeleton(s))
	}
	// Plain text protocol command (first line/verb).
	line := s
	if nl := strings.IndexAny(line, "\r\n"); nl >= 0 {
		line = line[:nl]
	}
	fields := strings.Fields(line)
	if len(fields) > 0 {
		return fmt.Sprintf("cmd:%d:%s:%d", frameCount, strings.ToUpper(fields[0]), len(fields))
	}
	return fmt.Sprintf("bin:%d:%x", frameCount, raw[0])
}

func genericTopLevelJSONKeys(raw []byte) ([]string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, false
	}
	var obj map[string]any
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return nil, false
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, true
}

func genericSortedSubset(sub, sup []string) bool {
	if len(sub) > len(sup) {
		return false
	}
	i, j := 0, 0
	for i < len(sub) && j < len(sup) {
		if sub[i] == sup[j] {
			i++
			j++
		} else if sub[i] > sup[j] {
			j++
		} else {
			return false
		}
	}
	return i == len(sub)
}

func extractTDSSQLText(raw []byte) string {
	if len(raw) <= 8 {
		return ""
	}
	payload := raw[8:]
	// Skip ALL_HEADERS block (SQL Server 2005+ SQL Batch/RPC starts with 4-byte total length).
	if len(payload) >= 4 {
		allHdrLen := int(binary.LittleEndian.Uint32(payload[:4]))
		if allHdrLen >= 4 && allHdrLen < len(payload) {
			payload = payload[allHdrLen:]
		}
	}
	if len(payload) < 2 {
		return ""
	}
	// Decode UTF-16LE into UTF-8.
	n := len(payload) / 2
	u16 := make([]uint16, 0, n)
	for i := 0; i+1 < len(payload); i += 2 {
		v := binary.LittleEndian.Uint16(payload[i : i+2])
		if v == 0 {
			continue
		}
		u16 = append(u16, v)
	}
	return strings.TrimSpace(string(utf16.Decode(u16)))
}

func genericSQLSkeleton(sql string) string {
	var b strings.Builder
	b.Grow(len(sql))
	n := len(sql)
	for i := 0; i < n; i++ {
		c := sql[i]
		if c == '\'' {
			b.WriteByte('?')
			j := i + 1
			for j < n {
				if sql[j] == '\'' {
					if j+1 < n && sql[j+1] == '\'' {
						j += 2
						continue
					}
					break
				}
				j++
			}
			i = j
			continue
		}
		if (c == 'N' || c == 'n') && i+4 <= n && strings.EqualFold(sql[i:i+4], "NULL") &&
			(i == 0 || !isGenericSQLIdent(sql[i-1])) &&
			(i+4 == n || !isGenericSQLIdent(sql[i+4])) {
			// Normalize standalone SQL NULL to '?' so SET col=NULL matches
			// recorded SET col='value' in the same statement shape.
			b.WriteByte('?')
			i += 3
			continue
		}
		if c >= '0' && c <= '9' && (i == 0 || !isGenericSQLIdent(sql[i-1])) {
			j := i + 1
			for j < n && ((sql[j] >= '0' && sql[j] <= '9') || sql[j] == '.') {
				j++
			}
			if j == n || !isGenericSQLIdent(sql[j]) {
				b.WriteByte('?')
				i = j - 1
				continue
			}
		}
		if c >= 'A' && c <= 'Z' {
			b.WriteByte(c + ('a' - 'A'))
		} else if c == '\t' || c == '\n' || c == '\r' {
			b.WriteByte(' ')
		} else {
			b.WriteByte(c)
		}
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

func isGenericSQLIdent(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '@'
}

func extractGenericClearEntriesFromMock(m *models.Mock) []integrations.ClearIDEntry {
	if m == nil {
		return nil
	}
	return extractGenericClearEntries(joinGenericFrames(genericMockRequestFrames(m)))
}

func extractGenericClearEntries(raw []byte) []integrations.ClearIDEntry {
	if len(raw) == 0 {
		return nil
	}
	if len(raw) >= 8 && (raw[0] == 0x01 || raw[0] == 0x03) && raw[1] <= 0x01 {
		if sqlText := extractTDSSQLText(raw); sqlText != "" {
			return extractGenericSQLLiterals(sqlText)
		}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
		var doc any
		if err := json.Unmarshal(trimmed, &doc); err == nil {
			return collectGenericJSONEntries(nil, "body", doc, 0)
		}
	}
	s := string(trimmed)
	if upper := strings.ToUpper(s); strings.HasPrefix(upper, "SELECT ") ||
		strings.HasPrefix(upper, "INSERT ") ||
		strings.HasPrefix(upper, "UPDATE ") ||
		strings.HasPrefix(upper, "DELETE ") {
		return extractGenericSQLLiterals(s)
	}
	fields := strings.Fields(s)
	out := make([]integrations.ClearIDEntry, 0, len(fields))
	for i, f := range fields {
		if f != "" {
			out = append(out, integrations.ClearIDEntry{Field: fmt.Sprintf("tok.%d", i), Value: f})
		}
	}
	return out
}

func extractGenericSQLLiterals(sql string) []integrations.ClearIDEntry {
	var out []integrations.ClearIDEntry
	idx := 0
	n := len(sql)
	for i := 0; i < n; i++ {
		c := sql[i]
		if c == '\'' {
			j := i + 1
			var b strings.Builder
			for j < n {
				if sql[j] == '\'' {
					if j+1 < n && sql[j+1] == '\'' {
						b.WriteByte('\'')
						j += 2
						continue
					}
					break
				}
				b.WriteByte(sql[j])
				j++
			}
			if val := b.String(); val != "" {
				out = append(out, integrations.ClearIDEntry{Field: fmt.Sprintf("lit.%d", idx), Value: val})
			}
			idx++
			i = j
			continue
		}
		if (c == 'N' || c == 'n') && i+4 <= n && strings.EqualFold(sql[i:i+4], "NULL") &&
			(i == 0 || !isGenericSQLIdent(sql[i-1])) &&
			(i+4 == n || !isGenericSQLIdent(sql[i+4])) {
			// Advance positional literal index for SQL NULL without emitting a
			// clear-text requirement so later literal positions (e.g. WHERE id=99)
			// never shift onto an earlier slot.
			idx++
			i += 3
			continue
		}
		if c >= '0' && c <= '9' && (i == 0 || !isGenericSQLIdent(sql[i-1])) {
			j := i + 1
			for j < n && ((sql[j] >= '0' && sql[j] <= '9') || sql[j] == '.') {
				j++
			}
			if j == n || !isGenericSQLIdent(sql[j]) {
				out = append(out, integrations.ClearIDEntry{Field: fmt.Sprintf("lit.%d", idx), Value: sql[i:j]})
				idx++
				i = j - 1
			}
		}
	}
	return out
}

func collectGenericJSONEntries(out []integrations.ClearIDEntry, prefix string, v any, depth int) []integrations.ClearIDEntry {
	if depth > 4 || v == nil {
		return out
	}
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			out = collectGenericJSONEntries(out, prefix+"."+k, val, depth+1)
		}
	case []any:
		limit := len(x)
		if limit > 64 {
			limit = 64
		}
		for i := 0; i < limit; i++ {
			out = collectGenericJSONEntries(out, prefix+"[]", x[i], depth+1)
		}
	case string:
		if x != "" {
			out = append(out, integrations.ClearIDEntry{Field: prefix, Value: x})
		}
	case float64:
		out = append(out, integrations.ClearIDEntry{Field: prefix, Value: fmt.Sprintf("%g", x)})
	case bool:
		if x {
			out = append(out, integrations.ClearIDEntry{Field: prefix, Value: "true"})
		} else {
			out = append(out, integrations.ClearIDEntry{Field: prefix, Value: "false"})
		}
	}
	return out
}
