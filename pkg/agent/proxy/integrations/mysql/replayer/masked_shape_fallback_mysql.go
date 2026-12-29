package replayer

import (
	"fmt"
	"strings"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
)

// pickMySQLMaskedOwnFallbackExec implements the shared bounded Tier (c)
// fallback for MySQL COM_STMT_EXECUTE after exact matching and delivered-fake
// diff matching miss inside an open test that has already received a masked
// dependency answer:
//   - Considers ONLY the open test's own unused recordings of the same prepared
//     statement (in recorded order, each at most once).
//   - Never touches another test's recording or outside recordings.
//   - Enforces the clear-text ID guard over all same-statement candidates via
//     integrations.SelectOwnMaskedShapeFallbackWithLookup (no field-name list):
//     any non-fake live parameter value recorded at that parameter slot in this
//     statement shape requires an own recording carrying that exact value;
//     values recorded nowhere (such as derived/cut values from a masked answer
//     or new app-made UUIDs) are served once in recorded order.
//   - Emits the usual uncertain-answer notice when a fallback recording is used.
func pickMySQLMaskedOwnFallbackExec(
	mockDb integrations.MockMemDb,
	cands []*models.Mock,
	testsOwn func(*models.Mock) bool,
	liveStmtQuery string,
	req *mysql.Request,
) *models.Mock {
	fakes := integrations.DeliveredPIIMaskedFakes(mockDb)
	if fakes == nil || !fakes.HasAny() || len(cands) == 0 || req == nil {
		return nil
	}
	if integrations.IsOutsideTest(mockDb) {
		return nil
	}
	liveExec, _ := req.Message.(*mysql.StmtExecutePacket)
	if liveExec == nil {
		return nil
	}

	var ownUnused []*models.Mock
	for _, m := range cands {
		if m == nil || len(m.Spec.MySQLRequests) == 0 {
			continue
		}
		if testsOwn != nil && !testsOwn(m) {
			continue
		}
		if integrations.MappedToOtherTest(mockDb, m.Name) {
			continue
		}
		if isMySQLMockServedInReplay(mockDb, m.Name) {
			continue
		}
		ownUnused = append(ownUnused, m)
	}
	if len(ownUnused) == 0 {
		return nil
	}

	liveEntries := extractMySQLExecClearEntries(liveExec)
	recorded := make(map[integrations.ClearIDEntry]struct{}, len(cands)*4)
	for _, m := range cands {
		for _, e := range extractMySQLExecClearEntriesFromMock(m) {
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
		extractMySQLExecClearEntriesFromMock,
	)
	if !ok || picked == nil {
		return nil
	}
	integrations.RecordUncertainAnswer(mockDb, models.UncertainAnswerNotice{
		Protocol: "mysql",
		Kind:     integrations.UncertainKindChangedValue,
		MockName: picked.Name,
		Field:    sqlLogShape(liveStmtQuery),
		Reason:   integrations.UncertainReasonChangingValue,
	})
	return picked
}

func extractMySQLExecClearEntries(pkt *mysql.StmtExecutePacket) []integrations.ClearIDEntry {
	if pkt == nil || len(pkt.Parameters) == 0 {
		return nil
	}
	out := make([]integrations.ClearIDEntry, 0, len(pkt.Parameters))
	for i, p := range pkt.Parameters {
		if s, ok := maskedParamToString(p.Value); ok && s != "" {
			out = append(out, integrations.ClearIDEntry{
				Field: fmt.Sprintf("param.%d", i),
				Value: s,
			})
		}
	}
	return out
}

func extractMySQLExecClearEntriesFromMock(m *models.Mock) []integrations.ClearIDEntry {
	if m == nil || len(m.Spec.MySQLRequests) == 0 {
		return nil
	}
	pkt, _ := m.Spec.MySQLRequests[0].Message.(*mysql.StmtExecutePacket)
	return extractMySQLExecClearEntries(pkt)
}

// pickMySQLMaskedOwnFallbackQuery implements the shared bounded Tier (c)
// fallback for MySQL COM_QUERY after exact matching and delivered-fake diff
// matching miss inside an open test that has already received a masked
// dependency answer.
func pickMySQLMaskedOwnFallbackQuery(
	mockDb integrations.MockMemDb,
	cands []*models.Mock,
	testsOwn func(*models.Mock) bool,
	liveStatement string,
	req *mysql.Request,
) *models.Mock {
	fakes := integrations.DeliveredPIIMaskedFakes(mockDb)
	if fakes == nil || !fakes.HasAny() || len(cands) == 0 || req == nil {
		return nil
	}
	if integrations.IsOutsideTest(mockDb) {
		return nil
	}
	liveQP, _ := req.Message.(*mysql.QueryPacket)
	if liveQP == nil || strings.TrimSpace(liveQP.Query) == "" {
		return nil
	}

	var ownUnused []*models.Mock
	for _, m := range cands {
		if m == nil || len(m.Spec.MySQLRequests) == 0 {
			continue
		}
		if testsOwn != nil && !testsOwn(m) {
			continue
		}
		if integrations.MappedToOtherTest(mockDb, m.Name) {
			continue
		}
		if isMySQLMockServedInReplay(mockDb, m.Name) {
			continue
		}
		ownUnused = append(ownUnused, m)
	}
	if len(ownUnused) == 0 {
		return nil
	}

	liveEntries := extractMySQLQueryClearEntries(liveQP.Query)
	recorded := make(map[integrations.ClearIDEntry]struct{}, len(cands)*4)
	for _, m := range cands {
		for _, e := range extractMySQLQueryClearEntriesFromMock(m) {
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
		extractMySQLQueryClearEntriesFromMock,
	)
	if !ok || picked == nil {
		return nil
	}
	field := sqlLogShape(liveStatement)
	if field == "" {
		field = sqlLogShape(liveQP.Query)
	}
	integrations.RecordUncertainAnswer(mockDb, models.UncertainAnswerNotice{
		Protocol: "mysql",
		Kind:     integrations.UncertainKindChangedValue,
		MockName: picked.Name,
		Field:    field,
		Reason:   integrations.UncertainReasonChangingValue,
	})
	return picked
}

func extractMySQLQueryClearEntriesFromMock(m *models.Mock) []integrations.ClearIDEntry {
	if m == nil || len(m.Spec.MySQLRequests) == 0 {
		return nil
	}
	qp, _ := m.Spec.MySQLRequests[0].Message.(*mysql.QueryPacket)
	if qp == nil {
		return nil
	}
	return extractMySQLQueryClearEntries(qp.Query)
}

// extractMySQLQueryClearEntries scans SQL single-quoted string literals and
// bare numeric literals in positional order so same-shape COM_QUERY recordings
// expose their clear-text literal values to SelectOwnMaskedShapeFallbackWithLookup.
func extractMySQLQueryClearEntries(query string) []integrations.ClearIDEntry {
	var out []integrations.ClearIDEntry
	idx := 0
	n := len(query)
	for i := 0; i < n; i++ {
		c := query[i]
		if c == '\'' {
			j := i + 1
			var b strings.Builder
			for j < n {
				if query[j] == '\\' && j+1 < n {
					b.WriteByte(query[j+1])
					j += 2
					continue
				}
				if query[j] == '\'' {
					if j+1 < n && query[j+1] == '\'' {
						b.WriteByte('\'')
						j += 2
						continue
					}
					break
				}
				b.WriteByte(query[j])
				j++
			}
			val := b.String()
			if val != "" {
				out = append(out, integrations.ClearIDEntry{
					Field: fmt.Sprintf("lit.%d", idx),
					Value: val,
				})
			}
			idx++
			i = j
			continue
		}
		if c >= '0' && c <= '9' && (i == 0 || !isSQLIdentByte(query[i-1])) {
			j := i + 1
			for j < n && ((query[j] >= '0' && query[j] <= '9') || query[j] == '.') {
				j++
			}
			if j == n || !isSQLIdentByte(query[j]) {
				out = append(out, integrations.ClearIDEntry{
					Field: fmt.Sprintf("lit.%d", idx),
					Value: query[i:j],
				})
				idx++
				i = j - 1
			}
		}
	}
	return out
}
