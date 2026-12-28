package replayer

import (
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
)

// mysqlShapeBucketScope carries the pure view flags that influence whether a
// slot is safe to index for refusal (never any live value or pointer).
type mysqlShapeBucketScope struct {
	inOpenTest bool
	atAppStart bool
}

// mysqlShapeBucketKeyForLive builds the canonical, value-free, pointer-free
// shape key for a live MySQL COM_QUERY or COM_STMT_EXECUTE request.
func mysqlShapeBucketKeyForLive(
	req mysql.Request,
	liveSQL string,
	liveParams int,
	hasUserNoise bool,
	hasRedaction bool,
) (string, bool) {
	if req.Header == nil || hasUserNoise {
		return "", false
	}
	suffix := ""
	if hasRedaction {
		suffix = "|r1"
	}
	switch req.Header.Type {
	case comQuery:
		qp, _ := req.Message.(*mysql.QueryPacket)
		if qp == nil || len(qp.Parameters) > 0 {
			return "", false
		}
		sqlText := liveSQL
		if sqlText == "" {
			sqlText = qp.Query
		}
		shape := extractQueryShape(sqlText)
		if shape == nil || !shape.ok || shape.comments != "" {
			return "", false
		}
		return "q:" + foldKey(shape.template) + "#" + strconv.Itoa(len(shape.literals)) + suffix, true
	case comStmtExecute:
		ep, _ := req.Message.(*mysql.StmtExecutePacket)
		if ep == nil || liveSQL == "" {
			return "", false
		}
		paramCount := liveParams
		if paramCount < 0 {
			paramCount = len(ep.Parameters)
		}
		if paramCount > len(ep.Parameters) {
			return "", false
		}
		return "e:" + foldKey(fastSQLStatementIdentity(liveSQL)) + "#" + strconv.Itoa(paramCount) + suffix, true
	default:
		return "", false
	}
}

func mysqlShapeBucketLoginHash(dbName, userName string) uint64 {
	db := strings.ToLower(strings.TrimSpace(dbName))
	user := strings.TrimSpace(userName)
	if db == "" && user == "" {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(db))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(user))
	return h.Sum64()
}

func mysqlFormatRawBinary16UUID(b []byte) string {
	var buf [36]byte
	hex.Encode(buf[0:8], b[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], b[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], b[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], b[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], b[10:16])
	return string(buf[:])
}

func mysqlResponseEchoesValue(m *models.Mock, needle string) bool {
	if m == nil || needle == "" || len(needle) < 8 || m.HasSpilledResponse() {
		return false
	}
	needleFold := strings.ToLower(strings.TrimSpace(needle))
	if needleFold == "" {
		return false
	}
	containsFold := func(haystack string) bool {
		if len(haystack) < len(needleFold) {
			return false
		}
		return strings.Contains(strings.ToLower(haystack), needleFold)
	}
	for i := range m.Spec.MySQLResponses {
		resp := &m.Spec.MySQLResponses[i]
		if resp.Payload != "" && containsFold(resp.Payload) {
			return true
		}
		switch msg := resp.Message.(type) {
		case *mysql.OKPacket:
			if msg != nil && msg.Info != "" && containsFold(msg.Info) {
				return true
			}
		case mysql.OKPacket:
			if msg.Info != "" && containsFold(msg.Info) {
				return true
			}
		case *mysql.TextResultSet:
			if msg == nil {
				continue
			}
			for _, row := range msg.Rows {
				if row == nil {
					continue
				}
				for _, ce := range row.Values {
					if s, ok := ce.Value.(string); ok && containsFold(s) {
						return true
					}
					if b, ok := ce.Value.([]byte); ok && containsFold(string(b)) {
						return true
					}
				}
			}
		case *mysql.BinaryProtocolResultSet:
			if msg == nil {
				continue
			}
			for _, row := range msg.Rows {
				if row == nil {
					continue
				}
				for _, ce := range row.Values {
					if s, ok := ce.Value.(string); ok && containsFold(s) {
						return true
					}
					if b, ok := ce.Value.([]byte); ok && containsFold(string(b)) {
						return true
					}
				}
			}
		}
	}
	return false
}

func mysqlSlotValueIsListOrCompound(v string) bool {
	t := strings.TrimSpace(v)
	if len(t) < 2 {
		return false
	}
	if (t[0] == '{' && t[len(t)-1] == '}') || (t[0] == '[' && t[len(t)-1] == ']') {
		return true
	}
	return false
}

func mysqlLooksLikePrefixedSessionToken(v string) bool {
	t := strings.TrimSpace(v)
	if len(t) < 12 {
		return false
	}
	sep := strings.IndexAny(t, "_-")
	if sep < 2 || sep > 12 || sep >= len(t)-8 {
		return false
	}
	prefix := strings.ToLower(t[:sep])
	switch prefix {
	case "sess", "session", "tok", "token", "req", "trace", "corr", "nonce", "csrf", "run", "job":
	default:
		return false
	}
	rest := t[sep+1:]
	hasDigit := false
	hasAlpha := false
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		if c >= '0' && c <= '9' {
			hasDigit = true
		} else if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			hasAlpha = true
		} else if c != '-' && c != '_' {
			return false
		}
	}
	return hasDigit && hasAlpha
}

func mysqlIsLikelyEpochDigits(s string) bool {
	t := strings.TrimSpace(s)
	n := len(t)
	if n != 10 && n != 13 && n != 16 && n != 19 {
		return false
	}
	for i := 0; i < n; i++ {
		if t[i] < '0' || t[i] > '9' {
			return false
		}
	}
	return (t[0] == '1' && t[1] >= '5') || (t[0] == '2' && t[1] == '0')
}

// classifyMySQLShapeBucketSlot classifies one MySQL SQL literal or prepared
// parameter into integrations.ShapeBucketSlot according to RULE 09:04 #2,
// INBOX 09:54 #1 (a)-(b), 09:58 #3, and 09:59 #1-#4.
//
// In doubt, a slot is marked ShapeBucketSlotUnsafe so the index is never
// stricter than the real MySQL matcher.
func classifyMySQLShapeBucketSlot(
	sqlText string,
	isExec bool,
	slotIdx int,
	colName string,
	role mysqlOutsideSlotRole,
	hasRowKey bool,
	isWrite bool,
	isInsert bool,
	hasClockSlot bool,
	hasClockAnchor bool,
	answerHasData bool,
	answerEchoesSlot bool,
	markedNoise bool,
	isNull bool,
	isTimeType bool,
	rawVal string,
	scope mysqlShapeBucketScope,
) integrations.ShapeBucketSlot {
	slot := integrations.ShapeBucketSlot{
		FieldName:       colName,
		Value:           rawVal,
		Class:           integrations.ShapeBucketSlotPlain,
		IsNullOrAbsent:  isNull,
		CaseInsensitive: true,
		TrimBlank:       true,
	}
	if markedNoise {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	if isNull {
		slot.Value = ""
		slot.Class = integrations.ShapeBucketSlotPlain
		return slot
	}
	trimmed := strings.TrimSpace(rawVal)
	if isTimeType || mysqlValueLooksLikeClockDateOrTime(trimmed) || mysqlIsLikelyEpochDigits(trimmed) {
		slot.Class = integrations.ShapeBucketSlotDate
		return slot
	}
	// JSON objects/arrays may match under list-order equivalence.
	if mysqlSlotValueIsListOrCompound(trimmed) {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	// Non-equality WHERE filters (e.g. qty >= 5 beside WHERE id = 301) are
	// allowed to drift in MySQL's outside matcher when the row key fits.
	if role == mysqlSlotRoleFilter && hasRowKey {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	// UUIDs (36-char string or 16-byte binary):
	//   - Reads in EVERY state: SAFE (refused on miss).
	//   - Writes whose answer echoes the UUID in EVERY state: SAFE.
	//   - Bare-OK writes (answerHasData=false) in EVERY state: UNSAFE (cursor).
	//   - Data-carrying writes (LastInsertID!=0):
	//       between tests -> UNSAFE (present-pause cursor, INBOX 09:59 #1/#4);
	//       open test     -> SAFE   (refused on miss, INBOX 09:59 #2d/#4).
	if looksLikeMySQLUUID36(trimmed) || looksLikeMySQLRawBinary16(rawVal) {
		if looksLikeMySQLRawBinary16(rawVal) {
			slot.Value = mysqlFormatRawBinary16UUID([]byte(rawVal))
		}
		if isWrite && !answerEchoesSlot {
			if !answerHasData || !scope.inOpenTest {
				slot.Class = integrations.ShapeBucketSlotUnsafe
				return slot
			}
		}
		slot.Class = integrations.ShapeBucketSlotUUID
		return slot
	}
	// Calendar-unit integers (YEAR/MONTH/DAY/QUARTER/WEEK predicates) may move
	// across days and must never refuse.
	if isMySQLPlainNonDateInt(trimmed) && mysqlPlainIntSlotMayBeCalendarUnit(sqlText, isExec, slotIdx, trimmed, trimmed) {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	// Heartbeat counters beside a clock slot (UPDATE ... SET seen_at=..., seq=17
	// WHERE worker='w1' or INSERT heartbeat with a separate anchor slot) are
	// allowed to vary, but row-key columns (id, *_id, etc.) stay SAFE.
	if isWrite && hasClockSlot && isMySQLPlainNonDateInt(trimmed) &&
		role != mysqlSlotRoleRowKey && !isMySQLRowKeyColumnName(colName) &&
		((!isInsert && hasRowKey) || (isInsert && hasClockAnchor)) {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	// App-start renamed-worker heartbeat UPDATE (WHERE worker = 'w2' beside a
	// clock slot) is allowed once at app start.
	if scope.atAppStart && !scope.inOpenTest && isWrite && !isInsert && hasRowKey && hasClockSlot && role == mysqlSlotRoleRowKey {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	// Measured values, counters, structured app-minted tokens, and prefixed
	// session tokens on bare-OK writes are unsafe to split buckets on.
	if dynamicval.IsMeasuredEqualValue(colName, trimmed) ||
		dynamicval.IsULID(trimmed) || dynamicval.IsKSUID(trimmed) ||
		dynamicval.IsHighEntropyOpaqueToken(trimmed) || dynamicval.IsBase64Token(trimmed) {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	if isWrite && !answerHasData && mysqlLooksLikePrefixedSessionToken(trimmed) {
		slot.Class = integrations.ShapeBucketSlotUnsafe
		return slot
	}
	return slot
}

func mysqlExtractParamSlotRaw(v any) (raw string, isNull bool, isTime bool, ok bool) {
	if v == nil {
		return "", true, false, true
	}
	switch x := v.(type) {
	case time.Time:
		if x.IsZero() {
			return "", true, false, true
		}
		return x.Format(time.RFC3339Nano), false, true, true
	case *time.Time:
		if x == nil || x.IsZero() {
			return "", true, false, true
		}
		return x.Format(time.RFC3339Nano), false, true, true
	case []byte:
		if len(x) == 16 && looksLikeMySQLRawBinary16(string(x)) {
			return string(x), false, false, true
		}
		return string(x), false, false, true
	}
	s, ok := rawMySQLParamScalarText(v)
	if !ok {
		return "", false, false, false
	}
	return s, false, false, true
}

func mysqlSlotsHaveClock(rawVals []string, isTimes []bool) (hasClock bool, nonClockCount int) {
	for i, rv := range rawVals {
		if (i < len(isTimes) && isTimes[i]) || mysqlValueLooksLikeClockDateOrTime(rv) || mysqlIsLikelyEpochDigits(rv) {
			hasClock = true
		} else if rv != "" && !looksLikeMySQLUUID36(rv) && !looksLikeMySQLRawBinary16(rv) {
			nonClockCount++
		}
	}
	return hasClock, nonClockCount
}

// extractMySQLShapeBucketRec extracts ShapeBucketExtracted for one recorded
// MySQL mock (COM_QUERY or COM_STMT_EXECUTE) for integrations.ShapeBucketIndex.
func extractMySQLShapeBucketRec(m *models.Mock, scope mysqlShapeBucketScope) integrations.ShapeBucketExtracted {
	if m == nil || m.Kind != models.MySQL || len(m.Spec.MySQLRequests) == 0 || m.HasSpilledResponse() {
		return integrations.ShapeBucketExtracted{Undecided: true}
	}
	req := m.Spec.MySQLRequests[0]
	if req.Header == nil {
		return integrations.ShapeBucketExtracted{Undecided: true}
	}
	isWrite := models.ClassifyOutsideCall(m) == models.OutsideCallWrite
	answerHasData := !isWrite || !mysqlMockIsPlainOKNoData(m)
	recDB, recUser := mysqlRecordedDBAndUser(m)
	loginHash := mysqlShapeBucketLoginHash(recDB, recUser)

	var flags integrations.ShapeBucketRecFlags
	if answerHasData {
		flags |= integrations.ShapeBucketRecHasData
	}
	if m.TestModeInfo.Lifetime == models.LifetimeSession || m.Spec.Metadata["type"] == "config" {
		flags |= integrations.ShapeBucketRecConfig
	}
	if !m.TestModeInfo.IsFiltered {
		flags |= integrations.ShapeBucketRecOutside
	}

	// Whole-query noise disables safe slot bucketing for this recording.
	for _, n := range m.Noise {
		ln := strings.ToLower(strings.TrimSpace(n))
		if ln == "body" || ln == "query" || ln == "body.query" || ln == "request.body" {
			return integrations.ShapeBucketExtracted{
				AnswerHasData: answerHasData,
				LoginHash:     loginHash,
				Flags:         flags,
				Undecided:     true,
			}
		}
	}

	switch req.Header.Type {
	case comQuery:
		qp, _ := req.Message.(*mysql.QueryPacket)
		if qp == nil || len(qp.Parameters) > 0 {
			return integrations.ShapeBucketExtracted{AnswerHasData: answerHasData, LoginHash: loginHash, Flags: flags, Undecided: true}
		}
		sqlText := qp.Query
		shape := extractQueryShape(sqlText)
		if shape == nil || !shape.ok || shape.comments != "" {
			return integrations.ShapeBucketExtracted{AnswerHasData: answerHasData, LoginHash: loginHash, Flags: flags, Undecided: true}
		}
		fnames := extractSQLValueFieldNames(sqlText)
		roles, hasRowKey, rolesOK := classifyMySQLOutsideSlotRoles(sqlText, false)
		trimmedSQL := strings.TrimSpace(sqlText)
		isInsert := hasLeadingKeywordFold(trimmedSQL, "INSERT") || hasLeadingKeywordFold(trimmedSQL, "REPLACE")

		rawVals := make([]string, len(shape.literals))
		isNulls := make([]bool, len(shape.literals))
		for k, lit := range shape.literals {
			if strings.EqualFold(strings.TrimSpace(lit), "NULL") {
				isNulls[k] = true
				continue
			}
			rawVals[k] = unquoteSQLLiteral(lit)
		}
		hasClock, nonClockCount := mysqlSlotsHaveClock(rawVals, nil)
		hasAnchor := nonClockCount >= 2
		slots := make([]integrations.ShapeBucketSlot, len(shape.literals))
		for k := range shape.literals {
			colName := ""
			if k < len(fnames.litCols) {
				colName = fnames.litCols[k]
			}
			role := mysqlSlotRoleUnknown
			if rolesOK && k < len(roles) {
				role = roles[k]
			}
			rv := rawVals[k]
			marked := mysqlMockSlotMarkedNoiseWithVal(m, true, k, rv, rv)
			echoes := false
			if isWrite && !isNulls[k] && (looksLikeMySQLUUID36(rv) || looksLikeMySQLRawBinary16(rv)) {
				needle := rv
				if looksLikeMySQLRawBinary16(rv) {
					needle = mysqlFormatRawBinary16UUID([]byte(rv))
				}
				echoes = mysqlResponseEchoesValue(m, needle)
				if echoes {
					answerHasData = true
					flags |= integrations.ShapeBucketRecHasData
				}
			}
			slots[k] = classifyMySQLShapeBucketSlot(
				sqlText, false, k, colName, role, hasRowKey,
				isWrite, isInsert, hasClock, hasAnchor,
				answerHasData, echoes, marked, isNulls[k], false, rv, scope,
			)
		}
		return integrations.ShapeBucketExtracted{
			Slots:         slots,
			AnswerHasData: answerHasData,
			LoginHash:     loginHash,
			Flags:         flags,
		}

	case comStmtExecute:
		ep, _ := req.Message.(*mysql.StmtExecutePacket)
		if ep == nil {
			return integrations.ShapeBucketExtracted{AnswerHasData: answerHasData, LoginHash: loginHash, Flags: flags, Undecided: true}
		}
		sqlText := req.StoredQuery()
		if sqlText == "" {
			return integrations.ShapeBucketExtracted{AnswerHasData: answerHasData, LoginHash: loginHash, Flags: flags, Undecided: true}
		}
		fnames := extractSQLValueFieldNames(sqlText)
		roles, hasRowKey, rolesOK := classifyMySQLOutsideSlotRoles(sqlText, true)
		trimmedSQL := strings.TrimSpace(sqlText)
		isInsert := hasLeadingKeywordFold(trimmedSQL, "INSERT") || hasLeadingKeywordFold(trimmedSQL, "REPLACE")

		rawVals := make([]string, len(ep.Parameters))
		isNulls := make([]bool, len(ep.Parameters))
		isTimes := make([]bool, len(ep.Parameters))
		for k, p := range ep.Parameters {
			rv, isN, isT, ok := mysqlExtractParamSlotRaw(p.Value)
			if !ok {
				return integrations.ShapeBucketExtracted{AnswerHasData: answerHasData, LoginHash: loginHash, Flags: flags, Undecided: true}
			}
			rawVals[k] = rv
			isNulls[k] = isN
			isTimes[k] = isT
		}
		hasClock, nonClockCount := mysqlSlotsHaveClock(rawVals, isTimes)
		hasAnchor := nonClockCount >= 2
		slots := make([]integrations.ShapeBucketSlot, len(ep.Parameters))
		for k := range ep.Parameters {
			colName := ""
			if k < len(fnames.paramCols) {
				colName = fnames.paramCols[k]
			}
			role := mysqlSlotRoleUnknown
			if rolesOK && k < len(roles) {
				role = roles[k]
			}
			rv := rawVals[k]
			marked := mysqlMockSlotMarkedNoiseWithVal(m, false, k, rv, rv)
			echoes := false
			if isWrite && !isNulls[k] && (looksLikeMySQLUUID36(rv) || looksLikeMySQLRawBinary16(rv)) {
				needle := rv
				if looksLikeMySQLRawBinary16(rv) {
					needle = mysqlFormatRawBinary16UUID([]byte(rv))
				}
				echoes = mysqlResponseEchoesValue(m, needle)
				if echoes {
					answerHasData = true
					flags |= integrations.ShapeBucketRecHasData
				}
			}
			slots[k] = classifyMySQLShapeBucketSlot(
				sqlText, true, k, colName, role, hasRowKey,
				isWrite, isInsert, hasClock, hasAnchor,
				answerHasData, echoes, marked, isNulls[k], isTimes[k], rv, scope,
			)
		}
		return integrations.ShapeBucketExtracted{
			Slots:         slots,
			AnswerHasData: answerHasData,
			LoginHash:     loginHash,
			Flags:         flags,
		}

	default:
		return integrations.ShapeBucketExtracted{AnswerHasData: answerHasData, LoginHash: loginHash, Flags: flags, Undecided: true}
	}
}

// extractMySQLShapeBucketLive extracts the live-call slot list and login hash
// matching extractMySQLShapeBucketRec for integrations.ShapeBucketIndex.Query.
func extractMySQLShapeBucketLive(
	req mysql.Request,
	liveSQL string,
	liveParams int,
	decodeCtx *wire.DecodeContext,
	isWrite bool,
	scope mysqlShapeBucketScope,
) ([]integrations.ShapeBucketSlot, uint64, bool) {
	if req.Header == nil {
		return nil, 0, false
	}
	liveDB, liveUser := mysqlLiveDBAndUser(decodeCtx)
	loginHash := mysqlShapeBucketLoginHash(liveDB, liveUser)

	switch req.Header.Type {
	case comQuery:
		qp, _ := req.Message.(*mysql.QueryPacket)
		if qp == nil || len(qp.Parameters) > 0 {
			return nil, 0, false
		}
		sqlText := liveSQL
		if sqlText == "" {
			sqlText = qp.Query
		}
		shape := extractQueryShape(sqlText)
		if shape == nil || !shape.ok || shape.comments != "" {
			return nil, 0, false
		}
		fnames := extractSQLValueFieldNames(sqlText)
		roles, hasRowKey, rolesOK := classifyMySQLOutsideSlotRoles(sqlText, false)
		trimmedSQL := strings.TrimSpace(sqlText)
		isInsert := hasLeadingKeywordFold(trimmedSQL, "INSERT") || hasLeadingKeywordFold(trimmedSQL, "REPLACE")

		rawVals := make([]string, len(shape.literals))
		isNulls := make([]bool, len(shape.literals))
		for k, lit := range shape.literals {
			if strings.EqualFold(strings.TrimSpace(lit), "NULL") {
				isNulls[k] = true
				continue
			}
			rawVals[k] = unquoteSQLLiteral(lit)
		}
		hasClock, nonClockCount := mysqlSlotsHaveClock(rawVals, nil)
		hasAnchor := nonClockCount >= 2
		slots := make([]integrations.ShapeBucketSlot, len(shape.literals))
		for k := range shape.literals {
			colName := ""
			if k < len(fnames.litCols) {
				colName = fnames.litCols[k]
			}
			role := mysqlSlotRoleUnknown
			if rolesOK && k < len(roles) {
				role = roles[k]
			}
			// On the live side, we don't yet know whether recorded answers
			// carry data; pass answerHasData=true so UUID stays ShapeBucketSlotUUID
			// (the index itself already holds posUnsafe per position from recordings).
			slots[k] = classifyMySQLShapeBucketSlot(
				sqlText, false, k, colName, role, hasRowKey,
				isWrite, isInsert, hasClock, hasAnchor,
				true, false, false, isNulls[k], false, rawVals[k], scope,
			)
		}
		return slots, loginHash, true

	case comStmtExecute:
		ep, _ := req.Message.(*mysql.StmtExecutePacket)
		if ep == nil || liveSQL == "" {
			return nil, 0, false
		}
		n := liveParams
		if n < 0 {
			n = len(ep.Parameters)
		}
		if n > len(ep.Parameters) {
			return nil, 0, false
		}
		fnames := extractSQLValueFieldNames(liveSQL)
		roles, hasRowKey, rolesOK := classifyMySQLOutsideSlotRoles(liveSQL, true)
		trimmedSQL := strings.TrimSpace(liveSQL)
		isInsert := hasLeadingKeywordFold(trimmedSQL, "INSERT") || hasLeadingKeywordFold(trimmedSQL, "REPLACE")

		rawVals := make([]string, n)
		isNulls := make([]bool, n)
		isTimes := make([]bool, n)
		for k := 0; k < n; k++ {
			rv, isN, isT, ok := mysqlExtractParamSlotRaw(ep.Parameters[k].Value)
			if !ok {
				return nil, 0, false
			}
			rawVals[k] = rv
			isNulls[k] = isN
			isTimes[k] = isT
		}
		hasClock, nonClockCount := mysqlSlotsHaveClock(rawVals, isTimes)
		hasAnchor := nonClockCount >= 2
		slots := make([]integrations.ShapeBucketSlot, n)
		for k := 0; k < n; k++ {
			colName := ""
			if k < len(fnames.paramCols) {
				colName = fnames.paramCols[k]
			}
			role := mysqlSlotRoleUnknown
			if rolesOK && k < len(roles) {
				role = roles[k]
			}
			slots[k] = classifyMySQLShapeBucketSlot(
				liveSQL, true, k, colName, role, hasRowKey,
				isWrite, isInsert, hasClock, hasAnchor,
				true, false, false, isNulls[k], isTimes[k], rawVals[k], scope,
			)
		}
		return slots, loginHash, true

	default:
		return nil, 0, false
	}
}

// Keep fmt imported only if needed by future diagnostics.
var _ = fmt.Sprintf
