package replayer

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/util"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
)

// mysqlLearnedMarkContext caches per-call inputs for enforcing shared
// learned-mark Rules 1 to 5 (integrations/learned_mark_precedence.go) on MySQL
// COM_QUERY and COM_STMT_EXECUTE learned Spec.ReqBodyNoise marks.
//
// It uses the EXACT SAME ClearIDEntry reader (extractMySQLClearEntriesFromMock)
// as MySQL's masked shape fallback (pickMySQLMaskedOwnFallbackExec /
// pickMySQLMaskedOwnFallbackQuery in masked_shape_fallback_mysql.go) so whole-
// shape statistics cached per (store, setGen, models.MySQL) stay consistent
// regardless of which path runs first.
type mysqlLearnedMarkContext struct {
	mockDb        integrations.MockMemDb
	req           mysql.Request
	reqType       string
	liveSQL       string
	decodeCtx     *wire.DecodeContext
	userBodyNoise map[string][]string

	liveByField map[string][]string
	fakes       *mocknoise.DeliveredFakes
	rule5       *integrations.LearnedMarkRule5Lookup
	allOpen     []*models.Mock
	openByMock  map[*models.Mock]map[string][]string
	fnames      sqlFieldNames
	fnamesReady bool

	anyExactChecked bool
	anyExactVal     bool
}

func (c *mysqlLearnedMarkContext) colNameForClearField(field string) string {
	if c == nil || c.liveSQL == "" || field == "" {
		return ""
	}
	if !c.fnamesReady {
		c.fnamesReady = true
		c.fnames = extractSQLValueFieldNames(c.liveSQL)
	}
	if strings.HasPrefix(field, "param.") {
		if idx, err := strconv.Atoi(strings.TrimPrefix(field, "param.")); err == nil && idx >= 0 && idx < len(c.fnames.paramCols) {
			return c.fnames.paramCols[idx]
		}
	} else if strings.HasPrefix(field, "lit.") {
		if idx, err := strconv.Atoi(strings.TrimPrefix(field, "lit.")); err == nil && idx >= 0 && idx < len(c.fnames.litCols) {
			return c.fnames.litCols[idx]
		}
	}
	return ""
}

func newMySQLLearnedMarkContext(
	mockDb integrations.MockMemDb,
	req mysql.Request,
	liveStatement string,
	liveStmtQuery string,
	liveStatementParams int,
	decodeCtx *wire.DecodeContext,
	userBodyNoise map[string][]string,
) *mysqlLearnedMarkContext {
	if mockDb == nil || req.Header == nil || !mysqlExactMatching(mockDb) {
		return nil
	}
	reqType := req.Header.Type
	if reqType != comQuery && reqType != comStmtExecute {
		return nil
	}
	liveSQL := liveStatement
	var liveEntries []integrations.ClearIDEntry
	switch reqType {
	case comStmtExecute:
		liveSQL = liveStmtQuery
		if ep, _ := req.Message.(*mysql.StmtExecutePacket); ep != nil {
			liveEntries = extractMySQLExecClearEntries(ep, liveStatementParams)
		}
	case comQuery:
		if liveSQL == "" {
			if qp, _ := req.Message.(*mysql.QueryPacket); qp != nil {
				liveSQL = sqlStatementIdentity(qp.Query)
			}
		}
		if liveSQL != "" {
			liveEntries = extractMySQLQueryClearEntries(liveSQL)
		}
	}
	liveByField := mysqlClearEntriesByField(liveEntries)
	fakes := integrations.DeliveredPIIMaskedFakes(mockDb)
	allOpen := mysqlAllOpenTestRecordingsSameShape(mockDb, reqType, liveSQL)
	isUserExcused := func(field string) bool {
		return mysqlUserNoiseCoversClearField(userBodyNoise, reqType, field)
	}
	// Shared single reader: extractMySQLClearEntriesFromMock (same reader
	// passed by masked_shape_fallback_mysql.go).
	rule5 := integrations.NewLearnedMarkRule5Lookup(
		mockDb, models.MySQL, allOpen, extractMySQLClearEntriesFromMock, fakes, isUserExcused,
	)
	return &mysqlLearnedMarkContext{
		mockDb:        mockDb,
		req:           req,
		reqType:       reqType,
		liveSQL:       liveSQL,
		decodeCtx:     decodeCtx,
		userBodyNoise: userBodyNoise,
		liveByField:   liveByField,
		fakes:         fakes,
		rule5:         rule5,
		allOpen:       allOpen,
	}
}

func mysqlClearEntriesByField(entries []integrations.ClearIDEntry) map[string][]string {
	if len(entries) == 0 {
		return nil
	}
	out := make(map[string][]string, len(entries))
	for _, e := range entries {
		if e.Field == "" {
			continue
		}
		out[e.Field] = append(out[e.Field], e.Value)
	}
	return out
}

func (c *mysqlLearnedMarkContext) fieldsOf(m *models.Mock) map[string][]string {
	if m == nil {
		return nil
	}
	if c.openByMock == nil {
		c.openByMock = make(map[*models.Mock]map[string][]string, len(c.allOpen))
	}
	if f, ok := c.openByMock[m]; ok {
		return f
	}
	f := mysqlClearEntriesByField(extractMySQLClearEntriesFromMock(m))
	c.openByMock[m] = f
	return f
}

func (c *mysqlLearnedMarkContext) anyExactInSet() bool {
	if !c.anyExactChecked {
		c.anyExactChecked = true
		if c.mockDb != nil && !mysqlReqHasClockDateOrTime(c.req, c.liveSQL) {
			anyExact, _ := mysqlSetExactRecordedMatchForDB(c.mockDb, c.req, c.decodeCtx)
			c.anyExactVal = anyExact
		}
	}
	return c.anyExactVal
}

// mysqlAllOpenTestRecordingsSameShape gathers all recordings of the open test
// (both unused and already spent) on the same MySQL statement shape so Rule 2
// always sees spent own recordings (for example A, A, extra-A, marked-B).
func mysqlAllOpenTestRecordingsSameShape(
	db integrations.MockMemDb,
	reqType string,
	liveSQL string,
) []*models.Mock {
	if db == nil {
		return nil
	}
	liveNorm := ""
	if liveSQL != "" {
		liveNorm = sqlStatementIdentity(liveSQL)
	}
	liveFold := ""
	liveQueryMask := ""
	switch reqType {
	case comStmtExecute:
		liveFold = foldKey(liveNorm)
	case comQuery:
		if liveNorm != "" {
			liveQueryMask = maskSQLLiteralsIgnoringNull(liveNorm)
		}
	}

	var out []*models.Mock
	seenPtr := make(map[*models.Mock]struct{}, 16)
	seenName := make(map[string]struct{}, 16)
	addSlice := func(ms []*models.Mock) {
		for _, m := range ms {
			if m == nil || m.Kind != models.MySQL || len(m.Spec.MySQLRequests) == 0 {
				continue
			}
			if _, dup := seenPtr[m]; dup {
				continue
			}
			if m.Name != "" {
				if _, dup := seenName[m.Name]; dup {
					continue
				}
			}
			r0 := &m.Spec.MySQLRequests[0]
			if r0.Header == nil || r0.Header.Type != reqType {
				continue
			}
			switch reqType {
			case comStmtExecute:
				if liveFold != "" {
					if q := r0.StoredQuery(); q != "" && foldKey(sqlStatementIdentity(q)) != liveFold {
						continue
					}
				}
			case comQuery:
				if liveQueryMask != "" {
					qp, _ := r0.Message.(*mysql.QueryPacket)
					if qp == nil || maskSQLLiteralsIgnoringNull(sqlStatementIdentity(qp.Query)) != liveQueryMask {
						continue
					}
				}
			}
			seenPtr[m] = struct{}{}
			if m.Name != "" {
				seenName[m.Name] = struct{}{}
			}
			out = append(out, m)
		}
	}
	if ol, ok := db.(integrations.OwnedLister); ok && ol != nil {
		if _, owned, has := ol.OwnedRecordings(); has && len(owned) > 0 {
			addSlice(owned)
		}
	}
	if consumed, ok := integrations.ConsumedInCallView(db); ok && len(consumed) > 0 {
		addSlice(consumed)
	}
	if rp, ok := db.(integrations.RunPlacer); ok && rp != nil {
		addSlice(rp.OpenTestRecordings())
	}
	return out
}

// mysqlNoiseKeyToClearField maps a MySQL ReqBodyNoise / userBodyNoise path to
// the ClearIDEntry field name emitted by extractMySQLClearEntriesFromMock
// ("param.<N>" for COM_STMT_EXECUTE, "lit.<N>" for COM_QUERY).
func mysqlNoiseKeyToClearField(reqType, key string) (string, bool) {
	k := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(key)), "body.")
	switch reqType {
	case comStmtExecute:
		if !strings.HasPrefix(k, "parameters.") {
			return "", false
		}
		rest := strings.TrimPrefix(k, "parameters.")
		dot := strings.IndexByte(rest, '.')
		idxStr := rest
		tail := ""
		if dot >= 0 {
			idxStr = rest[:dot]
			tail = rest[dot+1:]
		}
		idx, err := strconv.Atoi(idxStr)
		if err != nil || idx < 0 {
			return "", false
		}
		if tail != "" && tail != "value" && !strings.HasPrefix(tail, "value.") {
			return "", false
		}
		return fmt.Sprintf("param.%d", idx), true
	case comQuery:
		if !strings.HasPrefix(k, "query.literals.") {
			return "", false
		}
		rest := strings.TrimPrefix(k, "query.literals.")
		idxStr := rest
		if dot := strings.IndexByte(rest, '.'); dot >= 0 {
			idxStr = rest[:dot]
		}
		idx, err := strconv.Atoi(idxStr)
		if err != nil || idx < 0 {
			return "", false
		}
		return fmt.Sprintf("lit.%d", idx), true
	default:
		return "", false
	}
}

func mysqlUserNoiseCoversKey(userBodyNoise map[string][]string, key string) bool {
	if len(userBodyNoise) == 0 || key == "" {
		return false
	}
	low := strings.ToLower(strings.TrimSpace(key))
	bare := strings.TrimPrefix(low, "body.")
	if _, ok := userBodyNoise[low]; ok {
		return true
	}
	if _, ok := userBodyNoise[bare]; ok {
		return true
	}
	if _, ok := userBodyNoise["body."+bare]; ok {
		return true
	}
	return false
}

func mysqlUserNoiseCoversClearField(userBodyNoise map[string][]string, reqType, clearField string) bool {
	if len(userBodyNoise) == 0 || clearField == "" {
		return false
	}
	if reqType == comStmtExecute && strings.HasPrefix(clearField, "param.") {
		idx := strings.TrimPrefix(clearField, "param.")
		return mysqlUserNoiseCoversKey(userBodyNoise, "parameters."+idx+".value") ||
			mysqlUserNoiseCoversKey(userBodyNoise, "parameters."+idx)
	}
	if reqType == comQuery && strings.HasPrefix(clearField, "lit.") {
		idx := strings.TrimPrefix(clearField, "lit.")
		return mysqlUserNoiseCoversKey(userBodyNoise, "query.literals."+idx) ||
			mysqlUserNoiseCoversKey(userBodyNoise, "query")
	}
	return false
}

func mysqlStringSliceEqualBag(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	if len(a) == 1 {
		return a[0] == b[0]
	}
	counts := make(map[string]int, len(a))
	for _, s := range a {
		counts[s]++
	}
	for _, s := range b {
		n := counts[s]
		if n == 0 {
			return false
		}
		if n == 1 {
			delete(counts, s)
		} else {
			counts[s] = n - 1
		}
	}
	return len(counts) == 0
}

func mysqlValsMaskedOrObfuscated(vals []string, fakes *mocknoise.DeliveredFakes, mockNC *util.NoiseChecker) bool {
	if len(vals) == 0 {
		return false
	}
	if (fakes == nil || !fakes.HasAny()) && mockNC == nil {
		return false
	}
	for _, v := range vals {
		if v == "" {
			continue
		}
		covered := false
		if fakes != nil && fakes.HasAny() && (fakes.ContainsLiveFake(v) || fakes.IsDerivedFromLiveFake(v)) {
			covered = true
		}
		if !covered && mockNC != nil && mockNC.IsNoisy(v) {
			covered = true
		}
		if !covered {
			return false
		}
	}
	return true
}

func mysqlDiffClearFields(
	liveByField map[string][]string,
	recByField map[string][]string,
	fakes *mocknoise.DeliveredFakes,
	reqType string,
	userBodyNoise map[string][]string,
	mockNC *util.NoiseChecker,
) []string {
	var diffs []string
	for field, liveVals := range liveByField {
		recVals := recByField[field]
		if mysqlStringSliceEqualBag(liveVals, recVals) {
			continue
		}
		if mysqlUserNoiseCoversClearField(userBodyNoise, reqType, field) {
			continue
		}
		if mysqlValsMaskedOrObfuscated(liveVals, fakes, mockNC) {
			continue
		}
		diffs = append(diffs, field)
	}
	for field, recVals := range recByField {
		if _, present := liveByField[field]; present {
			continue
		}
		if len(recVals) == 0 {
			continue
		}
		if mysqlUserNoiseCoversClearField(userBodyNoise, reqType, field) {
			continue
		}
		diffs = append(diffs, field)
	}
	sort.Strings(diffs)
	return diffs
}

func mysqlStrictSortedSubset(a, b []string) bool {
	if len(a) >= len(b) {
		return false
	}
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			i++
			j++
		case a[i] > b[j]:
			j++
		default:
			return false
		}
	}
	return i == len(a)
}

// filterLearnedNoise strips from learned (m.Spec.ReqBodyNoise merged with
// sibling shape noise) any learned-mark key forbidden by Rules 1, 2, or 5 on
// candidate m for this live call. User-configured noise in userBodyNoise is
// never altered.
func (c *mysqlLearnedMarkContext) filterLearnedNoise(m *models.Mock, learned map[string][]string) map[string][]string {
	if c == nil || m == nil || len(learned) == 0 {
		return learned
	}
	recByField := c.fieldsOf(m)
	if len(recByField) == 0 && len(c.liveByField) == 0 {
		return learned
	}

	var mockNC *util.NoiseChecker
	if len(m.Noise) > 0 {
		mockNC = util.NewNoiseChecker(m.Noise)
	}

	var candDiffFields []string
	candDiffReady := false
	getCandDiffs := func() []string {
		if !candDiffReady {
			candDiffReady = true
			candDiffFields = mysqlDiffClearFields(c.liveByField, recByField, c.fakes, c.reqType, c.userBodyNoise, mockNC)
		}
		return candDiffFields
	}

	var out map[string][]string
	droppedAny := false
	for key := range learned {
		field, ok := mysqlNoiseKeyToClearField(c.reqType, key)
		if !ok {
			continue
		}
		liveVals := c.liveByField[field]
		recVals := recByField[field]
		if mysqlStringSliceEqualBag(liveVals, recVals) {
			continue
		}
		// User-configured noise in keploy.yml / console is never restricted.
		if mysqlUserNoiseCoversKey(c.userBodyNoise, key) || mysqlUserNoiseCoversClearField(c.userBodyNoise, c.reqType, field) {
			continue
		}
		// Rule 3: masked places and delivered/derived fakes stay untouched.
		if mysqlValsMaskedOrObfuscated(liveVals, c.fakes, mockNC) {
			continue
		}

		recSample := ""
		if len(recVals) > 0 {
			recSample = recVals[0]
		}
		colName := c.colNameForClearField(field)
		// Rule 5: repeating multi-distinct customer field at a learned mark is
		// refused (unless exempt by column/value class, worker/host label, or
		// incomplete statistics).
		blocked := false
		if colName == "" || !isMySQLWorkerIdentityColName(colName) {
			for _, lv := range liveVals {
				if recSample != "" && lv == recSample {
					continue
				}
				if colName != "" && integrations.IsLearnedMarkRule5Exempt(
					colName, recSample, lv, c.fakes, nil, m.Spec.ReqTimestampMock,
					integrations.AppClockNow(c.mockDb, m.Spec.ReqTimestampMock),
					integrations.MockReplaySession(c.mockDb), nil,
				) {
					continue
				}
				if c.rule5.RefusesField(m, field, recSample, lv) {
					blocked = true
					break
				}
			}
			if !blocked && len(liveVals) == 0 && recSample != "" {
				if c.rule5.RefusesField(m, field, recSample, "") {
					blocked = true
				}
			}
		}

		// Rule 1 & Rule 2: if ANY recording of the open test (unused or spent)
		// matches live on field literally with a strict subset of m's differing
		// clear fields, OR any unmarked exact recording of this live call exists
		// anywhere in the set, m may not use a learned mark on field.
		if !blocked {
			if c.anyExactInSet() {
				blocked = true
			}
		}
		if !blocked {
			mDiffs := getCandDiffs()
			for _, other := range c.allOpen {
				if other == nil || other == m {
					continue
				}
				otherFields := c.fieldsOf(other)
				if !mysqlStringSliceEqualBag(liveVals, otherFields[field]) {
					continue
				}
				var otherNC *util.NoiseChecker
				if len(other.Noise) > 0 {
					otherNC = util.NewNoiseChecker(other.Noise)
				}
				otherDiffs := mysqlDiffClearFields(c.liveByField, otherFields, c.fakes, c.reqType, c.userBodyNoise, otherNC)
				if mysqlStrictSortedSubset(otherDiffs, mDiffs) {
					blocked = true
					break
				}
			}
		}

		if blocked {
			if !droppedAny {
				droppedAny = true
				out = make(map[string][]string, len(learned)-1)
				for k2, v2 := range learned {
					if k2 != key {
						out[k2] = v2
					}
				}
			} else {
				delete(out, key)
			}
		}
	}
	if !droppedAny {
		return learned
	}
	return out
}
