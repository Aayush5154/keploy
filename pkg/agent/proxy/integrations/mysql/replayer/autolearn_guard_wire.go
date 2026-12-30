package replayer

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

type mysqlAutoLearnResult struct {
	mock                  *models.Mock
	drift                 map[string][]string
	answerWithoutLearning bool
}

func (idx *mysqlAutoLearnKnownIndex) isKnownInOtherSameStmtAnyPath(stmtKey string, scalarKeys []string, chosenKey string, ignoreOwnNames map[string]struct{}) bool {
	if idx == nil || len(scalarKeys) == 0 {
		return false
	}
	byPath := idx.stmtPathVals[stmtKey]
	if byPath == nil {
		return false
	}
	for _, byVal := range byPath {
		for _, k := range scalarKeys {
			ow, ok := byVal[k]
			if !ok || ow.count == 0 {
				continue
			}
			if !ow.ownedOnlyBy(chosenKey, ignoreOwnNames) {
				return true
			}
		}
	}
	return false
}

// pickAutoLearnMySQLDecision routes MySQL automatic noise learning through the
// shared mocknoise.EvaluateLearnGuard for both ScopeOpenTest and
// ScopePresentPause, while preserving ScopeBeforeFirstTest fail-closed (0
// builds) and MySQL-specific SQL-shape, auth, NULL, type, and nested-JSON
// identity checks.
func pickAutoLearnMySQLDecision(
	ctx context.Context,
	logger *zap.Logger,
	mockDb integrations.MockMemDb,
	gate *strictGate,
	learnScope mocknoise.LearnScope,
	pauseSched *models.WindowSchedule,
	curPauseIdx int,
	leftOut []string,
	cands []*models.Mock,
	testsOwn func(*models.Mock) bool,
	liveSQL string,
	req mysql.Request,
	decodeCtx *wire.DecodeContext,
	statementQuery func(*mysql.PacketBundle, string, uint32) (string, error),
) mysqlAutoLearnResult {
	if learnScope == mocknoise.ScopeBeforeFirstTest || integrations.LearnEnded(mockDb) ||
		gate == nil || gate.engine == nil || !gate.engine.DetectionEnabled() || gate.engine.StrictEnabled() ||
		!gate.hasLiveBody() || len(cands) == 0 || req.Header == nil {
		return mysqlAutoLearnResult{}
	}
	if learnScope == mocknoise.ScopeOpenTest && integrations.OutsideTestView(mockDb) {
		return mysqlAutoLearnResult{}
	}
	if learnScope == mocknoise.ScopePresentPause && (pauseSched == nil || curPauseIdx <= 0) {
		return mysqlAutoLearnResult{}
	}
	liveBody, ok := gate.liveRequestBody()
	if !ok || len(liveBody) == 0 || len(liveBody) > defaultAutoLearnMaxRequestBodyBytes {
		return mysqlAutoLearnResult{}
	}
	if ctx != nil && ctx.Err() != nil {
		return mysqlAutoLearnResult{}
	}
	reqType := req.Header.Type
	if reqType != comQuery && reqType != comStmtExecute {
		return mysqlAutoLearnResult{}
	}

	var (
		liveStmtID   string
		actExec      *mysql.StmtExecutePacket
		actParams    []mysql.Parameter
		liveShape    *queryShape
		liveLitKinds []autoLearnLiteralKind
	)
	switch reqType {
	case comStmtExecute:
		var okExec bool
		actExec, okExec = req.Message.(*mysql.StmtExecutePacket)
		if !okExec || actExec == nil || mysqlExecAllRecordedParamsNull(actExec) {
			return mysqlAutoLearnResult{}
		}
		liveStmtID = sqlStatementIdentity(liveSQL)
		if liveStmtID == "" {
			return mysqlAutoLearnResult{}
		}
		actParams = executeOwnParameters(actExec, gate.liveParams)
	case comQuery:
		actQP, okQ := req.Message.(*mysql.QueryPacket)
		if !okQ || actQP == nil {
			return mysqlAutoLearnResult{}
		}
		liveStmtID = sqlStatementIdentity(actQP.Query)
		if liveStmtID == "" {
			return mysqlAutoLearnResult{}
		}
		liveShape = extractQueryShape(liveStmtID)
		if liveShape == nil || !liveShape.ok {
			return mysqlAutoLearnResult{}
		}
		var okKinds bool
		liveLitKinds, okKinds = extractSQLLiteralKinds(liveStmtID)
		if !okKinds || len(liveLitKinds) != len(liveShape.literals) {
			return mysqlAutoLearnResult{}
		}
	}

	stmtKey := autoLearnStmtKey(reqType, liveStmtID)
	if reqType == comQuery && liveShape != nil {
		stmtKey = autoLearnStmtKey(comQuery, liveShape.template)
	}
	fnames := extractSQLValueFieldNames(liveSQL)
	jsonPathParamTargets, jsonPathLitTargets := extractAutoLearnJSONPathTargets(liveSQL)
	attrNames := extractLiveAttrNames(req)
	evalBaseOpts := newMySQLDynamicValBaseOpts(nil, mockDb)
	lctx := newMySQLLearnedMarkContext(mockDb, req, liveSQL, liveSQL, gate.liveParams, decodeCtx, gate.userBodyNoise)

	// isExemptSlot reports whether differing (recVal, liveVal) at path on cand
	// is already exempt (equal, PII-masked, or dynamicval VerdictAppMinted such
	// as UUID/date/timestamp) and must be stripped before ranking & persisting.
	var knownInOtherRef func(chosenMock, val string) bool
	isExemptDiff := func(cand *models.Mock, path, recVal, liveVal string) bool {
		if recVal == liveVal {
			return true
		}
		if cand == nil || path == "" {
			return false
		}
		if field, okF := mysqlNoiseKeyToClearField(reqType, path); okF {
			if mysqlRequestPlaceIsMasked(cand, field, recVal) {
				return true
			}
			if lctx != nil {
				if mysqlValsMaskedOrObfuscated([]string{liveVal}, lctx.fakes, nil) {
					return true
				}
				mockNC := mysqlMaskedNoiseChecker(cand)
				if mysqlValsMaskedOrObfuscated([]string{liveVal}, nil, mockNC) ||
					(mockNC != nil && recVal != "" && (mockNC.IsNoisy(recVal) || mockNC.IsNoisyWithin(recVal))) {
					return true
				}
			}
		}
		if knownInOtherRef != nil && (knownInOtherRef(cand.Name, liveVal) || knownInOtherRef(cand.Name, recVal)) {
			return false
		}
		colName, _ := resolveMySQLDynamicField(path, fnames, attrNames)
		opts := evalBaseOpts
		opts.RecordedAt = cand.Spec.ReqTimestampMock
		v, _ := evaluateMySQLCompoundOrIdentPairWithMode(ctx, colName, recVal, liveVal, opts, false, false, nil, nil)
		return v == dynamicval.VerdictAppMinted
	}

	// checkStruct checks whether cand shares the exact same SQL statement shape,
	// auth/WHO, parameter/literal types, NULL-ness, and JSON schema.
	// Returns (sameStmt, structOK, fastDiffPaths, newIDOnly, otherVals).
	checkStruct := func(cand *models.Mock) (sameStmt bool, structOK bool, fastPaths []string, newIDOnly bool, otherVals map[string]string) {
		if cand == nil || len(cand.Spec.MySQLRequests) != 1 || len(cand.Spec.MySQLResponses) == 0 || mysqlMockAllRecordedParamsNull(cand) {
			return false, false, nil, false, nil
		}
		switch reqType {
		case comStmtExecute:
			recBundle := &cand.Spec.MySQLRequests[0].PacketBundle
			expExec, ok := recBundle.Message.(*mysql.StmtExecutePacket)
			if !ok || expExec == nil {
				return false, false, nil, false, nil
			}
			expQ := recBundle.StoredQuery()
			if expQ == "" && statementQuery != nil {
				q, err := statementQuery(recBundle, cand.Spec.Metadata["connID"], expExec.StatementID)
				if err == nil {
					expQ = q
				}
			}
			if expQ == "" || !strings.EqualFold(sqlStatementIdentity(expQ), liveStmtID) {
				return false, false, nil, false, nil
			}
			if !isAutoLearnEligibleMock(cand) || !mysqlAutoLearnAuthMatches(mockDb, cand, decodeCtx) {
				return true, false, nil, false, nil
			}
			expCount := recordedStatementParams(recBundle, actExec, expQ, liveSQL, gate.liveParams)
			expParams := expExec.Parameters
			if expCount >= 0 && expCount < len(expParams) {
				expParams = expParams[:expCount]
			}
			if len(expParams) != len(actParams) || autoLearnExecParamsOverLimit(expParams, defaultAutoLearnMaxRequestBodyBytes) {
				return true, false, nil, false, nil
			}
			otherVals = make(map[string]string, len(expParams))
			allDiffsExempt := true
			hasDiff := false
			for i := range expParams {
				ek := classifyMySQLParamKind(expParams[i])
				ak := classifyMySQLParamKind(actParams[i])
				if ek != ak {
					return true, false, nil, false, nil
				}
				var pPath string
				switch ek {
				case autoLearnParamBytes:
					pPath = "body.parameters." + strconv.Itoa(i) + ".value.data"
				case autoLearnParamTime:
					pPath = "body.parameters." + strconv.Itoa(i) + ".value.value"
				default:
					pPath = "body.parameters." + strconv.Itoa(i) + ".value"
				}
				rRaw := autoLearnDisplayString(expParams[i].Value)
				lRaw := autoLearnDisplayString(actParams[i].Value)
				pair, pairEq, pairOneSide, pairBothDec := resolveMySQLWireStringPair(rRaw, lRaw)
				rDisp, lDisp := rRaw, lRaw
				if pairEq || pairBothDec {
					rDisp, lDisp = pair.decRec, pair.decLive
				}
				if rRaw != "" {
					otherVals[pPath] = rRaw
				}
				if !pairEq && !autoLearnParamValuesEqual(expParams[i].Value, actParams[i].Value) {
					hasDiff = true
					fastPaths = append(fastPaths, pPath)
					switch {
					case pairOneSide:
						if isMySQLUnpaddedAlnumCode(pair.rawRec) && isMySQLUnpaddedAlnumCode(pair.rawLive) {
							if !isExemptDiff(cand, pPath, pair.rawRec, pair.rawLive) {
								allDiffsExempt = false
							}
						} else {
							allDiffsExempt = false
						}
					case pairBothDec:
						if !isExemptDiff(cand, pPath, pair.decRec, pair.decLive) || !isExemptDiff(cand, pPath, pair.rawRec, pair.rawLive) {
							allDiffsExempt = false
						}
					default:
						if !isExemptDiff(cand, pPath, rDisp, lDisp) {
							allDiffsExempt = false
						}
					}
				}
				if ek == autoLearnParamBytes {
					eb, _ := expParams[i].Value.([]byte)
					ab, _ := actParams[i].Value.([]byte)
					if string(eb) != string(ab) {
						ej, eOK := gate.cachedRecJSON(cand, "parameters."+strconv.Itoa(i)+".value", string(eb))
						aj, aOK := gate.cachedLiveJSON("parameters."+strconv.Itoa(i)+".value", string(ab))
						if eOK != aOK || (eOK && !jsonContainersSameSchema(ej, aj)) {
							return true, false, nil, false, nil
						}
					}
				}
				if ek == autoLearnParamString {
					es, _ := expParams[i].Value.(string)
					as, _ := actParams[i].Value.(string)
					if es != as {
						sPair, sEq, sOneSide, _ := resolveMySQLWireStringPair(es, as)
						if sEq {
							continue
						}
						useDec := !sOneSide || (isJSONContainerString(sPair.decRec) && isJSONContainerString(sPair.decLive))
						esCheck, asCheck := sPair.rawRec, sPair.rawLive
						recCachePath := "parameters." + strconv.Itoa(i) + ".value"
						liveCachePath := "parameters." + strconv.Itoa(i) + ".value"
						if useDec {
							esCheck, asCheck = sPair.decRec, sPair.decLive
							if sPair.rDec {
								recCachePath += "#utf8"
							}
							if sPair.lDec {
								liveCachePath += "#utf8"
							}
						}
						ej, eOK := gate.cachedRecJSON(cand, recCachePath, esCheck)
						aj, aOK := gate.cachedLiveJSON(liveCachePath, asCheck)
						if eOK != aOK || (eOK && !jsonContainersSameSchema(ej, aj)) {
							return true, false, nil, false, nil
						}
					}
				}
			}
			sort.Strings(fastPaths)
			return true, true, fastPaths, hasDiff && allDiffsExempt, otherVals

		case comQuery:
			expQP, ok := cand.Spec.MySQLRequests[0].Message.(*mysql.QueryPacket)
			if !ok || expQP == nil {
				return false, false, nil, false, nil
			}
			recID := sqlStatementIdentity(expQP.Query)
			recShape := extractQueryShape(recID)
			if recShape == nil || !recShape.ok || !strings.EqualFold(recShape.template, liveShape.template) {
				return false, false, nil, false, nil
			}
			if !isAutoLearnEligibleMock(cand) || !mysqlAutoLearnAuthMatches(mockDb, cand, decodeCtx) {
				return true, false, nil, false, nil
			}
			if len(recShape.literals) != len(liveShape.literals) {
				return true, false, nil, false, nil
			}
			recLitKinds, kOK := extractSQLLiteralKinds(recID)
			if !kOK || len(recLitKinds) != len(liveLitKinds) {
				return true, false, nil, false, nil
			}
			otherVals = make(map[string]string, len(recShape.literals))
			allDiffsExempt := true
			hasDiff := false
			for i := range recLitKinds {
				if recLitKinds[i] != liveLitKinds[i] {
					return true, false, nil, false, nil
				}
				pPath := "body.query.literals." + strconv.Itoa(i)
				rUnq := unquoteSQLLiteral(recShape.literals[i])
				lUnq := unquoteSQLLiteral(liveShape.literals[i])
				if rUnq != "" {
					otherVals[pPath] = rUnq
				}
				if recShape.literals[i] != liveShape.literals[i] {
					hasDiff = true
					fastPaths = append(fastPaths, pPath)
					if !isExemptDiff(cand, pPath, rUnq, lUnq) {
						allDiffsExempt = false
					}
				}
				if recLitKinds[i] == autoLearnLitString && recShape.literals[i] != liveShape.literals[i] {
					ej, eOK := gate.cachedRecJSON(cand, "query.literals."+strconv.Itoa(i), recShape.literals[i])
					aj, aOK := gate.cachedLiveJSON("query.literals."+strconv.Itoa(i), liveShape.literals[i])
					if eOK != aOK || (eOK && !jsonContainersSameSchema(ej, aj)) {
						return true, false, nil, false, nil
					}
				}
			}
			sort.Strings(fastPaths)
			return true, true, fastPaths, hasDiff && allDiffsExempt, otherVals
		}
		return false, false, nil, false, nil
	}

	sg, hasSG := mockDb.(integrations.StagingGenerations)
	seenPtr := make(map[*models.Mock]struct{}, len(cands))
	seenName := make(map[string]struct{}, len(cands))
	hasConcurrent := false

	type preCand struct {
		lc        mocknoise.LearnCandidate
		fastPaths []string
		recOrd    int
	}
	var preCands []preCand
	var otherPauseMatch *models.Mock
	chosenReqOrdByName := make(map[string]int64, len(cands))

	for _, m := range cands {
		if m == nil {
			continue
		}
		if _, dup := seenPtr[m]; dup {
			continue
		}
		seenPtr[m] = struct{}{}
		if m.Name != "" {
			if _, dup := seenName[m.Name]; dup {
				continue
			}
			seenName[m.Name] = struct{}{}
		}
		if m.TestModeInfo.Concurrent {
			hasConcurrent = true
		}

		inScope := false
		switch learnScope {
		case mocknoise.ScopeOpenTest:
			if testsOwn != nil && testsOwn(m) && (!hasSG || m.Name == "" || !sg.MockSpent(m.Name)) {
				inScope = true
			}
		case mocknoise.ScopePresentPause:
			rp, okRP := integrations.RecordingPauseIndex(pauseSched, m)
			if okRP && rp == curPauseIdx && !isMySQLOutsideMockUsed(mockDb, m.Name) {
				inScope = true
			} else if okRP && rp > 0 && rp != curPauseIdx && otherPauseMatch == nil {
				// Check if another pause recorded this plain word with the exact
				// same rest (exempt new ID/date aside).
				if sameStmt, structOK, fp, newIDOnly, _ := checkStruct(m); sameStmt && structOK && (len(fp) == 0 || newIDOnly) {
					otherPauseMatch = m
				}
			}
		}
		if !inScope {
			continue
		}

		sameStmt, structOK, fp, newIDOnly, otherVals := checkStruct(m)
		if !sameStmt {
			continue
		}
		if !structOK {
			preCands = append(preCands, preCand{
				lc:     mocknoise.LearnCandidate{Mock: m, IdentityChanged: true},
				recOrd: len(preCands),
			})
			continue
		}
		recBody, recOK := gate.recordedBody(m)
		if !recOK || len(recBody) == 0 || len(recBody) > defaultAutoLearnMaxRequestBodyBytes {
			continue
		}
		if m.Name != "" && !m.Spec.ReqTimestampMock.IsZero() {
			chosenReqOrdByName[m.Name] = m.Spec.ReqTimestampMock.UnixNano()
		}
		recJSON, _ := gate.recordedJSONBody(m)
		preCands = append(preCands, preCand{
			lc: mocknoise.LearnCandidate{
				Mock:           m,
				RecordedBody:   recBody,
				RecordedJSON:   recJSON,
				NewIDOnlyMatch: newIDOnly,
				OtherFieldVals: otherVals,
			},
			fastPaths: fp,
			recOrd:    len(preCands),
		})
	}

	// Early exit BEFORE building known-value index when no in-scope candidates
	// exist or a concurrent neighbour is present.
	if hasConcurrent || len(preCands) == 0 {
		return mysqlAutoLearnResult{}
	}
	hasValidCand := false
	for _, pc := range preCands {
		if !pc.lc.IdentityChanged {
			hasValidCand = true
			break
		}
	}
	if !hasValidCand {
		return mysqlAutoLearnResult{}
	}

	// Preserve MySQL's same-field-set text/JSON overlap preference (e.g.
	// learn.whotext reversed order) by ordering equal-diff-set candidates with
	// higher overlap score earlier while keeping recorded order on ties.
	if len(preCands) > 1 {
		minFast := -1
		for _, pc := range preCands {
			if pc.lc.IdentityChanged {
				continue
			}
			if minFast < 0 || len(pc.fastPaths) < minFast {
				minFast = len(pc.fastPaths)
			}
		}
		if minFast > 0 {
			var baseFP []string
			allSameMin := true
			minCount := 0
			for _, pc := range preCands {
				if pc.lc.IdentityChanged || len(pc.fastPaths) != minFast {
					continue
				}
				minCount++
				if baseFP == nil {
					baseFP = pc.fastPaths
				} else if !slices.Equal(baseFP, pc.fastPaths) {
					allSameMin = false
					break
				}
			}
			if allSameMin && minCount > 1 {
				scores := make([]int, len(preCands))
				for i, pc := range preCands {
					if !pc.lc.IdentityChanged && len(pc.fastPaths) == minFast {
						scores[i] = autoLearnSameFieldOverlapScore(gate, pc.lc.Mock, pc.fastPaths)
					}
				}
				order := make([]int, len(preCands))
				for i := range order {
					order[i] = i
				}
				sort.SliceStable(order, func(i, j int) bool {
					return scores[order[i]] > scores[order[j]]
				})
				reordered := make([]preCand, len(preCands))
				for i, idxPos := range order {
					reordered[i] = preCands[idxPos]
				}
				preCands = reordered
			}
		}
	}

	learnCands := make([]mocknoise.LearnCandidate, len(preCands))
	for i, pc := range preCands {
		learnCands[i] = pc.lc
	}

	// Build or reuse the per-set cached known-value index and dynamicval origin index.
	idx := getOrBuildMySQLAutoLearnIndex(ctx, mockDb)
	if idx == nil || idx.incomplete {
		reason := "mysql known-value index incomplete or over size limit"
		if idx != nil && idx.incompleteReason != "" {
			reason = idx.incompleteReason
		}
		noticeMySQLAutoLearnIncompleteOnce(logger, mockDb, reason)
		return mysqlAutoLearnResult{}
	}
	if idx.skippedBodies > 0 {
		noticeMySQLAutoLearnSkippedBodyOnce(logger, mockDb, idx.skippedBodies, idx.skippedBodyNotice)
	}
	_, inboundIdx, dvComplete := integrations.DynamicValOriginIndex(mockDb)
	if !dvComplete {
		noticeMySQLAutoLearnIncompleteOnce(logger, mockDb, "recorded set origin index incomplete or has skipped bodies")
		return mysqlAutoLearnResult{}
	}
	inboundKS, inboundUnread := integrations.InboundOriginOf(mockDb)
	dvOpts := integrations.DynamicValOptions(mockDb, preCands[0].lc.Mock.Spec.ReqTimestampMock)
	if inboundUnread || len(dvOpts.SkippedBodies) > 0 {
		dvOpts.IndexIncomplete = true
	}

	decodeBodyMap := func(raw []byte) (map[string]any, bool) {
		if len(raw) == 0 {
			return nil, false
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil || doc == nil {
			return nil, false
		}
		return doc, true
	}

	extractLeafVals := func(body []byte, paths []string) (map[string]string, bool) {
		doc, okDoc := decodeBodyMap(body)
		if !okDoc {
			return nil, false
		}
		out := make(map[string]string, len(paths))
		for _, p := range paths {
			dotted := strings.TrimPrefix(p, "body.")
			v, _, found := unwrapAutoLearnTypedEnvelope(doc, dotted)
			if !found {
				return nil, false
			}
			readings := mysqlWireStringReadings(v)
			out[p] = autoLearnDisplayString(readings[len(readings)-1])
		}
		return out, true
	}

	ownScopeNames := make(map[string]struct{}, len(preCands))
	ownRecVals := make(map[string]map[string]struct{}, len(preCands))
	if learnScope == mocknoise.ScopeOpenTest {
		// Include ALL recordings owned by the open test (including already-spent
		// ones from earlier calls of the same test) so multi-row sibling items
		// sharing one test-owned identifier stay recognized as this test's own.
		if ol, ok := mockDb.(integrations.OwnedLister); ok && ol != nil {
			if _, owned, has := ol.OwnedRecordings(); has {
				for _, om := range owned {
					if om != nil && om.Name != "" {
						ownScopeNames[om.Name] = struct{}{}
					}
				}
			}
		}
		for _, m := range cands {
			if m != nil && m.Name != "" && testsOwn != nil && testsOwn(m) {
				ownScopeNames[m.Name] = struct{}{}
			}
		}
		for _, pc := range preCands {
			if pc.lc.Mock != nil && pc.lc.Mock.Name != "" {
				ownScopeNames[pc.lc.Mock.Name] = struct{}{}
				if len(pc.lc.OtherFieldVals) > 0 {
					vs := make(map[string]struct{}, len(pc.lc.OtherFieldVals))
					for _, v := range pc.lc.OtherFieldVals {
						vs[v] = struct{}{}
					}
					ownRecVals[pc.lc.Mock.Name] = vs
				}
			}
		}
	}

	knownInOther := func(chosenMock, val string) bool {
		keys := autoLearnScalarKeys(val)
		if ts, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(val)); err == nil {
			keys = append(keys, autoLearnScalarKeys(ts)...)
		}
		// When checking chosenMock's own recorded value inside an open test,
		// ignore sibling mocks owned by the same open test (e.g. multiple order
		// items sharing one order_no in the same test), while still refusing
		// any value recorded in another test or pause.
		var ignoreOwn map[string]struct{}
		if learnScope == mocknoise.ScopeOpenTest && len(ownScopeNames) > 1 {
			if vs, ok := ownRecVals[chosenMock]; ok {
				if _, isOwnRec := vs[val]; isOwnRec {
					ignoreOwn = ownScopeNames
				}
			}
		}
		if idx.isKnownInOtherSameStmtAnyPath(stmtKey, keys, chosenMock, ignoreOwn) {
			return true
		}
		if mocknoise.LooksLikeIDValue(val) && idx.isKnownIDInOtherAnyStmt(keys, chosenMock, ignoreOwn) {
			return true
		}
		if idx.isKnownInEarlierResponse(keys, chosenMock, chosenReqOrdByName[chosenMock]) {
			return true
		}
		if inboundIdx != nil && inboundIdx.HasAnyInboundFieldValue(val) {
			return true
		}
		return false
	}
	knownInOtherRef = knownInOther

	step2RefusesID := func(cand *models.Mock, path, recVal, liveVal string) bool {
		if cand == nil || lctx == nil || lctx.rule5 == nil {
			return true
		}
		field, okF := mysqlNoiseKeyToClearField(reqType, path)
		if !okF {
			return true
		}
		return lctx.rule5.RefusesField(cand, field, recVal, liveVal)
	}

	extraForbidden := func(path string) bool {
		colName, _ := resolveMySQLDynamicField(path, fnames, attrNames)
		if mocknoise.IsForbiddenLearnField(colName) || isMySQLIdentityFieldName(colName) {
			return true
		}
		if len(jsonPathParamTargets) > 0 {
			if rest, okP := strings.CutPrefix(path, "body.parameters."); okP {
				if dot := strings.IndexByte(rest, '.'); dot > 0 {
					if idxPos, err := strconv.Atoi(rest[:dot]); err == nil {
						if jp, hasJP := jsonPathParamTargets[idxPos]; hasJP && (mocknoise.IsForbiddenLearnField(jp) || isMySQLJSONPathIdentity(jp)) {
							return true
						}
					}
				}
			}
		}
		if len(jsonPathLitTargets) > 0 {
			if rest, okL := strings.CutPrefix(path, "body.query.literals."); okL {
				idxStr := rest
				if dot := strings.IndexByte(rest, '.'); dot > 0 {
					idxStr = rest[:dot]
				}
				if idxPos, err := strconv.Atoi(idxStr); err == nil {
					if jp, hasJP := jsonPathLitTargets[idxPos]; hasJP && (mocknoise.IsForbiddenLearnField(jp) || isMySQLJSONPathIdentity(jp)) {
						return true
					}
				}
			}
		}
		return false
	}

	normalizePath := func(p string) (string, bool) {
		if !isMySQLAutoLearnValuePath(reqType, p) {
			return "", false
		}
		if autoLearnPathHasRegexGuard(gate.userBodyNoise, p) {
			return "", false
		}
		return p, true
	}

	// Build effective user noise including leftOut so EvaluateLearnGuard never
	// marks left-out or user-configured paths.
	effUserNoise := gate.userBodyNoise
	if len(leftOut) > 0 {
		effUserNoise = make(map[string][]string, len(gate.userBodyNoise)+len(leftOut))
		for k, v := range gate.userBodyNoise {
			effUserNoise[k] = v
		}
		for _, p := range leftOut {
			effUserNoise[p] = []string{}
		}
	}

	setGen, _ := integrations.RecordedSetGenOf(mockDb)
	dec := mocknoise.EvaluateLearnGuard(mocknoise.LearnGuardRequest{
		Engine:              gate.engine,
		Kind:                models.MySQL,
		ShapeKey:            stmtKey,
		SetGen:              setGen,
		Scope:               learnScope,
		LearnEnded:          integrations.LearnEnded(mockDb),
		HasConcurrent:       hasConcurrent,
		LiveBody:            liveBody,
		UserNoise:           effUserNoise,
		Origin:              dvOpts,
		Inbound:             inboundKS,
		KnownInOther:        knownInOther,
		OtherPauseMatch:     otherPauseMatch,
		Step2RefusesIDField: step2RefusesID,
		IsExemptDiff:        isExemptDiff,
		NormalizePath:       normalizePath,
		ExtraForbidden:      extraForbidden,
		ExtractLeafVals:     extractLeafVals,
		Candidates:          learnCands,
	})

	if !dec.Allowed {
		if dec.AnswerWithoutLearning != nil {
			return mysqlAutoLearnResult{
				mock:                  dec.AnswerWithoutLearning,
				answerWithoutLearning: true,
			}
		}
		return mysqlAutoLearnResult{}
	}
	if dec.Chosen == nil || len(dec.Drift) == 0 {
		return mysqlAutoLearnResult{}
	}

	// Final MySQL-specific per-mock checks: regex guards on chosen mock,
	// short inbound values on resolved SQL columns, and nested JSON identity
	// keys/values inside string JSON parameters.
	if mysqlAutoLearnPostGuardRefuses(mockDb, gate, idx, inboundIdx, fnames, attrNames, dec.Chosen, dec.SortedPaths, stmtKey, learnScope) {
		return mysqlAutoLearnResult{}
	}

	mocknoise.EmitLearnNoticeOnce(logger, setGen, models.MySQL, stmtKey, dec.Chosen.Name, dec.SortedPaths)
	return mysqlAutoLearnResult{
		mock:  dec.Chosen,
		drift: dec.Drift,
	}
}

func mysqlAutoLearnPostGuardRefuses(
	mockDb integrations.MockMemDb,
	gate *strictGate,
	idx *mysqlAutoLearnKnownIndex,
	inboundIdx interface {
		HasInboundFieldValue(fieldName, val string) bool
		HasAnyInboundFieldValue(val string) bool
	},
	fnames sqlFieldNames,
	attrNames []string,
	chosen *models.Mock,
	diffPaths []string,
	stmtKey string,
	learnScope mocknoise.LearnScope,
) bool {
	if gate == nil || chosen == nil || len(diffPaths) == 0 {
		return true
	}
	for _, p := range diffPaths {
		if autoLearnPathHasRegexGuard(chosen.Spec.ReqBodyNoise, p) {
			return true
		}
	}
	liveMap, ok := gate.liveBodyMapFor(chosen)
	if !ok || liveMap == nil {
		return true
	}
	recMap, _ := gate.recBodyMapFor(chosen)
	chosenKey := chosen.Name
	var chosenReqOrd int64
	if !chosen.Spec.ReqTimestampMock.IsZero() {
		chosenReqOrd = chosen.Spec.ReqTimestampMock.UnixNano()
	}
	dvOpts := integrations.DynamicValOptions(mockDb, chosen.Spec.ReqTimestampMock)

	checkNestedLeaf := func(path, fieldName string, lv, rv any) bool {
		if mocknoise.IsForbiddenLearnField(fieldName) || isMySQLIdentityFieldName(fieldName) {
			return true
		}
		lsv := autoLearnDisplayString(lv)
		rsv := autoLearnDisplayString(rv)
		if isAutoLearnRedactedPlaceholder(lsv) || isAutoLearnRedactedPlaceholder(rsv) {
			return true
		}
		if isMySQLWHOPrefixedIDValue(lsv) || isMySQLWHOPrefixedIDValue(rsv) {
			return true
		}
		for _, sv := range []string{lsv, rsv} {
			if sv == "" {
				continue
			}
			if dvOpts.IsKnownValueAt != nil && dvOpts.IsKnownValueAt(sv, chosen.Spec.ReqTimestampMock) {
				return true
			} else if dvOpts.IsKnownValue != nil && dvOpts.IsKnownValue(sv) {
				return true
			}
			if inboundIdx != nil && ((fieldName != "" && inboundIdx.HasInboundFieldValue(fieldName, sv)) || inboundIdx.HasAnyInboundFieldValue(sv)) {
				return true
			}
		}
		if idx != nil {
			if idx.isKnownInEarlierResponse(autoLearnScalarKeys(lv), chosenKey, chosenReqOrd) ||
				idx.isKnownInEarlierResponse(autoLearnScalarKeys(rv), chosenKey, chosenReqOrd) {
				return true
			}
			if learnScope == mocknoise.ScopePresentPause || mocknoise.LooksLikeIDValue(lsv) || mocknoise.LooksLikeIDValue(rsv) {
				if idx.isKnownInOtherSameStmt(stmtKey, path, autoLearnScalarKeys(lv), chosenKey) ||
					idx.isKnownInOtherSameStmt(stmtKey, path, autoLearnScalarKeys(rv), chosenKey) {
					return true
				}
			}
		}
		return false
	}

	for _, p := range diffPaths {
		dotted := strings.TrimPrefix(p, "body.")
		v, logicalPath, found := unwrapAutoLearnTypedEnvelope(liveMap, dotted)
		if !found {
			return true
		}
		liveReadings := mysqlWireStringReadings(v)
		v = liveReadings[len(liveReadings)-1]
		colName, _ := resolveMySQLDynamicField(logicalPath, fnames, attrNames)
		for _, lr := range liveReadings {
			if sv := autoLearnDisplayString(lr); sv != "" && (isAutoLearnRedactedPlaceholder(sv) || isMySQLWHOPrefixedIDValue(sv)) {
				return true
			}
		}
		var rv any
		var recReadings []any
		var rFound bool
		if recMap != nil {
			rv, _, rFound = unwrapAutoLearnTypedEnvelope(recMap, dotted)
			if rFound {
				recReadings = mysqlWireStringReadings(rv)
				for _, rr := range recReadings {
					if rsv := autoLearnDisplayString(rr); rsv != "" && (isAutoLearnRedactedPlaceholder(rsv) || isMySQLWHOPrefixedIDValue(rsv)) {
						return true
					}
				}
				rv = recReadings[len(recReadings)-1]
			}
		}
		if inboundIdx != nil {
			for _, lr := range liveReadings {
				if sv := autoLearnDisplayString(lr); sv != "" && ((colName != "" && inboundIdx.HasInboundFieldValue(colName, sv)) || inboundIdx.HasAnyInboundFieldValue(sv)) {
					return true
				}
			}
			for _, rr := range recReadings {
				if rsv := autoLearnDisplayString(rr); rsv != "" && ((colName != "" && inboundIdx.HasInboundFieldValue(colName, rsv)) || inboundIdx.HasAnyInboundFieldValue(rsv)) {
					return true
				}
			}
		}
		if len(liveReadings) > 1 || len(recReadings) > 1 {
			for _, rVal := range append(append([]any(nil), liveReadings...), recReadings...) {
				sv := autoLearnDisplayString(rVal)
				if sv == "" {
					continue
				}
				if dvOpts.IsKnownValueAt != nil && dvOpts.IsKnownValueAt(sv, chosen.Spec.ReqTimestampMock) {
					return true
				} else if dvOpts.IsKnownValue != nil && dvOpts.IsKnownValue(sv) {
					return true
				}
			}
		}
		if idx != nil {
			for _, lr := range liveReadings {
				if idx.isKnownInEarlierResponse(autoLearnScalarKeys(lr), chosenKey, chosenReqOrd) {
					return true
				}
			}
			for _, rr := range recReadings {
				if idx.isKnownInEarlierResponse(autoLearnScalarKeys(rr), chosenKey, chosenReqOrd) {
					return true
				}
			}
		}
		if rFound {
			if rsv := autoLearnDisplayString(rv); isMySQLWHOPrefixedIDValue(rsv) {
				return true
			}
		}
		if raw, isStr := v.(string); isStr {
			trimmed := strings.TrimSpace(raw)
			if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
				dec := json.NewDecoder(strings.NewReader(trimmed))
				dec.UseNumber()
				var liveJSON any
				if err := dec.Decode(&liveJSON); err == nil {
					var recJSON any
					if rFound {
						if rStr, rIsStr := rv.(string); rIsStr {
							rDec := json.NewDecoder(strings.NewReader(strings.TrimSpace(rStr)))
							rDec.UseNumber()
							_ = rDec.Decode(&recJSON)
						}
					}
					if jsonContainsMySQLIdentityKey(liveJSON, false, colName, 0) ||
						jsonContainsMySQLIdentityKey(recJSON, false, colName, 0) {
						return true
					}
					hit := false
					var walkDiff func(prefix string, ancID bool, parentKey, keyName string, lv, rv any, depth int)
					walkDiff = func(prefix string, ancID bool, parentKey, keyName string, lv, rv any, depth int) {
						if hit {
							return
						}
						if depth > autoLearnMaxJSONDepth {
							hit = true
							return
						}
						switch lx := lv.(type) {
						case map[string]any:
							rx, _ := rv.(map[string]any)
							nextAnc := ancID || isMySQLIdentityEntityName(keyName)
							for k, le := range lx {
								walkDiff(prefix+"."+k, nextAnc, keyName, k, le, rx[k], depth+1)
							}
						case []any:
							rx, _ := rv.([]any)
							for i, le := range lx {
								var re any
								if i < len(rx) {
									re = rx[i]
								}
								walkDiff(prefix+".*", ancID, parentKey, keyName, le, re, depth+1)
							}
						default:
							if !autoLearnScalarEqual(lv, rv) {
								if isMySQLNestedIdentityKey(parentKey, keyName) || (ancID && isMySQLIdentityLeafName(keyName)) {
									hit = true
									return
								}
								if checkNestedLeaf(prefix, keyName, lv, rv) {
									hit = true
								}
							}
						}
					}
					walkDiff(logicalPath, false, "", colName, liveJSON, recJSON, 0)
					if hit {
						return true
					}
				}
			}
		}
	}
	return false
}

// isMySQLWHOPrefixedIDValue reports whether s is an identifier-shaped value
// whose leading prefix before '-', '_', or ':' belongs to the shared WHO
// identity vocabulary (e.g. "cust-24567", "acct-2002", "user-4711",
// "tenant-99"), while permitting non-WHO prefixes such as "ord-001",
// "job-4711", and "run-99999".
func isMySQLWHOPrefixedIDValue(s string) bool {
	s = strings.TrimSpace(unquoteSQLLiteral(strings.TrimSpace(s)))
	if s == "" || !mocknoise.LooksLikeIDValue(s) {
		return false
	}
	sep := strings.IndexAny(s, "-_:")
	if sep <= 0 || sep >= len(s)-1 {
		return false
	}
	prefix := s[:sep]
	return mocknoise.IsWHOField(prefix)
}

// mysqlDetectUnclearIsScalarWHO reports whether an unmarked VerdictUnclear pick
// during an active noise-detection learning pass differs on a scalar WHO SQL
// column (such as partner/customer/tenant). JSON container columns (such as
// profile='{"id":7,"event_id":"<uuid>"}') return false so an inner exempt UUID
// continues to serve without writing a blanket mark.
func mysqlDetectUnclearIsScalarWHO(gate *strictGate, mock *models.Mock, unclearPath, liveSQL string) bool {
	if gate == nil || mock == nil || unclearPath == "" || liveSQL == "" {
		return false
	}
	colName, _ := resolveMySQLDynamicField(unclearPath, extractSQLValueFieldNames(liveSQL), nil)
	if colName == "" || !mocknoise.IsWHOField(colName) {
		return false
	}
	if liveMap, ok := gate.liveBodyMapFor(mock); ok && liveMap != nil {
		dotted := strings.TrimPrefix(unclearPath, "body.")
		if v, _, found := unwrapAutoLearnTypedEnvelope(liveMap, dotted); found {
			for _, lr := range mysqlWireStringReadings(v) {
				if s := unquoteSQLLiteral(autoLearnDisplayString(lr)); isJSONContainerString(s) {
					return false
				}
			}
		}
	}
	return true
}
