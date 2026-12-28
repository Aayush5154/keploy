package generic

import (
	"context"
	"strconv"
	"strings"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
)

const genericShapeBucketMinPool = 16

func formatGenericShapeBucketViewTag(prefix string, lists ...[]*models.Mock) string {
	var b strings.Builder
	b.WriteString(prefix)
	for _, list := range lists {
		b.WriteByte('|')
		b.WriteString(strconv.Itoa(len(list)))
		if len(list) > 0 {
			if list[0] != nil {
				b.WriteByte(':')
				b.WriteString(list[0].Name)
			}
			if len(list) > 1 && list[len(list)-1] != nil {
				b.WriteByte(':')
				b.WriteString(list[len(list)-1].Name)
			}
		}
	}
	return b.String()
}

// getOrBuildGenericShapeBucketIndex builds or fetches the shared view-scoped
// ShapeBucketIndex for live over lists. A 1-slot leader-local memo avoids
// parsing each mock twice between IsHidden and Extract.
func getOrBuildGenericShapeBucketIndex(
	ctx context.Context,
	db integrations.MockMemDb,
	viewTag string,
	live GenericShapeBucketLive,
	filterFn func(*models.Mock) bool,
	lists ...[]*models.Mock,
) (*integrations.ShapeBucketIndex, bool) {
	if db == nil || live.ShapeKey == "" {
		return nil, false
	}
	if recGen, okRec := integrations.RecordedSetGenOf(db); !okRec || recGen == 0 || !integrations.KeptGeneration(recGen) {
		return nil, false
	}
	var (
		memoMock   *models.Mock
		memoShape  string
		memoExt    integrations.ShapeBucketExtracted
		memoParsed bool
	)
	evalMemo := func(m *models.Mock) (string, integrations.ShapeBucketExtracted, bool) {
		if m != memoMock {
			memoMock = m
			memoShape, memoExt, memoParsed = extractGenericShapeBucketMockWithShape(m)
		}
		return memoShape, memoExt, memoParsed
	}

	idx, _, err := integrations.GetOrBuildShapeBucketIndex(ctx, db, integrations.ShapeBucketConfig{
		Kind:    models.GENERIC,
		SubKind: genericShapeBucketSubKind,
		IsWrite: live.IsWrite,
		// SQL Server reads with only a new UUID are answered by 3.13.23
		// (200/200 in both states), so keep UUID slots unsafe on TDS reads
		// while preserving safe refusal on plain numbers, text, and extra
		// changed values.
		UUIDUnsafeInView: live.IsTDS && !live.IsWrite,
		Shape:            live.ShapeKey,
		ViewTag:          viewTag,
		Stream: func(sctx context.Context, visit func(*models.Mock) bool) error {
			for _, list := range lists {
				for i, m := range list {
					if i&255 == 0 && sctx != nil && sctx.Err() != nil {
						return sctx.Err()
					}
					if m == nil {
						continue
					}
					if filterFn != nil && !filterFn(m) {
						continue
					}
					if !visit(m) {
						return nil
					}
				}
			}
			return nil
		},
		IsHidden: func(m *models.Mock) bool {
			sh, _, parsed := evalMemo(m)
			// Skip recordings that cleanly parsed to a provably different shape.
			// Noisy, opaque, or unparsed mocks stay visible as Undecided=true.
			return parsed && sh != live.ShapeKey
		},
		Extract: func(m *models.Mock) integrations.ShapeBucketExtracted {
			_, ext, _ := evalMemo(m)
			return ext
		},
	})
	if err != nil || idx == nil || !idx.Complete || idx.Truncated {
		return nil, false
	}
	return idx, true
}

func makeGenericShapeBucketQueryOpts(
	ctx context.Context,
	db integrations.MockMemDb,
	baseOpts dynamicval.Options,
	loginHash uint64,
	presentPauseOnly bool,
) integrations.ShapeBucketQueryOpts {
	now := baseOpts.Now
	if now.IsZero() && db != nil {
		now = integrations.AppClockNow(db, time.Now())
	}
	appZone := baseOpts.AppZone
	if appZone == nil {
		appZone = integrations.AppZoneOf(ctx)
	}
	var curPause int
	var hasPause bool
	if db != nil {
		root := unwrapGenericBaseDB(db)
		if root == nil {
			root = db
		}
		curPause, _, hasPause = integrations.CurrentPauseIndex(root)
	}
	return integrations.ShapeBucketQueryOpts{
		Now:              now,
		AppZone:          appZone,
		LoginHash:        loginHash,
		CurPause:         curPause,
		HasCurPause:      hasPause,
		PresentPauseOnly: presentPauseOnly,
		BaseDynamicOpts:  baseOpts,
	}
}

func resolveGenericPoolIdxByName(
	pool []*models.Mock,
	byName *map[string]int,
	recIdx uint32,
	name string,
) int {
	if int(recIdx) < len(pool) && pool[recIdx] != nil && pool[recIdx].Name == name {
		return int(recIdx)
	}
	if *byName == nil {
		m := make(map[string]int, len(pool))
		for i, mk := range pool {
			if mk != nil && mk.Name != "" {
				if _, exists := m[mk.Name]; !exists {
					m[mk.Name] = i
				}
			}
		}
		*byName = m
	}
	if idx, ok := (*byName)[name]; ok {
		return idx
	}
	return -1
}

// tryGenericShapeBucketDynamicPreFilter narrows or O(1)-refuses large pools in
// findDynamicValMatchOutcomeInternalWithHintsServedBucket before scanning all
// recordings. Returns (handled=true, nil) on proved NeverRecorded,
// (handled=true, idxs) when narrowed to a small candidate slice, or
// (handled=false, nil) to continue on the normal path.
func tryGenericShapeBucketDynamicPreFilter(
	ctx context.Context,
	db integrations.MockMemDb,
	tcsMocks []*models.Mock,
	reqBuffs [][]byte,
	liveBytes []byte,
	livePrep *preparedGenericPayload,
	baseOpts dynamicval.Options,
	allowOutside bool,
	scopeHasBindings bool,
	servedFn func(*models.Mock) bool,
) (handled bool, narrowIdxs []int) {
	if outsideRuleABypassFastPathForTest.Load() || db == nil || len(tcsMocks) < genericShapeBucketMinPool {
		return false, nil
	}
	if scopeHasBindings || baseOpts.IsInboundPair != nil || livePrep == nil {
		return false, nil
	}
	// Restrict to outside/background pools (servedFn != nil or OutsideTestView)
	// so own-test unbound INSERT-then-SELECT heuristics stay untouched.
	if servedFn == nil && !integrations.OutsideTestView(db) {
		return false, nil
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuffs, liveBytes, livePrep, 0)
	if !ok {
		return false, nil
	}
	tag := "dyn:ao=" + strconv.FormatBool(allowOutside)
	viewTag := formatGenericShapeBucketViewTag(tag, tcsMocks)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, db, viewTag, live, nil, tcsMocks)
	if !okIdx {
		return false, nil
	}
	qOpts := makeGenericShapeBucketQueryOpts(ctx, db, baseOpts, live.LoginHash, false)
	res := idx.Query(live.Slots, qOpts)
	if res.UseSlowPath || res.GiantBucket {
		return false, nil
	}
	if res.NeverRecorded {
		return true, nil
	}
	if len(res.Candidates) == 0 {
		return true, nil
	}
	var byName map[string]int
	out := make([]int, 0, len(res.Candidates))
	for _, ri := range res.Candidates {
		pos := resolveGenericPoolIdxByName(tcsMocks, &byName, ri, idx.RecName(ri))
		if pos >= 0 {
			out = append(out, pos)
		}
	}
	if len(out) == 0 {
		return false, nil
	}
	return true, out
}

// tryGenericShapeBucketOutsideWrite handles O(1) safe-slot refusal and
// giant-bucket ClaimNextOrdered for outside changed writes before running the
// per-group loop in matchOutsideChangedWritePool.
func tryGenericShapeBucketOutsideWrite(
	ctx context.Context,
	mockDb integrations.MockMemDb,
	reqBuff [][]byte,
	liveRaw []byte,
	livePrep *preparedGenericPayload,
	pool []*models.Mock,
	includeSpentBg bool,
	inOpenTest bool,
	atAppStart bool,
	scopeTag string,
	extraTag string,
	echo *genericDynamicEchoState,
	echoEpoch uint64,
	scopeKey genericDynamicScopeKey,
	hasScope bool,
	baseOpts dynamicval.Options,
	cache *genericOutsideCache,
	isUsed func(*models.Mock) bool,
) (handled bool, matched *models.Mock, refusePause bool, bindings []genericDynamicBinding) {
	if outsideRuleABypassFastPathForTest.Load() || mockDb == nil || livePrep == nil {
		return false, nil, false, nil
	}
	if baseOpts.IsInboundPair != nil || (echo != nil && echo.hasBindings(scopeKey, hasScope)) {
		return false, nil, false, nil
	}
	var spentBg []*models.Mock
	if includeSpentBg {
		spentBg = integrations.SpentBackground(mockDb, models.GENERIC)
	}
	if len(pool)+len(spentBg) < genericShapeBucketMinPool {
		return false, nil, false, nil
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuff, liveRaw, livePrep, 0)
	if !ok || !live.IsWrite {
		return false, nil, false, nil
	}
	eligible := func(m *models.Mock) bool {
		if m == nil || len(m.Spec.GenericRequests) == 0 {
			return false
		}
		return genericOutsideMockBelongsToNoTest(mockDb, m) || (inOpenTest && integrations.InBackground(mockDb, m.Name))
	}
	tag := "ow:" + scopeTag + ":" + extraTag + ":open=" + strconv.FormatBool(inOpenTest)
	viewTag := formatGenericShapeBucketViewTag(tag, pool, spentBg)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, mockDb, viewTag, live, eligible, pool, spentBg)
	if !okIdx {
		return false, nil, false, nil
	}
	presentOnly := !inOpenTest && !atAppStart
	qOpts := makeGenericShapeBucketQueryOpts(ctx, mockDb, baseOpts, live.LoginHash, presentOnly)
	res := idx.Query(live.Slots, qOpts)
	if res.UseSlowPath {
		return false, nil, false, nil
	}
	if res.NeverRecorded {
		// In open tests, a cohort with zero visible mocks in the pool is simply
		// empty; only refusePause when the cohort has at least 1 recording or
		// a safe non-date value mismatch was proved.
		if idx.NumRecs == 0 {
			return false, nil, false, nil
		}
		return true, nil, true, nil
	}
	liveHasDate := false
	for p := range live.Slots {
		if idx.PosIsDate(p) {
			liveHasDate = true
			break
		}
	}

	allMocks := pool
	if len(spentBg) > 0 {
		allMocks = make([]*models.Mock, 0, len(pool)+len(spentBg))
		allMocks = append(allMocks, pool...)
		allMocks = append(allMocks, spentBg...)
	}
	var byName map[string]int

	if !res.GiantBucket {
		if liveHasDate && len(res.Candidates) > 0 {
			// Candidates are ordered by (login -> DateZoneRank -> pause -> recIdx).
			// If the best-ranked date candidate mismatches the clock (e.g. a
			// never-recorded 2019 date), refuse immediately in both gap and open states.
			limit := 1
			if live.LoginHash != 0 && len(res.Candidates) > 1 {
				limit = min(len(res.Candidates), 3)
			}
			allBadDate := true
			for ci := 0; ci < limit; ci++ {
				ri := res.Candidates[ci]
				pos := resolveGenericPoolIdxByName(allMocks, &byName, ri, idx.RecName(ri))
				if pos < 0 || allMocks[pos] == nil {
					allBadDate = false
					break
				}
				if !genericCandidateDateMismatchesClock(idx, allMocks[pos], live, qOpts) {
					allBadDate = false
					break
				}
			}
			if allBadDate {
				return true, nil, true, nil
			}
		}
		return false, nil, false, nil
	}

	// Giant bucket (e.g. 6,000 bare-receipt UUID or TDS receipt writes):
	// claim the next unspent recording via ClaimNextOrdered (1 visit/caller).
	var wonMock *models.Mock
	var wonBindings []genericDynamicBinding
	var refuseBadDate bool
	var badDateChecks int

	isNameSpent := func(name string) bool {
		if name == "" {
			return false
		}
		if cache != nil && (cache.isDeleted(name) || cache.isUsed(name)) {
			return true
		}
		return integrations.OutsideUsedBetween(mockDb, name) || integrations.IsOutsidePoolUsed(mockDb, name)
	}
	tryClaim := func(recIdx uint32, name string, _ integrations.ShapeBucketRecMeta) (integrations.ShapeBucketClaimStatus, error) {
		pos := resolveGenericPoolIdxByName(allMocks, &byName, recIdx, name)
		if pos < 0 {
			return integrations.ShapeBucketClaimAlreadySpent, nil
		}
		cand := allMocks[pos]
		if cand == nil || isUsed(cand) {
			return integrations.ShapeBucketClaimAlreadySpent, nil
		}
		if liveHasDate && genericCandidateDateMismatchesClock(idx, cand, live, qOpts) {
			badDateChecks++
			maxChecks := 1
			if live.LoginHash != 0 {
				maxChecks = 3
			}
			if badDateChecks >= maxChecks {
				refuseBadDate = true
				return integrations.ShapeBucketClaimStop, nil
			}
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		recPrep := echo.getOrPrepareCandidate(cand, echoEpoch)
		if recPrep == nil {
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		noteGenericCandidateVisitForTest()
		opts := baseOpts
		opts.RecordedAt = cand.Spec.ReqTimestampMock
		work := 0
		mres := matchGenericDynamicPreparedWithWriteLookup(ctx, recPrep, livePrep, opts, echo, scopeKey, hasScope, true, nil, nil, &work)
		if mres.aborted {
			return integrations.ShapeBucketClaimStop, nil
		}
		fits := mres.matched && !mres.opaqueBinaryDiff && mres.unclearReason != "binary_frame_diff" && mres.unclearReason != "token_count_unclear"
		if !fits {
			// On a SQL Server bare-receipt write, 3.13.23 answers even when an
			// ID literal changed (safe business columns were already checked).
			if live.IsTDS && !idx.AllAnswersHaveData && mres.usedUnnamedPlainNumber {
				wonMock = cand
				return integrations.ShapeBucketClaimWon, nil
			}
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		if mres.usedUnnamedPlainNumber && (idx.AllAnswersHaveData || !genericReleasedWouldAnswer(cand, reqBuff)) {
			return integrations.ShapeBucketClaimStop, nil
		}
		wonMock = cand
		wonBindings = mres.bindings
		return integrations.ShapeBucketClaimWon, nil
	}

	won, _, err := idx.ClaimNextOrdered(ctx, res.BucketSig, live.Slots, qOpts, isNameSpent, tryClaim)
	if refuseBadDate {
		return true, nil, true, nil
	}
	if err != nil || !won || wonMock == nil {
		return false, nil, false, nil
	}
	return true, wonMock, false, wonBindings
}

// genericCandidateDateMismatchesClock reports whether any date slot on live
// differs from cand's recorded date AND fails ClockDateZoneRankParsed (e.g. a
// never-recorded 2019 date on an everyday write).
func genericCandidateDateMismatchesClock(
	idx *integrations.ShapeBucketIndex,
	cand *models.Mock,
	live GenericShapeBucketLive,
	qOpts integrations.ShapeBucketQueryOpts,
) bool {
	if idx == nil || cand == nil || qOpts.Now.IsZero() || cand.Spec.ReqTimestampMock.IsZero() {
		return false
	}
	ext := ExtractGenericShapeBucketMock(cand, live.ShapeKey)
	if ext.Undecided || len(ext.Slots) != len(live.Slots) {
		return false
	}
	for p, lsl := range live.Slots {
		if !idx.PosIsDate(p) || lsl.IsNullOrAbsent {
			continue
		}
		rsl := ext.Slots[p]
		if rsl.IsNullOrAbsent {
			continue
		}
		rDate := integrations.ParseShapeBucketDate(rsl.Value, 0)
		lDate := integrations.ParseShapeBucketDate(lsl.Value, 0)
		if (rDate.Kind != 1 && rDate.Kind != 2) || (lDate.Kind != 1 && lDate.Kind != 2) {
			continue
		}
		if rDate.DayEpoch == lDate.DayEpoch {
			continue
		}
		if integrations.ClockDateZoneRankParsed(rDate, lDate, cand.Spec.ReqTimestampMock, qOpts.Now, qOpts.AppZone) == dynamicval.DateZoneRankMismatch {
			return true
		}
	}
	return false
}

// tryGenericShapeBucketReadCanFastRefuse proves NeverRecorded in O(log N) for
// large outside read cohorts in matchOpenTestOutsideChangedRead and
// outsideRuleASecondLookWithMeta.
func tryGenericShapeBucketReadCanFastRefuse(
	ctx context.Context,
	db integrations.MockMemDb,
	reqBuff [][]byte,
	liveRaw []byte,
	baseOpts dynamicval.Options,
	viewPrefix string,
	lists ...[]*models.Mock,
) bool {
	if outsideRuleABypassFastPathForTest.Load() || db == nil || baseOpts.IsInboundPair != nil {
		return false
	}
	totalLen := 0
	for _, l := range lists {
		totalLen += len(l)
	}
	if totalLen < genericShapeBucketMinPool {
		return false
	}
	if echo, _, scopeKey, hasScope := getGenericDynamicEcho(db); echo != nil && echo.hasBindings(scopeKey, hasScope) {
		return false
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuff, liveRaw, nil, 0)
	if !ok || live.IsWrite {
		return false
	}
	viewTag := formatGenericShapeBucketViewTag(viewPrefix, lists...)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, db, viewTag, live, nil, lists...)
	if !okIdx || idx.NumRecs == 0 {
		return false
	}
	qOpts := makeGenericShapeBucketQueryOpts(ctx, db, baseOpts, live.LoginHash, false)
	res := idx.Query(live.Slots, qOpts)
	return !res.UseSlowPath && res.NeverRecorded
}

func liveReadHasKnownRecordedUUID(slots []integrations.ShapeBucketSlot, opts dynamicval.Options) bool {
	if opts.IsKnownRecordedValue == nil && opts.IsKnownValue == nil {
		return false
	}
	for _, sl := range slots {
		if sl.Class != integrations.ShapeBucketSlotUUID || sl.IsNullOrAbsent {
			continue
		}
		v := strings.TrimSpace(sl.Value)
		if v == "" {
			continue
		}
		if opts.IsKnownRecordedValue != nil && opts.IsKnownRecordedValue(v) {
			return true
		}
		if opts.IsKnownValue != nil && opts.IsKnownValue(v) {
			return true
		}
	}
	return false
}

// tryGenericShapeBucketOpenRead handles O(1) safe-slot refusal AND O(1)
// giant-bucket ClaimNextOrdered for open-test outside TDS reads where UUID is
// unsafe in view (3.13.23 answers 200/200), avoiding per-caller O(N) mutex
// contention in DecideInOpenTestOutsideChangedCall.
func tryGenericShapeBucketOpenRead(
	ctx context.Context,
	mockDb integrations.MockMemDb,
	reqBuff [][]byte,
	liveRaw []byte,
	bgUnf []*models.Mock,
	ownUnf []*models.Mock,
	refused map[any]struct{},
	baseOpts dynamicval.Options,
	presentOnly bool,
) (handled bool, resp []models.Payload, chosen *models.Mock, shapeKey string) {
	if outsideRuleABypassFastPathForTest.Load() || mockDb == nil || baseOpts.IsInboundPair != nil {
		return false, nil, nil, ""
	}
	if len(bgUnf)+len(ownUnf) < genericShapeBucketMinPool {
		return false, nil, nil, ""
	}
	if echo, _, scopeKey, hasScope := getGenericDynamicEcho(mockDb); echo != nil && echo.hasBindings(scopeKey, hasScope) {
		return false, nil, nil, ""
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuff, liveRaw, nil, 0)
	if !ok || live.IsWrite {
		return false, nil, nil, ""
	}
	viewTag := formatGenericShapeBucketViewTag("openread", bgUnf, ownUnf)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, mockDb, viewTag, live, nil, bgUnf, ownUnf)
	if !okIdx || idx.NumRecs == 0 {
		return false, nil, nil, ""
	}
	qOpts := makeGenericShapeBucketQueryOpts(ctx, mockDb, baseOpts, live.LoginHash, presentOnly)
	res := idx.Query(live.Slots, qOpts)
	if res.UseSlowPath {
		return false, nil, nil, ""
	}
	if res.NeverRecorded {
		return true, nil, nil, ""
	}
	if !res.GiantBucket || !live.IsTDS || liveReadHasKnownRecordedUUID(live.Slots, baseOpts) {
		return false, nil, nil, ""
	}
	// Only fast-claim giant buckets without dates here so dated queries keep
	// full clock-distance validation.
	for p := range live.Slots {
		if idx.PosIsDate(p) {
			return false, nil, nil, ""
		}
	}
	allMocks := bgUnf
	if len(ownUnf) > 0 {
		allMocks = make([]*models.Mock, 0, len(bgUnf)+len(ownUnf))
		allMocks = append(allMocks, bgUnf...)
		allMocks = append(allMocks, ownUnf...)
	}
	var byName map[string]int
	var wonMock *models.Mock
	isNameSpent := func(name string) bool {
		return name != "" && integrations.IsOutsidePoolUsed(mockDb, name)
	}
	tryClaim := func(recIdx uint32, name string, _ integrations.ShapeBucketRecMeta) (integrations.ShapeBucketClaimStatus, error) {
		pos := resolveGenericPoolIdxByName(allMocks, &byName, recIdx, name)
		if pos < 0 {
			return integrations.ShapeBucketClaimAlreadySpent, nil
		}
		cand := allMocks[pos]
		if cand == nil || len(cand.Spec.GenericResponses) == 0 || isRefusedMock(refused, cand) {
			return integrations.ShapeBucketClaimAlreadySpent, nil
		}
		if integrations.IsRecordingUsed(mockDb, cand) || integrations.IsOutsidePoolUsed(mockDb, cand.Name) || wasBgMockServed(mockDb, cand) {
			return integrations.ShapeBucketClaimAlreadySpent, nil
		}
		if !integrations.InBackground(mockDb, cand.Name) && !genericOutsideMockBelongsToNoTest(mockDb, cand) {
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		noteGenericCandidateVisitForTest()
		wonMock = cand
		return integrations.ShapeBucketClaimWon, nil
	}
	won, _, err := idx.ClaimNextOrdered(ctx, res.BucketSig, live.Slots, qOpts, isNameSpent, tryClaim)
	if err != nil || !won || wonMock == nil {
		return false, nil, nil, ""
	}
	outResp := make([]models.Payload, len(wonMock.Spec.GenericResponses))
	copy(outResp, wonMock.Spec.GenericResponses)
	return true, outResp, wonMock, live.ShapeKey
}
