package generic

import (
	"context"
	"hash/fnv"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

const genericShapeBucketMinPool = 16

var (
	genericShapeBucketQueryCalls  atomic.Int64
	genericShapeBucketQueryLogged atomic.Bool
)

type genericShapeBucketLoggerCtxKey struct{}

func withGenericShapeBucketLogger(ctx context.Context, logger *zap.Logger) context.Context {
	if ctx == nil || logger == nil {
		return ctx
	}
	return context.WithValue(ctx, genericShapeBucketLoggerCtxKey{}, logger)
}

func genericShapeBucketLoggerOf(ctx context.Context) *zap.Logger {
	if ctx == nil {
		return nil
	}
	l, _ := ctx.Value(genericShapeBucketLoggerCtxKey{}).(*zap.Logger)
	return l
}

func noteGenericShapeBucketQuery(ctx context.Context, site string, live GenericShapeBucketLive, res integrations.ShapeBucketQueryResult) {
	n := genericShapeBucketQueryCalls.Add(1)
	if !genericShapeBucketQueryLogged.Swap(true) || n == 200 {
		logger := genericShapeBucketLoggerOf(ctx)
		if logger == nil {
			logger = zap.L()
		}
		if logger != nil {
			logger.Info("shape_bucket_index_query_active",
				zap.String("protocol", "generic_mssql"),
				zap.String("site", site),
				zap.Bool("is_tds", live.IsTDS),
				zap.Bool("is_write", live.IsWrite),
				zap.Int64("query_calls", n),
				zap.Bool("never_recorded", res.NeverRecorded),
				zap.Bool("giant_bucket", res.GiantBucket),
			)
		}
	}
}

type genericShapeBucketStoreClaimCtxKey struct{}

// genericShapeBucketStoreClaim carries an atomic store-claim callback from
// match.go into ShapeBucketIndex ClaimNextOrdered callbacks so the store claim
// always succeeds BEFORE returning ShapeBucketClaimWon.
type genericShapeBucketStoreClaim struct {
	claim   func(cand *models.Mock) bool
	claimed *models.Mock
}

func withGenericShapeBucketStoreClaim(ctx context.Context, fn func(*models.Mock) bool) (context.Context, *genericShapeBucketStoreClaim) {
	sc := &genericShapeBucketStoreClaim{claim: fn}
	return context.WithValue(ctx, genericShapeBucketStoreClaimCtxKey{}, sc), sc
}

func genericShapeBucketStoreClaimOf(ctx context.Context) *genericShapeBucketStoreClaim {
	if ctx == nil {
		return nil
	}
	sc, _ := ctx.Value(genericShapeBucketStoreClaimCtxKey{}).(*genericShapeBucketStoreClaim)
	return sc
}

func formatGenericShapeBucketViewTag(prefix string, hasFilter bool, lists ...[]*models.Mock) string {
	var b strings.Builder
	b.WriteString(prefix)
	if hasFilter {
		b.WriteString(":flt=1")
	} else {
		b.WriteString(":flt=0")
	}
	h := fnv.New64a()
	for _, list := range lists {
		n := len(list)
		b.WriteByte('|')
		b.WriteString(strconv.Itoa(n))
		for _, m := range list {
			if m != nil {
				_, _ = h.Write([]byte(m.Name))
			}
			_, _ = h.Write([]byte{0})
		}
	}
	b.WriteByte('#')
	b.WriteString(strconv.FormatUint(h.Sum64(), 16))
	return b.String()
}

// genericLiveLoginHash returns the live connection's login identity hash when
// available. Returning 0 when live login metadata is absent keeps tier-0
// ranking aligned with GenericShapeBucketLoginHash instead of hashing the test
// scope name against connection metadata.
func genericLiveLoginHash(_ integrations.MockMemDb) uint64 {
	return 0
}

// genericLiveMatchesInboundPair reports whether any non-empty slot of live is
// a sent/live value of a templatized inbound HTTP test request. Using
// LookupInboundRecHashes keeps ShapeBucketIndex active on real runs even when
// an open test carries unrelated inbound pairs, while still deferring calls
// whose live slots participate in an inbound pair.
func genericLiveMatchesInboundPair(live GenericShapeBucketLive, opts dynamicval.Options) bool {
	if opts.IsInboundPair == nil {
		return false
	}
	if opts.LookupInboundRecHashes == nil {
		return true
	}
	for _, sl := range live.Slots {
		if sl.IsNullOrAbsent || sl.Value == "" {
			continue
		}
		if len(opts.LookupInboundRecHashes(sl.Value)) > 0 {
			return true
		}
		if trimmed := strings.TrimSpace(sl.Value); trimmed != sl.Value && len(opts.LookupInboundRecHashes(trimmed)) > 0 {
			return true
		}
	}
	return false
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
			if m == nil || len(m.Spec.GenericRequests) == 0 || m.IsProtocolPhase() {
				return true
			}
			if live.IsTDS && isTDSNonQueryProtocolMock(m) {
				return true
			}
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

// isTDSNonQueryProtocolMock reports whether m's recorded request is a TDS
// protocol-phase / non-query packet (PRELOGIN 0x12, LOGIN7 0x10, SSPI 0x11,
// ATTENTION 0x06, TM 0x0e, etc.) that cannot match a TDS SQL Batch (0x01) or
// RPC Request (0x03) query.
func isTDSNonQueryProtocolMock(m *models.Mock) bool {
	if m == nil || len(m.Spec.GenericRequests) == 0 || len(m.Noise) > 0 {
		return false
	}
	raw, ok := mockRecordedRawBounded(m)
	if !ok || len(raw) < 8 {
		return false
	}
	pktType := raw[0]
	if pktType == 0x01 || pktType == 0x03 {
		return false
	}
	pktLen := int(raw[2])<<8 | int(raw[3])
	return pktLen >= 8 && pktLen <= len(raw) &&
		(pktType == 0x10 || pktType == 0x11 || pktType == 0x12 || pktType == 0x06 || pktType == 0x0e || pktType == 0x07)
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

func genericLiveHasDateOrUUID(live GenericShapeBucketLive) bool {
	for _, sl := range live.Slots {
		if sl.IsNullOrAbsent {
			continue
		}
		if sl.Class == integrations.ShapeBucketSlotDate || sl.Class == integrations.ShapeBucketSlotUUID {
			return true
		}
	}
	return false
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
	if livePrep == nil {
		return false, nil
	}
	// Restrict to outside/background pools (servedFn != nil or OutsideTestView)
	// so own-test unbound INSERT-then-SELECT heuristics stay untouched.
	if servedFn == nil && !integrations.OutsideTestView(db) {
		return false, nil
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuffs, liveBytes, livePrep, genericLiveLoginHash(db))
	if !ok {
		return false, nil
	}
	if genericLiveMatchesInboundPair(live, baseOpts) {
		return false, nil
	}
	if scopeHasBindings {
		if echo, _, scopeKey, hasScope := getGenericDynamicEcho(db); echo != nil && echo.hasBoundLiveSlot(scopeKey, hasScope, live.Slots) {
			return false, nil
		}
	}
	// Non-date, non-UUID SQL Server reads (and app-start plain reads) stay on
	// sharedTDSDynIndex / normal matching with full SQL-batch parity.
	if (live.IsTDS || genericBeforeFirstTest(db)) && !genericLiveHasDateOrUUID(live) {
		return false, nil
	}
	tag := "dyn:ao=" + strconv.FormatBool(allowOutside)
	viewTag := formatGenericShapeBucketViewTag(tag, false, tcsMocks)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, db, viewTag, live, nil, tcsMocks)
	if !okIdx {
		return false, nil
	}
	qOpts := makeGenericShapeBucketQueryOpts(ctx, db, baseOpts, live.LoginHash, false)
	res := idx.Query(live.Slots, qOpts)
	noteGenericShapeBucketQuery(ctx, "dyn_prefilter", live, res)
	if res.UseSlowPath || res.GiantBucket {
		return false, nil
	}
	if res.NeverRecorded {
		return true, nil
	}
	// Never turn 0 visible/unspent candidates into a hard refusal when
	// NeverRecorded is false; fall through to the normal matcher.
	if len(res.Candidates) == 0 {
		return false, nil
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
	var spentBg []*models.Mock
	if includeSpentBg {
		spentBg = integrations.SpentBackground(mockDb, models.GENERIC)
	}
	if len(pool)+len(spentBg) < genericShapeBucketMinPool {
		return false, nil, false, nil
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuff, liveRaw, livePrep, genericLiveLoginHash(mockDb))
	if !ok || !live.IsWrite || !genericLiveHasDateOrUUID(live) {
		return false, nil, false, nil
	}
	if genericLiveMatchesInboundPair(live, baseOpts) || (echo != nil && echo.hasBoundLiveSlot(scopeKey, hasScope, live.Slots)) {
		return false, nil, false, nil
	}
	eligible := func(m *models.Mock) bool {
		if m == nil || len(m.Spec.GenericRequests) == 0 {
			return false
		}
		return genericOutsideMockBelongsToNoTest(mockDb, m) || (inOpenTest && integrations.InBackground(mockDb, m.Name))
	}
	// Keep the shared index membership key-pure over the full pool+spentBg
	// slice (never baking inOpenTest-dependent filtering into the stored index)
	// and check per-candidate eligibility at query/claim time.
	tag := "ow:" + scopeTag + ":" + extraTag
	viewTag := formatGenericShapeBucketViewTag(tag, false, pool, spentBg)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, mockDb, viewTag, live, nil, pool, spentBg)
	if !okIdx {
		return false, nil, false, nil
	}
	// Check NeverRecorded across ALL pauses first so a recording present only
	// in another pause is never misclassified as NeverRecorded.
	qOptsAll := makeGenericShapeBucketQueryOpts(ctx, mockDb, baseOpts, live.LoginHash, false)
	resAll := idx.Query(live.Slots, qOptsAll)
	noteGenericShapeBucketQuery(ctx, "outside_write_all", live, resAll)
	if resAll.UseSlowPath {
		return false, nil, false, nil
	}
	if resAll.NeverRecorded {
		if idx.NumRecs == 0 {
			return false, nil, false, nil
		}
		return true, nil, true, nil
	}

	presentOnly := !inOpenTest && !atAppStart
	qOpts := makeGenericShapeBucketQueryOpts(ctx, mockDb, baseOpts, live.LoginHash, presentOnly)
	res := resAll
	if presentOnly {
		res = idx.Query(live.Slots, qOpts)
		noteGenericShapeBucketQuery(ctx, "outside_write_pause", live, res)
		if res.UseSlowPath {
			return false, nil, false, nil
		}
		if res.NeverRecorded {
			// Matching recordings exist in another pause, not in the present
			// pause; fall through to DecideOutsideChangedCall.
			return false, nil, false, nil
		}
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
			// Judge the best-ranked date candidate via the shared clock judge;
			// if it mismatches (e.g. a never-recorded 2019 date), refuse.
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
				if !genericCandidateDateMismatchesClock(ctx, allMocks[pos], live, qOpts, baseOpts) {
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

	// Open-test data-bearing writes must go through DecideInOpenTestOutsideChangedCall
	// (refused except for the unused own recording of the just-ended pause once).
	if inOpenTest && idx.AllAnswersHaveData {
		return false, nil, false, nil
	}
	// If the live write carries an already-recorded UUID (e.g. recorded UUID +
	// today's date on a bare-receipt or between-tests write where UUID is
	// unsafe in view), fall through so the recorded UUID beats date instead of
	// claiming the first unspent recording.
	if liveReadHasKnownRecordedUUID(live.Slots, baseOpts) {
		return false, nil, false, nil
	}

	// Giant bucket (e.g. 6,000 bare-receipt UUID or TDS receipt writes):
	// claim the next unspent recording via ClaimNextOrdered (1 visit/caller).
	var wonMock *models.Mock
	var wonBindings []genericDynamicBinding
	var refuseBadDate bool
	var badDateChecks int
	var mismatchChecks int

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
		if !eligible(cand) {
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		if liveHasDate && genericCandidateDateMismatchesClock(ctx, cand, live, qOpts, baseOpts) {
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
			mismatchChecks++
			if mismatchChecks >= 3 {
				return integrations.ShapeBucketClaimStop, nil
			}
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		if mres.usedUnnamedPlainNumber && (idx.AllAnswersHaveData || !genericReleasedWouldAnswer(cand, reqBuff)) {
			return integrations.ShapeBucketClaimStop, nil
		}
		if ctx != nil && ctx.Err() != nil {
			return integrations.ShapeBucketClaimStop, ctx.Err()
		}
		sc := genericShapeBucketStoreClaimOf(ctx)
		if sc != nil && sc.claim != nil {
			if !sc.claim(cand) {
				return integrations.ShapeBucketClaimAlreadySpent, nil
			}
			sc.claimed = cand
			wonMock = cand
			wonBindings = mres.bindings
			return integrations.ShapeBucketClaimWon, nil
		}
		wonMock = cand
		wonBindings = mres.bindings
		return integrations.ShapeBucketClaimWonKeepUnspent, nil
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

// genericCandidateDateMismatchesClock asks the shared dynamicval judge and
// clock-zone rank whether any calendar date slot on live differs from cand's
// recorded date and fails clock-distance matching (e.g. a never-recorded 2019
// date beside a new UUID).
func genericCandidateDateMismatchesClock(
	ctx context.Context,
	cand *models.Mock,
	live GenericShapeBucketLive,
	qOpts integrations.ShapeBucketQueryOpts,
	baseOpts dynamicval.Options,
) bool {
	if cand == nil || qOpts.Now.IsZero() || cand.Spec.ReqTimestampMock.IsZero() {
		return false
	}
	ext := ExtractGenericShapeBucketMock(cand, live.ShapeKey)
	if ext.Undecided || len(ext.Slots) != len(live.Slots) {
		return false
	}
	judgeOpts := baseOpts
	judgeOpts.RecordedAt = cand.Spec.ReqTimestampMock
	judgeOpts.Now = qOpts.Now
	if judgeOpts.AppZone == nil {
		judgeOpts.AppZone = qOpts.AppZone
	}
	if judgeOpts.AppZone == nil && ctx != nil {
		judgeOpts.AppZone = integrations.AppZoneOf(ctx)
	}
	for p, lsl := range live.Slots {
		if lsl.Class != integrations.ShapeBucketSlotDate || lsl.IsNullOrAbsent {
			continue
		}
		rsl := ext.Slots[p]
		if rsl.IsNullOrAbsent {
			continue
		}
		if strings.TrimSpace(rsl.Value) == strings.TrimSpace(lsl.Value) {
			continue
		}
		v, _, _ := dynamicval.MatchFieldValueVerdict(lsl.FieldName, rsl.Value, lsl.Value, judgeOpts)
		if v == dynamicval.VerdictDifferent {
			return true
		}
		rDate := integrations.ParseShapeBucketDate(rsl.Value, 0)
		lDate := integrations.ParseShapeBucketDate(lsl.Value, 0)
		if (rDate.Kind == 1 || rDate.Kind == 2) && (lDate.Kind == 1 || lDate.Kind == 2) && rDate.DayEpoch != lDate.DayEpoch {
			if integrations.ClockDateZoneRankParsed(rDate, lDate, cand.Spec.ReqTimestampMock, qOpts.Now, judgeOpts.AppZone) == dynamicval.DateZoneRankMismatch {
				return true
			}
		}
	}
	return false
}

// genericOutsideWriteNonClockDateRefused enforces the same non-clock date
// refusal on the non-index write path (pools < 16 mocks) so small and large
// pools refuse never-recorded dates like 2019-01-15 identically in gap & open.
func genericOutsideWriteNonClockDateRefused(
	ctx context.Context,
	liveRaw []byte,
	reqBuff [][]byte,
	livePrep *preparedGenericPayload,
	shapeCands []*models.Mock,
	baseOpts dynamicval.Options,
) bool {
	if len(shapeCands) == 0 || len(liveRaw) == 0 {
		return false
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuff, liveRaw, livePrep, 0)
	if !ok || !live.IsWrite {
		return false
	}
	hasDate := false
	for _, sl := range live.Slots {
		if sl.Class == integrations.ShapeBucketSlotDate && !sl.IsNullOrAbsent {
			hasDate = true
			break
		}
	}
	if !hasDate {
		return false
	}
	now := baseOpts.Now
	if now.IsZero() {
		now = time.Now()
	}
	qOpts := integrations.ShapeBucketQueryOpts{
		Now:     now,
		AppZone: baseOpts.AppZone,
	}
	if qOpts.AppZone == nil && ctx != nil {
		qOpts.AppZone = integrations.AppZoneOf(ctx)
	}
	checked := 0
	for _, c := range shapeCands {
		if c == nil || len(c.Noise) > 0 {
			return false
		}
		if !genericCandidateDateMismatchesClock(ctx, c, live, qOpts, baseOpts) {
			return false
		}
		checked++
		if checked >= 16 {
			break
		}
	}
	return checked > 0
}

// tryGenericShapeBucketReadCanFastRefuse proves NeverRecorded in O(log N) for
// large outside read cohorts in matchOpenTestOutsideChangedRead, Last Door, and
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
	if outsideRuleABypassFastPathForTest.Load() || db == nil {
		return false
	}
	totalLen := 0
	for _, l := range lists {
		totalLen += len(l)
	}
	if totalLen < genericShapeBucketMinPool {
		return false
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuff, liveRaw, nil, genericLiveLoginHash(db))
	if !ok || live.IsWrite || ((live.IsTDS || genericBeforeFirstTest(db)) && !genericLiveHasDateOrUUID(live)) {
		return false
	}
	if genericLiveMatchesInboundPair(live, baseOpts) {
		return false
	}
	if echo, _, scopeKey, hasScope := getGenericDynamicEcho(db); echo != nil && echo.hasBoundLiveSlot(scopeKey, hasScope, live.Slots) {
		return false
	}
	viewTag := formatGenericShapeBucketViewTag(viewPrefix, false, lists...)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, db, viewTag, live, nil, lists...)
	if !okIdx || idx.NumRecs == 0 {
		return false
	}
	qOpts := makeGenericShapeBucketQueryOpts(ctx, db, baseOpts, live.LoginHash, false)
	res := idx.Query(live.Slots, qOpts)
	noteGenericShapeBucketQuery(ctx, "read_fast_refuse_"+viewPrefix, live, res)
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

// genericReadCandidateSafeSlotsMatch verifies every non-date, non-unsafe,
// non-UUID safe slot of cand against live so a 64-bit hash collision or an
// Undecided recording can never be served without matching the safe slots.
func genericReadCandidateSafeSlotsMatch(cand *models.Mock, live GenericShapeBucketLive) bool {
	if cand == nil || len(cand.Noise) > 0 {
		return false
	}
	ext := ExtractGenericShapeBucketMock(cand, live.ShapeKey)
	if ext.Undecided || len(ext.Slots) != len(live.Slots) {
		return false
	}
	for p, lsl := range live.Slots {
		if lsl.Class == integrations.ShapeBucketSlotDate || lsl.Class == integrations.ShapeBucketSlotUnsafe || lsl.Class == integrations.ShapeBucketSlotUUID {
			continue
		}
		lh, okL := integrations.CanonicalShapeBucketHash(lsl)
		rh, okR := integrations.CanonicalShapeBucketHash(ext.Slots[p])
		if !okL || !okR || lh != rh {
			return false
		}
	}
	return true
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
	if outsideRuleABypassFastPathForTest.Load() || mockDb == nil || genericBeforeFirstTest(mockDb) {
		return false, nil, nil, ""
	}
	if len(bgUnf)+len(ownUnf) < genericShapeBucketMinPool {
		return false, nil, nil, ""
	}
	live, ok := ExtractGenericShapeBucketLive(reqBuff, liveRaw, nil, genericLiveLoginHash(mockDb))
	if !ok || live.IsWrite || (live.IsTDS && !genericLiveHasDateOrUUID(live)) {
		return false, nil, nil, ""
	}
	if genericLiveMatchesInboundPair(live, baseOpts) {
		return false, nil, nil, ""
	}
	if echo, _, scopeKey, hasScope := getGenericDynamicEcho(mockDb); echo != nil && echo.hasBoundLiveSlot(scopeKey, hasScope, live.Slots) {
		return false, nil, nil, ""
	}
	tag := "openread:po=" + strconv.FormatBool(presentOnly)
	viewTag := formatGenericShapeBucketViewTag(tag, false, bgUnf, ownUnf)
	idx, okIdx := getOrBuildGenericShapeBucketIndex(ctx, mockDb, viewTag, live, nil, bgUnf, ownUnf)
	if !okIdx || idx.NumRecs == 0 {
		return false, nil, nil, ""
	}
	qOptsAll := makeGenericShapeBucketQueryOpts(ctx, mockDb, baseOpts, live.LoginHash, false)
	resAll := idx.Query(live.Slots, qOptsAll)
	noteGenericShapeBucketQuery(ctx, "open_read_all", live, resAll)
	if resAll.UseSlowPath {
		return false, nil, nil, ""
	}
	if resAll.NeverRecorded {
		return true, nil, nil, ""
	}
	qOpts := makeGenericShapeBucketQueryOpts(ctx, mockDb, baseOpts, live.LoginHash, presentOnly)
	res := resAll
	if presentOnly {
		res = idx.Query(live.Slots, qOpts)
		noteGenericShapeBucketQuery(ctx, "open_read_pause", live, res)
		if res.UseSlowPath || res.NeverRecorded {
			return false, nil, nil, ""
		}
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
	sentReq := newSentRequest(reqBuff)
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
		if cand == nil || len(cand.Spec.GenericResponses) == 0 {
			return integrations.ShapeBucketClaimAlreadySpent, nil
		}
		// Per-caller refusal must NEVER permanently mark shared spentBits.
		if isRefusedMock(refused, cand) {
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		if integrations.IsRecordingUsed(mockDb, cand) || integrations.IsOutsidePoolUsed(mockDb, cand.Name) || wasBgMockServed(mockDb, cand) {
			return integrations.ShapeBucketClaimAlreadySpent, nil
		}
		if !integrations.InBackground(mockDb, cand.Name) && !genericOutsideMockBelongsToNoTest(mockDb, cand) {
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		// Verify candidate payload and safe slots directly against live before winning.
		noteGenericCandidateVisitForTest()
		if !genericReadCandidateSafeSlotsMatch(cand, live) {
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		candOpts := baseOpts
		candOpts.RecordedAt = cand.Spec.ReqTimestampMock
		if candOpts.AppZone == nil {
			candOpts.AppZone = qOpts.AppZone
		}
		if !outsideRuleACandidateAllowed(mockDb, cand, sentReq, liveRaw, nil, nil, candOpts, true) {
			return integrations.ShapeBucketClaimSkipCaller, nil
		}
		if ctx != nil && ctx.Err() != nil {
			return integrations.ShapeBucketClaimStop, ctx.Err()
		}
		if !presentOnly {
			wonMock = cand
			return integrations.ShapeBucketClaimWonKeepUnspent, nil
		}
		sc := genericShapeBucketStoreClaimOf(ctx)
		if sc != nil && sc.claim != nil {
			if !sc.claim(cand) {
				return integrations.ShapeBucketClaimAlreadySpent, nil
			}
			sc.claimed = cand
			wonMock = cand
			return integrations.ShapeBucketClaimWon, nil
		}
		wonMock = cand
		return integrations.ShapeBucketClaimWonKeepUnspent, nil
	}
	won, _, err := idx.ClaimNextOrdered(ctx, res.BucketSig, live.Slots, qOpts, isNameSpent, tryClaim)
	if err != nil || !won || wonMock == nil {
		return false, nil, nil, ""
	}
	outResp := make([]models.Payload, len(wonMock.Spec.GenericResponses))
	copy(outResp, wonMock.Spec.GenericResponses)
	return true, outResp, wonMock, live.ShapeKey
}
