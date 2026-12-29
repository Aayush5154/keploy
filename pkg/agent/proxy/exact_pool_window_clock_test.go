package proxy

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

// TestExactPoolWindow_ByteCapDefersGiantCohortInsteadOfBulkAdmitting proves
// that a single cohort with poolCount <= giantCohortThreshold (4,096) whose
// estimated decoded footprint exceeds maxCohortAdmitBytes (32 MiB) is deferred
// as a giant cohort instead of bulk-admitting hundreds of MiB into w.resident,
// and streams cleanly on demand via StreamWindowOffHeapCohort.
func TestExactPoolWindow_ByteCapDefersGiantCohortInsteadOfBulkAdmitting(t *testing.T) {
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	boot := makeTestPoolHTTPMock("boot-0", "GET", "/boot", "", t0.Add(-time.Second))
	require.NoError(t, disk.Add(boot))

	// 50 mocks (<< 4,096 count threshold) with 200 KiB request bodies each:
	// ~10 MiB stored -> ~45 MiB estimated decoded (> 32 MiB cohort byte cap).
	const cohortN = 50
	bigBody := strings.Repeat("x", 200<<10)
	poolNames := make([]string, 0, cohortN)
	for i := 0; i < cohortN; i++ {
		nm := fmt.Sprintf("big-pool-%03d", i)
		mk := makeTestPoolHTTPMock(nm, "POST", "/big-cohort", bigBody, t0.Add(time.Duration(i+2)*time.Second))
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	pw, err := NewExactPoolWindow(disk, 128<<20, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow([]*models.Mock{boot}, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	ks, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "POST", "/big-cohort", "", t0))
	require.NotEmpty(t, ks)
	key := ks[0]

	endCall := mm.BeginWindowCall()
	require.NoError(t, mm.EnsureWindowCohort(models.HTTP, key))
	endCall()

	require.True(t, integrations.HasDeferredGiantCohort(mm, models.HTTP, key),
		"cohort >32 MiB estimated decoded bytes (even with count <= 4096) must defer as giant instead of bulk-admitting")
	require.Equal(t, int64(0), pw.residentBytesAtom.Load(),
		"byte-capped giant cohort must not bulk-admit into w.resident")

	// Streaming on demand must still visit all 50 recordings cleanly.
	streamed := 0
	err = pw.StreamOffHeapCohort(mm, models.HTTP, []string{key}, 10, func(chunk []*models.Mock) bool {
		streamed += len(chunk)
		return true
	})
	require.NoError(t, err)
	require.Equal(t, cohortN, streamed, "byte-capped giant cohort must still stream all recordings on demand")
}

// TestExactPoolWindow_PendingEvictDrainsWhenInFlightHitsZero proves that when
// EvictOverBudget runs while a matcher call holds BeginWindowCall (inFlight>0),
// eviction is deferred (not dropped on the floor) and drains immediately once
// the last in-flight call finishes.
func TestExactPoolWindow_PendingEvictDrainsWhenInFlightHitsZero(t *testing.T) {
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	boot := makeTestPoolHTTPMock("boot-0", "GET", "/boot", "", t0.Add(-time.Second))
	require.NoError(t, disk.Add(boot))

	const poolN = 25
	pad := strings.Repeat("p", 4096)
	poolNames := make([]string, 0, poolN)
	for i := 0; i < poolN; i++ {
		nm := fmt.Sprintf("evict-pool-%03d", i)
		mk := makeTestPoolHTTPMock(nm, "GET", fmt.Sprintf("/evict/%d", i), pad, t0.Add(time.Duration(i+2)*time.Second))
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	const budget int64 = 128 << 10
	pw, err := NewExactPoolWindow(disk, budget, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow([]*models.Mock{boot}, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	keyFor := func(path string) string {
		ks, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "GET", path, "", t0))
		require.NotEmpty(t, ks)
		return ks[0]
	}

	// Admit over the 128 KiB budget while holding BeginWindowCall.
	hold := mm.BeginWindowCall()
	for i := 0; i < poolN; i++ {
		require.NoError(t, mm.EnsureWindowCohort(models.HTTP, keyFor(fmt.Sprintf("/evict/%d", i))))
	}
	require.Greater(t, pw.residentBytesAtom.Load(), budget)

	// EvictOverBudget while inFlight==1 must defer without dropping resident mocks yet.
	pw.EvictOverBudget(mm)
	require.Greater(t, pw.residentBytesAtom.Load(), budget,
		"in-flight call must keep resident mocks until BeginWindowCall ends")

	// Releasing the last in-flight call must immediately drain the deferred eviction
	// without waiting for another view boundary.
	hold()
	require.Equal(t, int64(0), pw.InFlight())
	require.LessOrEqual(t, pw.residentBytesAtom.Load(), budget,
		"deferred EvictOverBudget must drain immediately when inFlight drops to 0")
	require.Greater(t, pw.evictCount.Load(), int64(0))
}

// TestExactPoolWindow_StreamOffHeapChunkByteBound proves B9 cure (a):
// streaming a deferred giant cohort with chunkSize=256 MUST flush chunks at
// maxStreamChunkBytes (4 MiB estimated decoded bytes) in both phase 1
// (streamOffHeapCohortPrimaryIn) and phase 2 (streamOffHeapCohortIdxs),
// preserving exact order and completeness while preventing 256-mock multi-MB
// simultaneous decode spikes.
func TestExactPoolWindow_StreamOffHeapChunkByteBound(t *testing.T) {
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	boot := makeTestPoolHTTPMock("boot-stream-0", "GET", "/boot-stream", "", t0.Add(-time.Second))
	require.NoError(t, disk.Add(boot))

	// 50 mocks with 200 KiB bodies each (~900 KiB est decoded each -> ~45 MiB total > 32 MiB).
	const cohortN = 50
	bigBody := strings.Repeat("x", 200<<10)
	poolNames := make([]string, 0, cohortN)
	for i := 0; i < cohortN; i++ {
		nm := fmt.Sprintf("stream-big-%03d", i)
		mk := makeTestPoolHTTPMock(nm, "POST", "/stream-chunk-bound", bigBody, t0.Add(time.Duration(i+2)*time.Second))
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	pw, err := NewExactPoolWindow(disk, 128<<20, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow([]*models.Mock{boot}, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	ks, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "POST", "/stream-chunk-bound", "", t0))
	require.NotEmpty(t, ks)
	key := ks[0]

	endCall := mm.BeginWindowCall()
	require.NoError(t, mm.EnsureWindowCohort(models.HTTP, key))
	endCall()
	require.True(t, integrations.HasDeferredGiantCohort(mm, models.HTTP, key))

	// Phase 1: StreamOffHeapCohort(chunkSize=256) must yield <= 6 mocks/chunk (4 MiB est cap).
	var p1Names []string
	maxP1Chunk := 0
	err = pw.StreamOffHeapCohort(mm, models.HTTP, []string{key}, 256, func(chunk []*models.Mock) bool {
		if len(chunk) > maxP1Chunk {
			maxP1Chunk = len(chunk)
		}
		for _, m := range chunk {
			p1Names = append(p1Names, m.Name)
		}
		return true
	})
	require.NoError(t, err)
	require.Equal(t, poolNames, p1Names, "phase 1 stream must yield every mock in exact order")
	require.LessOrEqual(t, maxP1Chunk, 6, "phase 1 chunk length must be byte-bounded (<= 4 MiB est), got %d", maxP1Chunk)

	// Phase 2: defer all entries in phase 1, then stream via streamOffHeapCohortIdxs(chunkSize=256).
	v := mm.activeReadView()
	deferred, setGen, pubGen, stopped, err := pw.streamOffHeapCohortPrimaryIn(
		mm, v, models.HTTP, []string{key}, 256,
		func(string) bool { return true },
		func([]*models.Mock) bool { return true },
	)
	require.NoError(t, err)
	require.False(t, stopped)
	require.Len(t, deferred, cohortN)

	var p2Names []string
	maxP2Chunk := 0
	stopped2, err := pw.streamOffHeapCohortIdxs(mm, v, setGen, pubGen, models.HTTP, deferred, 256, func(chunk []*models.Mock) bool {
		if len(chunk) > maxP2Chunk {
			maxP2Chunk = len(chunk)
		}
		for _, m := range chunk {
			p2Names = append(p2Names, m.Name)
		}
		return true
	})
	require.NoError(t, err)
	require.False(t, stopped2)
	require.Equal(t, poolNames, p2Names, "phase 2 stream must yield every deferred mock in exact order")
	require.LessOrEqual(t, maxP2Chunk, 6, "phase 2 chunk length must be byte-bounded (<= 4 MiB est), got %d", maxP2Chunk)
}

// TestExactPoolWindow_ByteCap32MiB_RandomParity_HTTPMySQLMongo proves INBOX
// 01:59 #3 (d) / Claude Blocker 2: for HTTP, MySQL, and MongoDB cohorts of
// 50 x 200 KiB recordings (~45 MiB estimated > 32 MiB cap, count <= 4,096),
// running the exact same seeded random call sequence (hits, repeats, misses,
// gap + open test) with the 32 MiB byte cap ON (disk streaming) vs OFF
// (resident in memory) produces 100% identical served recording name, refusal,
// and used marks on every call, and reports time per call for both paths.
func TestExactPoolWindow_ByteCap32MiB_RandomParity_HTTPMySQLMongo(t *testing.T) {
	t.Cleanup(func() { SetCohortAdmitBytesCapForTest(0) })

	const (
		cohortN = 50
		padSize = 200 << 10 // 200 KiB payload -> ~900 KiB est each -> ~45 MiB > 32 MiB cap
		numOps  = 40
	)
	pad := strings.Repeat("p", padSize)
	base := time.Date(2026, 12, 27, 8, 0, 0, 0, time.UTC)

	type kindSpec struct {
		name      string
		kind      models.Kind
		cohortKey string
		makeMock  func(name, tag string, ts time.Time) *models.Mock
		matchTag  func(m *models.Mock, tag string) bool
	}

	makeHTTP := func(name, tag string, ts time.Time) *models.Mock {
		return makeTestPoolHTTPMock(name, "POST", "/parity-big", tag+"|"+pad, ts)
	}
	makeMySQL := func(name, tag string, ts time.Time) *models.Mock {
		return &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.MySQL,
			Name:    name,
			Spec: models.MockSpec{
				MySQLRequests: []mysql.Request{{
					PacketBundle: mysql.PacketBundle{
						Message: &mysql.QueryPacket{Query: "SELECT * FROM items WHERE tag='" + tag + "' /*" + pad + "*/"},
					},
				}},
				MySQLResponses: []mysql.Response{{
					PacketBundle: mysql.PacketBundle{
						Message: &mysql.OKPacket{AffectedRows: 1},
					},
				}},
				ReqTimestampMock: ts,
				ResTimestampMock: ts.Add(time.Millisecond),
			},
		}
	}
	makeMongo := func(name, tag string, ts time.Time) *models.Mock {
		return &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.Mongo,
			Name:    name,
			Spec: models.MockSpec{
				MongoRequests: []models.MongoRequest{{
					Header: &models.MongoHeader{Opcode: 2013},
					Message: &models.MongoOpMessage{
						Sections: []string{fmt.Sprintf(`{ SectionSingle msg: {"find":"big_items","filter":{"tag":"%s","pad":"%s"},"$db":"prod"} }`, tag, pad)},
					},
				}},
				MongoResponses: []models.MongoResponse{{
					Header:  &models.MongoHeader{Opcode: 2013},
					Message: &models.MongoOpMessage{Sections: []string{`{ SectionSingle msg: {"ok":1} }`}},
				}},
				ReqTimestampMock: ts,
				ResTimestampMock: ts.Add(time.Millisecond),
			},
		}
	}

	specs := []kindSpec{
		{
			name:      "HTTP",
			kind:      models.HTTP,
			cohortKey: "http:POST:/parity-big",
			makeMock:  makeHTTP,
			matchTag: func(m *models.Mock, tag string) bool {
				return m.Spec.HTTPReq != nil && strings.HasPrefix(m.Spec.HTTPReq.Body, tag+"|")
			},
		},
		{
			name:      "MySQL",
			kind:      models.MySQL,
			cohortKey: "mysql:SELECT:items",
			makeMock:  makeMySQL,
			matchTag: func(m *models.Mock, tag string) bool {
				if len(m.Spec.MySQLRequests) == 0 {
					return false
				}
				q, ok := m.Spec.MySQLRequests[0].Message.(*mysql.QueryPacket)
				return ok && q != nil && strings.Contains(q.Query, "tag='"+tag+"'")
			},
		},
		{
			name:      "MongoDB",
			kind:      models.Mongo,
			cohortKey: "#n:2013",
			makeMock:  makeMongo,
			matchTag: func(m *models.Mock, tag string) bool {
				if len(m.Spec.MongoRequests) == 0 {
					return false
				}
				msg, ok := m.Spec.MongoRequests[0].Message.(*models.MongoOpMessage)
				return ok && msg != nil && len(msg.Sections) > 0 && strings.Contains(msg.Sections[0], `"tag":"`+tag+`"`)
			},
		},
	}

	type callOp struct {
		openTest bool
		tag      string
		consume  bool
	}
	type callOutcome struct {
		served  string
		refused bool
	}

	for specIdx, sp := range specs {
		sp := sp
		t.Run(sp.name, func(t *testing.T) {
			if ExactPoolWindowKeyKind(sp.kind) {
				unreg := integrations.RegisterWindowKeyExtractor(sp.kind, func(m *models.Mock) ([]string, bool, uint8) {
					if m == nil || m.Kind != sp.kind {
						return nil, false, 0
					}
					return []string{sp.cohortKey}, false, 0
				})
				t.Cleanup(unreg)
			} else {
				// Request-key-paged kind (MongoDB): register request key + exact-pool request-key kind.
				t.Cleanup(models.RegisterRequestKeys(sp.kind, func(m *models.Mock) []string {
					if m == nil || m.Kind != sp.kind {
						return nil
					}
					return []string{sp.cohortKey}
				}))
				t.Cleanup(integrations.RegisterExactPoolRequestKeyKind(sp.kind))
			}

			// Build deterministic 40-op random sequence (tags 0..24 repeated + unknown miss tags).
			rng := rand.New(rand.NewSource(int64(20261229 + specIdx*1009)))
			ops := make([]callOp, numOps)
			for i := 0; i < numOps; i++ {
				var tag string
				if rng.Intn(5) == 0 {
					tag = fmt.Sprintf("missing-%03d", rng.Intn(10))
				} else {
					tag = fmt.Sprintf("tag-%02d", rng.Intn(25))
				}
				ops[i] = callOp{
					openTest: i >= numOps/2,
					tag:      tag,
					consume:  rng.Intn(2) == 0,
				}
			}

			runMode := func(capBytes int64) ([]callOutcome, map[string]bool, bool, int64, time.Duration) {
				SetCohortAdmitBytesCapForTest(capBytes)
				disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
				require.NoError(t, err)
				t.Cleanup(func() { _ = disk.Close() })
				disk.SetIndexBudget(8 << 20)
				if ExactPoolWindowKeyKind(sp.kind) {
					disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
				}

				boot := sp.makeMock("boot-0", "boot", base.Add(-time.Second))
				require.NoError(t, disk.Add(boot))
				poolNames := make([]string, 0, cohortN)
				for i := 0; i < cohortN; i++ {
					nm := fmt.Sprintf("big-%03d", i)
					// Two recordings per tag (0..24) so repeats consume distinct recordings in order.
					tag := fmt.Sprintf("tag-%02d", i%25)
					require.NoError(t, disk.Add(sp.makeMock(nm, tag, base.Add(time.Duration(i+2)*time.Second))))
					poolNames = append(poolNames, nm)
				}
				require.NoError(t, disk.Flush())
				disk.Finalize()

				mm := NewMockManager(nil, nil, zap.NewNop())
				t.Cleanup(mm.Close)
				pw, err := NewExactPoolWindow(disk, 256<<20, poolNames, false, base, zap.NewNop())
				require.NoError(t, err)
				mm.SetExactPoolWindow(pw)
				mm.SetRecordedDiskStores([]*DiskMocks{disk}, nil)
				mm.SetRecordedOfKind(disk.RangeKind)
				mm.SetRecordingSource(disk.RangeKeys)
				mm.SetMocksWithWindow([]*models.Mock{boot}, nil, models.BaseTime, base.Add(time.Hour))
				mm.ServeExactPool("gap-0", poolNames)

				used := make(map[string]bool)
				outcomes := make([]callOutcome, len(ops))
				tStart := time.Now()
				for i, op := range ops {
					nm, ok := wayBServeCall(t, mm, sp.kind, sp.cohortKey, func(m *models.Mock) bool {
						return m.Name != boot.Name && sp.matchTag(m, op.tag)
					}, op.consume)
					outcomes[i] = callOutcome{served: nm, refused: !ok}
					if ok && nm != "" {
						used[nm] = mm.IsOutsidePoolUsed(nm)
					}
				}
				elapsed := time.Since(tStart)
				deferred := integrations.HasDeferredGiantCohort(mm, sp.kind, sp.cohortKey)
				resBytes := pw.residentBytesAtom.Load()
				return outcomes, used, deferred, resBytes, elapsed
			}

			outOn, usedOn, defOn, resOn, durOn := runMode(0)       // production 32 MiB cap ON
			outOff, usedOff, defOff, resOff, durOff := runMode(-1) // byte cap OFF (resident)

			require.True(t, defOn, "%s: cap ON must defer 50x200KiB cohort as giant", sp.name)
			require.Equal(t, int64(0), resOn, "%s: cap ON must keep residentBytes == 0", sp.name)
			require.False(t, defOff, "%s: cap OFF must admit 50x200KiB cohort resident", sp.name)
			require.Greater(t, resOff, int64(32<<20), "%s: cap OFF must show >32 MiB resident", sp.name)

			require.Equal(t, outOff, outOn, "%s: cap ON vs cap OFF outcomes diverged", sp.name)
			require.Equal(t, usedOff, usedOn, "%s: cap ON vs cap OFF used marks diverged", sp.name)
			t.Logf("%s parity OK (%d calls, %d used): capON(stream)=%v/call (res=%dB) vs capOFF(resident)=%v/call (res=%dMiB)",
				sp.name, numOps, len(usedOn), durOn/numOps, resOn, durOff/numOps, resOff>>20)
		})
	}
}
