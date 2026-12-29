package http_test

import (
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

func buildAuditCountedEnv(
	t *testing.T,
	base, liveNow time.Time,
	numPauses int,
	outsideMocks, openOwn []*models.Mock,
	targetGap int,
	openTest bool,
) (*proxy.MockManager, *atomic.Int64) {
	t.Helper()
	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(16 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	wins := make([]models.TestWindow, 0, numPauses)
	tcMocks := make([][]*models.Mock, numPauses)
	for p := 0; p < numPauses; p++ {
		start := base.Add(time.Duration(p*60+20) * time.Second)
		end := base.Add(time.Duration(p*60+40) * time.Second)
		wins = append(wins, models.TestWindow{
			TestCase: fmt.Sprintf("tc-%d", p+1),
			Start:    start,
			End:      end,
		})
		seed := makeR5ProdMock(
			fmt.Sprintf("tc%d-seed", p+1), http.MethodGet, fmt.Sprintf("http://127.0.0.1:8097/tc/%d", p+1),
			"", "", fmt.Sprintf(`{"tc":%d}`, p+1), start.Add(5*time.Second), true,
		)
		if err := disk.Add(seed); err != nil {
			t.Fatal(err)
		}
		tcMocks[p] = append(tcMocks[p], seed)
	}
	if openTest && targetGap >= 1 && targetGap <= numPauses {
		for _, om := range openOwn {
			if err := disk.Add(om); err != nil {
				t.Fatal(err)
			}
			tcMocks[targetGap-1] = append(tcMocks[targetGap-1], om)
		}
	}

	poolNames := make([]string, 0, len(outsideMocks))
	for _, m := range outsideMocks {
		if err := disk.Add(m); err != nil {
			t.Fatal(err)
		}
		poolNames = append(poolNames, m.Name)
	}
	if err := disk.Flush(); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 32<<20, poolNames, false, time.Time{}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SeedStartupCutoff(base.Add(20 * time.Second))
	mm.SeedRecordedWindows(wins)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	mm.SetExactPoolWindow(pw)
	mm.SetRecordedDiskStores([]*proxy.DiskMocks{disk}, nil)
	mm.SetRecordedOfKind(disk.RangeKind)

	// Count full index builds / full cohort scans (>=290 recordings visited in
	// one RangeKeys or RangeAll pass; excludes exact_literal_first's 257-item
	// small-set abort and single-mock name lookups).
	var fullScans atomic.Int64
	mm.SetRecordingSource(func(kind models.Kind, keys []string, visit func(name string, load func() (*models.Mock, error)) bool) error {
		visited := 0
		err := disk.RangeKeys(kind, keys, func(name string, load func() (*models.Mock, error)) bool {
			visited++
			return visit(name, load)
		})
		if visited >= 290 {
			fullScans.Add(1)
		}
		return err
	})
	mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		visited := 0
		err := disk.RangeAll(func(name string, load func() (*models.Mock, error)) bool {
			visited++
			return visit(name, load)
		})
		if visited >= 290 {
			fullScans.Add(1)
		}
		return err
	})
	mm.SetRecordedAllRequestsOnly(disk.RangeAllRequestsOnly)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Duration(numPauses*60+120)*time.Second))
	mm.ServeExactWorker(poolNames)

	for p := 1; p <= targetGap; p++ {
		mm.ServeExactTest(fmt.Sprintf("tc-%d", p), tcMocks[p-1])
		if openTest && p == targetGap {
			return mm, &fullScans
		}
		mm.CloseActiveTestWindow()
		mm.ServeExactPool(fmt.Sprintf("gap-%d", p), poolNames)
	}
	return mm, &fullScans
}

// TestHTTP_R8d_Audit21_BarePIIStamp_QuickIndexStaysOn verifies INBOX 04:57 #2
// (AUDIT 21): enterprise PII masking writes the bare stamp
// Metadata["keployPII"] = "v1:hash" onto EVERY recording of a masked run even
// when nothing was masked in that recording (no Noise, no keployPIIFields, no
// keployRedaction).
//
// Across BOTH scalar (GET query, POST lookup) AND array (single-element &
// multi-element POST JSON list) routes with 300 outside recordings (>256):
//  1. Quick index stays ON (builds == 1, slowPath == 0, zero Step-6 full scans
//     on never-recorded misses).
//  2. Answers (recorded hits + never-recorded refusals) are identical to the
//     exact same 300 recordings WITHOUT the bare stamp.
//  3. Control: a recording WITH real masked fields (keployPIIFields non-empty
//     or Noise non-empty) is STILL treated as masked/undecided and never
//     falsely refuses.
func TestHTTP_R8d_Audit21_BarePIIStamp_QuickIndexStaysOn(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveMoved := base.Add(24 * time.Hour)
	const (
		recDay    = "2026-12-28"
		liveDay   = "2026-12-29"
		numPauses = 5
		perPause  = 60 // 5 * 60 = 300 outside recordings (>256)
	)

	mkUUID := func(prefix string, i int) string {
		return fmt.Sprintf("%s-4444-4444-8444-%012x", prefix, i)
	}
	pauseTS := func(p, j int) time.Time {
		return base.Add(time.Duration((p-1)*60+45)*time.Second + time.Duration(j)*2*time.Millisecond)
	}

	applyBareStamp := func(mocks []*models.Mock) {
		for _, m := range mocks {
			if m.Spec.Metadata == nil {
				m.Spec.Metadata = make(map[string]string)
			}
			m.Spec.Metadata["keployPII"] = "v1:hash"
		}
	}

	type probeRes struct {
		label string
		code  int
		body  string
	}

	// 1. Scalar GET query route with 300 outside recordings carrying ONLY bare keployPII stamp.
	t.Run("scalar_get_bare_pii_stamp", func(t *testing.T) {
		mkURL := func(uid, day string) string {
			return fmt.Sprintf("http://127.0.0.1:8097/api/items?id=%s&day=%s", uid, day)
		}
		mkMocks := func(bareStamp bool) []*models.Mock {
			out := make([]*models.Mock, 0, numPauses*perPause)
			for p := 1; p <= numPauses; p++ {
				for j := 0; j < perPause; j++ {
					seq := (p-1)*perPause + j + 1
					out = append(out, makeR5ProdMock(
						fmt.Sprintf("get-out-p%d-%03d", p, j), http.MethodGet,
						mkURL(mkUUID("a1000001", seq), recDay), "", "",
						fmt.Sprintf(`{"value":"item-%d"}`, seq),
						pauseTS(p, j), false,
					))
				}
			}
			if bareStamp {
				applyBareStamp(out)
			}
			return out
		}

		runProbes := func(t *testing.T, bareStamp bool) (res []probeRes, builds, qCalls, slowCalls int64) {
			t.Helper()
			db, fullScans := buildAuditCountedEnv(t, base, liveMoved, numPauses, mkMocks(bareStamp), nil, 3, false)
			h := httpparser.New(zap.NewNop())
			httpparser.ResetHTTPShapeBucketCounters()
			fullScans.Store(0)

			probes := []struct {
				label string
				uid   string
			}{
				{"rec_hit_1", mkUUID("a1000001", 121)},
				{"rec_hit_2", mkUUID("a1000001", 122)},
				{"unrec_miss_1", mkUUID("f1000001", 1)},
				{"unrec_miss_2", mkUUID("f1000001", 2)},
			}
			for _, pr := range probes {
				c, _, rb := sendR5HTTP(t, h, db, http.MethodGet, mkURL(pr.uid, liveDay), "", "")
				res = append(res, probeRes{label: pr.label, code: c, body: rb})
			}
			return res, fullScans.Load(), httpparser.HTTPShapeBucketQueryCount(), httpparser.HTTPShapeBucketSlowPathCount()
		}

		baseRes, baseBuilds, baseQ, baseSlow := runProbes(t, false)
		stampRes, stampBuilds, stampQ, stampSlow := runProbes(t, true)
		t.Logf("[scalar_get] unstamped: builds=%d q=%d slow=%d res=%+v", baseBuilds, baseQ, baseSlow, baseRes)
		t.Logf("[scalar_get] bareStamp: builds=%d q=%d slow=%d res=%+v", stampBuilds, stampQ, stampSlow, stampRes)

		if baseBuilds < 1 || baseSlow != 0 || baseQ < 4 {
			t.Fatalf("unstamped baseline did not use quick index cleanly: builds=%d q=%d slow=%d", baseBuilds, baseQ, baseSlow)
		}
		if baseRes[0].code != http.StatusOK || baseRes[1].code != http.StatusOK ||
			baseRes[2].code != http.StatusBadGateway || baseRes[3].code != http.StatusBadGateway {
			t.Fatalf("unstamped baseline unexpected answers: %+v", baseRes)
		}
		if stampBuilds > baseBuilds {
			t.Errorf("bare keployPII stamp inflated scalar GET full scans: builds=%d (baseline %d)", stampBuilds, baseBuilds)
		}
		if stampSlow != 0 {
			t.Errorf("bare keployPII stamp forced scalar GET onto slow path: slowPath=%d (want 0)", stampSlow)
		}
		if stampQ < 4 {
			t.Errorf("bare keployPII stamp bypassed scalar GET quick index queries: q=%d (want >= 4)", stampQ)
		}
		for i := range baseRes {
			if stampRes[i].code != baseRes[i].code || stampRes[i].body != baseRes[i].body {
				t.Errorf("bare keployPII stamp changed scalar GET answer for %s: got (%d %q), want (%d %q)",
					baseRes[i].label, stampRes[i].code, stampRes[i].body, baseRes[i].code, baseRes[i].body)
			}
		}
	})

	// 2. Scalar POST lookup route with 300 outside recordings carrying ONLY bare keployPII stamp.
	t.Run("scalar_post_bare_pii_stamp", func(t *testing.T) {
		const urlStr = "http://127.0.0.1:8097/api/items/lookup"
		mkBody := func(uid, day string) string {
			return fmt.Sprintf(`{"id":%q,"day":%q,"kind":"item"}`, uid, day)
		}
		mkMocks := func(bareStamp bool) []*models.Mock {
			out := make([]*models.Mock, 0, numPauses*perPause)
			for p := 1; p <= numPauses; p++ {
				for j := 0; j < perPause; j++ {
					seq := (p-1)*perPause + j + 1
					out = append(out, makeR5ProdMock(
						fmt.Sprintf("post-out-p%d-%03d", p, j), http.MethodPost,
						urlStr, "", mkBody(mkUUID("a2000001", seq), recDay),
						fmt.Sprintf(`{"value":"post-%d"}`, seq),
						pauseTS(p, j), false,
					))
				}
			}
			if bareStamp {
				applyBareStamp(out)
			}
			return out
		}

		runProbes := func(t *testing.T, bareStamp bool) (res []probeRes, builds, qCalls, slowCalls int64) {
			t.Helper()
			db, fullScans := buildAuditCountedEnv(t, base, liveMoved, numPauses, mkMocks(bareStamp), nil, 3, false)
			h := httpparser.New(zap.NewNop())
			httpparser.ResetHTTPShapeBucketCounters()
			fullScans.Store(0)

			probes := []struct {
				label string
				uid   string
			}{
				{"rec_hit_1", mkUUID("a2000001", 121)},
				{"rec_hit_2", mkUUID("a2000001", 122)},
				{"unrec_miss_1", mkUUID("f2000001", 1)},
				{"unrec_miss_2", mkUUID("f2000001", 2)},
			}
			for _, pr := range probes {
				c, _, rb := sendR5HTTP(t, h, db, http.MethodPost, urlStr, "", mkBody(pr.uid, liveDay))
				res = append(res, probeRes{label: pr.label, code: c, body: rb})
			}
			return res, fullScans.Load(), httpparser.HTTPShapeBucketQueryCount(), httpparser.HTTPShapeBucketSlowPathCount()
		}

		baseRes, baseBuilds, baseQ, baseSlow := runProbes(t, false)
		stampRes, stampBuilds, stampQ, stampSlow := runProbes(t, true)
		t.Logf("[scalar_post] unstamped: builds=%d q=%d slow=%d res=%+v", baseBuilds, baseQ, baseSlow, baseRes)
		t.Logf("[scalar_post] bareStamp: builds=%d q=%d slow=%d res=%+v", stampBuilds, stampQ, stampSlow, stampRes)

		if baseBuilds < 1 || baseSlow != 0 || baseQ < 4 {
			t.Fatalf("unstamped baseline did not use quick index cleanly: builds=%d q=%d slow=%d", baseBuilds, baseQ, baseSlow)
		}
		if baseRes[0].code != http.StatusOK || baseRes[1].code != http.StatusOK ||
			baseRes[2].code != http.StatusBadGateway || baseRes[3].code != http.StatusBadGateway {
			t.Fatalf("unstamped baseline unexpected answers: %+v", baseRes)
		}
		if stampBuilds > baseBuilds {
			t.Errorf("bare keployPII stamp inflated scalar POST full scans: builds=%d (baseline %d)", stampBuilds, baseBuilds)
		}
		if stampSlow != 0 {
			t.Errorf("bare keployPII stamp forced scalar POST onto slow path: slowPath=%d (want 0)", stampSlow)
		}
		if stampQ < 4 {
			t.Errorf("bare keployPII stamp bypassed scalar POST quick index queries: q=%d (want >= 4)", stampQ)
		}
		for i := range baseRes {
			if stampRes[i].code != baseRes[i].code || stampRes[i].body != baseRes[i].body {
				t.Errorf("bare keployPII stamp changed scalar POST answer for %s: got (%d %q), want (%d %q)",
					baseRes[i].label, stampRes[i].code, stampRes[i].body, baseRes[i].code, baseRes[i].body)
			}
		}
	})

	// 3a. Single-element JSON list POST route (flattened into ShapeBucketIndex)
	//     with 300 outside recordings carrying ONLY bare keployPII stamp.
	t.Run("array_post_single_elem_bare_pii_stamp", func(t *testing.T) {
		const urlStr = "http://127.0.0.1:8097/api/items/find-one"
		mkBody := func(uid, day string) string {
			return fmt.Sprintf(`{"ids":[%q],"before":%q,"tag":"items"}`, uid, day)
		}
		mkMocks := func(bareStamp bool) []*models.Mock {
			out := make([]*models.Mock, 0, numPauses*perPause)
			for p := 1; p <= numPauses; p++ {
				for j := 0; j < perPause; j++ {
					seq := (p-1)*perPause + j + 1
					out = append(out, makeR5ProdMock(
						fmt.Sprintf("arr1-out-p%d-%03d", p, j), http.MethodPost,
						urlStr, "", mkBody(mkUUID("a3000001", seq), recDay),
						fmt.Sprintf(`{"value":"arr1-%d"}`, seq),
						pauseTS(p, j), false,
					))
				}
			}
			if bareStamp {
				applyBareStamp(out)
			}
			return out
		}

		runProbes := func(t *testing.T, bareStamp bool) (res []probeRes, builds, qCalls, slowCalls int64) {
			t.Helper()
			db, fullScans := buildAuditCountedEnv(t, base, liveMoved, numPauses, mkMocks(bareStamp), nil, 3, false)
			h := httpparser.New(zap.NewNop())
			httpparser.ResetHTTPShapeBucketCounters()
			fullScans.Store(0)

			probes := []struct {
				label string
				uid   string
			}{
				{"rec_hit_1", mkUUID("a3000001", 121)},
				{"rec_hit_2", mkUUID("a3000001", 122)},
				{"unrec_miss_1", mkUUID("f3000001", 1)},
				{"unrec_miss_2", mkUUID("f3000001", 2)},
			}
			for _, pr := range probes {
				c, _, rb := sendR5HTTP(t, h, db, http.MethodPost, urlStr, "", mkBody(pr.uid, liveDay))
				res = append(res, probeRes{label: pr.label, code: c, body: rb})
			}
			return res, fullScans.Load(), httpparser.HTTPShapeBucketQueryCount(), httpparser.HTTPShapeBucketSlowPathCount()
		}

		baseRes, baseBuilds, baseQ, baseSlow := runProbes(t, false)
		stampRes, stampBuilds, stampQ, stampSlow := runProbes(t, true)
		t.Logf("[array_post_1elem] unstamped: builds=%d q=%d slow=%d res=%+v", baseBuilds, baseQ, baseSlow, baseRes)
		t.Logf("[array_post_1elem] bareStamp: builds=%d q=%d slow=%d res=%+v", stampBuilds, stampQ, stampSlow, stampRes)

		if baseBuilds != 1 || baseSlow != 0 || baseQ < 4 {
			t.Fatalf("unstamped baseline did not use quick index cleanly: builds=%d q=%d slow=%d", baseBuilds, baseQ, baseSlow)
		}
		if baseRes[0].code != http.StatusOK || baseRes[1].code != http.StatusOK ||
			baseRes[2].code != http.StatusBadGateway || baseRes[3].code != http.StatusBadGateway {
			t.Fatalf("unstamped baseline unexpected answers: %+v", baseRes)
		}
		if stampBuilds != 1 {
			t.Errorf("bare keployPII stamp broke 1-elem array POST index build count: builds=%d (want 1)", stampBuilds)
		}
		if stampSlow != 0 {
			t.Errorf("bare keployPII stamp forced 1-elem array POST onto slow path: slowPath=%d (want 0)", stampSlow)
		}
		for i := range baseRes {
			if stampRes[i].code != baseRes[i].code || stampRes[i].body != baseRes[i].body {
				t.Errorf("bare keployPII stamp changed 1-elem array POST answer for %s: got (%d %q), want (%d %q)",
					baseRes[i].label, stampRes[i].code, stampRes[i].body, baseRes[i].code, baseRes[i].body)
			}
		}
	})

	// 3b. Multi-element JSON list POST route (routed through httpArrayRouteIndex)
	//     with 300 outside recordings carrying ONLY bare keployPII stamp.
	t.Run("array_post_multi_elem_bare_pii_stamp", func(t *testing.T) {
		const urlStr = "http://127.0.0.1:8097/api/items/find"
		mkBody := func(uid, day string) string {
			return fmt.Sprintf(`{"ids":[%q,"grp-alpha"],"before":%q,"tag":"items"}`, uid, day)
		}
		mkMocks := func(bareStamp bool) []*models.Mock {
			out := make([]*models.Mock, 0, numPauses*perPause)
			for p := 1; p <= numPauses; p++ {
				for j := 0; j < perPause; j++ {
					seq := (p-1)*perPause + j + 1
					out = append(out, makeR5ProdMock(
						fmt.Sprintf("arr2-out-p%d-%03d", p, j), http.MethodPost,
						urlStr, "", mkBody(mkUUID("a4000001", seq), recDay),
						fmt.Sprintf(`{"value":"arr2-%d"}`, seq),
						pauseTS(p, j), false,
					))
				}
			}
			if bareStamp {
				applyBareStamp(out)
			}
			return out
		}

		runProbes := func(t *testing.T, bareStamp bool) (res []probeRes, arrBuilds, arrHits, fullScans, slowCalls int64) {
			t.Helper()
			db, scanCnt := buildAuditCountedEnv(t, base, liveMoved, numPauses, mkMocks(bareStamp), nil, 3, false)
			h := httpparser.New(zap.NewNop())
			httpparser.ResetHTTPShapeBucketCounters()
			httpparser.ResetHTTPArrayRouteIndexStatsForTest()
			scanCnt.Store(0)

			probes := []struct {
				label string
				uid   string
			}{
				{"rec_hit_1", mkUUID("a4000001", 121)},
				{"rec_hit_2", mkUUID("a4000001", 122)},
				{"unrec_miss_1", mkUUID("f4000001", 1)},
				{"unrec_miss_2", mkUUID("f4000001", 2)},
			}
			for _, pr := range probes {
				c, _, rb := sendR5HTTP(t, h, db, http.MethodPost, urlStr, "", mkBody(pr.uid, liveDay))
				res = append(res, probeRes{label: pr.label, code: c, body: rb})
			}
			b, hits, _ := httpparser.HTTPArrayRouteIndexStatsForTest()
			return res, b, hits, scanCnt.Load(), httpparser.HTTPShapeBucketSlowPathCount()
		}

		baseRes, baseBuilds, baseHits, baseScans, baseSlow := runProbes(t, false)
		stampRes, stampBuilds, stampHits, stampScans, stampSlow := runProbes(t, true)
		t.Logf("[array_post_multi] unstamped: arrBuilds=%d arrHits=%d fullScans=%d slow=%d res=%+v",
			baseBuilds, baseHits, baseScans, baseSlow, baseRes)
		t.Logf("[array_post_multi] bareStamp: arrBuilds=%d arrHits=%d fullScans=%d slow=%d res=%+v",
			stampBuilds, stampHits, stampScans, stampSlow, stampRes)

		if baseBuilds != 1 || baseHits < 3 || baseScans != 1 || baseSlow != 0 {
			t.Fatalf("unstamped baseline did not use array route index cleanly: arrBuilds=%d arrHits=%d fullScans=%d slow=%d",
				baseBuilds, baseHits, baseScans, baseSlow)
		}
		if baseRes[0].code != http.StatusOK || baseRes[1].code != http.StatusOK ||
			baseRes[2].code != http.StatusBadGateway || baseRes[3].code != http.StatusBadGateway {
			t.Fatalf("unstamped baseline unexpected answers: %+v", baseRes)
		}
		if stampBuilds != 1 {
			t.Errorf("bare keployPII stamp broke multi-elem array POST index build count: arrBuilds=%d (want 1)", stampBuilds)
		}
		if stampHits < 3 {
			t.Errorf("bare keployPII stamp lost multi-elem array POST index cache hits: arrHits=%d (want >= 3)", stampHits)
		}
		if stampScans != 1 {
			t.Errorf("bare keployPII stamp triggered Step-6 full disk scans on multi-elem array POST: fullScans=%d (want 1)", stampScans)
		}
		if stampSlow != 0 {
			t.Errorf("bare keployPII stamp forced multi-elem array POST onto slow path: slowPath=%d (want 0)", stampSlow)
		}
		for i := range baseRes {
			if stampRes[i].code != baseRes[i].code || stampRes[i].body != baseRes[i].body {
				t.Errorf("bare keployPII stamp changed multi-elem array POST answer for %s: got (%d %q), want (%d %q)",
					baseRes[i].label, stampRes[i].code, stampRes[i].body, baseRes[i].code, baseRes[i].body)
			}
		}
	})

	// 4. Controls: recordings WITH real masked fields (keployPIIFields non-empty
	//    or Noise non-empty) MUST still be treated as masked/undecided and
	//    never falsely refuse.
	t.Run("control_real_masked_fields_never_falsely_refuse", func(t *testing.T) {
		t.Run("scalar_post_keployPIIFields", func(t *testing.T) {
			const urlStr = "http://127.0.0.1:8097/api/profile/lookup"
			mkBody := func(uid, email, day string) string {
				return fmt.Sprintf(`{"id":%q,"email":%q,"day":%q}`, uid, email, day)
			}
			out := make([]*models.Mock, 0, numPauses*perPause)
			targetUID := mkUUID("c1000001", 121)
			for p := 1; p <= numPauses; p++ {
				for j := 0; j < perPause; j++ {
					seq := (p-1)*perPause + j + 1
					uid := mkUUID("c1000001", seq)
					email := fmt.Sprintf("u%03d@corp.com", seq)
					if seq == 121 {
						email = "aaaa@bbbb.com"
					}
					m := makeR5ProdMock(
						fmt.Sprintf("ctl-pii-p%d-%03d", p, j), http.MethodPost,
						urlStr, "", mkBody(uid, email, recDay),
						fmt.Sprintf(`{"value":"profile-%d"}`, seq),
						pauseTS(p, j), false,
					)
					if seq == 121 {
						m.Spec.Metadata["keployPII"] = "v1:hash"
						m.Spec.Metadata["keployPIIFields"] = "email: body.email"
					}
					out = append(out, m)
				}
			}
			db, _ := buildAuditCountedEnv(t, base, liveMoved, numPauses, out, nil, 3, false)
			h := httpparser.New(zap.NewNop())
			c, mk, rb := sendR5HTTP(t, h, db, http.MethodPost, urlStr, "", mkBody(targetUID, "john@acme.com", recDay))
			if c != http.StatusOK || rb != `{"value":"profile-121"}` {
				t.Fatalf("real keployPIIFields scalar POST must NOT falsely refuse: got code=%d mk=%q rb=%q", c, mk, rb)
			}
		})

		t.Run("scalar_post_noise_non_empty", func(t *testing.T) {
			const urlStr = "http://127.0.0.1:8097/api/profile/noise"
			mkBody := func(uid, email, day string) string {
				return fmt.Sprintf(`{"id":%q,"email":%q,"day":%q}`, uid, email, day)
			}
			out := make([]*models.Mock, 0, numPauses*perPause)
			targetUID := mkUUID("c2000001", 121)
			for p := 1; p <= numPauses; p++ {
				for j := 0; j < perPause; j++ {
					seq := (p-1)*perPause + j + 1
					uid := mkUUID("c2000001", seq)
					email := fmt.Sprintf("u%03d@corp.com", seq)
					m := makeR5ProdMock(
						fmt.Sprintf("ctl-noise-p%d-%03d", p, j), http.MethodPost,
						urlStr, "", mkBody(uid, email, recDay),
						fmt.Sprintf(`{"value":"noise-%d"}`, seq),
						pauseTS(p, j), false,
					)
					if seq == 121 {
						m.Spec.Metadata["keployPII"] = "v1:hash"
						m.Spec.Metadata["keployPIIFields"] = "email: body.email"
						m.Noise = []string{"body.email"}
					}
					out = append(out, m)
				}
			}
			db, _ := buildAuditCountedEnv(t, base, liveMoved, numPauses, out, nil, 3, false)
			h := httpparser.New(zap.NewNop())
			c, mk, rb := sendR5HTTP(t, h, db, http.MethodPost, urlStr, "", mkBody(targetUID, "live-user@example.org", recDay))
			if c != http.StatusOK || rb != `{"value":"noise-121"}` {
				t.Fatalf("real Noise scalar POST must NOT falsely refuse: got code=%d mk=%q rb=%q", c, mk, rb)
			}
		})

		t.Run("array_post_noise_and_pii_fields", func(t *testing.T) {
			const urlStr = "http://127.0.0.1:8097/api/profile/find"
			mkBody := func(uid, email, day string) string {
				return fmt.Sprintf(`{"ids":[%q,"grp-alpha"],"email":%q,"before":%q}`, uid, email, day)
			}
			out := make([]*models.Mock, 0, numPauses*perPause)
			targetUID := mkUUID("c3000001", 121)
			for p := 1; p <= numPauses; p++ {
				for j := 0; j < perPause; j++ {
					seq := (p-1)*perPause + j + 1
					uid := mkUUID("c3000001", seq)
					email := fmt.Sprintf("u%03d@corp.com", seq)
					m := makeR5ProdMock(
						fmt.Sprintf("ctl-arr-p%d-%03d", p, j), http.MethodPost,
						urlStr, "", mkBody(uid, email, recDay),
						fmt.Sprintf(`{"value":"arr-masked-%d"}`, seq),
						pauseTS(p, j), false,
					)
					if seq == 121 {
						m.Spec.Metadata["keployPII"] = "v1:hash"
						m.Spec.Metadata["keployPIIFields"] = "email: body.email"
						m.Noise = []string{"body.email"}
					}
					out = append(out, m)
				}
			}
			db, _ := buildAuditCountedEnv(t, base, liveMoved, numPauses, out, nil, 3, false)
			h := httpparser.New(zap.NewNop())
			c, mk, rb := sendR5HTTP(t, h, db, http.MethodPost, urlStr, "", mkBody(targetUID, "live-user@example.org", recDay))
			if c != http.StatusOK || rb != `{"value":"arr-masked-121"}` {
				t.Fatalf("real masked array POST must NOT falsely refuse: got code=%d mk=%q rb=%q", c, mk, rb)
			}
		})
	})
}

// TestHTTP_R8d_Q17_StampParity verifies INBOX 05:03 #3 (AUDIT 22 — STAMP PARITY):
// The same seeded random calls against the same recordings across:
//
//	(i)   without stamp
//	(ii)  with bare stamp (keployPII: "v1:0123456789abcdef01234567", no Noise, no keployPIIFields)
//	(iii) with a masked field ONLY in the answer
//	      (keployPII: "v1:0123456789abcdef01234567",
//	       keployPIIFields: "email: response.body.email",
//	       Noise: ["^masked_resp_email@example\\.com$"],
//	       where "masked_resp_email@example.com" is inside HTTPResp.Body and NOT in HTTPReq)
//
// Covers pool=80 and pool=300, between-tests AND open-test, 1 caller AND 200
// concurrent callers, across never-recorded customer, recorded customer,
// app-made UUID, list read, and write routes.
//
// Asserts:
//  1. Verdict and served recording name are IDENTICAL across (i), (ii), and (iii)
//     for every call.
//  2. Never-recorded customer is REFUSED 502 (never gets another customer's row)
//     in all three variants (i), (ii), (iii) — both 1 caller and 200 concurrent.
//  3. On pool=300, quick path stays ON (builds == 1, slowPath == 0) for both
//     bare stamp (ii) and answer-only mask (iii).
func TestHTTP_R8d_Q17_StampParity(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(provenswitch.Unpin)

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveMoved := base.Add(24 * time.Hour)
	const (
		recDay     = "2026-12-28"
		liveDay    = "2026-12-29"
		numPauses  = 5
		bareStampV = "v1:0123456789abcdef01234567"
		respEmail  = "masked_resp_email@example.com"
	)

	type stampVariant int
	const (
		variantUnstamped stampVariant = iota
		variantBareStamp
		variantAnswerOnlyMask
		variantRedactedAuth
	)
	allVariants := []stampVariant{
		variantUnstamped,
		variantBareStamp,
		variantAnswerOnlyMask,
		variantRedactedAuth,
	}
	variantName := func(v stampVariant) string {
		switch v {
		case variantUnstamped:
			return "unstamped"
		case variantBareStamp:
			return "bare_stamp"
		case variantAnswerOnlyMask:
			return "answer_only_mask"
		case variantRedactedAuth:
			return "redacted_auth"
		default:
			return "unknown"
		}
	}
	liveAuthFor := func(v stampVariant) string {
		if v == variantRedactedAuth {
			return "Bearer live-secret-token-xyz"
		}
		return ""
	}

	applyVariant := func(mocks []*models.Mock, v stampVariant) {
		for _, m := range mocks {
			if m.Spec.Metadata == nil {
				m.Spec.Metadata = make(map[string]string)
			}
			switch v {
			case variantUnstamped:
				delete(m.Spec.Metadata, "keployPII")
				delete(m.Spec.Metadata, "keployPIIFields")
				delete(m.Spec.Metadata, "keployRedaction")
				m.Noise = nil
			case variantBareStamp:
				m.Spec.Metadata["keployPII"] = bareStampV
				delete(m.Spec.Metadata, "keployPIIFields")
				delete(m.Spec.Metadata, "keployRedaction")
				m.Noise = nil
			case variantAnswerOnlyMask:
				m.Spec.Metadata["keployPII"] = bareStampV
				m.Spec.Metadata["keployPIIFields"] = "email: response.body.email"
				delete(m.Spec.Metadata, "keployRedaction")
				m.Noise = []string{`^masked_resp_email@example\.com$`}
			case variantRedactedAuth:
				delete(m.Spec.Metadata, "keployPII")
				delete(m.Spec.Metadata, "keployPIIFields")
				m.Spec.Metadata["keployRedaction"] = "v1:secret"
				if m.Spec.HTTPReq != nil {
					if m.Spec.HTTPReq.Header == nil {
						m.Spec.HTTPReq.Header = make(map[string]string)
					}
					m.Spec.HTTPReq.Header["Authorization"] = "Bearer [REDACTED]"
				}
				m.Noise = []string{`^\[REDACTED\]$`}
			}
		}
	}

	mkUUID := func(prefix string, i int) string {
		return fmt.Sprintf("%s-4444-4444-8444-%012x", prefix, i)
	}
	pauseTS := func(p, j int) time.Time {
		return base.Add(time.Duration((p-1)*60+45)*time.Second + time.Duration(j)*2*time.Millisecond)
	}
	t4OwnTS := func(j int) time.Time {
		return base.Add(time.Duration(3*60+22)*time.Second + time.Duration(j)*5*time.Millisecond)
	}

	const (
		urlCustGET   = "http://127.0.0.1:8097/api/q17/cust"
		urlCustPOST  = "http://127.0.0.1:8097/api/q17/cust/lookup"
		urlAppMade   = "http://127.0.0.1:8097/api/q17/appmade"
		urlListRead  = "http://127.0.0.1:8097/api/q17/list/find"
		urlWriteData = "http://127.0.0.1:8097/api/q17/events"
	)

	mkCustGETURL := func(uid, day string) string {
		return fmt.Sprintf("%s?customer_id=%s&day=%s", urlCustGET, uid, day)
	}
	mkCustPOSTBody := func(uid, day string) string {
		return fmt.Sprintf(`{"customer_id":%q,"day":%q,"kind":"cust"}`, uid, day)
	}
	mkAppMadeBody := func(uid, day string) string {
		return fmt.Sprintf(`{"account_id":%q,"day":%q,"kind":"app"}`, uid, day)
	}
	mkListReadBody := func(uid, day string) string {
		return fmt.Sprintf(`{"ids":[%q,"grp-alpha"],"before":%q,"tag":"orders"}`, uid, day)
	}
	mkWriteBody := func(uid, day string) string {
		return fmt.Sprintf(`{"id":%q,"day":%q,"kind":"evt"}`, uid, day)
	}
	mkRespBody := func(tag string) string {
		return fmt.Sprintf(`{"value":%q,"email":%q}`, tag, respEmail)
	}

	// Build a single-route cohort (poolSize outside mocks + optional openOwn)
	// for clean, isolated per-route parity and builds==1 / slowPath==0 checks.
	buildRouteEnv := func(
		t *testing.T,
		route string,
		poolSize int,
		openTest bool,
		v stampVariant,
	) (*proxy.MockManager, *atomic.Int64) {
		t.Helper()
		perPause := poolSize / numPauses
		out := make([]*models.Mock, 0, poolSize)
		for p := 1; p <= numPauses; p++ {
			for j := 0; j < perPause; j++ {
				seq := (p-1)*perPause + j + 1
				var m *models.Mock
				switch route {
				case "cust_get":
					m = makeR5ProdMock(
						fmt.Sprintf("cg-p%d-%03d", p, j), http.MethodGet,
						mkCustGETURL(mkUUID("b1000001", seq), recDay), "", "",
						mkRespBody(fmt.Sprintf("cg-%d", seq)), pauseTS(p, j), false,
					)
				case "cust_post":
					m = makeR5ProdMock(
						fmt.Sprintf("cp-p%d-%03d", p, j), http.MethodPost,
						urlCustPOST, "", mkCustPOSTBody(mkUUID("b2000001", seq), recDay),
						mkRespBody(fmt.Sprintf("cp-%d", seq)), pauseTS(p, j), false,
					)
				case "app_made":
					m = makeR5ProdMock(
						fmt.Sprintf("am-p%d-%03d", p, j), http.MethodPost,
						urlAppMade, "", mkAppMadeBody(mkUUID("b3000001", seq), recDay),
						mkRespBody(fmt.Sprintf("am-%d", seq)), pauseTS(p, j), false,
					)
				case "list_read":
					m = makeR5ProdMock(
						fmt.Sprintf("lr-p%d-%03d", p, j), http.MethodPost,
						urlListRead, "", mkListReadBody(mkUUID("b4000001", seq), recDay),
						mkRespBody(fmt.Sprintf("lr-%d", seq)), pauseTS(p, j), false,
					)
				case "write":
					m = makeR5ProdMock(
						fmt.Sprintf("wr-p%d-%03d", p, j), http.MethodPost,
						urlWriteData, "", mkWriteBody(mkUUID("b5000001", seq), recDay),
						mkRespBody(fmt.Sprintf("wr-%d", seq)), pauseTS(p, j), false,
					)
				default:
					t.Fatalf("unknown route %q", route)
				}
				out = append(out, m)
			}
		}
		var own []*models.Mock
		if openTest && route == "app_made" {
			for j := 0; j < 3; j++ {
				own = append(own, makeR5ProdMock(
					fmt.Sprintf("am-own-%d", j), http.MethodPost,
					urlAppMade, "", mkAppMadeBody(mkUUID("d3000001", j+1), recDay),
					mkRespBody(fmt.Sprintf("am-own-%d", j)), t4OwnTS(j), true,
				))
			}
		}
		applyVariant(out, v)
		applyVariant(own, v)
		targetGap := 3
		if openTest {
			targetGap = 4
		}
		return buildAuditCountedEnv(t, base, liveMoved, numPauses, out, own, targetGap, openTest)
	}

	type callSpec struct {
		label  string
		method string
		urlStr string
		body   string
		unrec  bool // true when this call asks for a never-recorded customer (must refuse 502)
	}
	type callOut struct {
		code int
		mock string
		body string
	}

	// Deterministic seeded random call generator per route & pool size.
	genSeededCalls := func(route string, poolSize int, openTest bool) []callSpec {
		rng := rand.New(rand.NewSource(20261230 + int64(poolSize)))
		// Pick recorded seqs from pause 3 (visible in gap-3 and open tc-4).
		perPause := poolSize / numPauses
		p3Base := 2*perPause + 1
		pickRec := func() int { return p3Base + rng.Intn(perPause) }

		var calls []callSpec
		switch route {
		case "cust_get":
			for i := 0; i < 6; i++ {
				if i%2 == 0 {
					seq := pickRec()
					calls = append(calls, callSpec{
						label: fmt.Sprintf("rec_%d", i), method: http.MethodGet,
						urlStr: mkCustGETURL(mkUUID("b1000001", seq), liveDay),
					})
				} else {
					calls = append(calls, callSpec{
						label: fmt.Sprintf("unrec_%d", i), method: http.MethodGet,
						urlStr: mkCustGETURL(mkUUID("e1000001", 100+i), liveDay), unrec: true,
					})
				}
			}
		case "cust_post":
			for i := 0; i < 6; i++ {
				if i%2 == 0 {
					seq := pickRec()
					calls = append(calls, callSpec{
						label: fmt.Sprintf("rec_%d", i), method: http.MethodPost,
						urlStr: urlCustPOST, body: mkCustPOSTBody(mkUUID("b2000001", seq), liveDay),
					})
				} else {
					calls = append(calls, callSpec{
						label: fmt.Sprintf("unrec_%d", i), method: http.MethodPost,
						urlStr: urlCustPOST, body: mkCustPOSTBody(mkUUID("e2000001", 100+i), liveDay), unrec: true,
					})
				}
			}
		case "app_made":
			// 5 never-recorded app-made UUID calls: in open state with 3 own,
			// calls 0..2 get own-0..own-2, calls 3..4 refuse 502; in gap state all 5 refuse 502.
			for i := 0; i < 5; i++ {
				calls = append(calls, callSpec{
					label: fmt.Sprintf("new_app_%d", i), method: http.MethodPost,
					urlStr: urlAppMade, body: mkAppMadeBody(mkUUID("e3000001", 100+i), liveDay),
					unrec: !openTest || i >= 3,
				})
			}
		case "list_read":
			for i := 0; i < 6; i++ {
				if i%2 == 0 {
					seq := pickRec()
					calls = append(calls, callSpec{
						label: fmt.Sprintf("rec_%d", i), method: http.MethodPost,
						urlStr: urlListRead, body: mkListReadBody(mkUUID("b4000001", seq), liveDay),
					})
				} else {
					calls = append(calls, callSpec{
						label: fmt.Sprintf("unrec_%d", i), method: http.MethodPost,
						urlStr: urlListRead, body: mkListReadBody(mkUUID("e4000001", 100+i), liveDay), unrec: true,
					})
				}
			}
		case "write":
			for i := 0; i < 4; i++ {
				if i%2 == 0 {
					seq := pickRec()
					calls = append(calls, callSpec{
						label: fmt.Sprintf("rec_%d", i), method: http.MethodPost,
						urlStr: urlWriteData, body: mkWriteBody(mkUUID("b5000001", seq), liveDay),
					})
				} else {
					calls = append(calls, callSpec{
						label: fmt.Sprintf("unrec_%d", i), method: http.MethodPost,
						urlStr: urlWriteData, body: mkWriteBody(mkUUID("e5000001", 100+i), liveDay), unrec: true,
					})
				}
			}
		}
		return calls
	}

	routes := []string{"cust_get", "cust_post", "app_made", "list_read", "write"}

	// Part 1: 1-caller seeded parity across pool={80, 300}, state={between, open},
	// all 5 routes, and all 3 variants (unstamped, bare_stamp, answer_only_mask),
	// PLUS builds==1 & slowPath==0 on pool=300.
	for _, poolSize := range []int{80, 300} {
		for _, openTest := range []bool{false, true} {
			state := "between"
			if openTest {
				state = "open"
			}
			for _, route := range routes {
				subName := fmt.Sprintf("1c_pool%d_%s_%s", poolSize, state, route)
				t.Run(subName, func(t *testing.T) {
					calls := genSeededCalls(route, poolSize, openTest)
					results := make([][]callOut, len(allVariants))
					for _, v := range allVariants {
						db, fullScans := buildRouteEnv(t, route, poolSize, openTest, v)
						h := httpparser.New(zap.NewNop())
						httpparser.ResetHTTPShapeBucketCounters()
						httpparser.ResetHTTPArrayRouteIndexStatsForTest()
						fullScans.Store(0)

						liveAuth := liveAuthFor(v)
						out := make([]callOut, len(calls))
						for i, cs := range calls {
							c, mk, rb := sendR5HTTP(t, h, db, cs.method, cs.urlStr, liveAuth, cs.body)
							out[i] = callOut{code: c, mock: mk, body: rb}
						}
						results[v] = out

						// Never-recorded customer MUST be refused 502 in every variant.
						for i, cs := range calls {
							if cs.unrec && out[i].code != http.StatusBadGateway {
								t.Errorf("[%s/%s] call %s (never-recorded) LEAKED another row: code=%d mock=%q body=%q (want 502)",
									subName, variantName(v), cs.label, out[i].code, out[i].mock, out[i].body)
							}
						}

						// On pool=300, quick path MUST stay ON (builds==1, slowPath==0)
						// for unstamped, bare_stamp, AND answer_only_mask!
						if poolSize == 300 && v != variantRedactedAuth {
							slow := httpparser.HTTPShapeBucketSlowPathCount()
							qCalls := httpparser.HTTPShapeBucketQueryCount()
							scans := fullScans.Load()
							if route == "list_read" {
								arrB, _, _ := httpparser.HTTPArrayRouteIndexStatsForTest()
								if arrB != 1 || scans != 1 || slow != 0 {
									t.Errorf("[%s/%s] pool=300 array quick path degraded: arrBuilds=%d fullScans=%d slowPath=%d (want 1/1/0)",
										subName, variantName(v), arrB, scans, slow)
								}
							} else {
								if qCalls < int64(len(calls)) || slow != 0 {
									t.Errorf("[%s/%s] pool=300 scalar quick path degraded: q=%d fullScans=%d slowPath=%d (want q>=%d slow=0)",
										subName, variantName(v), qCalls, scans, slow, len(calls))
								}
							}
						}
					}

					// Parity: verdict + served recording name MUST be identical across (i), (ii), (iii), (iv).
					base := results[variantUnstamped]
					for _, v := range []stampVariant{variantBareStamp, variantAnswerOnlyMask, variantRedactedAuth} {
						got := results[v]
						for i, cs := range calls {
							if got[i].code != base[i].code || got[i].mock != base[i].mock || got[i].body != base[i].body {
								t.Errorf("[%s] STAMP PARITY MISMATCH on %s (%s vs unstamped): got=(%d %q %q) want=(%d %q %q)",
									subName, cs.label, variantName(v),
									got[i].code, got[i].mock, got[i].body,
									base[i].code, base[i].mock, base[i].body)
							}
						}
					}
				})
			}
		}
	}

	// Part 2: 200 concurrent callers with never-recorded customer UUIDs across
	// pool={80, 300}, state={between, open}, scalar GET & scalar POST & list POST,
	// and all 3 variants (i), (ii), (iii): 0/200 answered, 200/200 refused 502,
	// and builds==1 / slowPath==0 on pool=300!
	const burstN = 200
	for _, poolSize := range []int{80, 300} {
		for _, openTest := range []bool{false, true} {
			state := "between"
			if openTest {
				state = "open"
			}
			for _, route := range []string{"cust_get", "cust_post", "list_read"} {
				subName := fmt.Sprintf("200c_unrec_pool%d_%s_%s", poolSize, state, route)
				t.Run(subName, func(t *testing.T) {
					for _, v := range allVariants {
						db, fullScans := buildRouteEnv(t, route, poolSize, openTest, v)
						h := httpparser.New(zap.NewNop())
						httpparser.ResetHTTPShapeBucketCounters()
						httpparser.ResetHTTPArrayRouteIndexStatsForTest()
						fullScans.Store(0)

						liveAuth := liveAuthFor(v)
						var wg sync.WaitGroup
						var refCnt, leakCnt, otherCnt atomic.Int32
						firstLeak := make(chan string, 1)
						start := make(chan struct{})
						for i := 0; i < burstN; i++ {
							wg.Add(1)
							go func(cid int) {
								defer wg.Done()
								<-start
								var code int
								var mk, rb string
								switch route {
								case "cust_get":
									code, mk, rb = sendR5HTTP(t, h, db, http.MethodGet, mkCustGETURL(mkUUID("f7000001", cid+1), liveDay), liveAuth, "")
								case "cust_post":
									code, mk, rb = sendR5HTTP(t, h, db, http.MethodPost, urlCustPOST, liveAuth, mkCustPOSTBody(mkUUID("f8000001", cid+1), liveDay))
								case "list_read":
									code, mk, rb = sendR5HTTP(t, h, db, http.MethodPost, urlListRead, liveAuth, mkListReadBody(mkUUID("f9000001", cid+1), liveDay))
								}
								switch code {
								case http.StatusBadGateway:
									refCnt.Add(1)
								case http.StatusOK:
									leakCnt.Add(1)
									select {
									case firstLeak <- fmt.Sprintf("cid=%d mock=%q body=%q", cid, mk, strings.TrimSpace(rb)):
									default:
									}
								default:
									otherCnt.Add(1)
									select {
									case firstLeak <- fmt.Sprintf("cid=%d code=%d mock=%q body=%q", cid, code, mk, strings.TrimSpace(rb)):
									default:
									}
								}
							}(i)
						}
						close(start)
						wg.Wait()

						if refCnt.Load() != burstN || leakCnt.Load() != 0 || otherCnt.Load() != 0 {
							detail := ""
							select {
							case detail = <-firstLeak:
							default:
							}
							t.Errorf("[%s/%s] 200c never-recorded customer leak: refused=%d leaked=%d other=%d (want %d/0/0) first=%s",
								subName, variantName(v), refCnt.Load(), leakCnt.Load(), otherCnt.Load(), burstN, detail)
						}
						if poolSize == 300 && v != variantRedactedAuth {
							slow := httpparser.HTTPShapeBucketSlowPathCount()
							qCalls := httpparser.HTTPShapeBucketQueryCount()
							scans := fullScans.Load()
							if route == "list_read" {
								arrB, _, _ := httpparser.HTTPArrayRouteIndexStatsForTest()
								if arrB != 1 || scans != 1 || slow != 0 {
									t.Errorf("[%s/%s] 200c pool=300 array quick path degraded: arrBuilds=%d fullScans=%d slowPath=%d (want 1/1/0)",
										subName, variantName(v), arrB, scans, slow)
								}
							} else if qCalls < burstN || slow != 0 || scans > 10 {
								t.Errorf("[%s/%s] 200c pool=300 scalar quick path degraded: q=%d fullScans=%d slowPath=%d (want q>=%d fullScans<=10 slow=0)",
									subName, variantName(v), qCalls, scans, slow, burstN)
							}
						}
					}
				})
			}
		}
	}
}

// TestHTTP_R8d_Audit24_BearerTokenFixture_One3kCustQL reproduces the exact
// prbatch real-default obfuscated Bearer token fixture shape
// (handoff/prbatch/fixtures-token-1229/http.yaml: Authorization: Bearer <tok>,
// Noise: ["^Bearer <tok>$"], no keployRedaction, POST /own/find with filters
// array) and proves both between-tests and open-test states keep the array
// quick path ON (arrBuilds=1, fullScans=1, slowPath=0), return all recorded
// customer hits (200 right answer, never dropped to 0), and refuse all 200
// concurrent never-recorded customer calls (0 leaked).
func TestHTTP_R8d_Audit24_BearerTokenFixture_One3kCustQL(t *testing.T) {
	provenswitch.Pin(false)
	t.Cleanup(func() {
		provenswitch.Unpin()
		httpparser.SetCompareBypassFastPathsForTest(false)
	})

	base := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveMoved := base.Add(24*time.Hour + 15*time.Minute)
	const (
		numPauses  = 3
		perPause   = 100 // 300 outside recordings (>256)
		urlFind    = "http://127.0.0.1:8097/own/find"
		recDay     = "2026-12-28"
		liveDay    = "2026-12-29"
		recBearer  = "Bearer ddx8Yn6yRz4JwB9aKd2NeAk8ZnAz9Zm5"
		liveBearer = "Bearer liveBearerToken999999999999999"
		burstN     = 200
	)
	mkUUID := func(prefix string, i int) string {
		return fmt.Sprintf("%s-4444-4444-8444-%012x", prefix, i)
	}
	mkBody := func(reqID, custID, day string) string {
		return fmt.Sprintf(
			`{"request_id":%q,"customer":%q,"filters":[{"field":"created_at","op":"gte","value":%q},{"field":"status","op":"eq","value":"open"}]}`,
			reqID, custID, day,
		)
	}

	for _, openTest := range []bool{false, true} {
		stateName := "between"
		if openTest {
			stateName = "open"
		}
		t.Run(stateName, func(t *testing.T) {
			buildEnv := func(withToken bool) (*proxy.MockManager, *atomic.Int64) {
				out := make([]*models.Mock, 0, numPauses*perPause)
				for p := 1; p <= numPauses; p++ {
					for j := 0; j < perPause; j++ {
						seq := (p-1)*perPause + j + 1
						cust := mkUUID("679ca37c", seq)
						reqID := mkUUID("75a004fd", seq)
						ts := base.Add(time.Duration((p-1)*60+45)*time.Second + time.Duration(j)*2*time.Millisecond)
						m := makeR5ProdMock(
							fmt.Sprintf("tok-out-p%d-%03d", p, j), http.MethodPost, urlFind, "",
							mkBody(reqID, cust, recDay), "own-"+cust, ts, false,
						)
						if withToken {
							m.Spec.HTTPReq.Header["Authorization"] = recBearer
							m.Noise = []string{"^" + recBearer + "$"}
						}
						out = append(out, m)
					}
				}
				var own []*models.Mock
				if openTest {
					for j := 0; j < 5; j++ {
						cust := mkUUID("679ca399", j+1)
						reqID := mkUUID("75a00499", j+1)
						ts := base.Add(time.Duration(2*60+22)*time.Second + time.Duration(j)*5*time.Millisecond)
						m := makeR5ProdMock(
							fmt.Sprintf("tok-own-%d", j), http.MethodPost, urlFind, "",
							mkBody(reqID, cust, recDay), "own-"+cust, ts, true,
						)
						if withToken {
							m.Spec.HTTPReq.Header["Authorization"] = recBearer
							m.Noise = []string{"^" + recBearer + "$"}
						}
						own = append(own, m)
					}
				}
				return buildAuditCountedEnv(t, base, liveMoved, numPauses, out, own, 3, openTest)
			}

			for _, withToken := range []bool{false, true} {
				mode := "no_token"
				if withToken {
					mode = "bearer_obfuscated"
				}
				authHdr := ""
				if withToken {
					authHdr = liveBearer
				}
				db, fullScans := buildEnv(withToken)
				h := httpparser.New(zap.NewNop())
				httpparser.ResetHTTPShapeBucketCounters()
				httpparser.ResetHTTPArrayRouteIndexStatsForTest()
				fullScans.Store(0)

				// 1. 20 recorded customer hits from the visible pause (Pause 3 in
				// gap-3 between; Pause 2 in tc3 open) must ALL return 200 with exact
				// own row.
				baseSeq := (numPauses - 1) * perPause
				if openTest {
					baseSeq = perPause
				}
				for k := 1; k <= 20; k++ {
					seq := baseSeq + k
					cust := mkUUID("679ca37c", seq)
					liveReqID := mkUUID("88000001", k)
					c, _, rb := sendR5HTTP(t, h, db, http.MethodPost, urlFind, authHdr, mkBody(liveReqID, cust, liveDay))
					want := "own-" + cust
					if c != http.StatusOK || strings.TrimSpace(rb) != want {
						t.Fatalf("[%s/%s] recorded customer #%d got (%d %q), want (200 %q)", mode, stateName, k, c, strings.TrimSpace(rb), want)
					}
				}
				if openTest {
					for j := 0; j < 5; j++ {
						cust := mkUUID("679ca399", j+1)
						liveReqID := mkUUID("88000099", j+1)
						c, _, rb := sendR5HTTP(t, h, db, http.MethodPost, urlFind, authHdr, mkBody(liveReqID, cust, liveDay))
						want := "own-" + cust
						if c != http.StatusOK || strings.TrimSpace(rb) != want {
							t.Fatalf("[%s/%s] own customer #%d got (%d %q), want (200 %q)", mode, stateName, j, c, strings.TrimSpace(rb), want)
						}
					}
				}

				// 2. 200 concurrent never-recorded customer calls (must ALL refuse 502, 0 leaked).
				var refCnt, leakCnt atomic.Int32
				var wg sync.WaitGroup
				start := make(chan struct{})
				for i := 0; i < burstN; i++ {
					wg.Add(1)
					go func(cid int) {
						defer wg.Done()
						<-start
						cust := mkUUID("99990001", cid+1)
						liveReqID := mkUUID("88990001", cid+1)
						c, _, _ := sendR5HTTP(t, h, db, http.MethodPost, urlFind, authHdr, mkBody(liveReqID, cust, liveDay))
						if c == http.StatusBadGateway {
							refCnt.Add(1)
						} else {
							leakCnt.Add(1)
						}
					}(i)
				}
				close(start)
				wg.Wait()

				arrB, _, _ := httpparser.HTTPArrayRouteIndexStatsForTest()
				slow := httpparser.HTTPShapeBucketSlowPathCount()
				scans := fullScans.Load()
				t.Logf("[%s/%s] 20/20 hits OK, 200c unrec refused=%d leaked=%d arrBuilds=%d fullScans=%d slowPath=%d",
					mode, stateName, refCnt.Load(), leakCnt.Load(), arrB, scans, slow)
				if refCnt.Load() != burstN || leakCnt.Load() != 0 {
					t.Fatalf("[%s/%s] 200c never-recorded want %d/0, got refused=%d leaked=%d",
						mode, stateName, burstN, refCnt.Load(), leakCnt.Load())
				}
				if arrB != 1 || scans != 1 || slow != 0 {
					t.Errorf("[%s/%s] quick path degraded: arrBuilds=%d fullScans=%d slowPath=%d (want 1/1/0)",
						mode, stateName, arrB, scans, slow)
				}
			}
		})
	}
}
