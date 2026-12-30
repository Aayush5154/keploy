//go:build linux

package agent

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	proxyPkg "go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	_ "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type gateAPoolWindowProxy struct {
	*f2PoolWindowProxy
}

func (p *gateAPoolWindowProxy) SeedStartupOwnedNames(names []string) {
	p.mm.SeedStartupOwnedNames(names)
}

func newGateAPoolWindowProxy() *gateAPoolWindowProxy {
	return &gateAPoolWindowProxy{f2PoolWindowProxy: &f2PoolWindowProxy{servingProxy: newServingProxy()}}
}

func makeGateAHTTPMock(name, method, path, body string, ts time.Time) *models.Mock {
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.HTTP,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"type":                     "Http",
				models.MetadataLifetimeKey: models.MetadataLifetimePerTest,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			HTTPReq: &models.HTTPReq{
				Method:     models.Method(method),
				ProtoMajor: 1,
				ProtoMinor: 1,
				URL:        "http://127.0.0.1:8097" + path,
				Header:     map[string]string{"Host": "127.0.0.1:8097"},
				Body:       body,
			},
			HTTPResp: &models.HTTPResp{
				StatusCode: 200,
				Header:     map[string]string{"Content-Type": "text/plain"},
				Body:       "resp-" + name,
			},
		},
		TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
	}
}

func stageDiskMocksForGateA(t *testing.T, ctx context.Context, a *Agent, mocks []*models.Mock) *proxyPkg.DiskMocks {
	t.Helper()
	disk, err := proxyPkg.NewDiskMocksWithBudget(zap.NewNop(), 8<<20)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(32 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, mk := range mocks {
		require.NoError(t, disk.Add(mk))
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()
	a.finalizeClientMocks(ctx, &ClientMockStorage{diskMocks: disk})
	return disk
}

// TestExactPoolWindowGateA_3300Start_27000Pause_StagingCountAndMixedKindSafety
// verifies large-startup staging bounds and mixed-protocol safety:
//   - Staging 3,300 pre-cutoff startup HTTP/1.1 recordings + 27,000 pause
//     recordings (30,300 total) with all 3,300 named in StartupMocks and
//     BackgroundMocks activates ExactPoolWindow (no pinned_names_overflow) and
//     decodes at most start pins + window budget at staging, never 30,000.
//   - Omitted plain StartupMocks still retain startupOwned identity in open
//     tests, non-key-paged startup mocks in a mixed-protocol set remain eagerly
//     loaded, and > 1,024 truly required workers still fall back cleanly.
func TestExactPoolWindowGateA_3300Start_27000Pause_StagingCountAndMixedKindSafety(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: t0.Add(10 * time.Minute), End: t0.Add(10*time.Minute + 5*time.Second)},
		{TestCase: "test-2", Start: t0.Add(20 * time.Minute), End: t0.Add(20*time.Minute + 5*time.Second)},
	}

	const (
		numStart = 3300
		numPause = 27000
	)

	t.Run("3300_http_start_plus_27000_pause_decodes_zero_at_staging", func(t *testing.T) {
		core, logs := observer.New(zapcore.DebugLevel)
		a, _ := wireAgent(t, models.MODE_TEST)
		a.logger = zap.New(core)
		p := newGateAPoolWindowProxy()
		a.Proxy = p

		all := make([]*models.Mock, 0, numStart+numPause+2)
		startupNames := make([]string, 0, numStart)
		bgNames := make([]string, 0, numStart)
		poolNames := make([]string, 0, numStart+numPause)

		// 3,300 pre-cutoff HTTP/1.1 startup mocks.
		for i := 0; i < numStart; i++ {
			name := fmt.Sprintf("http-boot-%05d", i)
			ts := t0.Add(time.Duration(i) * time.Millisecond)
			all = append(all, makeGateAHTTPMock(name, "GET", fmt.Sprintf("/boot/%d", i%32), "", ts))
			startupNames = append(startupNames, name)
			bgNames = append(bgNames, name)
			poolNames = append(poolNames, name)
		}
		// 1 own mock for test-1.
		all = append(all, makeGateAHTTPMock("own-test-1", "GET", "/own/1", "", windows[0].Start.Add(time.Second)))
		// 27,000 pause mocks (between test-1 and test-2, and after test-2).
		for i := 0; i < numPause; i++ {
			name := fmt.Sprintf("http-pause-%05d", i)
			var ts time.Time
			if i < numPause/2 {
				ts = windows[0].End.Add(time.Second + time.Duration(i)*time.Microsecond)
			} else {
				ts = windows[1].End.Add(time.Second + time.Duration(i-numPause/2)*time.Microsecond)
			}
			all = append(all, makeGateAHTTPMock(name, "GET", fmt.Sprintf("/pause/%d", i%64), "", ts))
			poolNames = append(poolNames, name)
		}

		disk := stageDiskMocksForGateA(t, ctx, a, all)
		loadsBefore := disk.DiskLoads()

		params := models.MockFilterParams{
			AfterTime:              models.BaseTime,
			BeforeTime:             windows[1].End.Add(time.Hour),
			FirstRecordedTestStart: windows[0].Start,
			RecordedWindows:        windows,
			StrictMockWindow:       true,
			BackgroundMocks:        bgNames,
			StartupMocks:           startupNames,
			ExactStaging:           true,
			Exact: &models.ExactServing{
				Stage: true,
				Pool:  poolNames,
				Order: []string{"test-1", "test-2"},
			},
		}
		require.NoError(t, a.UpdateMockParams(ctx, params))
		require.NotNil(t, p.mm.ActiveExactPoolWindow(), "3,300 startup + 27,000 pause HTTP/1.1 mocks must activate ExactPoolWindow instead of pinned_names_overflow")

		// Staging must decode at most start pins + window budget, never 30,000.
		stagedLoads := disk.DiskLoads() - loadsBefore
		require.LessOrEqual(t, stagedLoads, int64(unfilteredResidentLimit), "staging decoded %d mocks from disk (want <= %d, never 30,000)", stagedLoads, unfilteredResidentLimit)

		// Startup tier in RAM must stay empty/bounded (0 plain HTTP data mocks eagerly decoded).
		stResident, err := p.mm.GetStartupMocks()
		require.NoError(t, err)
		require.Empty(t, stResident, "plain HTTP startup mocks must stay off-heap on ExactPoolWindow")

		// No fallback warnings may have been logged.
		require.Empty(t, logs.FilterLevelExact(zapcore.WarnLevel).FilterMessage("exact pool window fell back to eager staging").All())

		// Omitted key-paged startup mocks must stay off-heap in MockManager.background.
		call := p.mm.MarkCallRound()
		require.Empty(t, integrations.BackgroundRecordingsAt(p.mm, call, models.HTTP), "key-paged StartupMocks must not be decoded into MockManager.background when preCutoffOffHeap is active")
	})

	t.Run("mixed_protocol_3300_http_plus_2_http2_keeps_http2_eager", func(t *testing.T) {
		core, logs := observer.New(zapcore.DebugLevel)
		a, _ := wireAgent(t, models.MODE_TEST)
		a.logger = zap.New(core)
		p := newGateAPoolWindowProxy()
		a.Proxy = p

		all := make([]*models.Mock, 0, numStart+2000+4)
		startupNames := make([]string, 0, numStart+2)
		bgNames := make([]string, 0, numStart+2)
		poolNames := make([]string, 0, numStart+2000+2)

		// 2 non-key-paged (HTTP/2) startup mocks first, plus 3,300 HTTP startup mocks.
		for i := 0; i < 2; i++ {
			name := fmt.Sprintf("h2-boot-%d", i)
			ts := t0.Add(time.Duration(i) * time.Millisecond)
			all = append(all, &models.Mock{
				Version: models.GetVersion(),
				Kind:    models.HTTP2,
				Name:    name,
				Spec: models.MockSpec{
					Metadata:         map[string]string{"type": "Http2"},
					ReqTimestampMock: ts,
					ResTimestampMock: ts.Add(time.Millisecond),
					HTTP2Req:         &models.HTTP2Req{Method: models.Method("GET"), URL: fmt.Sprintf("/h2/boot/%d", i)},
					HTTP2Resp:        &models.HTTP2Resp{StatusCode: 200, Body: "h2-ok"},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			})
			startupNames = append(startupNames, name)
			bgNames = append(bgNames, name)
			poolNames = append(poolNames, name)
		}
		for i := 0; i < numStart; i++ {
			name := fmt.Sprintf("http-boot-%05d", i)
			ts := t0.Add(time.Duration(i+10) * time.Millisecond)
			all = append(all, makeGateAHTTPMock(name, "GET", fmt.Sprintf("/boot/%d", i%32), "", ts))
			startupNames = append(startupNames, name)
			bgNames = append(bgNames, name)
			poolNames = append(poolNames, name)
		}
		for i := 0; i < 2000; i++ {
			name := fmt.Sprintf("http-pause-%05d", i)
			ts := windows[0].End.Add(time.Second + time.Duration(i)*time.Microsecond)
			all = append(all, makeGateAHTTPMock(name, "GET", fmt.Sprintf("/pause/%d", i%64), "", ts))
			poolNames = append(poolNames, name)
		}

		_ = stageDiskMocksForGateA(t, ctx, a, all)
		params := models.MockFilterParams{
			AfterTime:              models.BaseTime,
			BeforeTime:             windows[1].End.Add(time.Hour),
			FirstRecordedTestStart: windows[0].Start,
			RecordedWindows:        windows,
			StrictMockWindow:       true,
			BackgroundMocks:        bgNames,
			StartupMocks:           startupNames,
			ExactStaging:           true,
			Exact: &models.ExactServing{
				Stage: true,
				Pool:  poolNames,
				Order: []string{"test-1", "test-2"},
			},
		}
		require.NoError(t, a.UpdateMockParams(ctx, params))
		require.NotNil(t, p.mm.ActiveExactPoolWindow())

		stResident, err := p.mm.GetStartupMocks()
		require.NoError(t, err)
		require.Len(t, stResident, 2, "only the 2 non-key-paged HTTP/2 startup mocks must be eagerly resident")
		require.Empty(t, logs.FilterLevelExact(zapcore.WarnLevel).FilterMessage("exact pool window fell back to eager staging").All())

		call := p.mm.MarkCallRound()
		require.Empty(t, integrations.BackgroundRecordingsAt(p.mm, call, models.HTTP))
		require.Len(t, integrations.BackgroundRecordingsAt(p.mm, call, models.HTTP2), 2)
	})

	t.Run("truly_required_workers_over_limit_still_pin_and_fallback_with_warning", func(t *testing.T) {
		core, logs := observer.New(zapcore.DebugLevel)
		a, _ := wireAgent(t, models.MODE_TEST)
		a.logger = zap.New(core)
		p := newGateAPoolWindowProxy()
		a.Proxy = p

		const totalMocks = 5500
		const reqWorkers = 1050 // > unfilteredResidentLimit (1024), required (Optional=false, Place="")
		all := make([]*models.Mock, 0, totalMocks)
		workers := make([]models.MockEntry, 0, reqWorkers)
		poolNames := make([]string, 0, totalMocks)
		for i := 0; i < totalMocks; i++ {
			name := fmt.Sprintf("http-req-%05d", i)
			ts := windows[0].End.Add(time.Second + time.Duration(i)*time.Microsecond)
			all = append(all, makeGateAHTTPMock(name, "GET", fmt.Sprintf("/w/%d", i%16), "", ts))
			poolNames = append(poolNames, name)
			if i < reqWorkers {
				workers = append(workers, models.MockEntry{Name: name, Kind: string(models.HTTP)})
			}
		}

		_ = stageDiskMocksForGateA(t, ctx, a, all)
		params := models.MockFilterParams{
			AfterTime:              models.BaseTime,
			BeforeTime:             windows[1].End.Add(time.Hour),
			FirstRecordedTestStart: windows[0].Start,
			RecordedWindows:        windows,
			StrictMockWindow:       true,
			ExactStaging:           true,
			Exact: &models.ExactServing{
				Stage:  true,
				Pool:   poolNames,
				Worker: workers,
				Order:  []string{"test-1", "test-2"},
			},
		}
		require.NoError(t, a.UpdateMockParams(ctx, params))
		require.Nil(t, p.mm.ActiveExactPoolWindow(), ">1,024 truly required workers must still fall back to eager staging")

		warns := logs.FilterLevelExact(zapcore.WarnLevel).FilterMessage("exact pool window fell back to eager staging").All()
		require.Len(t, warns, 1, "fallback affecting >5,000 recordings must log at Warn level")
		require.Equal(t, "pinned_names_overflow", warns[0].ContextMap()["reason"])
		require.Greater(t, warns[0].ContextMap()["affected"], int64(5000))
	})
}

// TestExactPoolWindowGateA_FallbackLogsWarningOver5000AndDebugUnder5000
// verifies that falling back to eager staging logs a WARNING with its reason
// whenever > 5,000 recordings are affected, and stays at Debug for smaller
// sets (<= 5,000).
func TestExactPoolWindowGateA_FallbackLogsWarningOver5000AndDebugUnder5000(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: t0.Add(10 * time.Minute), End: t0.Add(10*time.Minute + 5*time.Second)},
	}

	t.Run("over_5000_mock_window_disabled_logs_warning", func(t *testing.T) {
		t.Setenv("KEPLOY_MOCK_WINDOW", "0")
		core, logs := observer.New(zapcore.DebugLevel)
		a, _ := wireAgent(t, models.MODE_TEST)
		a.logger = zap.New(core)
		p := newGateAPoolWindowProxy()
		a.Proxy = p

		const n = 5200
		all := make([]*models.Mock, 0, n)
		poolNames := make([]string, 0, n)
		for i := 0; i < n; i++ {
			name := fmt.Sprintf("http-w-%05d", i)
			ts := windows[0].End.Add(time.Second + time.Duration(i)*time.Microsecond)
			all = append(all, makeGateAHTTPMock(name, "GET", fmt.Sprintf("/w/%d", i%16), "", ts))
			poolNames = append(poolNames, name)
		}
		_ = stageDiskMocksForGateA(t, ctx, a, all)

		require.NoError(t, a.UpdateMockParams(ctx, models.MockFilterParams{
			AfterTime:              models.BaseTime,
			BeforeTime:             windows[0].End.Add(time.Hour),
			FirstRecordedTestStart: windows[0].Start,
			RecordedWindows:        windows,
			ExactStaging:           true,
			Exact: &models.ExactServing{
				Stage: true,
				Pool:  poolNames,
				Order: []string{"test-1"},
			},
		}))
		warns := logs.FilterLevelExact(zapcore.WarnLevel).FilterMessage("exact pool window fell back to eager staging").All()
		require.Len(t, warns, 1)
		require.Equal(t, "mock_window_disabled", warns[0].ContextMap()["reason"])
		require.EqualValues(t, n, warns[0].ContextMap()["affected"])
	})

	t.Run("over_5000_non_key_paged_kind_logs_warning", func(t *testing.T) {
		core, logs := observer.New(zapcore.DebugLevel)
		a, _ := wireAgent(t, models.MODE_TEST)
		a.logger = zap.New(core)
		p := newGateAPoolWindowProxy()
		a.Proxy = p

		const n = 5200
		all := make([]*models.Mock, 0, n)
		poolNames := make([]string, 0, n)
		for i := 0; i < n; i++ {
			name := fmt.Sprintf("redis-w-%05d", i)
			ts := windows[0].End.Add(time.Second + time.Duration(i)*time.Microsecond)
			all = append(all, makeBetweenRedisMock(name, fmt.Sprintf("k-%d", i), ts))
			poolNames = append(poolNames, name)
		}
		_ = stageDiskMocksForGateA(t, ctx, a, all)

		require.NoError(t, a.UpdateMockParams(ctx, models.MockFilterParams{
			AfterTime:              models.BaseTime,
			BeforeTime:             windows[0].End.Add(time.Hour),
			FirstRecordedTestStart: windows[0].Start,
			RecordedWindows:        windows,
			ExactStaging:           true,
			Exact: &models.ExactServing{
				Stage: true,
				Pool:  poolNames,
				Order: []string{"test-1"},
			},
		}))
		warns := logs.FilterLevelExact(zapcore.WarnLevel).FilterMessage("exact pool window fell back to eager staging").All()
		require.Len(t, warns, 1)
		require.Equal(t, "no_key_paged_kind_over_limit", warns[0].ContextMap()["reason"])
		require.EqualValues(t, n, warns[0].ContextMap()["affected"])
	})

	t.Run("under_5000_stays_debug_not_warning", func(t *testing.T) {
		t.Setenv("KEPLOY_MOCK_WINDOW", "0")
		core, logs := observer.New(zapcore.DebugLevel)
		a, _ := wireAgent(t, models.MODE_TEST)
		a.logger = zap.New(core)
		p := newGateAPoolWindowProxy()
		a.Proxy = p

		// 1,200 mocks with 16 KiB bodies -> >16 MiB decoded trigger, but <=5,000 affected.
		const n = 1200
		bigBody := strings.Repeat("a", 16*1024)
		all := make([]*models.Mock, 0, n)
		poolNames := make([]string, 0, n)
		for i := 0; i < n; i++ {
			name := fmt.Sprintf("http-small-%04d", i)
			ts := windows[0].End.Add(time.Second + time.Duration(i)*time.Microsecond)
			all = append(all, makeGateAHTTPMock(name, "GET", fmt.Sprintf("/s/%d", i%16), bigBody, ts))
			poolNames = append(poolNames, name)
		}
		_ = stageDiskMocksForGateA(t, ctx, a, all)

		require.NoError(t, a.UpdateMockParams(ctx, models.MockFilterParams{
			AfterTime:              models.BaseTime,
			BeforeTime:             windows[0].End.Add(time.Hour),
			FirstRecordedTestStart: windows[0].Start,
			RecordedWindows:        windows,
			ExactStaging:           true,
			Exact: &models.ExactServing{
				Stage: true,
				Pool:  poolNames,
				Order: []string{"test-1"},
			},
		}))
		require.Empty(t, logs.FilterLevelExact(zapcore.WarnLevel).FilterMessage("exact pool window fell back to eager staging").All())
		debugs := logs.FilterLevelExact(zapcore.DebugLevel).FilterMessage("exact pool window fell back to eager staging").All()
		require.Len(t, debugs, 1)
		require.Equal(t, "mock_window_disabled", debugs[0].ContextMap()["reason"])
	})
}
