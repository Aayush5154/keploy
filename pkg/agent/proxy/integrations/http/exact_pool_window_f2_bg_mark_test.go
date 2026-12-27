package http_test

import (
	"context"
	"fmt"
	nethttp "net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	proxyPkg "go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// TestBackgroundCall_FindsOffHeapOptionalHTTPGapViaExactPoolWindow proves that
// when ExactPoolWindow omits optional HTTP/1.1 gap mocks beyond the resident
// cap from MockManager.background, backgroundCall still classifies a matching
// HTTP/1.1 miss as background via key-based disk lookup (while never matching
// non-background test-owned mocks).
func TestBackgroundCall_FindsOffHeapOptionalHTTPGapViaExactPoolWindow(t *testing.T) {
	disk, err := proxyPkg.NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	cutoff := t0.Add(time.Hour)

	ownMock := &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.HTTP,
		Name:    "test-owned-http",
		Spec: models.MockSpec{
			Metadata:         map[string]string{models.MetadataLifetimeKey: models.MetadataLifetimePerTest},
			ReqTimestampMock: cutoff.Add(time.Second),
			ResTimestampMock: cutoff.Add(time.Second + time.Millisecond),
			HTTPReq: &models.HTTPReq{
				Method: models.Method("GET"),
				URL:    "http://worker.local/v1/test-only",
				Header: map[string]string{"Host": "worker.local"},
			},
			HTTPResp: &models.HTTPResp{StatusCode: 200, Body: "test"},
		},
		TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
	}
	require.NoError(t, disk.Add(ownMock))

	poolNames := make([]string, 0, 50)
	explicitBg := make([]string, 0, 50)
	for i := 0; i < 50; i++ {
		name := fmt.Sprintf("http-opt-gap-%04d", i)
		at := cutoff.Add(time.Duration(i+10) * time.Second)
		mk := &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.HTTP,
			Name:    name,
			Spec: models.MockSpec{
				Metadata:         map[string]string{models.MetadataLifetimeKey: models.MetadataLifetimePerTest},
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(time.Millisecond),
				HTTPReq: &models.HTTPReq{
					Method: models.Method("GET"),
					URL:    fmt.Sprintf("http://worker.local/v1/gap-poll/%d", i),
					Header: map[string]string{"Host": "worker.local"},
				},
				HTTPResp: &models.HTTPResp{StatusCode: 200, Body: "ok"},
			},
			TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
		}
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, name)
		explicitBg = append(explicitBg, name)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	pw, err := proxyPkg.NewExactPoolWindow(disk, 32<<20, poolNames, false, cutoff, zap.NewNop())
	require.NoError(t, err)

	mm := proxyPkg.NewMockManager(proxyPkg.NewTreeDb(nil), proxyPkg.NewTreeDb(nil), zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactPoolWindow(pw)
	// Explicit worker/startup set is UNCUT (contains all 50 gap names), while
	// resident MockManager.background intentionally omits http-opt-gap-0049
	// (simulating the ExactPoolWindow cap on optional key-paged gap mocks).
	mm.SetExplicitWorkerStartupMocks(explicitBg)
	mm.SeedBackgroundRecordings(nil)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, cutoff.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	call := mm.MarkCallRound()
	hdr := nethttp.Header{"Host": {"worker.local"}}

	// 1. Off-heap optional HTTP/1.1 gap mock MUST be classified as background.
	okGap := httpparser.CheckBackgroundCallForTest(context.Background(), "GET", "http://worker.local/v1/gap-poll/49", hdr, nil, mm, call)
	require.True(t, okGap, "off-heap optional HTTP/1.1 gap mock must be classified as background via ExactPoolWindow key lookup")

	// 2. Test-owned mock on disk (not in explicit worker/startup set) MUST NOT
	// be classified as background.
	okOwn := httpparser.CheckBackgroundCallForTest(context.Background(), "GET", "http://worker.local/v1/test-only", hdr, nil, mm, call)
	require.False(t, okOwn, "test-owned HTTP mock on disk must never be classified as background")
}
