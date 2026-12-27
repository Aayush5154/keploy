package agent

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	proxyPkg "go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// TestRecordedSetByKeysSources_TwoDisksAndResidentParity verifies cc2 F2/F4:
// recordedSetByKeysSources shares one resident snapshot and produces identical
// names and request-time order between plainSrc and metaSrc across both
// unfilteredDisk, diskMocks, and in-memory resident mocks, while skipping
// filtered disk entries with zero decodes when skipMeta returns true.
func TestRecordedSetByKeysSources_TwoDisksAndResidentParity(t *testing.T) {
	const key = "agent-meta-parity-key"
	t.Cleanup(models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m != nil && m.Kind == models.HTTP2 {
			return []string{key}
		}
		return nil
	}))

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	mk := func(name string, ts time.Time, life models.Lifetime) *models.Mock {
		return &models.Mock{
			Version: models.GetVersion(),
			Name:    name,
			Kind:    models.HTTP2,
			Spec: models.MockSpec{
				Metadata:         map[string]string{models.MetadataLifetimeKey: string(life)},
				ReqTimestampMock: ts,
				ResTimestampMock: ts.Add(time.Millisecond),
				HTTP2Req:         &models.HTTP2Req{Method: "GET", Authority: "svc:443", URL: "/parity"},
				HTTP2Resp:        &models.HTTP2Resp{StatusCode: 200, Body: "ok"},
			},
			TestModeInfo: models.TestModeInfo{Lifetime: life, LifetimeDerived: true},
		}
	}

	unfDisk, err := proxyPkg.NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	require.NoError(t, err)
	t.Cleanup(func() { _ = unfDisk.Close() })
	unfDisk.SetIndexBudget(8 << 20)
	unfDisk.SetSortByReqTime()
	require.NoError(t, unfDisk.Add(mk("unf-early", base.Add(1*time.Second), models.LifetimeSession)))
	require.NoError(t, unfDisk.Add(mk("unf-later", base.Add(25*time.Second), models.LifetimePerTest)))
	require.NoError(t, unfDisk.Flush())
	unfDisk.Finalize()

	perTestDisk, err := proxyPkg.NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	require.NoError(t, err)
	t.Cleanup(func() { _ = perTestDisk.Close() })
	perTestDisk.SetIndexBudget(8 << 20)
	perTestDisk.SetSortByReqTime()
	require.NoError(t, perTestDisk.Add(mk("disk-mid", base.Add(5*time.Second), models.LifetimePerTest)))
	require.NoError(t, perTestDisk.Add(mk("disk-later", base.Add(30*time.Second), models.LifetimePerTest)))
	require.NoError(t, perTestDisk.Flush())
	perTestDisk.Finalize()

	resident := mk("res-inmem", base.Add(3*time.Second), models.LifetimePerTest)

	ag := &Agent{logger: zap.NewNop()}
	storage := &ClientMockStorage{
		unfilteredDisk: unfDisk,
		diskMocks:      perTestDisk,
		filtered:       []*models.Mock{resident},
	}
	ag.clientMocks.Store(uint64(0), storage)

	plainSrc, metaSrc := ag.recordedSetByKeysSources()
	require.NotNil(t, plainSrc)
	require.NotNil(t, metaSrc)

	collectPlain := func() []string {
		var out []string
		err := plainSrc(models.HTTP2, []string{key}, func(name string, load func() (*models.Mock, error)) bool {
			m, lerr := load()
			require.NoError(t, lerr)
			require.Equal(t, name, m.Name)
			out = append(out, name)
			return true
		})
		require.NoError(t, err)
		return out
	}
	collectMeta := func(skip func(proxyPkg.OffHeapEntryMeta) bool) []string {
		var out []string
		err := metaSrc(models.HTTP2, []string{key}, skip, func(name string, load func() (*models.Mock, error)) bool {
			m, lerr := load()
			require.NoError(t, lerr)
			require.Equal(t, name, m.Name)
			out = append(out, name)
			return true
		})
		require.NoError(t, err)
		return out
	}

	wantAll := []string{"unf-early", "res-inmem", "disk-mid", "unf-later", "disk-later"}
	require.Equal(t, wantAll, collectPlain())
	require.Equal(t, wantAll, collectMeta(nil))

	// With skipMeta filtering reqTs > base+10s, later-pause disk entries are
	// skipped in zero decodes while early disk + resident entries stay ordered.
	cutoff := base.Add(10 * time.Second).UnixNano()
	uLoads0 := unfDisk.DiskLoads()
	dLoads0 := perTestDisk.DiskLoads()
	gotFiltered := collectMeta(func(meta proxyPkg.OffHeapEntryMeta) bool {
		return meta.OrigLifetime == models.LifetimePerTest && meta.ReqTsNano > cutoff
	})
	require.Equal(t, []string{"unf-early", "res-inmem", "disk-mid"}, gotFiltered)
	require.Equal(t, int64(1), unfDisk.DiskLoads()-uLoads0, "only unf-early should decode")
	require.Equal(t, int64(1), perTestDisk.DiskLoads()-dLoads0, "only disk-mid should decode")
}
