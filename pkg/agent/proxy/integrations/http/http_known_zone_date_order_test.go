package http_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	httpparser "go.keploy.io/server/v3/pkg/agent/proxy/integrations/http"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

// TestHTTP_KnownZoneDateOrderingAndUnlearnedCrossMidnight verifies INBOX
// 04:10 #3 and INBOX 04:30 #2:
//  1. Between tests, a POST carrying a plain or extra-form calendar date prefers
//     a recording that fits in a known clock zone (UTC, Local, recording zone,
//     replay Now zone, learned AppZone) ahead of one that fits only via a
//     phantom IANA offset (such as UTC+13:45 or UTC+01:00), in both
//     yest_then_today and today_then_yest orders across both M0 and M1.
//  2. The rule strictly orders and never refuses: an app in +05:30 beside a
//     UTC agent whose zone is unlearned, crossing midnight between recording
//     (18:45 UTC = 00:15 +05:30) and replay (18:15 UTC = 23:45 +05:30), is
//     still answered as today when no known-zone recording fits.
func TestHTTP_KnownZoneDateOrderingAndUnlearnedCrossMidnight(t *testing.T) {
	hdrs := http.Header{
		"Host":         {"api.internal"},
		"Accept":       {"application/json"},
		"Content-Type": {"application/json"},
	}

	buildGapEnv := func(t *testing.T, recAt, liveNow time.Time, recMocks []*models.Mock, openTest bool) *proxy.MockManager {
		t.Helper()
		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(8 << 20)
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		tc1Own := makeHTTPWindowMock("tc1-own", "GET", "http://api.internal/tc1", `{"tc":1}`, recAt.Add(-30*time.Second))
		tc1Own.TestModeInfo.IsFiltered = true
		tc1Own.TestModeInfo.Lifetime = models.LifetimePerTest
		tc1Own.TestModeInfo.LifetimeDerived = true
		tc1Own.Spec.Metadata["lifetime"] = models.MetadataLifetimePerTest

		tc2Own := makeHTTPWindowMock("tc2-own", "GET", "http://api.internal/tc2", `{"tc":2}`, recAt.Add(60*time.Second))
		tc2Own.TestModeInfo.IsFiltered = true
		tc2Own.TestModeInfo.Lifetime = models.LifetimePerTest
		tc2Own.TestModeInfo.LifetimeDerived = true
		tc2Own.Spec.Metadata["lifetime"] = models.MetadataLifetimePerTest

		poolNames := make([]string, 0, len(recMocks))
		for _, m := range recMocks {
			if err := disk.Add(m); err != nil {
				t.Fatal(err)
			}
			poolNames = append(poolNames, m.Name)
		}
		if err := disk.Add(tc1Own); err != nil {
			t.Fatal(err)
		}
		if err := disk.Add(tc2Own); err != nil {
			t.Fatal(err)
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
		mm.SeedStartupCutoff(recAt.Add(-40 * time.Second))
		mm.SeedRecordedWindows([]models.TestWindow{
			{TestCase: "tc-1", Start: recAt.Add(-40 * time.Second), End: recAt.Add(-20 * time.Second)},
			{TestCase: "tc-2", Start: recAt.Add(50 * time.Second), End: recAt.Add(80 * time.Second)},
		})
		mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
		mm.SetExactPoolWindow(pw)
		mm.SetRecordedAll(disk.RangeAll)
		mm.SetRecordedAllRequestsOnly(disk.RangeAllRequestsOnly)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, recAt.Add(300*time.Second))

		if openTest {
			mm.ServeExactTest("tc-1", append([]*models.Mock{tc1Own}, recMocks...))
		} else {
			mm.ServeExactTest("tc-1", []*models.Mock{tc1Own})
			mm.CloseActiveTestWindow()
			mm.ServeExactPool(models.PoolKeyNone, poolNames)
		}
		return mm
	}

	makePost := func(name, dayVal, respBody string, ts time.Time, perTest bool) *models.Mock {
		m := makeHTTPWindowMock(name, "POST", "http://api.internal/report", respBody, ts)
		m.Spec.HTTPReq.Header["Content-Type"] = "application/json"
		m.Spec.HTTPReq.Body = fmt.Sprintf(`{"day":%q}`, dayVal)
		if perTest {
			m.TestModeInfo.IsFiltered = true
			m.TestModeInfo.Lifetime = models.LifetimePerTest
			m.TestModeInfo.LifetimeDerived = true
			m.Spec.Metadata["lifetime"] = models.MetadataLifetimePerTest
		} else {
			m.TestModeInfo.Lifetime = models.LifetimeSession
			m.TestModeInfo.LifetimeDerived = true
			m.Spec.Metadata["lifetime"] = models.MetadataLifetimeSession
			m.TestModeInfo.Consume = models.ConsumeReuse
		}
		return m
	}

	type clockCase struct {
		name     string
		recAt    time.Time
		liveNow  time.Time
		recYest  string
		recToday string
		liveYest string
		liveTod  string
	}
	clockCases := []clockCase{
		{
			name:     "utc1345_iso",
			recAt:    time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC),
			liveNow:  time.Date(2026, 12, 26, 10, 30, 0, 0, time.UTC),
			recYest:  "2026-12-23",
			recToday: "2026-12-24",
			liveYest: "2026-12-25",
			liveTod:  "2026-12-26",
		},
		{
			name:     "utc1345_nS",
			recAt:    time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC),
			liveNow:  time.Date(2026, 12, 26, 10, 30, 0, 0, time.UTC),
			recYest:  "Dec 23, 2026",
			recToday: "Dec 24, 2026",
			liveYest: "Dec 25, 2026",
			liveTod:  "Dec 26, 2026",
		},
		{
			name:     "utc1345_L2s",
			recAt:    time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC),
			liveNow:  time.Date(2026, 12, 26, 10, 30, 0, 0, time.UTC),
			recYest:  "year=2026/month=12/day=23",
			recToday: "year=2026/month=12/day=24",
			liveYest: "year=2026/month=12/day=25",
			liveTod:  "year=2026/month=12/day=26",
		},
		{
			name:     "utc0100_pn470_iso",
			recAt:    time.Date(2026, 12, 25, 22, 51, 52, 0, time.UTC),
			liveNow:  time.Date(2026, 12, 27, 23, 21, 52, 0, time.UTC),
			recYest:  "2026-12-24",
			recToday: "2026-12-25",
			liveYest: "2026-12-26",
			liveTod:  "2026-12-27",
		},
	}

	for _, mode := range []struct {
		name   string
		proven bool
	}{
		{name: "default_proven0", proven: false},
		{name: "proven1", proven: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			provenswitch.Pin(mode.proven)
			t.Cleanup(provenswitch.Unpin)
			ctx := context.Background()

			for _, cc := range clockCases {
				for _, order := range []string{"yest_then_today", "today_then_yest"} {
					t.Run(cc.name+"/"+order, func(t *testing.T) {
						mYest := makePost("rec-yest", cc.recYest, `{"ans":"YEST"}`, cc.recAt.Add(time.Second), false)
						mToday := makePost("rec-today", cc.recToday, `{"ans":"TODAY"}`, cc.recAt.Add(2*time.Second), false)
						mm := buildGapEnv(t, cc.recAt, cc.liveNow, []*models.Mock{mYest, mToday}, false)

						calls := []struct {
							day  string
							want string
						}{
							{day: cc.liveYest, want: `{"ans":"YEST"}`},
							{day: cc.liveTod, want: `{"ans":"TODAY"}`},
						}
						if order == "today_then_yest" {
							calls[0], calls[1] = calls[1], calls[0]
						}

						for i, call := range calls {
							ok, got, _, _, err := httpparser.MatchForWindowTest(
								ctx, "POST", "http://api.internal/report", hdrs,
								[]byte(fmt.Sprintf(`{"day":%q}`, call.day)),
								mm, mm, nil, true, true,
							)
							if err != nil {
								t.Fatalf("call %d (%s) err: %v", i+1, call.day, err)
							}
							if !ok || got == nil || got.Spec.HTTPResp == nil {
								t.Fatalf("call %d (%s) refused; want %s", i+1, call.day, call.want)
							}
							if body := got.Spec.HTTPResp.EffectiveBody(); body != call.want {
								t.Fatalf("call %d (%s) got %s (mock %s), want %s", i+1, call.day, body, got.Name, call.want)
							}
						}
					})
				}
			}

			// INBOX 04:10 #3 / 04:30 #2: app in +05:30, agent in UTC, zone NOT learned,
			// across midnight (18:45 UTC = 00:15 +05:30 next day -> 18:15 UTC = 23:45 +05:30
			// same day). Must still be answered as today (ordering never refuses).
			for _, openTest := range []bool{false, true} {
				phase := "gap"
				if openTest {
					phase = "open_test"
				}
				t.Run("ist_plus0530_unlearned_across_midnight/"+phase, func(t *testing.T) {
					recAt := time.Date(2026, 12, 24, 18, 45, 0, 0, time.UTC)   // 2026-12-25 00:15 +05:30
					liveNow := time.Date(2026, 12, 26, 18, 15, 0, 0, time.UTC) // 2026-12-26 23:45 +05:30
					mTod := makePost("rec-ist-today", "2026-12-25", `{"ans":"TODAY_IST"}`, recAt.Add(time.Second), openTest)
					mm := buildGapEnv(t, recAt, liveNow, []*models.Mock{mTod}, openTest)

					ok, got, _, _, err := httpparser.MatchForWindowTest(
						ctx, "POST", "http://api.internal/report", hdrs,
						[]byte(`{"day":"2026-12-26"}`),
						mm, mm, nil, true, true,
					)
					if err != nil {
						t.Fatalf("err: %v", err)
					}
					if !ok || got == nil || got.Spec.HTTPResp == nil {
						t.Fatalf("unlearned +05:30 app across midnight was refused; must be answered as today")
					}
					if body := got.Spec.HTTPResp.EffectiveBody(); body != `{"ans":"TODAY_IST"}` {
						t.Fatalf("got %s, want %s", body, `{"ans":"TODAY_IST"}`)
					}
				})
			}
		})
	}
}
