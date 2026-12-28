package generic

import (
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
)

func genericResponseEchoBody(m *models.Mock) string {
	b := genericCanonicalAnswerBytesForPause(m)
	if len(b) == 0 {
		return ""
	}
	return string(b)
}

func genericResponseEchoesBindings(m *models.Mock, bindings []genericDynamicBinding, opts dynamicval.Options) bool {
	if m == nil || len(bindings) == 0 {
		return false
	}
	body := genericResponseEchoBody(m)
	if body == "" {
		return false
	}
	diffs := make([]integrations.ResponseEchoDiff, 0, len(bindings))
	for _, b := range bindings {
		if b.rec != "" && b.rec != b.live {
			diffs = append(diffs, integrations.ResponseEchoDiff{Rec: b.rec, Live: b.live})
		}
	}
	if len(diffs) == 0 {
		return false
	}
	return integrations.ResponseEchoesNonClockRecordedDiff(body, diffs, opts)
}

func genericResponseEchoesRawDiff(m *models.Mock, recRaw, liveRaw []byte, opts dynamicval.Options) bool {
	if m == nil || len(recRaw) == 0 || len(liveRaw) == 0 {
		return false
	}
	body := genericResponseEchoBody(m)
	if body == "" {
		return false
	}
	diffs := integrations.ExtractRawTextResponseEchoDiffs(recRaw, liveRaw)
	if len(diffs) == 0 {
		return false
	}
	return integrations.ResponseEchoesNonClockRecordedDiff(body, diffs, opts)
}

// genericRawDiffHasOffClockDate reports whether recRaw and liveRaw differ on a
// bare calendar date token whose live value does not fit the clock shift from
// opts.RecordedAt to opts.Now (for example, a never-recorded old date like
// 2019-03-04 paired with a new UUID on a write).
func genericRawDiffHasOffClockDate(recRaw, liveRaw []byte, opts dynamicval.Options) bool {
	if len(recRaw) == 0 || len(liveRaw) == 0 || opts.RecordedAt.IsZero() || opts.Now.IsZero() {
		return false
	}
	diffs := integrations.ExtractRawTextResponseEchoDiffs(recRaw, liveRaw)
	for _, d := range diffs {
		if d.Rec == "" || d.Live == "" || d.Rec == d.Live {
			continue
		}
		if isBareCalendarDate(d.Rec) && isBareCalendarDate(d.Live) && !dynamicval.SameClockDistance(d.Rec, d.Live, opts) {
			return true
		}
	}
	return false
}
