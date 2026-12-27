package integrations

import (
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
)

func TestAllowOutsideChangedWriteReuse(t *testing.T) {
	sixCases := []struct {
		name        string
		diff        OutsideWriteDiff
		wantChanged bool
	}{
		{
			name:        "judge_different",
			diff:        OutsideWriteDiff{Verdict: dynamicval.VerdictDifferent, Kind: dynamicval.KindNone},
			wantChanged: true,
		},
		{
			name:        "judge_unclear",
			diff:        OutsideWriteDiff{Verdict: dynamicval.VerdictUnclear, Kind: dynamicval.KindNone},
			wantChanged: true,
		},
		{
			name:        "new_app_made_id_uuid",
			diff:        OutsideWriteDiff{Verdict: dynamicval.VerdictAppMinted, Kind: dynamicval.KindUUID},
			wantChanged: true,
		},
		{
			name:        "moved_timestamp",
			diff:        OutsideWriteDiff{Verdict: dynamicval.VerdictAppMinted, Kind: dynamicval.KindTimestamp},
			wantChanged: false,
		},
		{
			name:        "marked_or_masked_field",
			diff:        OutsideWriteDiff{Verdict: dynamicval.VerdictDifferent, Kind: dynamicval.KindNone, MarkedOrMasked: true},
			wantChanged: false,
		},
		{
			name:        "list_order_only",
			diff:        OutsideWriteDiff{Verdict: dynamicval.VerdictUnclear, Kind: dynamicval.KindNone, ListOrderOnly: true},
			wantChanged: false,
		},
	}

	for _, tc := range sixCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsOutsideWriteDiffChanged(tc.diff); got != tc.wantChanged {
				t.Fatalf("IsOutsideWriteDiffChanged(%+v) = %v, want %v", tc.diff, got, tc.wantChanged)
			}
			for _, isWrite := range []bool{false, true} {
				for _, used := range []bool{false, true} {
					for _, answerHasData := range []bool{false, true} {
						got := AllowOutsideChangedWriteReuse(isWrite, used, answerHasData, tc.diff)
						want := !isWrite || !used || !answerHasData || !tc.wantChanged
						if got != want {
							t.Fatalf("AllowOutsideChangedWriteReuse(isWrite=%v, used=%v, answerHasData=%v, %s) = %v, want %v",
								isWrite, used, answerHasData, tc.name, got, want)
						}
					}
				}
			}
		})
	}

	t.Run("all_non_id_app_minted_kinds_count_as_changed", func(t *testing.T) {
		idKinds := []dynamicval.Kind{
			dynamicval.KindNone,
			dynamicval.KindID,
			dynamicval.KindUUID,
			dynamicval.KindULID,
			dynamicval.KindObjectID,
			dynamicval.KindKSUID,
			dynamicval.KindHexID,
			dynamicval.KindPrefixedID,
			dynamicval.KindOpaqueToken,
			dynamicval.KindBase64Token,
			dynamicval.KindJWT,
			dynamicval.KindSnowflake,
			dynamicval.KindCorrelationHeader,
			dynamicval.KindCredentialHeader,
		}
		for _, k := range idKinds {
			d := OutsideWriteDiff{Verdict: dynamicval.VerdictAppMinted, Kind: k}
			if AllowOutsideChangedWriteReuse(true, true, true, d) {
				t.Fatalf("expected refusal for used data-bearing write with new app-made kind %q", k)
			}
		}
	})

	t.Run("combined_diffs", func(t *testing.T) {
		tsDiff := OutsideWriteDiff{Verdict: dynamicval.VerdictAppMinted, Kind: dynamicval.KindTimestamp}
		maskedDiff := OutsideWriteDiff{Verdict: dynamicval.VerdictDifferent, MarkedOrMasked: true}
		orderDiff := OutsideWriteDiff{Verdict: dynamicval.VerdictUnclear, ListOrderOnly: true}
		idDiff := OutsideWriteDiff{Verdict: dynamicval.VerdictAppMinted, Kind: dynamicval.KindUUID}

		if !AllowOutsideChangedWriteReuse(true, true, true) {
			t.Fatal("equal write (no diffs) must be allowed")
		}
		if !AllowOutsideChangedWriteReuse(true, true, true, tsDiff, maskedDiff, orderDiff) {
			t.Fatal("heartbeat with moved timestamp + marked/masked field + list order must be allowed")
		}
		if AllowOutsideChangedWriteReuse(true, true, true, tsDiff, maskedDiff, orderDiff, idDiff) {
			t.Fatal("moved timestamp combined with a new app-made id must refuse used data-bearing write")
		}
	})
}
