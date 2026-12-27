package integrations

import (
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
)

func TestAllowOutsideChangedWriteReuse(t *testing.T) {
	sixCases := []struct {
		name              string
		diff              OutsideWriteDiff
		wantChangedNoData bool
		wantChangedData   bool
		wantTimeOnly      bool
	}{
		{
			name:              "judge_different",
			diff:              OutsideWriteDiff{Verdict: dynamicval.VerdictDifferent, Kind: dynamicval.KindNone},
			wantChangedNoData: true,
			wantChangedData:   true,
		},
		{
			name:              "judge_unclear",
			diff:              OutsideWriteDiff{Verdict: dynamicval.VerdictUnclear, Kind: dynamicval.KindNone},
			wantChangedNoData: true,
			wantChangedData:   true,
		},
		{
			name:              "new_app_made_id_uuid",
			diff:              OutsideWriteDiff{Verdict: dynamicval.VerdictAppMinted, Kind: dynamicval.KindUUID},
			wantChangedNoData: true,
			wantChangedData:   true,
		},
		{
			name:              "moved_timestamp",
			diff:              OutsideWriteDiff{Verdict: dynamicval.VerdictAppMinted, Kind: dynamicval.KindTimestamp},
			wantChangedNoData: false,
			wantChangedData:   true,
			wantTimeOnly:      true,
		},
		{
			name:              "marked_or_masked_field",
			diff:              OutsideWriteDiff{Verdict: dynamicval.VerdictDifferent, Kind: dynamicval.KindNone, MarkedOrMasked: true},
			wantChangedNoData: false,
			wantChangedData:   false,
		},
		{
			name:              "list_order_only",
			diff:              OutsideWriteDiff{Verdict: dynamicval.VerdictUnclear, Kind: dynamicval.KindNone, ListOrderOnly: true},
			wantChangedNoData: false,
			wantChangedData:   false,
		},
	}

	for _, tc := range sixCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsOutsideWriteDiffTimeOnly(tc.diff); got != tc.wantTimeOnly {
				t.Fatalf("IsOutsideWriteDiffTimeOnly(%+v) = %v, want %v", tc.diff, got, tc.wantTimeOnly)
			}
			if got := IsOutsideWriteDiffChanged(tc.diff, false); got != tc.wantChangedNoData {
				t.Fatalf("IsOutsideWriteDiffChanged(%+v, answerHasData=false) = %v, want %v", tc.diff, got, tc.wantChangedNoData)
			}
			if got := IsOutsideWriteDiffChanged(tc.diff, true); got != tc.wantChangedData {
				t.Fatalf("IsOutsideWriteDiffChanged(%+v, answerHasData=true) = %v, want %v", tc.diff, got, tc.wantChangedData)
			}
			for _, isWrite := range []bool{false, true} {
				for _, used := range []bool{false, true} {
					for _, answerHasData := range []bool{false, true} {
						got := AllowOutsideChangedWriteReuse(isWrite, used, answerHasData, tc.diff)
						wantChanged := tc.wantChangedNoData
						if answerHasData {
							wantChanged = tc.wantChangedData
						}
						want := !isWrite || !used || !answerHasData || !wantChanged
						if got != want {
							t.Fatalf("AllowOutsideChangedWriteReuse(isWrite=%v, used=%v, answerHasData=%v, %s) = %v, want %v",
								isWrite, used, answerHasData, tc.name, got, want)
						}
					}
				}
			}
		})
	}

	t.Run("all_non_timestamp_app_minted_kinds_count_as_changed", func(t *testing.T) {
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
		if !AllowOutsideChangedWriteReuse(true, true, true, maskedDiff, orderDiff) {
			t.Fatal("marked/masked + list order only must be allowed even with data-bearing answers")
		}
		if !AllowOutsideChangedWriteReuse(true, true, false, tsDiff, maskedDiff, orderDiff) {
			t.Fatal("heartbeat with moved timestamp + marked/masked + list order and no-data answers must be allowed N+1")
		}
		if AllowOutsideChangedWriteReuse(true, true, true, tsDiff) {
			t.Fatal("time-only write with data-bearing answers (differ in more than times) must refuse used recording")
		}
		if AllowOutsideChangedWriteReuse(true, true, true, maskedDiff, orderDiff, idDiff) {
			t.Fatal("marked/masked + list order combined with a new app-made id must refuse used data-bearing write")
		}
	})
}
