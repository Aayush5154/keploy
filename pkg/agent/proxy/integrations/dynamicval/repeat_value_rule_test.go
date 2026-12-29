package dynamicval

import (
	"fmt"
	"hash/fnv"
	"sync"
	"testing"
)

func testRepeatHash(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

func repeatN(val string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = val
	}
	return out
}

func seqUUIDs(prefix string, n int) []string {
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = fmt.Sprintf("%s-4000-8000-%012d", prefix, i+1)
	}
	return out
}

func seqNumbers(start, n int) []string {
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = fmt.Sprintf("%d", start+i)
	}
	return out
}

func alternating(a, b string, total int) []string {
	out := make([]string, total)
	for i := 0; i < total; i++ {
		if i%2 == 0 {
			out[i] = a
		} else {
			out[i] = b
		}
	}
	return out
}

func appendAll(parts ...[]string) []string {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	out := make([]string, 0, total)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// TestClassifyAndDecideRepeatValue_Table exercises all six closed
// repeat-value rule rows (1: single constant ID across recordings, 2: two/three
// all-repeating IDs with zero singletons, 3: 901+9 mixed repeating customer,
// 4: 10+10 mixed repeating+singletons, 5: all-distinct across multiple
// recordings, 6: single distinct value recorded just once at startup) plus
// format/size/data-answer/boundary variants across slice, summary, streaming
// string, and streaming hash APIs.
func TestClassifyAndDecideRepeatValue_Table(t *testing.T) {
	const (
		bootUUID   = "11111111-2222-4333-8444-555555555555"
		bootUUID2  = "22222222-3333-4444-8555-666666666666"
		bootUUID3  = "33333333-4444-4555-8666-777777777777"
		newUUID    = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
		custNum1   = "1001"
		custNum2   = "1002"
		newCustNum = "9999"
	)

	rows := []struct {
		name          string
		recorded      []string
		answerHasData bool
		live          string
		wantKind      RepeatValueKind
		wantAction    RepeatValueAction
		wantDistinct  int
		wantRepeated  int
		wantTotal     int
	}{
		// Canonical Row 1: 1 ID, always the same (bare receipt) -> confirm.
		{
			name:          "row1_one_id_always_same_uuid_7_new_live",
			recorded:      repeatN(bootUUID, 7),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  1,
			wantRepeated:  1,
			wantTotal:     7,
		},
		{
			name:          "row1_one_id_always_same_uuid_recorded_live",
			recorded:      repeatN(bootUUID, 7),
			answerHasData: false,
			live:          bootUUID,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionRecorded,
			wantDistinct:  1,
			wantRepeated:  1,
			wantTotal:     7,
		},
		{
			name:          "row1_one_id_always_same_large_902_uuid_new_live",
			recorded:      repeatN(bootUUID, 902),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  1,
			wantRepeated:  1,
			wantTotal:     902,
		},

		// Canonical Row 2: 2 IDs, each many times (zero singletons: two pods / restart) -> confirm.
		{
			name:          "row2_two_ids_alternating_each_many_times_uuid_new_live",
			recorded:      alternating(bootUUID, bootUUID2, 20),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  2,
			wantRepeated:  2,
			wantTotal:     20,
		},
		{
			name:          "row2_two_ids_alternating_recorded_live_recorded",
			recorded:      alternating(bootUUID, bootUUID2, 20),
			answerHasData: false,
			live:          bootUUID2,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionRecorded,
			wantDistinct:  2,
			wantRepeated:  2,
			wantTotal:     20,
		},
		{
			name:          "row2_two_ids_restart_blocks_number_new_live",
			recorded:      appendAll(repeatN(custNum1, 10), repeatN(custNum2, 10)),
			answerHasData: false,
			live:          newCustNum,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  2,
			wantRepeated:  2,
			wantTotal:     20,
		},
		{
			name:          "row2_three_pods_each_repeating_zero_singletons_new_live",
			recorded:      appendAll(repeatN(bootUUID, 7), repeatN(bootUUID2, 7), repeatN(bootUUID3, 7)),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  3,
			wantRepeated:  3,
			wantTotal:     21,
		},

		// Canonical Row 3: 1 customer 901 times, 9 others once -> refuse never-recorded.
		{
			name:          "row3_one_901_times_nine_others_once_uuid_new_live",
			recorded:      appendAll(repeatN(bootUUID, 901), seqUUIDs("10000000-0001", 9)),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRefuse,
			wantDistinct:  10,
			wantRepeated:  1,
			wantTotal:     910,
		},
		{
			name:          "row3_one_901_times_nine_others_once_uuid_recorded_majority",
			recorded:      appendAll(repeatN(bootUUID, 901), seqUUIDs("10000000-0001", 9)),
			answerHasData: false,
			live:          bootUUID,
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRecorded,
			wantDistinct:  10,
			wantRepeated:  1,
			wantTotal:     910,
		},
		{
			name:          "row3_one_901_times_nine_others_once_uuid_recorded_singleton",
			recorded:      appendAll(repeatN(bootUUID, 901), seqUUIDs("10000000-0001", 9)),
			answerHasData: false,
			live:          "10000000-0001-4000-8000-000000000005",
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRecorded,
			wantDistinct:  10,
			wantRepeated:  1,
			wantTotal:     910,
		},

		// Canonical Row 4: 1 ID 10 times, 10 others once -> refuse never-recorded.
		{
			name:          "row4_one_10_times_ten_others_once_uuid_new_live",
			recorded:      appendAll(repeatN(bootUUID, 10), seqUUIDs("60000000-0006", 10)),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRefuse,
			wantDistinct:  11,
			wantRepeated:  1,
			wantTotal:     20,
		},
		{
			name:          "row4_one_10_times_ten_others_once_uuid_recorded_allowed",
			recorded:      appendAll(repeatN(bootUUID, 10), seqUUIDs("60000000-0006", 10)),
			answerHasData: false,
			live:          bootUUID,
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRecorded,
			wantDistinct:  11,
			wantRepeated:  1,
			wantTotal:     20,
		},
		{
			name:          "row4_two_repeating_plus_one_singleton_still_refused",
			recorded:      appendAll(repeatN(bootUUID, 10), repeatN(bootUUID2, 10), []string{bootUUID3}),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRefuse,
			wantDistinct:  3,
			wantRepeated:  2,
			wantTotal:     21,
		},

		// Canonical Row 5: All different (every value occurs once) -> as before.
		{
			name:          "row5_all_different_20_uuids_new_live",
			recorded:      seqUUIDs("20000000-0002", 20),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueAllDistinct,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  20,
			wantRepeated:  0,
			wantTotal:     20,
		},
		{
			name:          "row5_all_different_902_uuids_new_live",
			recorded:      seqUUIDs("30000000-0003", 902),
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueAllDistinct,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  902,
			wantRepeated:  0,
			wantTotal:     902,
		},

		// Format independence: plain numbers follow the exact same rule as UUIDs.
		{
			name:          "format_plain_number_single_everywhere_new_live",
			recorded:      repeatN(custNum1, 20),
			answerHasData: false,
			live:          newCustNum,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  1,
			wantRepeated:  1,
			wantTotal:     20,
		},
		{
			name:          "format_plain_number_901_plus_9_refused",
			recorded:      appendAll(repeatN(custNum1, 901), seqNumbers(2001, 9)),
			answerHasData: false,
			live:          newCustNum,
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRefuse,
			wantDistinct:  10,
			wantRepeated:  1,
			wantTotal:     910,
		},
		{
			name:          "format_plain_number_10_plus_10_refused",
			recorded:      appendAll(repeatN(custNum1, 10), seqNumbers(7000, 10)),
			answerHasData: false,
			live:          newCustNum,
			wantKind:      RepeatValueCustomerRef,
			wantAction:    RepeatValueActionRefuse,
			wantDistinct:  11,
			wantRepeated:  1,
			wantTotal:     20,
		},
		{
			name:          "format_plain_number_all_different_as_before",
			recorded:      seqNumbers(5000, 20),
			answerHasData: false,
			live:          newCustNum,
			wantKind:      RepeatValueAllDistinct,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  20,
			wantRepeated:  0,
			wantTotal:     20,
		},

		// Bare receipts only: an answer with data NEVER confirms via this rule
		// and returns AsBefore so existing read/data-answer matching runs unchanged.
		{
			name:          "data_answer_single_uuid_new_live_as_before",
			recorded:      repeatN(bootUUID, 20),
			answerHasData: true,
			live:          newUUID,
			wantKind:      RepeatValueAnswerHasData,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  1,
			wantRepeated:  1,
			wantTotal:     20,
		},
		{
			name:          "data_answer_two_repeating_uuids_new_live_as_before",
			recorded:      alternating(bootUUID, bootUUID2, 20),
			answerHasData: true,
			live:          newUUID,
			wantKind:      RepeatValueAnswerHasData,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  2,
			wantRepeated:  2,
			wantTotal:     20,
		},
		{
			name:          "data_answer_single_uuid_recorded_live_as_before",
			recorded:      repeatN(bootUUID, 20),
			answerHasData: true,
			live:          bootUUID,
			wantKind:      RepeatValueAnswerHasData,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  1,
			wantRepeated:  1,
			wantTotal:     20,
		},
		{
			name:          "data_answer_mixed_repeating_new_live_as_before",
			recorded:      appendAll(repeatN(bootUUID, 10), seqUUIDs("40000000-0004", 5)),
			answerHasData: true,
			live:          newUUID,
			wantKind:      RepeatValueAnswerHasData,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  6,
			wantRepeated:  1,
			wantTotal:     15,
		},
		{
			name:          "data_answer_all_distinct_new_live_as_before",
			recorded:      seqUUIDs("50000000-0005", 20),
			answerHasData: true,
			live:          newUUID,
			wantKind:      RepeatValueAnswerHasData,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  20,
			wantRepeated:  0,
			wantTotal:     20,
		},

		// Canonical Row 6: Only ONE distinct value, occurring just ONCE (e.g. startup registration) -> confirm.
		{
			name:          "row6_single_distinct_value_once_uuid_new_live",
			recorded:      []string{bootUUID},
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  1,
			wantRepeated:  0,
			wantTotal:     1,
		},
		{
			name:          "row6_single_distinct_value_once_uuid_recorded_live",
			recorded:      []string{bootUUID},
			answerHasData: false,
			live:          bootUUID,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionRecorded,
			wantDistinct:  1,
			wantRepeated:  0,
			wantTotal:     1,
		},
		{
			name:          "row6_single_distinct_value_once_number_new_live",
			recorded:      []string{custNum1},
			answerHasData: false,
			live:          newCustNum,
			wantKind:      RepeatValueAppMadePerStart,
			wantAction:    RepeatValueActionConfirmAppMade,
			wantDistinct:  1,
			wantRepeated:  0,
			wantTotal:     1,
		},
		{
			name:          "row6_single_distinct_value_once_data_answer_as_before",
			recorded:      []string{bootUUID},
			answerHasData: true,
			live:          newUUID,
			wantKind:      RepeatValueAnswerHasData,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  1,
			wantRepeated:  0,
			wantTotal:     1,
		},

		// Boundary case: empty recordings.
		{
			name:          "edge_empty_bare_receipt",
			recorded:      nil,
			answerHasData: false,
			live:          newUUID,
			wantKind:      RepeatValueUnclassified,
			wantAction:    RepeatValueActionAsBefore,
			wantDistinct:  0,
			wantRepeated:  0,
			wantTotal:     0,
		},
	}

	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			// 1. Direct slice helpers.
			if got := ClassifyRepeatValues(tc.recorded, tc.answerHasData); got != tc.wantKind {
				t.Fatalf("ClassifyRepeatValues() = %v, want %v", got, tc.wantKind)
			}
			if got := DecideRepeatValue(tc.recorded, tc.live, tc.answerHasData); got != tc.wantAction {
				t.Fatalf("DecideRepeatValue() = %v, want %v", got, tc.wantAction)
			}

			// 2. Direct summary helper.
			if got := ClassifyRepeatValueSummary(tc.wantTotal, tc.wantDistinct, tc.wantRepeated, tc.answerHasData); got != tc.wantKind {
				t.Fatalf("ClassifyRepeatValueSummary(%d,%d,%d,%v) = %v, want %v",
					tc.wantTotal, tc.wantDistinct, tc.wantRepeated, tc.answerHasData, got, tc.wantKind)
			}

			// 3. Streaming string tracker.
			var strTracker RepeatValueTracker
			for _, v := range tc.recorded {
				strTracker.Observe(v)
			}
			if got := strTracker.Classify(tc.answerHasData); got != tc.wantKind {
				t.Fatalf("strTracker.Classify() = %v, want %v", got, tc.wantKind)
			}
			strSummary := strTracker.Summary(tc.answerHasData)
			if strSummary.Kind != tc.wantKind ||
				strSummary.TotalRecordings != tc.wantTotal ||
				strSummary.DistinctValues != tc.wantDistinct ||
				strSummary.RepeatedDistinct != tc.wantRepeated {
				t.Fatalf("strSummary = %+v, want kind=%v total=%d distinct=%d repeated=%d",
					strSummary, tc.wantKind, tc.wantTotal, tc.wantDistinct, tc.wantRepeated)
			}
			if got := strSummary.DecideLive(tc.live); got != tc.wantAction {
				t.Fatalf("strSummary.DecideLive(%q) = %v, want %v", tc.live, got, tc.wantAction)
			}

			// 4. Streaming pre-hashed tracker.
			var hashTracker RepeatValueTracker
			for _, v := range tc.recorded {
				hashTracker.ObserveHash(testRepeatHash(v))
			}
			hashSummary := hashTracker.Summary(tc.answerHasData)
			if hashSummary.Kind != tc.wantKind {
				t.Fatalf("hashSummary.Kind = %v, want %v", hashSummary.Kind, tc.wantKind)
			}
			if got := hashSummary.DecideLiveHash(testRepeatHash(tc.live)); got != tc.wantAction {
				t.Fatalf("hashSummary.DecideLiveHash(%q) = %v, want %v", tc.live, got, tc.wantAction)
			}
		})
	}
}

func TestRepeatValue_ListFormAndMultiSlotWithRequestID(t *testing.T) {
	const (
		bootUUID  = "11111111-2222-4333-8444-555555555555"
		fixedUUID = "22222222-3333-4444-8555-666666666666"
		newUUID   = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	)

	t.Run("list_single_value_902_recordings_confirmed", func(t *testing.T) {
		var tr RepeatValueTracker
		for i := 0; i < 902; i++ {
			tr.ObserveRecording(bootUUID)
		}
		sum := tr.Summary(false)
		if sum.Kind != RepeatValueAppMadePerStart || sum.DecideLive(newUUID) != RepeatValueActionConfirmAppMade {
			t.Fatalf("got kind=%v action=%v, want AppMadePerStart/ConfirmAppMade", sum.Kind, sum.DecideLive(newUUID))
		}
	})

	t.Run("list_duplicate_inside_same_recording_does_not_fake_cross_recording_repeat", func(t *testing.T) {
		var tr RepeatValueTracker
		for _, id := range seqUUIDs("70000000-0007", 20) {
			// Same ID appears twice within ONE recording, but every recording is distinct.
			tr.ObserveRecording(id, id)
		}
		sum := tr.Summary(false)
		if sum.Kind != RepeatValueAllDistinct || sum.RepeatedDistinct != 0 || sum.DecideLive(newUUID) != RepeatValueActionAsBefore {
			t.Fatalf("got %+v action=%v, want AllDistinct/AsBefore", sum, sum.DecideLive(newUUID))
		}
	})

	t.Run("list_gt8_elements_deduped_per_recording", func(t *testing.T) {
		var tr RepeatValueTracker
		// 10 identical elements in each recording -> still 1 distinct value across 5 recordings.
		tenSame := repeatN(bootUUID, 10)
		for i := 0; i < 5; i++ {
			tr.ObserveRecording(tenSame...)
		}
		sum := tr.Summary(false)
		if sum.Kind != RepeatValueAppMadePerStart || sum.DistinctValues != 1 || sum.RepeatedDistinct != 1 {
			t.Fatalf("got %+v, want AppMadePerStart distinct=1 repeated=1", sum)
		}
		// Hash variant too.
		var htr RepeatValueTracker
		tenHashes := make([]uint64, 10)
		for i := range tenHashes {
			tenHashes[i] = testRepeatHash(bootUUID)
		}
		for i := 0; i < 5; i++ {
			htr.ObserveRecordingHashes(tenHashes...)
		}
		hsum := htr.Summary(false)
		if hsum.Kind != RepeatValueAppMadePerStart || hsum.DecideLiveHash(testRepeatHash(newUUID)) != RepeatValueActionConfirmAppMade {
			t.Fatalf("hash list got %+v, want AppMadePerStart/ConfirmAppMade", hsum)
		}
	})

	t.Run("list_mixed_repeating_customer_and_unique_refused", func(t *testing.T) {
		var tr RepeatValueTracker
		for _, id := range seqUUIDs("80000000-0008", 10) {
			tr.ObserveRecording(bootUUID, id)
		}
		sum := tr.Summary(false)
		if sum.Kind != RepeatValueCustomerRef || sum.DecideLive(newUUID) != RepeatValueActionRefuse {
			t.Fatalf("got %+v action=%v, want CustomerRef/Refuse", sum, sum.DecideLive(newUUID))
		}
		if sum.DecideLive(bootUUID) != RepeatValueActionRecorded {
			t.Fatalf("recorded list member should return Recorded, got %v", sum.DecideLive(bootUUID))
		}
	})

	t.Run("multi_slot_with_new_request_id_and_second_fixed_id", func(t *testing.T) {
		reqIDs := seqUUIDs("90000000-0009", 20)
		reqAct := DecideRepeatValue(reqIDs, "90000000-0009-4000-8000-000000000999", false)
		recOrderAct := DecideRepeatValue(seqNumbers(1000, 20), "1005", false)
		bootAct := DecideRepeatValue(repeatN(bootUUID, 20), newUUID, false)
		twoPodAct := DecideRepeatValue(alternating(bootUUID, fixedUUID, 20), newUUID, false)
		fixed2Act := DecideRepeatValue(repeatN(fixedUUID, 20), "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff", false)
		custAct := DecideRepeatValue(appendAll(repeatN(bootUUID, 15), seqUUIDs("91000000-0001", 5)), newUUID, false)
		newwAct := DecideRepeatValue(seqUUIDs("92000000-0002", 20), newUUID, false)

		// Every differing place app-made (with optional recorded place): ConfirmAppMade.
		if got := CombineRepeatValueActions(bootAct, recOrderAct); got != RepeatValueActionConfirmAppMade {
			t.Fatalf("boot + recorded order_id = %v, want ConfirmAppMade", got)
		}
		if got := CombineRepeatValueActions(bootAct, fixed2Act); got != RepeatValueActionConfirmAppMade {
			t.Fatalf("boot + second fixed id = %v, want ConfirmAppMade", got)
		}
		if got := CombineRepeatValueActions(twoPodAct, recOrderAct); got != RepeatValueActionConfirmAppMade {
			t.Fatalf("two-pod + recorded order_id = %v, want ConfirmAppMade", got)
		}
		// Any differing never-recorded AsBefore place keeps the whole call AsBefore.
		if got := CombineRepeatValueActions(bootAct, reqAct); got != RepeatValueActionAsBefore {
			t.Fatalf("boot + fresh request_id = %v, want AsBefore", got)
		}
		if got := CombineRepeatValueActions(twoPodAct, reqAct); got != RepeatValueActionAsBefore {
			t.Fatalf("two-pod + fresh request_id = %v, want AsBefore", got)
		}
		if got := CombineRepeatValueActions(bootAct, fixed2Act, reqAct); got != RepeatValueActionAsBefore {
			t.Fatalf("boot + second fixed id + fresh request_id = %v, want AsBefore", got)
		}
		if got := CombineRepeatValueActions(custAct, reqAct); got != RepeatValueActionRefuse {
			t.Fatalf("customer + fresh request_id = %v, want Refuse", got)
		}
		if got := CombineRepeatValueActions(bootAct, custAct); got != RepeatValueActionRefuse {
			t.Fatalf("fixed boot + refused customer = %v, want Refuse", got)
		}
		if got := CombineRepeatValueActions(newwAct, reqAct); got != RepeatValueActionAsBefore {
			t.Fatalf("all-distinct + fresh request_id = %v, want AsBefore", got)
		}
	})
}

func TestRepeatValueTracker_CapOverflowAndAllocsAndConcurrency(t *testing.T) {
	t.Run("cap_overflow_even_when_all_retained_repeat_fails_closed_as_customer_ref", func(t *testing.T) {
		tr := NewRepeatValueTracker(4)
		for _, v := range []string{"cust-1", "cust-2", "cust-3", "cust-4"} {
			tr.Observe(v)
			tr.Observe(v) // all 4 retained keys repeat
		}
		tr.Observe("cust-5") // overflows cap=4 -> cannot prove every value repeated
		sum := tr.Summary(false)
		if sum.Kind != RepeatValueCustomerRef {
			t.Fatalf("Kind = %v, want CustomerRef (fail-closed on overflow)", sum.Kind)
		}
		if !sum.KnownSetIncomplete {
			t.Fatalf("expected KnownSetIncomplete=true after overflow")
		}
		if known, complete := sum.Known("cust-1"); !known || !complete {
			t.Fatalf("Known(cust-1) = (%v,%v), want (true,true)", known, complete)
		}
		if sum.DecideLive("cust-1") != RepeatValueActionRecorded {
			t.Fatalf("DecideLive(cust-1) = %v, want Recorded", sum.DecideLive("cust-1"))
		}
		if known, complete := sum.Known("never-seen"); known || complete {
			t.Fatalf("Known(never-seen) = (%v,%v), want (false,false)", known, complete)
		}
		if sum.DecideLive("never-seen") != RepeatValueActionRefuse {
			t.Fatalf("DecideLive(never-seen) = %v, want Refuse", sum.DecideLive("never-seen"))
		}
		// Caller with authoritative external index can supply liveInRecorded=true.
		if sum.DecideLiveKnown(true) != RepeatValueActionRecorded {
			t.Fatalf("DecideLiveKnown(true) = %v, want Recorded", sum.DecideLiveKnown(true))
		}
	})

	t.Run("cap_overflow_all_distinct_stays_all_distinct", func(t *testing.T) {
		tr := NewRepeatValueTracker(4)
		for _, v := range seqNumbers(1, 10) {
			tr.Observe(v)
		}
		sum := tr.Summary(false)
		if sum.Kind != RepeatValueAllDistinct || !sum.KnownSetIncomplete {
			t.Fatalf("got %+v, want AllDistinct + KnownSetIncomplete", sum)
		}
		if sum.DecideLive("99999") != RepeatValueActionAsBefore {
			t.Fatalf("DecideLive = %v, want AsBefore", sum.DecideLive("99999"))
		}
	})

	t.Run("zero_alloc_single_value_streaming_path", func(t *testing.T) {
		if raceDetectorEnabled {
			t.Skip("alloc count not deterministic under -race")
		}
		allocs := testing.AllocsPerRun(100, func() {
			var tr RepeatValueTracker
			for i := 0; i < 64; i++ {
				tr.Observe("11111111-2222-4333-8444-555555555555")
			}
			sum := tr.Summary(false)
			if sum.DecideLive("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee") != RepeatValueActionConfirmAppMade {
				t.Fatalf("unexpected verdict")
			}
		})
		if allocs != 0 {
			t.Fatalf("single-value streaming path allocated %.1f times, want 0", allocs)
		}
	})

	t.Run("summary_snapshot_safe_under_concurrent_reads_and_tracker_writes", func(t *testing.T) {
		tr := NewRepeatValueTracker(64)
		tr.Observe("cust-a")
		tr.Observe("cust-a")
		tr.Observe("cust-b")
		sum := tr.Summary(false)

		var wg sync.WaitGroup
		wg.Add(5)
		go func() {
			defer wg.Done()
			for _, v := range seqNumbers(100, 100) {
				tr.Observe(v)
			}
		}()
		for g := 0; g < 4; g++ {
			go func() {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					if sum.DecideLive("cust-a") != RepeatValueActionRecorded {
						t.Errorf("cust-a refused")
						return
					}
					if sum.DecideLive("unknown-z") != RepeatValueActionRefuse {
						t.Errorf("unknown-z not refused")
						return
					}
				}
			}()
		}
		wg.Wait()
	})
}

func TestRepeatValue_AnswerHasDataAndCombineRules(t *testing.T) {
	const (
		podUUID    = "11111111-2222-4333-8444-555555555555"
		newPodUUID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	)

	t.Run("a_read_with_data_single_recorded_value_new_live_is_as_before", func(t *testing.T) {
		rec := repeatN(podUUID, 20)
		if got := DecideRepeatValue(rec, newPodUUID, true); got != RepeatValueActionAsBefore {
			t.Fatalf("DecideRepeatValue(data, new) = %v, want AsBefore", got)
		}
		if got := DecideRepeatValueFromKind(RepeatValueAnswerHasData, false); got != RepeatValueActionAsBefore {
			t.Fatalf("DecideRepeatValueFromKind(AnswerHasData, false) = %v, want AsBefore", got)
		}
		var tr RepeatValueTracker
		for _, v := range rec {
			tr.Observe(v)
		}
		if got := tr.Summary(true).DecideLive(newPodUUID); got != RepeatValueActionAsBefore {
			t.Fatalf("Summary(true).DecideLive(new) = %v, want AsBefore", got)
		}
	})

	t.Run("b1_pod_id_plus_new_order_id_stays_as_before", func(t *testing.T) {
		podAct := DecideRepeatValue(repeatN(podUUID, 20), newPodUUID, false)
		orderAct := DecideRepeatValue(seqNumbers(1000, 20), "9999", false)
		if got := CombineRepeatValueActions(podAct, orderAct); got != RepeatValueActionAsBefore {
			t.Fatalf("Combine(new pod_id, new order_id) = %v, want AsBefore", got)
		}
	})

	t.Run("b2_pod_id_plus_recorded_order_id_confirms", func(t *testing.T) {
		podAct := DecideRepeatValue(repeatN(podUUID, 20), newPodUUID, false)
		orderAct := DecideRepeatValue(seqNumbers(1000, 20), "1005", false)
		if got := CombineRepeatValueActions(podAct, orderAct); got != RepeatValueActionConfirmAppMade {
			t.Fatalf("Combine(new pod_id, recorded order_id) = %v, want ConfirmAppMade", got)
		}
		// Streaming tracker must agree with slice helper.
		var podTr, ordTr RepeatValueTracker
		for _, v := range repeatN(podUUID, 20) {
			podTr.Observe(v)
		}
		for _, v := range seqNumbers(1000, 20) {
			ordTr.Observe(v)
		}
		if got := CombineRepeatValueActions(podTr.Summary(false).DecideLive(newPodUUID), ordTr.Summary(false).DecideLive("1005")); got != RepeatValueActionConfirmAppMade {
			t.Fatalf("streaming Combine(new pod_id, recorded order_id) = %v, want ConfirmAppMade", got)
		}
	})

	t.Run("b3_pod_id_plus_timestamp_and_request_id_in_heartbeat_is_as_before", func(t *testing.T) {
		podAct := DecideRepeatValue(repeatN(podUUID, 20), newPodUUID, false)
		tsAct := DecideRepeatValue(seqNumbers(1700000000, 20), "1700009999", false)
		reqAct := DecideRepeatValue(seqUUIDs("90000000-0009", 20), "90000000-0009-4000-8000-000000000999", false)
		if got := CombineRepeatValueActions(podAct, tsAct, reqAct); got != RepeatValueActionAsBefore {
			t.Fatalf("Combine(new pod_id, new ts, new request_id) = %v, want AsBefore (falls through to bare-receipt write rules)", got)
		}
	})
}
