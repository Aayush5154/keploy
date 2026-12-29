package dynamicval

import (
	"testing"
	"time"
)

// TestLocalDateWithoutZone_OutsideToInside_USEveningAndIndiaNight covers
// INBOX 21:27 #1/#2: recordings taken when local date == UTC date replayed
// with a zoneless local date 1 day behind UTC (US evening) or 1 day ahead of
// UTC (India 00:00-05:30), both date-only and zoneless date+time, while
// keeping explicit-zone timestamps, mismatched weekdays, wrong-day shifts,
// known-AppZone mismatches, and inbound-day vetoes strictly refused.
func TestLocalDateWithoutZone_OutsideToInside_USEveningAndIndiaNight(t *testing.T) {
	// US PST (UTC-8): recorded midday (local == UTC = 2026-12-27), replayed
	// next day US evening (2026-12-29 02:00Z = 2026-12-28 18:00 PST = UTC-1d).
	usRecAt := time.Date(2026, 12, 27, 19, 0, 0, 0, time.UTC)
	usNow := time.Date(2026, 12, 29, 2, 0, 0, 0, time.UTC)

	// Exact itmr-mysql UTC-midnight rollover (23:57:35Z -> 00:03:00Z next UTC day).
	rollRecAt := time.Date(2026, 12, 27, 23, 57, 35, 0, time.UTC)
	rollNow := time.Date(2026, 12, 29, 0, 3, 0, 0, time.UTC)

	// India IST (UTC+5:30): recorded afternoon (15:30 IST = 10:00Z, local == UTC = 2026-12-28),
	// replayed at 01:00 IST (19:30Z = 2026-12-29 01:00 IST = UTC+1d).
	istRecAt := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	istNow := time.Date(2026, 12, 28, 19, 30, 0, 0, time.UTC)

	allowCases := []struct {
		name     string
		recorded string
		recAt    time.Time
		live     string
		now      time.Time
		opts     Options
	}{
		// --- Date only: US evening (UTC-1d) ---
		{
			name:     "us_evening/date_only_scalar",
			recorded: "2026-12-27",
			recAt:    usRecAt,
			live:     "2026-12-28",
			now:      usNow,
		},
		{
			name:     "us_evening/date_only_new_write_json",
			recorded: `{"id":"11111111-1111-4111-8111-111111111111","date":"2026-12-27"}`,
			recAt:    usRecAt,
			live:     `{"id":"22222222-2222-4222-8222-222222222222","date":"2026-12-28"}`,
			now:      usNow,
		},
		{
			name:     "us_evening/date_only_recorded_id_sql",
			recorded: "SELECT * FROM orders WHERE id = 'ord-42' AND day = '2026-12-27'",
			recAt:    usRecAt,
			live:     "SELECT * FROM orders WHERE id = 'ord-42' AND day = '2026-12-28'",
			now:      usNow,
		},
		{
			name:     "us_evening/utc_midnight_rollover_date_only",
			recorded: "2026-12-27",
			recAt:    rollRecAt,
			live:     "2026-12-28",
			now:      rollNow,
		},
		// --- Date only: India 00:00-05:30 (UTC+1d) ---
		{
			name:     "india_night/date_only_scalar",
			recorded: "2026-12-28",
			recAt:    istRecAt,
			live:     "2026-12-29",
			now:      istNow,
		},
		{
			name:     "india_night/date_only_new_write_json",
			recorded: `{"id":"11111111-1111-4111-8111-111111111111","date":"2026-12-28"}`,
			recAt:    istRecAt,
			live:     `{"id":"22222222-2222-4222-8222-222222222222","date":"2026-12-29"}`,
			now:      istNow,
		},
		{
			name:     "india_night/date_only_recorded_id_sql",
			recorded: "SELECT * FROM orders WHERE id = 'ord-42' AND day = '2026-12-28'",
			recAt:    istRecAt,
			live:     "SELECT * FROM orders WHERE id = 'ord-42' AND day = '2026-12-29'",
			now:      istNow,
		},
		// --- Date + time WITHOUT a zone: US evening ---
		{
			name:     "us_evening/naive_midnight_sql",
			recorded: "2026-12-27 00:00:00",
			recAt:    usRecAt,
			live:     "2026-12-28 00:00:00",
			now:      usNow,
		},
		{
			name:     "us_evening/naive_fixed_time_iso",
			recorded: "2026-12-27T09:00:00",
			recAt:    usRecAt,
			live:     "2026-12-28T09:00:00",
			now:      usNow,
		},
		{
			name:     "us_evening/naive_end_of_day",
			recorded: "2026-12-27 23:59:59",
			recAt:    usRecAt,
			live:     "2026-12-28 23:59:59",
			now:      usNow,
		},
		{
			name:     "us_evening/naive_date_hour_minute",
			recorded: "2026-12-27 00:00",
			recAt:    usRecAt,
			live:     "2026-12-28 00:00",
			now:      usNow,
		},
		{
			name:     "us_evening/naive_date_hour",
			recorded: "2026-12-27 09",
			recAt:    usRecAt,
			live:     "2026-12-28 09",
			now:      usNow,
		},
		{
			name:     "us_evening/naive_current_wall_time",
			recorded: "2026-12-27 11:00:00",
			recAt:    usRecAt,
			live:     "2026-12-28 18:00:00",
			now:      usNow,
		},
		// --- Date + time WITHOUT a zone: India 00:00-05:30 ---
		{
			name:     "india_night/naive_midnight_sql",
			recorded: "2026-12-28 00:00:00",
			recAt:    istRecAt,
			live:     "2026-12-29 00:00:00",
			now:      istNow,
		},
		{
			name:     "india_night/naive_fixed_time_iso",
			recorded: "2026-12-28T09:00:00",
			recAt:    istRecAt,
			live:     "2026-12-29T09:00:00",
			now:      istNow,
		},
		{
			name:     "india_night/naive_date_hour_minute",
			recorded: "2026-12-28 00:00",
			recAt:    istRecAt,
			live:     "2026-12-29 00:00",
			now:      istNow,
		},
		{
			name:     "india_night/naive_current_wall_time",
			recorded: "2026-12-28 15:30:00",
			recAt:    istRecAt,
			live:     "2026-12-29 01:00:00",
			now:      istNow,
		},
		// --- Reverse direction: US evening recorded (02:00Z) -> next US midday (19:00Z) ---
		{
			name:     "us_evening_recorded_to_midday/date_only",
			recorded: "2026-12-27",
			recAt:    time.Date(2026, 12, 28, 2, 0, 0, 0, time.UTC),
			live:     "2026-12-28",
			now:      time.Date(2026, 12, 28, 19, 0, 0, 0, time.UTC),
		},
		// --- Known AppZone with naive midnight/fixed-time (previously broken at :1155) ---
		{
			name:     "known_appzone_pst/naive_midnight",
			recorded: "2026-12-27 00:00:00",
			recAt:    usRecAt,
			live:     "2026-12-28 00:00:00",
			now:      usNow,
			opts:     Options{AppZone: time.FixedZone("PST", -8*3600)},
		},
		{
			name:     "known_appzone_ist/naive_fixed_time",
			recorded: "2026-12-28T09:00:00",
			recAt:    istRecAt,
			live:     "2026-12-29T09:00:00",
			now:      istNow,
			opts:     Options{AppZone: time.FixedZone("IST", 5*3600+30*60)},
		},
		// --- Frozen clock (Kubernetes): recAt == now -> unaffected ---
		{
			name:     "frozen_clock/same_instant_same_date",
			recorded: `{"id":"11111111-1111-4111-8111-111111111111","date":"2026-12-27"}`,
			recAt:    usRecAt,
			live:     `{"id":"22222222-2222-4222-8222-222222222222","date":"2026-12-27"}`,
			now:      usRecAt,
		},
	}

	for _, tc := range allowCases {
		t.Run("allow/"+tc.name, func(t *testing.T) {
			if got := OutsideToInsideClockMismatchWithOptions(tc.recorded, tc.recAt, tc.live, tc.now, tc.opts); got {
				t.Fatalf("OutsideToInsideClockMismatchWithOptions(%q, %q) = true (refused), want false", tc.recorded, tc.live)
			}
		})
	}

	refuseCases := []struct {
		name     string
		recorded string
		recAt    time.Time
		live     string
		now      time.Time
		opts     Options
	}{
		// --- NEVER for a value WITH an explicit zone ---
		{
			name:     "zoned/us_evening_midnight_Z_refused",
			recorded: "2026-12-27T00:00:00Z",
			recAt:    usRecAt,
			live:     "2026-12-28T00:00:00Z",
			now:      usNow,
		},
		{
			name:     "zoned/india_night_midnight_Z_refused",
			recorded: "2026-12-28T00:00:00Z",
			recAt:    istRecAt,
			live:     "2026-12-29T00:00:00Z",
			now:      istNow,
		},
		{
			name:     "zoned/india_night_midnight_plus0000_refused",
			recorded: "2026-12-28T00:00:00+00:00",
			recAt:    istRecAt,
			live:     "2026-12-29T00:00:00+00:00",
			now:      istNow,
		},
		{
			name:     "zoned/us_evening_fixed_time_Z_refused",
			recorded: "2026-12-27T09:00:00Z",
			recAt:    usRecAt,
			live:     "2026-12-28T09:00:00Z",
			now:      usNow,
		},
		{
			name:     "zoned/explicit_minus0800_wrong_day_refused",
			recorded: "2026-12-27T11:00:00-08:00",
			recAt:    usRecAt,
			live:     "2026-12-29T18:00:00-08:00",
			now:      usNow,
		},
		// --- Known AppZone=UTC must NOT loosen to another zone ---
		{
			name:     "known_appzone_utc/us_evening_date_refused",
			recorded: "2026-12-27",
			recAt:    usRecAt,
			live:     "2026-12-28",
			now:      usNow,
			opts:     Options{AppZone: time.UTC},
		},
		{
			name:     "known_appzone_utc/india_night_date_refused",
			recorded: "2026-12-28",
			recAt:    istRecAt,
			live:     "2026-12-29",
			now:      istNow,
			opts:     Options{AppZone: time.UTC},
		},
		// --- Inbound day veto still refuses ---
		{
			name:     "inbound_day/us_evening_refused",
			recorded: "2026-12-27",
			recAt:    usRecAt,
			live:     "2026-12-28",
			now:      usNow,
			opts: Options{
				HasInboundDay: func(y, m, d int) bool {
					return y == 2026 && m == 12 && d == 28
				},
			},
		},
		// --- Genuine wrong-day shift still refused ---
		{
			name:     "wrong_day/us_evening_off_by_2_days_refused",
			recorded: "2026-12-27",
			recAt:    usRecAt,
			live:     "2026-12-26",
			now:      usNow,
		},
		{
			name:     "wrong_day/same_utc_hour_yesterday_to_today_refused",
			recorded: "2026-12-27",
			recAt:    time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC),
			live:     "2026-12-29",
			now:      time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC),
		},
	}

	for _, tc := range refuseCases {
		t.Run("refuse/"+tc.name, func(t *testing.T) {
			if got := OutsideToInsideClockMismatchWithOptions(tc.recorded, tc.recAt, tc.live, tc.now, tc.opts); !got {
				t.Fatalf("OutsideToInsideClockMismatchWithOptions(%q, %q) = false (allowed), want true (refused)", tc.recorded, tc.live)
			}
		})
	}

	// --- Weekday name MUST STILL FIT its date ---
	t.Run("weekday_must_fit_date", func(t *testing.T) {
		// 2026-12-27 = Sunday, 2026-12-28 = Monday, 2026-12-29 = Tuesday.
		// US evening (now = 2026-12-29 02:00Z = Mon Dec 28 PST):
		// Sunday -> Monday fits UTC-8, Sunday -> Wednesday MUST be refused.
		usOpts := Options{RecordedAt: usRecAt, Now: usNow, FieldName: "weekday"}
		if v, _, _ := MatchFieldValueVerdict("weekday", "Sunday", "Wednesday", usOpts); v != VerdictDifferent {
			t.Fatalf("US evening mismatched weekday Sunday->Wednesday = %v, want VerdictDifferent", v)
		}
		if SameClockDistance("Sunday", "Wednesday", usOpts) {
			t.Fatalf("US evening SameClockDistance(Sunday, Wednesday) = true, want false")
		}
		// India 01:00 IST (recAt = Mon Dec 28 10:00Z, now = Mon Dec 28 19:30Z = Tue Dec 29 IST):
		// Monday -> Wednesday MUST be refused.
		istOpts := Options{RecordedAt: istRecAt, Now: istNow, FieldName: "weekday"}
		if v, _, _ := MatchFieldValueVerdict("weekday", "Monday", "Wednesday", istOpts); v != VerdictDifferent {
			t.Fatalf("India night mismatched weekday Monday->Wednesday = %v, want VerdictDifferent", v)
		}
		if SameClockDistance("Monday", "Wednesday", istOpts) {
			t.Fatalf("India night SameClockDistance(Monday, Wednesday) = true, want false")
		}
		// Write-side weekday guard remains strict.
		if !IsWeekdayCalendarPair("weekday", "Monday", "Tuesday") {
			t.Fatalf("IsWeekdayCalendarPair(Monday, Tuesday) = false, want true")
		}
	})

	// --- Verify MatchTimestamp & AdmitBareReceiptWriteDiffWithOptions agree on US evening + India night ---
	t.Run("shared_match_timestamp_and_write_admit", func(t *testing.T) {
		usOpts := Options{RecordedAt: usRecAt, Now: usNow}
		if !MatchTimestamp("2026-12-27", "2026-12-28", usOpts) {
			t.Fatalf("MatchTimestamp US evening date-only = false, want true")
		}
		if !AdmitBareReceiptWriteDiffWithOptions("date", "2026-12-27", "2026-12-28", usOpts) {
			t.Fatalf("AdmitBareReceiptWriteDiffWithOptions US evening date-only = false, want true")
		}
		if !AdmitBareReceiptWriteDiffWithOptions("scheduled_at", "2026-12-27 09:00:00", "2026-12-28 09:00:00", usOpts) {
			t.Fatalf("AdmitBareReceiptWriteDiffWithOptions US evening naive datetime = false, want true")
		}
		istOpts := Options{RecordedAt: istRecAt, Now: istNow}
		if !MatchTimestamp("2026-12-28", "2026-12-29", istOpts) {
			t.Fatalf("MatchTimestamp India night date-only = false, want true")
		}
		if !AdmitBareReceiptWriteDiffWithOptions("date", "2026-12-28", "2026-12-29", istOpts) {
			t.Fatalf("AdmitBareReceiptWriteDiffWithOptions India night date-only = false, want true")
		}
		if !AdmitBareReceiptWriteDiffWithOptions("scheduled_at", "2026-12-28 09:00:00", "2026-12-29 09:00:00", istOpts) {
			t.Fatalf("AdmitBareReceiptWriteDiffWithOptions India night naive datetime = false, want true")
		}
		// Explicit-zone non-midnight must stay refused.
		if MatchTimestamp("2026-12-27T09:00:00Z", "2026-12-28T09:00:00Z", usOpts) {
			t.Fatalf("MatchTimestamp US evening explicit-zone 09:00:00Z = true, want false")
		}
		if AdmitBareReceiptWriteDiffWithOptions("scheduled_at", "2026-12-27T09:00:00Z", "2026-12-28T09:00:00Z", usOpts) {
			t.Fatalf("AdmitBareReceiptWriteDiffWithOptions US evening explicit-zone 09:00:00Z = true, want false")
		}
	})
}
