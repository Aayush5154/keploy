package integrations

import (
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
)

func TestResponseEchoesNonClockRecordedDiff(t *testing.T) {
	recAt := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	opts := dynamicval.Options{
		RecordedAt: recAt,
		Now:        recAt.Add(24 * time.Hour),
	}

	uRec := "550e8400-e29b-41d4-a716-446655440001"
	uLive := "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb01"

	if !ResponseEchoesNonClockRecordedDiff("wrote-"+uRec, []ResponseEchoDiff{{Rec: uRec, Live: uLive}}, opts) {
		t.Fatalf("expected UUID echo in write response to be detected")
	}
	if ResponseEchoesNonClockRecordedDiff("OK", []ResponseEchoDiff{{Rec: uRec, Live: uLive}}, opts) {
		t.Fatalf("bare receipt must not trigger echo detection")
	}
	if ResponseEchoesNonClockRecordedDiff("ack-2026-12-27", []ResponseEchoDiff{
		{Rec: "2026-12-27", Live: "2026-12-28"},
		{Rec: uRec, Live: uLive},
	}, opts) {
		t.Fatalf("mixed date+UUID echoing only clock-shifted date must not trigger echo detection")
	}
	if !ResponseEchoesNonClockRecordedDiff("wrote-"+uRec+"-2026-12-27", []ResponseEchoDiff{
		{Rec: "2026-12-27", Live: "2026-12-28"},
		{Rec: uRec, Live: uLive},
	}, opts) {
		t.Fatalf("mixed date+UUID echoing differing UUID must trigger echo detection")
	}
	if !ResponseEchoesNonClockRecordedDiff("wrote-"+uRec, []ResponseEchoDiff{
		{Field: "path", Rec: "/own/" + uRec, Live: "/own/" + uLive},
	}, opts) {
		t.Fatalf("path segment UUID echo must be detected")
	}
	if ResponseEchoesNonClockRecordedDiff("seq=42", []ResponseEchoDiff{
		{Field: "body.seq", Rec: "42", Live: "43"},
	}, opts) {
		t.Fatalf("counter field must be skipped")
	}

	rawDiffs := ExtractRawTextResponseEchoDiffs(
		[]byte("WRITE log "+uRec+" 2026-12-27\n"),
		[]byte("WRITE log "+uLive+" 2026-12-28\n"),
	)
	if ResponseEchoesNonClockRecordedDiff("ack-2026-12-27\n", rawDiffs, opts) {
		t.Fatalf("raw text mixed date+UUID echoing only date must not trigger")
	}
	if !ResponseEchoesNonClockRecordedDiff("wrote-"+uRec+"\n", rawDiffs, opts) {
		t.Fatalf("raw text mixed date+UUID echoing UUID must trigger")
	}

	reorderedSame := ExtractRawTextResponseEchoDiffs(
		[]byte(`{"op":"warm","x":1}`),
		[]byte(`{"x":1,"op":"warm"}`),
	)
	if len(reorderedSame) != 0 {
		t.Fatalf("reordered equal JSON must yield no raw diffs, got %+v", reorderedSame)
	}
	reorderedUUID := ExtractRawTextResponseEchoDiffs(
		[]byte(`{"tenant":"beta","request_id":"`+uRec+`"}`),
		[]byte(`{"request_id":"`+uLive+`","tenant":"beta"}`),
	)
	if ResponseEchoesNonClockRecordedDiff("resp-beta", reorderedUUID, opts) {
		t.Fatalf("reordered JSON sharing tenant=beta must not trigger echo on resp-beta")
	}
	if !ResponseEchoesNonClockRecordedDiff("resp-"+uRec, reorderedUUID, opts) {
		t.Fatalf("reordered JSON differing UUID echoed in response must trigger")
	}

	reorderedDateAndUUID := ExtractRawTextResponseEchoDiffs(
		[]byte(`{"id":"`+uRec+`","date":"2026-12-27"}`),
		[]byte(`{"date":"2026-12-28","id":"`+uLive+`","extra":"x"}`),
	)
	if ResponseEchoesNonClockRecordedDiff("ack-2026-12-27", reorderedDateAndUUID, opts) {
		t.Fatalf("reordered/unequal-len mixed date+UUID echoing only clock-shifted date must not trigger")
	}
	if !ResponseEchoesNonClockRecordedDiff("wrote-"+uRec+"-2026-12-27", reorderedDateAndUUID, opts) {
		t.Fatalf("reordered/unequal-len mixed date+UUID echoing differing UUID must trigger")
	}
}
