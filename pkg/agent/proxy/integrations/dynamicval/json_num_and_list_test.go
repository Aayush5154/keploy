package dynamicval

import (
	"encoding/json"
	"fmt"
	"testing"
)

func TestCanonicalJSONNumberAndEqual(t *testing.T) {
	equalPairs := [][2]string{
		{"1", "1.0"},
		{"1", "1.00"},
		{"1", "1e0"},
		{"1", "1.0e+0"},
		{"1", "10e-1"},
		{"1", "0.1e1"},
		{"1", "0.001e3"},
		{"0", "-0"},
		{"0", "0.0"},
		{"-0.0", "0.00"},
		{"0", "0e99999999999999999999"},
		{"-0.0e-100", "0"},
		{"1.5", "1.50"},
		{"1.5", "15e-1"},
		{"-1.5", "-1.50"},
		{"-1.5", "-0.15e1"},
		{"100", "1e2"},
		{"100", "1.00e2"},
		{"0.0005", "5e-4"},
		{"1e20", "1.0e20"},
		{"1e20", "10e19"},
		{"1e20", "100000000000000000000"},
		{"1e99999999999999999999", "1.0e99999999999999999999"},
		{"10e99999999999999999998", "1e99999999999999999999"},
		{"9007199254740993", "9007199254740993.0"},
	}
	for _, p := range equalPairs {
		if !JSONNumbersEqual(p[0], p[1]) || !JSONNumbersEqual(p[1], p[0]) {
			ca, okA := CanonicalJSONNumber(p[0])
			cb, okB := CanonicalJSONNumber(p[1])
			t.Fatalf("JSONNumbersEqual(%q, %q) = false (canon %q/%v vs %q/%v), want true", p[0], p[1], ca, okA, cb, okB)
		}
		if !JSONNumberValuesEqual(json.Number(p[0]), json.Number(p[1])) {
			t.Fatalf("JSONNumberValuesEqual(%q, %q) = false, want true", p[0], p[1])
		}
	}

	diffPairs := [][2]string{
		{"1", "1.5"},
		{"1", "-1"},
		{"1", "2"},
		{"0", "1"},
		{"1.5", "1.51"},
		{"9007199254740993", "9007199254740992"},
		{"1e20", "1e21"},
		{"1e99999999999999999999", "1e99999999999999999998"},
		{"01", "1"},
		{"+1", "1"},
		{"1.", "1"},
		{".5", "0.5"},
		{"1e", "1"},
		{"NaN", "NaN"},
		{"abc", "abc"},
		{"", ""},
	}
	for _, p := range diffPairs {
		if JSONNumbersEqual(p[0], p[1]) || JSONNumbersEqual(p[1], p[0]) {
			t.Fatalf("JSONNumbersEqual(%q, %q) = true, want false", p[0], p[1])
		}
	}
}

func TestAnchorPartitionJSONObjects_64_65_260_1000_AndOutlier(t *testing.T) {
	for _, n := range []int{64, 65, 260, 1000} {
		rv := make([]any, n)
		lv := make([]any, n)
		remR := make([]int, n)
		remL := make([]int, n)
		for i := 0; i < n; i++ {
			rv[i] = map[string]any{
				"id":     json.Number(fmt.Sprintf("%d", i)),
				"amount": json.Number(fmt.Sprintf("%d", 100+i)),
				"ts":     fmt.Sprintf("2026-11-30T10:%02d:%02dZ", (i/60)%60, i%60),
			}
			revIdx := n - 1 - i
			lv[i] = map[string]any{
				"id":     json.Number(fmt.Sprintf("%d.0", revIdx)),
				"amount": json.Number(fmt.Sprintf("%d", 100+revIdx)),
				"ts":     fmt.Sprintf("2026-12-27T10:%02d:%02dZ", (revIdx/60)%60, revIdx%60),
			}
			remR[i] = i
			remL[i] = i
		}
		pairs, leftR, leftL, outR, outL := AnchorPartitionJSONObjects(rv, lv, remR, remL, nil)
		if len(pairs) != n || len(leftR) != 0 || len(leftL) != 0 || outR != -1 || outL != -1 {
			t.Fatalf("n=%d: got pairs=%d leftR=%d leftL=%d out=(%d,%d), want pairs=%d left=0", n, len(pairs), len(leftR), len(leftL), outR, outL, n)
		}
		for _, p := range pairs {
			if p[0]+p[1] != n-1 {
				t.Fatalf("n=%d: wrong reversed pair (%d, %d)", n, p[0], p[1])
			}
		}
	}

	// Homogeneous unbucketable 260-item array with 1 really different item at index 130.
	const nHom = 260
	rvH := make([]any, nHom)
	lvH := make([]any, nHom)
	remRH := make([]int, nHom)
	remLH := make([]int, nHom)
	for i := 0; i < nHom; i++ {
		rvH[i] = map[string]any{
			"uid": fmt.Sprintf("3d6f8a1c-9e4b-4c2a-8f51-%012x", i+1),
			"tag": "ok",
			"ts":  fmt.Sprintf("2026-11-30T10:%02d:%02dZ", i/60, i%60),
		}
		tag := "ok"
		if i == 130 {
			tag = "BROKEN"
		}
		lvH[i] = map[string]any{
			"uid": fmt.Sprintf("7c2e9b4f-1a8d-4e3c-9b62-%012x", i+1),
			"tag": tag,
			"ts":  fmt.Sprintf("2026-12-27T10:%02d:%02dZ", i/60, i%60),
		}
		remRH[i] = i
		remLH[i] = i
	}
	pairs, leftR, leftL, _, outL := AnchorPartitionJSONObjects(rvH, lvH, remRH, remLH, nil)
	if len(pairs) != 0 || len(leftR) != nHom || len(leftL) != nHom {
		t.Fatalf("homogeneous 260: pairs=%d leftR=%d leftL=%d", len(pairs), len(leftR), len(leftL))
	}
	if outL != 130 {
		t.Fatalf("homogeneous 260 outlierL = %d, want 130", outL)
	}
}
