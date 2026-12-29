package integrations

import (
	"fmt"
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

func TestSelectByLearnedMarkPrecedence_TableAllModesAndPositions(t *testing.T) {
	type recSpec struct {
		name      string
		cust      string
		markCust  bool
		markLast4 bool
	}

	makeRec := func(spec recSpec) *models.Mock {
		var noise map[string][]string
		if spec.markCust || spec.markLast4 {
			noise = make(map[string][]string, 2)
			if spec.markCust {
				noise["body.customer"] = nil
			}
			if spec.markLast4 {
				noise["body.last4"] = nil
			}
		}
		return &models.Mock{
			Name: spec.name,
			Kind: models.HTTP,
			Spec: models.MockSpec{
				Metadata: map[string]string{
					"customer": spec.cust,
					"last4":    "4539",
				},
				ReqBodyNoise: noise,
			},
		}
	}

	extract := func(m *models.Mock) []ClearIDEntry {
		return []ClearIDEntry{
			{Field: "body.customer", Value: m.Spec.Metadata["customer"]},
			{Field: "body.last4", Value: m.Spec.Metadata["last4"]},
		}
	}

	type position struct {
		name  string
		order [3]string // customer per recorded slot
	}
	positions := []position{
		{"B_first", [3]string{"cust-b", "cust-a", "cust-a"}},
		{"B_middle", [3]string{"cust-a", "cust-b", "cust-a"}},
		{"B_last", [3]string{"cust-a", "cust-a", "cust-b"}},
	}

	// Mark configurations: mark on none, A1 only, B only, A1+B, or all three.
	type markConfig struct {
		name           string
		markCustForIdx func(cust string, aOrdinal int) bool
		markLast4      func(cust string, aOrdinal int) bool
	}
	markConfigs := []markConfig{
		{
			name:           "mark_none",
			markCustForIdx: func(_ string, _ int) bool { return false },
			markLast4:      func(_ string, _ int) bool { return false },
		},
		{
			name:           "mark_one_A_customer",
			markCustForIdx: func(c string, aOrd int) bool { return c == "cust-a" && aOrd == 0 },
			markLast4:      func(c string, aOrd int) bool { return c == "cust-b" || aOrd == 0 },
		},
		{
			name:           "mark_B_customer_and_last4",
			markCustForIdx: func(c string, _ int) bool { return c == "cust-b" },
			markLast4:      func(c string, _ int) bool { return c == "cust-b" },
		},
		{
			name:           "mark_two_A1_and_B",
			markCustForIdx: func(c string, aOrd int) bool { return c == "cust-b" || aOrd == 0 },
			markLast4:      func(c string, aOrd int) bool { return c == "cust-b" || aOrd == 0 },
		},
		{
			name:           "mark_all",
			markCustForIdx: func(_ string, _ int) bool { return true },
			markLast4:      func(_ string, _ int) bool { return true },
		},
		{
			name:           "mark_masked_last4_uneven_only",
			markCustForIdx: func(_ string, _ int) bool { return false },
			markLast4:      func(c string, aOrd int) bool { return c == "cust-b" || aOrd == 0 },
		},
	}

	// All 6 arrival orders of (A1, A2, B).
	sixOrders := [][3]string{
		{"cust-a", "cust-a", "cust-b"},
		{"cust-a", "cust-b", "cust-a"},
		{"cust-b", "cust-a", "cust-a"},
		{"cust-a", "cust-a", "cust-b"},
		{"cust-b", "cust-a", "cust-a"},
		{"cust-a", "cust-b", "cust-a"},
	}

	for _, masked := range []bool{false, true} {
		var fakes *mocknoise.DeliveredFakes
		liveLast4 := "4539"
		if masked {
			fakes = mocknoise.NewDeliveredFakes()
			fakes.AddLiteral("+919202260202")
			liveLast4 = "0202"
		}
		for _, pos := range positions {
			for _, mc := range markConfigs {
				for ordIdx, arrival := range sixOrders {
					tcName := fmt.Sprintf("masked=%v/%s/%s/ord%d", masked, pos.name, mc.name, ordIdx)
					t.Run(tcName, func(t *testing.T) {
						var all []*models.Mock
						aOrd := 0
						ownerOf := make(map[string]string, 3)
						for i, cust := range pos.order {
							ord := -1
							if cust == "cust-a" {
								ord = aOrd
								aOrd++
							}
							nm := fmt.Sprintf("rec-%d-%s", i, cust)
							m := makeRec(recSpec{
								name:      nm,
								cust:      cust,
								markCust:  mc.markCustForIdx(cust, ord),
								markLast4: mc.markLast4(cust, ord),
							})
							all = append(all, m)
							ownerOf[nm] = cust
						}
						unused := append([]*models.Mock(nil), all...)
						removeUnused := func(target *models.Mock) {
							for i, m := range unused {
								if m == target {
									unused = append(unused[:i], unused[i+1:]...)
									return
								}
							}
						}

						// Replay all 3 calls: each caller MUST get its own
						// customer's recording (never B's row for A, never refused).
						for step, wantCust := range arrival {
							live := []ClearIDEntry{
								{Field: "body.customer", Value: wantCust},
								{Field: "body.last4", Value: liveLast4},
							}
							picked, ok := SelectByLearnedMarkPrecedenceWithSet(
								live, unused, all, fakes, extract, nil, nil, nil,
							)
							if !ok || picked == nil {
								t.Fatalf("step %d (%s): expected match, got refusal (unused=%d)", step, wantCust, len(unused))
							}
							if ownerOf[picked.Name] != wantCust {
								t.Fatalf("step %d (%s): swapped! got %s owned by %s", step, wantCust, picked.Name, ownerOf[picked.Name])
							}
							removeUnused(picked)
						}

						// Rule 2 (own recordings of the open test included!):
						// after A's two recordings are used up, an extra 3rd A
						// MUST NEVER steal unused B even when B carries a
						// learned mark on body.customer.
						if mc.markCustForIdx("cust-b", -1) {
							var bMock *models.Mock
							for _, m := range all {
								if ownerOf[m.Name] == "cust-b" {
									bMock = m
									break
								}
							}
							liveExtraA := []ClearIDEntry{
								{Field: "body.customer", Value: "cust-a"},
								{Field: "body.last4", Value: liveLast4},
							}
							if got, ok := SelectByLearnedMarkPrecedenceWithSet(
								liveExtraA, []*models.Mock{bMock}, all, fakes, extract, nil, nil, nil,
							); ok || got != nil {
								t.Fatalf("Rule 2 violation: 3rd extra A stole marked B %v despite spent own A in set", got)
							}
						}
					})
				}
			}
		}
	}

	// Rule 4: a brand-new request ID (recorded nowhere in the set) at a marked
	// place is served as today (anyUnmarkedInSet == false -> mark-only allowed).
	t.Run("rule4_new_request_id_at_marked_place_served", func(t *testing.T) {
		m1 := &models.Mock{
			Name: "req-1",
			Kind: models.HTTP,
			Spec: models.MockSpec{
				Metadata: map[string]string{
					"customer":   "cust-a",
					"request_id": "11111111-1111-4111-8111-111111111111",
				},
				ReqBodyNoise: map[string][]string{"body.request_id": nil},
			},
		}
		m2 := &models.Mock{
			Name: "req-2",
			Kind: models.HTTP,
			Spec: models.MockSpec{
				Metadata: map[string]string{
					"customer":   "cust-b",
					"request_id": "22222222-2222-4222-8222-222222222222",
				},
				ReqBodyNoise: map[string][]string{"body.request_id": nil},
			},
		}
		extractReq := func(m *models.Mock) []ClearIDEntry {
			return []ClearIDEntry{
				{Field: "body.customer", Value: m.Spec.Metadata["customer"]},
				{Field: "body.request_id", Value: m.Spec.Metadata["request_id"]},
			}
		}
		all := []*models.Mock{m1, m2}
		liveNewReqID := []ClearIDEntry{
			{Field: "body.customer", Value: "cust-a"},
			{Field: "body.request_id", Value: "99999999-9999-4999-8999-999999999999"},
		}
		picked, ok := SelectByLearnedMarkPrecedenceWithSet(liveNewReqID, all, all, nil, extractReq, nil, nil, nil)
		if !ok || picked != m1 {
			t.Fatalf("Rule 4: fresh request_id at marked place for cust-a must serve req-1, got (%v, %v)", picked, ok)
		}
	})
}

func TestSelectByLearnedMarkPrecedenceWithRule5_AllCases(t *testing.T) {
	mkHTTP := func(name, cust, reqID, appConst, retry, flag string, noise map[string][]string) *models.Mock {
		return &models.Mock{
			Name: name,
			Kind: models.HTTP,
			Spec: models.MockSpec{
				HTTPReq: &models.HTTPReq{
					Method: models.Method("POST"),
					URL:    "http://127.0.0.1:8097/sms",
				},
				Metadata: map[string]string{
					"customer":   cust,
					"request_id": reqID,
					"app_const":  appConst,
					"retry":      retry,
					"flag":       flag,
				},
				ReqBodyNoise: noise,
			},
		}
	}
	extract := func(m *models.Mock) []ClearIDEntry {
		return []ClearIDEntry{
			{Field: "body.customer", Value: m.Spec.Metadata["customer"]},
			{Field: "body.request_id", Value: m.Spec.Metadata["request_id"]},
			{Field: "body.app_const", Value: m.Spec.Metadata["app_const"]},
			{Field: "body.retry", Value: m.Spec.Metadata["retry"]},
			{Field: "body.flag", Value: m.Spec.Metadata["flag"]},
		}
	}

	allNoise := map[string][]string{
		"body.customer":   nil,
		"body.request_id": nil,
		"body.app_const":  nil,
		"body.retry":      nil,
		"body.flag":       nil,
	}
	all := []*models.Mock{
		mkHTTP("a1", "cust-a", "req-1", "boot-only", "1", "false", allNoise),
		mkHTTP("a2", "cust-a", "req-2", "boot-only", "2", "true", allNoise),
		mkHTTP("b1", "cust-b", "req-3", "boot-only", "1", "false", allNoise),
		mkHTTP("b2", "cust-b", "req-4", "boot-only", "2", "true", allNoise),
	}

	t.Run("rule5c_never_recorded_customer_refused", func(t *testing.T) {
		liveC := []ClearIDEntry{
			{Field: "body.customer", Value: "cust-c"},
			{Field: "body.request_id", Value: "req-live"},
			{Field: "body.app_const", Value: "boot-only"},
			{Field: "body.retry", Value: "1"},
			{Field: "body.flag", Value: "false"},
		}
		if got, ok := SelectByLearnedMarkPrecedenceWithRule5(nil, liveC, all, all, nil, extract, nil, nil, nil); ok || got != nil {
			t.Fatalf("Rule 5c: never-recorded customer must be refused, got (%v, %v)", got, ok)
		}
	})

	t.Run("rule5a_distinct_request_id_allowed", func(t *testing.T) {
		live := []ClearIDEntry{
			{Field: "body.customer", Value: "cust-a"},
			{Field: "body.request_id", Value: "req-brand-new"},
			{Field: "body.app_const", Value: "boot-only"},
			{Field: "body.retry", Value: "1"},
			{Field: "body.flag", Value: "false"},
		}
		got, ok := SelectByLearnedMarkPrecedenceWithRule5(nil, live, all, all, nil, extract, nil, nil, nil)
		if !ok || got != all[0] {
			t.Fatalf("Rule 5a: fresh request_id must be allowed on matching customer, got (%v, %v)", got, ok)
		}
	})

	t.Run("rule5b_single_value_app_const_allowed", func(t *testing.T) {
		live := []ClearIDEntry{
			{Field: "body.customer", Value: "cust-a"},
			{Field: "body.request_id", Value: "req-1"},
			{Field: "body.app_const", Value: "boot-next-run"},
			{Field: "body.retry", Value: "1"},
			{Field: "body.flag", Value: "false"},
		}
		got, ok := SelectByLearnedMarkPrecedenceWithRule5(nil, live, all, all, nil, extract, nil, nil, nil)
		if !ok || got != all[0] {
			t.Fatalf("Rule 5b: single-value app_const must be allowed, got (%v, %v)", got, ok)
		}
	})

	t.Run("rule5_exempt_4digit_and_flag_allowed", func(t *testing.T) {
		live := []ClearIDEntry{
			{Field: "body.customer", Value: "cust-a"},
			{Field: "body.request_id", Value: "req-1"},
			{Field: "body.app_const", Value: "boot-only"},
			{Field: "body.retry", Value: "9999"},
			{Field: "body.flag", Value: "true"},
		}
		got, ok := SelectByLearnedMarkPrecedenceWithRule5(nil, live, all, all, nil, extract, nil, nil, nil)
		if !ok || got != all[0] {
			t.Fatalf("Rule 5 exempt <=4-digit + flag must be allowed, got (%v, %v)", got, ok)
		}
	})

	t.Run("rule5_5digit_repeating_refused", func(t *testing.T) {
		fiveNoise := map[string][]string{"body.acct": nil}
		fiveMocks := []*models.Mock{
			{Name: "f1", Kind: models.HTTP, Spec: models.MockSpec{HTTPReq: &models.HTTPReq{Method: models.Method("POST"), URL: "http://127.0.0.1:8097/acct"}, Metadata: map[string]string{"acct": "10001"}, ReqBodyNoise: fiveNoise}},
			{Name: "f2", Kind: models.HTTP, Spec: models.MockSpec{HTTPReq: &models.HTTPReq{Method: models.Method("POST"), URL: "http://127.0.0.1:8097/acct"}, Metadata: map[string]string{"acct": "10001"}, ReqBodyNoise: fiveNoise}},
			{Name: "f3", Kind: models.HTTP, Spec: models.MockSpec{HTTPReq: &models.HTTPReq{Method: models.Method("POST"), URL: "http://127.0.0.1:8097/acct"}, Metadata: map[string]string{"acct": "20002"}, ReqBodyNoise: fiveNoise}},
		}
		extAcct := func(m *models.Mock) []ClearIDEntry {
			return []ClearIDEntry{{Field: "body.acct", Value: m.Spec.Metadata["acct"]}}
		}
		if got, ok := SelectByLearnedMarkPrecedenceWithRule5(nil, []ClearIDEntry{{Field: "body.acct", Value: "99999"}}, fiveMocks, fiveMocks, nil, extAcct, nil, nil, nil); ok || got != nil {
			t.Fatalf("Rule 5: 5-digit repeating acct must be refused, got (%v, %v)", got, ok)
		}
	})

	t.Run("rule5_incomplete_stats_never_refuses", func(t *testing.T) {
		store := &recordedSetTestStore{setGen: 7, rangeWhole: false, allMocks: all}
		liveC := []ClearIDEntry{
			{Field: "body.customer", Value: "cust-c"},
			{Field: "body.request_id", Value: "req-1"},
			{Field: "body.app_const", Value: "boot-only"},
			{Field: "body.retry", Value: "1"},
			{Field: "body.flag", Value: "false"},
		}
		got, ok := SelectByLearnedMarkPrecedenceWithRule5(store, liveC, all, all, nil, extract, nil, nil, nil)
		if !ok || got != all[0] {
			t.Fatalf("Rule 5: incomplete statistics must never refuse, got (%v, %v)", got, ok)
		}
	})

	t.Run("rule2_subset_dominance_blocks_extra_A_with_fresh_request_id", func(t *testing.T) {
		// Even with incomplete stats, spent a1/a2 matched cust-a literally and
		// only needed the mark on request_id, whereas free b1 needs marks on
		// BOTH customer and request_id -> strict subset dominance blocks b1.
		store := &recordedSetTestStore{setGen: 8, rangeWhole: false, allMocks: all}
		liveExtraA := []ClearIDEntry{
			{Field: "body.customer", Value: "cust-a"},
			{Field: "body.request_id", Value: "req-extra-a"},
			{Field: "body.app_const", Value: "boot-only"},
			{Field: "body.retry", Value: "1"},
			{Field: "body.flag", Value: "false"},
		}
		if got, ok := SelectByLearnedMarkPrecedenceWithRule5(store, liveExtraA, []*models.Mock{all[2]}, all, nil, extract, nil, nil, nil); ok || got != nil {
			t.Fatalf("Rule 2 subset dominance: extra A with fresh request_id must not steal b1, got (%v, %v)", got, ok)
		}
	})
}
