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
