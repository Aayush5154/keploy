package integrations

import (
	"fmt"
	"testing"

	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
)

// TestLearnedMarkRule6_CustomerAndIDInOneField_DiskAndMemory verifies Rule 6
// across text, key, and SQL value forms in both on-disk and in-memory sets:
//
//  1. On a field with a learned mark, strip format-proven request IDs (UUID,
//     ULID, long hex) and compare the REST:
//     - Rest equal -> counts as equal without a mark (Rules 1 and 2).
//     - Rest different -> not equal; the learned mark does NOT excuse it.
//     - Rule 5 counts the REST across the whole shape (so [cust-a <u1>,
//     cust-a <u2>, cust-b <u3>] repeats cust-a and refuses cust-c <u4>).
//     - Rest empty (only an ID) -> behaves as today (fresh ID allowed).
//  2. No learned mark on the field -> nothing changes.
func TestLearnedMarkRule6_CustomerAndIDInOneField_DiskAndMemory(t *testing.T) {
	const (
		uRecA1    = "11111111-1111-4111-8111-111111111111"
		uRecA2    = "22222222-2222-4222-8222-222222222222"
		uRecB1    = "33333333-3333-4333-8333-333333333333"
		uLiveA1   = "aaaaaaaa-1111-4aaa-8aaa-aaaaaaaaaaa1"
		uLiveA2   = "aaaaaaaa-2222-4aaa-8aaa-aaaaaaaaaaa2"
		uLiveA3   = "aaaaaaaa-3333-4aaa-8aaa-aaaaaaaaaaa3"
		uLiveB1   = "bbbbbbbb-1111-4bbb-8bbb-bbbbbbbbbbb1"
		uLiveC1   = "cccccccc-1111-4ccc-8ccc-ccccccccccc1"
		uLiveOnly = "dddddddd-1111-4ddd-8ddd-ddddddddddd1"
	)

	type formSpec struct {
		name     string
		field    string
		format   func(cust, id string) string
		makeMock func(name, val string, marked bool) *models.Mock
		extract  func(*models.Mock) []ClearIDEntry
	}

	makeNoise := func(field string, marked bool) map[string][]string {
		if !marked {
			return nil
		}
		return map[string][]string{field: nil}
	}

	forms := []formSpec{
		{
			name:   "text",
			field:  "body.message",
			format: func(cust, id string) string { return cust + " " + id },
			makeMock: func(name, val string, marked bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.HTTP,
					Spec: models.MockSpec{
						HTTPReq: &models.HTTPReq{
							Method: models.Method("POST"),
							URL:    "http://shop.local/notify",
							Header: map[string]string{"Content-Type": "application/json"},
							Body:   fmt.Sprintf(`{"message":%q}`, val),
						},
						Metadata:     map[string]string{"val": val},
						ReqBodyNoise: makeNoise("body.message", marked),
					},
				}
			},
			extract: func(m *models.Mock) []ClearIDEntry {
				return []ClearIDEntry{{Field: "body.message", Value: m.Spec.Metadata["val"]}}
			},
		},
		{
			name:   "key",
			field:  "key",
			format: func(cust, id string) string { return "cart:" + cust + ":" + id },
			makeMock: func(name, val string, marked bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.REDIS,
					Spec: models.MockSpec{
						GenericRequests: []models.Payload{{
							Message: []models.OutputBinary{{
								Type: "utf-8",
								Data: fmt.Sprintf("SET %s ok\r\n", val),
							}},
						}},
						Metadata:     map[string]string{"operation": "SET", "val": val},
						ReqBodyNoise: makeNoise("key", marked),
					},
				}
			},
			extract: func(m *models.Mock) []ClearIDEntry {
				return []ClearIDEntry{{Field: "key", Value: m.Spec.Metadata["val"]}}
			},
		},
		{
			name:   "sql_value",
			field:  "lit.0",
			format: func(cust, id string) string { return "order:" + cust + ":" + id },
			makeMock: func(name, val string, marked bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.MySQL,
					Spec: models.MockSpec{
						MySQLRequests: []mysql.Request{{
							PacketBundle: mysql.PacketBundle{
								Message: &mysql.QueryPacket{
									Query: fmt.Sprintf("INSERT INTO audit_log (tag) VALUES ('%s')", val),
								},
							},
						}},
						Metadata:     map[string]string{"val": val},
						ReqBodyNoise: makeNoise("lit.0", marked),
					},
				}
			},
			extract: func(m *models.Mock) []ClearIDEntry {
				return []ClearIDEntry{{Field: "lit.0", Value: m.Spec.Metadata["val"]}}
			},
		},
	}

	var nextGen uint64 = 1500
	newStore := func(storageMode string, all []*models.Mock) (MockMemDb, map[string]bool) {
		nextGen++
		ownMap := make(map[string]bool, len(all))
		for _, m := range all {
			ownMap[m.Name] = true
		}
		used := make(map[string]bool, len(all))
		base := &recordedSetTestStore{
			setGen:     nextGen,
			allMocks:   all,
			owned:      all,
			ownMock:    ownMap,
			usedMock:   used,
			rangeWhole: storageMode == "disk",
		}
		if storageMode == "memory" {
			return &residentSetTestStore{recordedSetTestStore: base}, used
		}
		return base, used
	}

	unusedOf := func(all []*models.Mock, used map[string]bool) []*models.Mock {
		out := make([]*models.Mock, 0, len(all))
		for _, m := range all {
			if !used[m.Name] {
				out = append(out, m)
			}
		}
		return out
	}

	for _, storageMode := range []string{"disk", "memory"} {
		storageMode := storageMode
		t.Run("set_"+storageMode, func(t *testing.T) {
			for _, f := range forms {
				f := f
				t.Run(f.name, func(t *testing.T) {
					live := func(val string) []ClearIDEntry {
						return []ClearIDEntry{{Field: f.field, Value: val}}
					}

					t.Run("B_first_AAB_zero_swaps", func(t *testing.T) {
						b1 := f.makeMock("r6-b1", f.format("cust-b", uRecB1), true)
						a1 := f.makeMock("r6-a1", f.format("cust-a", uRecA1), true)
						a2 := f.makeMock("r6-a2", f.format("cust-a", uRecA2), true)
						all := []*models.Mock{b1, a1, a2}
						db, used := newStore(storageMode, all)

						g1, ok1 := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-a", uLiveA1)), unusedOf(all, used), all, nil, f.extract, nil, nil, nil)
						if !ok1 || g1 != a1 {
							t.Fatalf("call 1 (cust-a): got (%v, %v), want %s (must not swap to B1)", g1, ok1, a1.Name)
						}
						used[g1.Name] = true

						g2, ok2 := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-a", uLiveA2)), unusedOf(all, used), all, nil, f.extract, nil, nil, nil)
						if !ok2 || g2 != a2 {
							t.Fatalf("call 2 (cust-a): got (%v, %v), want %s", g2, ok2, a2.Name)
						}
						used[g2.Name] = true

						g3, ok3 := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-b", uLiveB1)), unusedOf(all, used), all, nil, f.extract, nil, nil, nil)
						if !ok3 || g3 != b1 {
							t.Fatalf("call 3 (cust-b): got (%v, %v), want %s", g3, ok3, b1.Name)
						}
					})

					t.Run("AA_extraA_B_refuses_extraA_and_preserves_B", func(t *testing.T) {
						a1 := f.makeMock("r6-ex-a1", f.format("cust-a", uRecA1), true)
						a2 := f.makeMock("r6-ex-a2", f.format("cust-a", uRecA2), true)
						b1 := f.makeMock("r6-ex-b1", f.format("cust-b", uRecB1), true)
						all := []*models.Mock{a1, a2, b1}
						db, used := newStore(storageMode, all)

						g1, ok1 := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-a", uLiveA1)), unusedOf(all, used), all, nil, f.extract, nil, nil, nil)
						if !ok1 || g1 != a1 {
							t.Fatalf("call A#1: got (%v, %v), want %s", g1, ok1, a1.Name)
						}
						used[g1.Name] = true

						g2, ok2 := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-a", uLiveA2)), unusedOf(all, used), all, nil, f.extract, nil, nil, nil)
						if !ok2 || g2 != a2 {
							t.Fatalf("call A#2: got (%v, %v), want %s", g2, ok2, a2.Name)
						}
						used[g2.Name] = true

						if gExtra, okExtra := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-a", uLiveA3)), unusedOf(all, used), all, nil, f.extract, nil, nil, nil); okExtra || gExtra != nil {
							t.Fatalf("extra A must be refused without taking B1 (rest cust-a != cust-b), got (%v, %v)", gExtra, okExtra)
						}

						gB, okB := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-b", uLiveB1)), unusedOf(all, used), all, nil, f.extract, nil, nil, nil)
						if !okB || gB != b1 {
							t.Fatalf("call B after refused extra A: got (%v, %v), want %s", gB, okB, b1.Name)
						}
					})

					t.Run("never_recorded_C_refused_by_rule5_on_rest", func(t *testing.T) {
						a1 := f.makeMock("r6-c-a1", f.format("cust-a", uRecA1), true)
						a2 := f.makeMock("r6-c-a2", f.format("cust-a", uRecA2), true)
						b1 := f.makeMock("r6-c-b1", f.format("cust-b", uRecB1), true)
						all := []*models.Mock{a1, a2, b1}
						db, _ := newStore(storageMode, all)

						if gC, okC := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-c", uLiveC1)), all, all, nil, f.extract, nil, nil, nil); okC || gC != nil {
							t.Fatalf("never-recorded cust-c with fresh UUID must be refused (rest repeats [cust-a, cust-a, cust-b]), got (%v, %v)", gC, okC)
						}
					})

					t.Run("rest_empty_only_uuid_allowed_as_today", func(t *testing.T) {
						m1 := f.makeMock("r6-id-1", uRecA1, true)
						m2 := f.makeMock("r6-id-2", uRecA2, true)
						m3 := f.makeMock("r6-id-3", uRecB1, true)
						all := []*models.Mock{m1, m2, m3}
						db, _ := newStore(storageMode, all)

						got, ok := SelectByLearnedMarkPrecedenceWithRule5(db, live(uLiveOnly), all, all, nil, f.extract, nil, nil, nil)
						if !ok || got != m1 {
							t.Fatalf("empty rest (UUID-only marked field) must still allow fresh UUID, got (%v, %v)", got, ok)
						}
					})

					t.Run("unmarked_field_unchanged", func(t *testing.T) {
						a1 := f.makeMock("r6-unm-a1", f.format("cust-a", uRecA1), false)
						b1 := f.makeMock("r6-unm-b1", f.format("cust-b", uRecB1), true)
						all := []*models.Mock{b1, a1}
						db, _ := newStore(storageMode, all)

						// Unmarked a1 requires exact value (different UUID does not match),
						// and marked b1 has different rest ("cust-b" != "cust-a") so it must
						// NOT steal cust-a either.
						if got, ok := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-a", uLiveA1)), all, all, nil, f.extract, nil, nil, nil); ok || got != nil {
							t.Fatalf("unmarked a1 with fresh UUID must not match and marked b1 must not steal it, got (%v, %v)", got, ok)
						}
						// Exact UUID on unmarked a1 still serves a1.
						gotExact, okExact := SelectByLearnedMarkPrecedenceWithRule5(db, live(f.format("cust-a", uRecA1)), all, all, nil, f.extract, nil, nil, nil)
						if !okExact || gotExact != a1 {
							t.Fatalf("unmarked a1 with exact value must still serve a1, got (%v, %v)", gotExact, okExact)
						}
					})
				})
			}
		})
	}
}
