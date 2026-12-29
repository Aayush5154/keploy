package integrations

import (
	"fmt"
	"strings"
	"testing"

	"github.com/protocolbuffers/protoscope"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"google.golang.org/protobuf/encoding/protowire"
)

type ownEqualPlaceFormSpec struct {
	name          string
	maskedField   string
	customerField string
	regionField   string
	makeMock      func(name, maskedVal, custVal, regionVal string, markCust bool) *models.Mock
	extract       func(*models.Mock) []ClearIDEntry
}

func buildOwnEqualPlaceForms() []ownEqualPlaceFormSpec {
	makeMeta := func(maskedVal, custVal, regionVal string) map[string]string {
		meta := map[string]string{
			"masked":   maskedVal,
			"customer": custVal,
		}
		if regionVal != "" {
			meta["region"] = regionVal
		}
		return meta
	}
	makeNoise := func(field string, mark bool) map[string][]string {
		if !mark {
			return nil
		}
		return map[string][]string{field: nil}
	}
	extractFor := func(maskedField, custField, regionField string) func(*models.Mock) []ClearIDEntry {
		return func(m *models.Mock) []ClearIDEntry {
			if m == nil {
				return nil
			}
			out := []ClearIDEntry{
				{Field: maskedField, Value: m.Spec.Metadata["masked"]},
				{Field: custField, Value: m.Spec.Metadata["customer"]},
			}
			if reg := m.Spec.Metadata["region"]; reg != "" {
				out = append(out, ClearIDEntry{Field: regionField, Value: reg})
			}
			return out
		}
	}

	return []ownEqualPlaceFormSpec{
		{
			name:          "json_body",
			maskedField:   "body.phone_last4",
			customerField: "body.customer",
			regionField:   "body.region",
			makeMock: func(name, maskedVal, custVal, regionVal string, markCust bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.HTTP,
					Spec: models.MockSpec{
						HTTPReq: &models.HTTPReq{
							Method: models.Method("POST"),
							URL:    "http://shop.local/sms",
							Header: map[string]string{"Content-Type": "application/json"},
							Body:   fmt.Sprintf(`{"phone_last4":%q,"customer":%q}`, maskedVal, custVal),
						},
						Metadata:     makeMeta(maskedVal, custVal, regionVal),
						ReqBodyNoise: makeNoise("body.customer", markCust),
					},
				}
			},
			extract: extractFor("body.phone_last4", "body.customer", "body.region"),
		},
		{
			name:          "form",
			maskedField:   "form.phone_last4",
			customerField: "form.customer",
			regionField:   "form.region",
			makeMock: func(name, maskedVal, custVal, regionVal string, markCust bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.HTTP,
					Spec: models.MockSpec{
						HTTPReq: &models.HTTPReq{
							Method: models.Method("POST"),
							URL:    "http://shop.local/sms-form",
							Header: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
							Body:   fmt.Sprintf("phone_last4=%s&customer=%s", maskedVal, custVal),
						},
						Metadata:     makeMeta(maskedVal, custVal, regionVal),
						ReqBodyNoise: makeNoise("form.customer", markCust),
					},
				}
			},
			extract: extractFor("form.phone_last4", "form.customer", "form.region"),
		},
		{
			name:          "grpc_message",
			maskedField:   "m0.1",
			customerField: "m0.2",
			regionField:   "m0.3",
			makeMock: func(name, maskedVal, custVal, regionVal string, markCust bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.GRPC_EXPORT,
					Spec: models.MockSpec{
						GRPCReq: &models.GrpcReq{
							Headers: models.GrpcHeaders{
								PseudoHeaders: map[string]string{":path": "/shop.Shop/Sms"},
							},
							Body: models.GrpcLengthPrefixedMessage{
								DecodedData: fmt.Sprintf("1:{%q}\n2:{%q}", maskedVal, custVal),
							},
						},
						Metadata:     makeMeta(maskedVal, custVal, regionVal),
						ReqBodyNoise: makeNoise("m0.2", markCust),
					},
				}
			},
			extract: extractFor("m0.1", "m0.2", "m0.3"),
		},
		{
			name:          "sql_values",
			maskedField:   "lit.0",
			customerField: "lit.1",
			regionField:   "lit.2",
			makeMock: func(name, maskedVal, custVal, regionVal string, markCust bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.MySQL,
					Spec: models.MockSpec{
						MySQLRequests: []mysql.Request{{
							PacketBundle: mysql.PacketBundle{
								Message: &mysql.QueryPacket{
									Query: fmt.Sprintf("INSERT INTO sms_log (phone_last4, customer) VALUES ('%s', '%s')", maskedVal, custVal),
								},
							},
						}},
						Metadata:     makeMeta(maskedVal, custVal, regionVal),
						ReqBodyNoise: makeNoise("lit.1", markCust),
					},
				}
			},
			extract: extractFor("lit.0", "lit.1", "lit.2"),
		},
		{
			name:          "key_value",
			maskedField:   "phone_last4",
			customerField: "customer_id",
			regionField:   "region",
			makeMock: func(name, maskedVal, custVal, regionVal string, markCust bool) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.Kind("Memcached"),
					Spec: models.MockSpec{
						GenericRequests: []models.Payload{{
							Message: []models.OutputBinary{{
								Type: "utf-8",
								Data: fmt.Sprintf("set sms:log 0 0 42\r\n{\"phone_last4\":%q,\"customer_id\":%q}\r\n", maskedVal, custVal),
							}},
						}},
						Metadata:     makeMeta(maskedVal, custVal, regionVal),
						ReqBodyNoise: makeNoise("customer_id", markCust),
					},
				}
			},
			extract: extractFor("phone_last4", "customer_id", "region"),
		},
	}
}

// TestSelectOwnMaskedShapeFallback_OwnEqualBeforeCaseDAndRule5_AllPlaceForms
// verifies the strict precedence order inside the shared masked-answer fallback
// and learned-mark selector across every caller's form of places (JSON body,
// form, gRPC message, SQL values, key/value):
//
//  1. If the open test still has an unused own recording whose readable
//     non-masked values all equal the call's, it is served in recorded order
//     BEFORE Case D ("recorded nowhere") and BEFORE Rule 5.
//  2. A, A, B (and B, A, A) serve every customer's own unused recordings with
//     zero refusals and zero swaps across all three recording positions
//     (B first, B middle, B last).
//  3. A, A, extra A, B serves A1, A2, refuses extra A without consuming B1,
//     and then serves B1 to B.
//  4. Never-recorded C (and partial readable mismatch) still fall through to
//     Case D / Rule 5 and are refused without consuming any recording.
func TestSelectOwnMaskedShapeFallback_OwnEqualBeforeCaseDAndRule5_AllPlaceForms(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("+919104414487")

	type recOrder struct {
		name  string
		custs [3]string
	}
	positions := []recOrder{
		{name: "B_first", custs: [3]string{"cust-b", "cust-a", "cust-a"}},
		{name: "B_middle", custs: [3]string{"cust-a", "cust-b", "cust-a"}},
		{name: "B_last", custs: [3]string{"cust-a", "cust-a", "cust-b"}},
	}

	// buildMultiTestSet builds three tests of the EXACT same shape (Test 1,
	// open Test 5, and Test 11) so the same shape occurs at least twice in the
	// staged set (Test 1 alongside identical Tests 5 and 11).
	// Only Test 5's three recordings are owned by the open test; Test 1 and
	// Test 11 belong to other tests in the same set.
	buildMultiTestSet := func(pf ownEqualPlaceFormSpec, pos recOrder, markCust bool) (own []*models.Mock, allSet []*models.Mock, owner map[string]string, mapped map[string]bool) {
		own = make([]*models.Mock, 0, 3)
		allSet = make([]*models.Mock, 0, 9)
		owner = make(map[string]string, 3)
		mapped = make(map[string]bool, 6)

		tests := []struct {
			tag       string
			maskedVal string
			isOpen    bool
		}{
			{tag: "t1", maskedVal: "1111", isOpen: false},
			{tag: "t5", maskedVal: "7872", isOpen: true},
			{tag: "t11", maskedVal: "9999", isOpen: false},
		}
		for _, tc := range tests {
			for i, c := range pos.custs {
				nm := fmt.Sprintf("%s-%s-%s-rec-%d-%s", pf.name, pos.name, tc.tag, i, c)
				m := pf.makeMock(nm, tc.maskedVal, c, "", markCust)
				allSet = append(allSet, m)
				if tc.isOpen {
					own = append(own, m)
					owner[nm] = c
				} else {
					mapped[nm] = true
				}
			}
		}
		return own, allSet, owner, mapped
	}

	var nextGen uint64 = 100
	newStore := func(storageMode string, own, allSet []*models.Mock, mapped map[string]bool) (MockMemDb, map[string]bool) {
		nextGen++
		ownMap := make(map[string]bool, len(own))
		for _, m := range own {
			ownMap[m.Name] = true
		}
		used := make(map[string]bool, len(own))
		base := &recordedSetTestStore{
			fakes:      df,
			setGen:     nextGen,
			allMocks:   allSet,
			owned:      own,
			ownMock:    ownMap,
			mapped:     mapped,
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
			for _, pf := range buildOwnEqualPlaceForms() {
				pf := pf
				t.Run(pf.name, func(t *testing.T) {
					liveFor := func(cust string) []ClearIDEntry {
						return []ClearIDEntry{
							{Field: pf.maskedField, Value: "4487"},
							{Field: pf.customerField, Value: cust},
						}
					}

					for _, pos := range positions {
						pos := pos
						t.Run("caseD_guard/"+pos.name, func(t *testing.T) {
							// Lookup that misses the open test's own values: if the
							// fallback asks "recorded nowhere" / Case D before checking
							// whether an unused own recording already equals all
							// readable values of the live call, Case D sees the
							// repeating [cust-a, cust-a, cust-b] shape and wrongly
							// refuses the open test's own writes.
							missLookup := func(_, _ string) bool { return false }

							t.Run("AAB_all_served_before_caseD", func(t *testing.T) {
								own, allSet, owner, mapped := buildMultiTestSet(pf, pos, false)
								db, used := newStore(storageMode, own, allSet, mapped)
								for step, wantCust := range []string{"cust-a", "cust-a", "cust-b"} {
									got, ok := SelectOwnMaskedShapeFallbackWithLookup(
										db, liveFor(wantCust), unusedOf(own, used), missLookup, pf.extract,
									)
									if !ok || got == nil {
										t.Fatalf("step %d (%s): own unused equal recording refused before Case D", step+1, wantCust)
									}
									if owner[got.Name] != wantCust {
										t.Fatalf("step %d (%s): served wrong owner %q (rec %q)", step+1, wantCust, owner[got.Name], got.Name)
									}
									used[got.Name] = true
								}
							})

							t.Run("BAA_all_served_before_caseD", func(t *testing.T) {
								own, allSet, owner, mapped := buildMultiTestSet(pf, pos, false)
								db, used := newStore(storageMode, own, allSet, mapped)
								for step, wantCust := range []string{"cust-b", "cust-a", "cust-a"} {
									got, ok := SelectOwnMaskedShapeFallbackWithLookup(
										db, liveFor(wantCust), unusedOf(own, used), missLookup, pf.extract,
									)
									if !ok || got == nil {
										t.Fatalf("step %d (%s): own unused equal recording refused before Case D", step+1, wantCust)
									}
									if owner[got.Name] != wantCust {
										t.Fatalf("step %d (%s): served wrong owner %q (rec %q)", step+1, wantCust, owner[got.Name], got.Name)
									}
									used[got.Name] = true
								}
							})

							t.Run("AA_extraA_B_refuses_extraA_and_preserves_B", func(t *testing.T) {
								own, allSet, owner, mapped := buildMultiTestSet(pf, pos, false)
								db, used := newStore(storageMode, own, allSet, mapped)

								for i := 0; i < 2; i++ {
									got, ok := SelectOwnMaskedShapeFallbackWithLookup(
										db, liveFor("cust-a"), unusedOf(own, used), missLookup, pf.extract,
									)
									if !ok || got == nil || owner[got.Name] != "cust-a" {
										t.Fatalf("call A#%d: got (%v, %v), want own cust-a", i+1, got, ok)
									}
									used[got.Name] = true
								}

								// Third A: no unused own cust-a remains -> must refuse
								// without consuming B's recording.
								if gotExtra, okExtra := SelectOwnMaskedShapeFallbackWithLookup(
									db, liveFor("cust-a"), unusedOf(own, used), missLookup, pf.extract,
								); okExtra || gotExtra != nil {
									t.Fatalf("extra A must be refused without taking B, got (%v, %v)", gotExtra, okExtra)
								}

								// B must still get its own unused recording.
								gotB, okB := SelectOwnMaskedShapeFallbackWithLookup(
									db, liveFor("cust-b"), unusedOf(own, used), missLookup, pf.extract,
								)
								if !okB || gotB == nil || owner[gotB.Name] != "cust-b" {
									t.Fatalf("call B after refused extra A: got (%v, %v), want own cust-b", gotB, okB)
								}
							})

							t.Run("never_recorded_C_still_refused_by_caseD", func(t *testing.T) {
								own, allSet, _, mapped := buildMultiTestSet(pf, pos, false)
								db, used := newStore(storageMode, own, allSet, mapped)
								if gotC, okC := SelectOwnMaskedShapeFallbackWithLookup(
									db, liveFor("cust-c"), unusedOf(own, used), missLookup, pf.extract,
								); okC || gotC != nil {
									t.Fatalf("never-recorded cust-c must still be refused by Case D, got (%v, %v)", gotC, okC)
								}
							})
						})

						t.Run("rule5_guard/"+pos.name, func(t *testing.T) {
							// All recordings across Test 1, Test 5, Test 11 carry a
							// learned mark on the repeating customer field: an unused
							// own recording whose readable values equal the call must
							// still win before Rule 5, while extra A and never-recorded
							// C must be refused without touching B.
							own, allSet, owner, mapped := buildMultiTestSet(pf, pos, true)
							db, used := newStore(storageMode, own, allSet, mapped)

							for i := 0; i < 2; i++ {
								got, ok := SelectByLearnedMarkPrecedenceWithRule5(
									db, liveFor("cust-a"), unusedOf(own, used), allSet, df, pf.extract, nil, nil, nil,
								)
								if !ok || got == nil || owner[got.Name] != "cust-a" {
									t.Fatalf("Rule 5 call A#%d: got (%v, %v), want own cust-a", i+1, got, ok)
								}
								used[got.Name] = true
							}
							if gotExtra, okExtra := SelectByLearnedMarkPrecedenceWithRule5(
								db, liveFor("cust-a"), unusedOf(own, used), allSet, df, pf.extract, nil, nil, nil,
							); okExtra || gotExtra != nil {
								t.Fatalf("Rule 5 extra A must be refused, got (%v, %v)", gotExtra, okExtra)
							}
							gotB, okB := SelectByLearnedMarkPrecedenceWithRule5(
								db, liveFor("cust-b"), unusedOf(own, used), allSet, df, pf.extract, nil, nil, nil,
							)
							if !okB || gotB == nil || owner[gotB.Name] != "cust-b" {
								t.Fatalf("Rule 5 call B after refused extra A: got (%v, %v), want own cust-b", gotB, okB)
							}

							ownFresh, allFresh, _, mappedFresh := buildMultiTestSet(pf, pos, true)
							dbFresh, _ := newStore(storageMode, ownFresh, allFresh, mappedFresh)
							if gotC, okC := SelectByLearnedMarkPrecedenceWithRule5(
								dbFresh, liveFor("cust-c"), ownFresh, allFresh, df, pf.extract, nil, nil, nil,
							); okC || gotC != nil {
								t.Fatalf("Rule 5 never-recorded cust-c must be refused, got (%v, %v)", gotC, okC)
							}
						})
					}

					t.Run("partial_readable_mismatch_still_refused_by_caseD", func(t *testing.T) {
						// Own recordings (Test 5) alongside Test 1 of the same shape
						// carry two readable fields (customer + region) where region
						// repeats across [us, us, eu]. A live call whose customer
						// equals cust-a but whose region is never-recorded "ap" does
						// NOT match all readable values -> must fall through to Case D
						// and be refused.
						mT1A1 := pf.makeMock(pf.name+"-part-t1-a1", "1111", "cust-a", "us", false)
						mT1A2 := pf.makeMock(pf.name+"-part-t1-a2", "1111", "cust-a", "us", false)
						mT1B1 := pf.makeMock(pf.name+"-part-t1-b1", "1111", "cust-b", "eu", false)
						mA1 := pf.makeMock(pf.name+"-part-t5-a1", "7872", "cust-a", "us", false)
						mA2 := pf.makeMock(pf.name+"-part-t5-a2", "7872", "cust-a", "us", false)
						mB1 := pf.makeMock(pf.name+"-part-t5-b1", "7872", "cust-b", "eu", false)
						own := []*models.Mock{mA1, mA2, mB1}
						allSet := []*models.Mock{mT1A1, mT1A2, mT1B1, mA1, mA2, mB1}
						mapped := map[string]bool{mT1A1.Name: true, mT1A2.Name: true, mT1B1.Name: true}
						db, _ := newStore(storageMode, own, allSet, mapped)
						lk := func(field, val string) bool {
							return (field == pf.customerField && (val == "cust-a" || val == "cust-b")) ||
								(field == pf.regionField && (val == "us" || val == "eu"))
						}
						liveBadRegion := []ClearIDEntry{
							{Field: pf.maskedField, Value: "4487"},
							{Field: pf.customerField, Value: "cust-a"},
							{Field: pf.regionField, Value: "ap"},
						}
						if got, ok := SelectOwnMaskedShapeFallbackWithLookup(db, liveBadRegion, own, lk, pf.extract); ok || got != nil {
							t.Fatalf("partial readable mismatch (region=ap) must still refuse via Case D, got (%v, %v)", got, ok)
						}
					})
				})
			}
		})
	}
}

// residentSetTestStore models an in-memory staged set where MockManager has
// SetRecordedOfKind == nil (RangeRecordedSet returns whole=false) and
// SetRecordedAll != nil (RangeAllRecordedSet returns whole=true).
type residentSetTestStore struct {
	*recordedSetTestStore
}

func (s *residentSetTestStore) RangeAllRecordedSet(visit func(name string, load func() (*models.Mock, error)) bool) (bool, error) {
	s.rangeCalls.Add(1)
	if s.rangeErr != nil {
		return false, s.rangeErr
	}
	for _, m := range s.allMocks {
		if m == nil {
			continue
		}
		mk := m
		if !visit(mk.Name, func() (*models.Mock, error) {
			s.totalLoads.Add(1)
			return mk, nil
		}) {
			break
		}
	}
	return true, nil
}

// TestSelectOwnMaskedShapeFallback_GRPCT5CasesAABAndFormsB pins the exact gRPC
// T5 casesaab- (/shop.Shop/Sms) and formsb- (/shop.Shop/SmsStream) readable
// places and values with delivered fake "+919104414487".
func TestSelectOwnMaskedShapeFallback_GRPCT5CasesAABAndFormsB(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("+919104414487")

	for _, storageMode := range []string{"disk", "memory"} {
		storageMode := storageMode
		t.Run("set_"+storageMode, func(t *testing.T) {
			genOffset := uint64(0)
			if storageMode == "memory" {
				genOffset = 10
			}

			t.Run("casesaab_sms_AA_extraA_B", func(t *testing.T) {
				mkSms := func(name, last4, cust string) *models.Mock {
					return &models.Mock{
						Name: name,
						Kind: models.GRPC_EXPORT,
						Spec: models.MockSpec{
							GRPCReq: &models.GrpcReq{
								Headers: models.GrpcHeaders{PseudoHeaders: map[string]string{":path": "/shop.Shop/Sms"}},
								Body:    models.GrpcLengthPrefixedMessage{DecodedData: fmt.Sprintf("1:{%q}\n2:{%q}", last4, cust)},
							},
							Metadata: map[string]string{"m0.1": last4, "m0.2": cust},
						},
					}
				}
				ext := func(m *models.Mock) []ClearIDEntry {
					return []ClearIDEntry{
						{Field: "m0.1", Value: m.Spec.Metadata["m0.1"]},
						{Field: "m0.2", Value: m.Spec.Metadata["m0.2"]},
					}
				}
				// Same /shop.Shop/Sms shape occurs 3 times in the staged set:
				// Test 1 (1111), open Test 5 (7872), and Test 11 (9999).
				t1a1 := mkSms("grpc-t1-a1", "1111", "cust-a")
				t1a2 := mkSms("grpc-t1-a2", "1111", "cust-a")
				t1b1 := mkSms("grpc-t1-b1", "1111", "cust-b")
				a1 := mkSms("grpc-t5-a1", "7872", "cust-a")
				a2 := mkSms("grpc-t5-a2", "7872", "cust-a")
				b1 := mkSms("grpc-t5-b1", "7872", "cust-b")
				t11a1 := mkSms("grpc-t11-a1", "9999", "cust-a")
				t11a2 := mkSms("grpc-t11-a2", "9999", "cust-a")
				t11b1 := mkSms("grpc-t11-b1", "9999", "cust-b")
				own := []*models.Mock{a1, a2, b1}
				all := []*models.Mock{t1a1, t1a2, t1b1, a1, a2, b1, t11a1, t11a2, t11b1}
				used := map[string]bool{}
				base := &recordedSetTestStore{
					fakes:      df,
					setGen:     901 + genOffset,
					allMocks:   all,
					owned:      own,
					ownMock:    map[string]bool{a1.Name: true, a2.Name: true, b1.Name: true},
					mapped:     map[string]bool{t1a1.Name: true, t1a2.Name: true, t1b1.Name: true, t11a1.Name: true, t11a2.Name: true, t11b1.Name: true},
					usedMock:   used,
					rangeWhole: storageMode == "disk",
				}
				var db MockMemDb = base
				if storageMode == "memory" {
					db = &residentSetTestStore{recordedSetTestStore: base}
				}
				missLookup := func(_, _ string) bool { return false }

				liveA := []ClearIDEntry{{Field: "m0.1", Value: "4487"}, {Field: "m0.2", Value: "cust-a"}}
				liveB := []ClearIDEntry{{Field: "m0.1", Value: "4487"}, {Field: "m0.2", Value: "cust-b"}}

				g1, ok1 := SelectOwnMaskedShapeFallbackWithLookup(db, liveA, own, missLookup, ext)
				if !ok1 || g1 != a1 {
					t.Fatalf("gRPC T5 call 1 (A): got (%v, %v), want %s", g1, ok1, a1.Name)
				}
				used[g1.Name] = true

				g2, ok2 := SelectOwnMaskedShapeFallbackWithLookup(db, liveA, []*models.Mock{a2, b1}, missLookup, ext)
				if !ok2 || g2 != a2 {
					t.Fatalf("gRPC T5 call 2 (A): got (%v, %v), want %s", g2, ok2, a2.Name)
				}
				used[g2.Name] = true

				if gExtra, okExtra := SelectOwnMaskedShapeFallbackWithLookup(db, liveA, []*models.Mock{b1}, missLookup, ext); okExtra || gExtra != nil {
					t.Fatalf("gRPC T5 extra A must refuse without taking B, got (%v, %v)", gExtra, okExtra)
				}

				g3, ok3 := SelectOwnMaskedShapeFallbackWithLookup(db, liveB, []*models.Mock{b1}, missLookup, ext)
				if !ok3 || g3 != b1 {
					t.Fatalf("gRPC T5 call B: got (%v, %v), want %s", g3, ok3, b1.Name)
				}
			})

			t.Run("formsb_sms_stream_own_equal_before_caseD", func(t *testing.T) {
				mkStream := func(name, last4, tag string) *models.Mock {
					return &models.Mock{
						Name: name,
						Kind: models.GRPC_EXPORT,
						Spec: models.MockSpec{
							GRPCReq: &models.GrpcReq{
								Headers: models.GrpcHeaders{PseudoHeaders: map[string]string{":path": "/shop.Shop/SmsStream"}},
								Body:    models.GrpcLengthPrefixedMessage{DecodedData: fmt.Sprintf("1:{%q}", last4)},
							},
							Metadata: map[string]string{"m0.1": last4, "m1.1": last4, "m1.2": tag},
						},
					}
				}
				ext := func(m *models.Mock) []ClearIDEntry {
					return []ClearIDEntry{
						{Field: "m0.1", Value: m.Spec.Metadata["m0.1"]},
						{Field: "m1.1", Value: m.Spec.Metadata["m1.1"]},
						{Field: "m1.2", Value: m.Spec.Metadata["m1.2"]},
					}
				}
				other1 := mkStream("grpc-stream-other-1", "1111", "billing")
				other2 := mkStream("grpc-stream-other-2", "1111", "billing")
				own1 := mkStream("grpc-stream-own-1", "7872", "audit")
				all := []*models.Mock{other1, other2, own1}
				base := &recordedSetTestStore{
					fakes:      df,
					setGen:     902 + genOffset,
					allMocks:   all,
					owned:      []*models.Mock{own1},
					ownMock:    map[string]bool{own1.Name: true},
					usedMock:   map[string]bool{},
					rangeWhole: storageMode == "disk",
				}
				var db MockMemDb = base
				if storageMode == "memory" {
					db = &residentSetTestStore{recordedSetTestStore: base}
				}
				missLookup := func(_, _ string) bool { return false }
				live := []ClearIDEntry{
					{Field: "m0.1", Value: "4487"},
					{Field: "m1.1", Value: "4487"},
					{Field: "m1.2", Value: "audit"},
				}
				got, ok := SelectOwnMaskedShapeFallbackWithLookup(db, live, []*models.Mock{own1}, missLookup, ext)
				if !ok || got != own1 {
					t.Fatalf("gRPC formsb- SmsStream own equal recording must serve before Case D, got (%v, %v)", got, ok)
				}
			})
		})
	}
}

// TestSelectOwnMaskedShapeFallback_NestedWireMaskedAnswer_MultiTestShape covers
// a legacy gRPC masked Get answer whose invented synthetic phone bytes also
// parse as a valid nested protobuf message, so protoscope prints field 2 as
// nested wire `2: { ... }` instead of quoted text, paired with an accurate
// shape lookup across three tests of the same shape (Test 1, Test 5, Test 11).
// Without reading text fields from protoscope wire bytes in delivered_fakes.go,
// IsDerivedFromLiveFake returns false and whole-shape repeat stats over the
// multi-test set refuse the open test's own writes.
func TestSelectOwnMaskedShapeFallback_NestedWireMaskedAnswer_MultiTestShape(t *testing.T) {
	// Two invented fictional 555-01xx phone numbers whose ASCII bytes parse as
	// valid nested protobuf wire fields:
	//   '1' (0x31 = field 6 fixed64) + 8 ASCII digits
	//   '0' (0x30 = field 6 varint)  + 1 ASCII digit
	//   '8' (0x38 = field 7 varint)  + 1 ASCII digit
	cases := []struct {
		name         string
		testTag      string
		inventedVal  string
		wantLast4    string
		recLast4Open string
	}{
		{
			name:         "test5_nested_wire_phone_1555019010488",
			testTag:      "t5",
			inventedVal:  "1555019010488",
			wantLast4:    "0488",
			recLast4Open: "7872",
		},
		{
			name:         "test11_nested_wire_phone_1555019020682",
			testTag:      "t11",
			inventedVal:  "1555019020682",
			wantLast4:    "0682",
			recLast4Open: "6420",
		},
	}

	buildNestedProtoText := func(t *testing.T, idVal, phoneVal string) string {
		t.Helper()
		var wire []byte
		wire = protowire.AppendTag(wire, 1, protowire.BytesType)
		wire = protowire.AppendString(wire, idVal)
		wire = protowire.AppendTag(wire, 2, protowire.BytesType)
		wire = protowire.AppendString(wire, phoneVal)
		decoded := protoscope.Write(wire, protoscope.WriterOptions{})
		if strings.Contains(decoded, phoneVal) {
			t.Fatalf("expected protoscope to print %q as a nested wire message, but got quoted text:\n%s", phoneVal, decoded)
		}
		return decoded
	}

	for _, storageMode := range []string{"disk", "memory"} {
		storageMode := storageMode
		t.Run("set_"+storageMode, func(t *testing.T) {
			for idx, tc := range cases {
				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					decodedGet := buildNestedProtoText(t, tc.testTag, tc.inventedVal)
					getRespMock := &models.Mock{
						Name: "grpc-get-" + tc.testTag,
						Kind: models.GRPC_EXPORT,
						Spec: models.MockSpec{
							GRPCReq: &models.GrpcReq{
								Headers: models.GrpcHeaders{PseudoHeaders: map[string]string{":path": "/shop.Shop/Get"}},
							},
							GRPCResp: &models.GrpcResp{
								Body: models.GrpcLengthPrefixedMessage{DecodedData: decodedGet},
							},
							Metadata: map[string]string{
								models.PIIMetadataKey:       "v1:resp",
								models.PIIFieldsMetadataKey: "phone: grpc",
							},
						},
					}

					df := mocknoise.NewDeliveredFakes()
					if !df.AddFromMock(getRespMock) {
						t.Fatalf("AddFromMock returned false for masked gRPC Get mock")
					}
					if !df.IsDerivedFromLiveFake(tc.wantLast4) {
						t.Errorf("IsDerivedFromLiveFake(%q) = false for nested-wire gRPC masked answer:\n%s", tc.wantLast4, decodedGet)
					}

					mkSms := func(name, last4, cust string) *models.Mock {
						return &models.Mock{
							Name: name,
							Kind: models.GRPC_EXPORT,
							Spec: models.MockSpec{
								GRPCReq: &models.GrpcReq{
									Headers: models.GrpcHeaders{PseudoHeaders: map[string]string{":path": "/shop.Shop/Sms"}},
									Body:    models.GrpcLengthPrefixedMessage{DecodedData: fmt.Sprintf("1:{%q}\n2:{%q}", last4, cust)},
								},
								Metadata: map[string]string{"m0.1": last4, "m0.2": cust},
							},
						}
					}
					ext := func(m *models.Mock) []ClearIDEntry {
						return []ClearIDEntry{
							{Field: "m0.1", Value: m.Spec.Metadata["m0.1"]},
							{Field: "m0.2", Value: m.Spec.Metadata["m0.2"]},
						}
					}

					// Same /shop.Shop/Sms shape occurs 3 times across Test 1, Test 5,
					// and Test 11 with distinct repeated phone suffixes so whole-shape
					// repeat stats see multiDistinct && hasRepeat on m0.1.
					t1a1 := mkSms("nw-t1-a1", "1111", "cust-a")
					t1a2 := mkSms("nw-t1-a2", "1111", "cust-a")
					t1b1 := mkSms("nw-t1-b1", "1111", "cust-b")
					a1 := mkSms("nw-open-a1", tc.recLast4Open, "cust-a")
					a2 := mkSms("nw-open-a2", tc.recLast4Open, "cust-a")
					b1 := mkSms("nw-open-b1", tc.recLast4Open, "cust-b")
					tOtherA1 := mkSms("nw-other-a1", "9999", "cust-a")
					tOtherA2 := mkSms("nw-other-a2", "9999", "cust-a")
					tOtherB1 := mkSms("nw-other-b1", "9999", "cust-b")

					own := []*models.Mock{a1, a2, b1}
					all := []*models.Mock{t1a1, t1a2, t1b1, a1, a2, b1, tOtherA1, tOtherA2, tOtherB1}
					recSet := make(map[ClearIDEntry]struct{}, len(all)*2)
					for _, m := range all {
						for _, e := range ext(m) {
							recSet[e] = struct{}{}
						}
					}
					accurateLookup := func(field, val string) bool {
						_, ok := recSet[ClearIDEntry{Field: field, Value: val}]
						return ok
					}

					mapped := map[string]bool{t1a1.Name: true, t1a2.Name: true, t1b1.Name: true, tOtherA1.Name: true, tOtherA2.Name: true, tOtherB1.Name: true}
					used := map[string]bool{}
					genOffset := uint64(0)
					if storageMode == "memory" {
						genOffset = 20
					}
					baseDB := &recordedSetTestStore{
						fakes:      df,
						setGen:     uint64(950+idx) + genOffset,
						allMocks:   all,
						owned:      own,
						ownMock:    map[string]bool{a1.Name: true, a2.Name: true, b1.Name: true},
						mapped:     mapped,
						usedMock:   used,
						rangeWhole: storageMode == "disk",
					}
					var db MockMemDb = baseDB
					if storageMode == "memory" {
						db = &residentSetTestStore{recordedSetTestStore: baseDB}
					}

					liveA := []ClearIDEntry{{Field: "m0.1", Value: tc.wantLast4}, {Field: "m0.2", Value: "cust-a"}}
					liveB := []ClearIDEntry{{Field: "m0.1", Value: tc.wantLast4}, {Field: "m0.2", Value: "cust-b"}}
					liveC := []ClearIDEntry{{Field: "m0.1", Value: tc.wantLast4}, {Field: "m0.2", Value: "cust-c"}}

					g1, ok1 := SelectOwnMaskedShapeFallbackWithLookup(db, liveA, own, accurateLookup, ext)
					if !ok1 || g1 != a1 {
						t.Fatalf("call 1 (A): got (%v, %v), want %s", g1, ok1, a1.Name)
					}
					used[g1.Name] = true

					g2, ok2 := SelectOwnMaskedShapeFallbackWithLookup(db, liveA, []*models.Mock{a2, b1}, accurateLookup, ext)
					if !ok2 || g2 != a2 {
						t.Fatalf("call 2 (A): got (%v, %v), want %s", g2, ok2, a2.Name)
					}
					used[g2.Name] = true

					if gExtra, okExtra := SelectOwnMaskedShapeFallbackWithLookup(db, liveA, []*models.Mock{b1}, accurateLookup, ext); okExtra || gExtra != nil {
						t.Fatalf("extra A must refuse without taking B, got (%v, %v)", gExtra, okExtra)
					}

					g3, ok3 := SelectOwnMaskedShapeFallbackWithLookup(db, liveB, []*models.Mock{b1}, accurateLookup, ext)
					if !ok3 || g3 != b1 {
						t.Fatalf("call B: got (%v, %v), want %s", g3, ok3, b1.Name)
					}

					// Never-recorded C on fresh own set must still be refused by Case D.
					baseFresh := &recordedSetTestStore{
						fakes:      df,
						setGen:     uint64(960+idx) + genOffset,
						allMocks:   all,
						owned:      own,
						ownMock:    map[string]bool{a1.Name: true, a2.Name: true, b1.Name: true},
						mapped:     mapped,
						usedMock:   map[string]bool{},
						rangeWhole: storageMode == "disk",
					}
					var dbFresh MockMemDb = baseFresh
					if storageMode == "memory" {
						dbFresh = &residentSetTestStore{recordedSetTestStore: baseFresh}
					}
					if gC, okC := SelectOwnMaskedShapeFallbackWithLookup(dbFresh, liveC, own, accurateLookup, ext); okC || gC != nil {
						t.Fatalf("never-recorded C must still refuse via Case D, got (%v, %v)", gC, okC)
					}
				})
			}
		})
	}
}
