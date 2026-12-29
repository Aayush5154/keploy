package integrations

import (
	"fmt"
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

// TestWholeShapeStats_TwoReadersBothOrders_NeverSilentlyAllowNeverRecorded
// verifies that whole-shape repeat statistics cached per (store, setGen, kind)
// never silently treat a second reader's missing shape summary as "don't
// refuse", in EITHER call order:
//   - marks helper first (SelectByLearnedMarkPrecedenceWithRule5), then masked
//     fallback (SelectOwnMaskedShapeFallbackWithLookup), AND
//   - masked fallback first, then marks helper.
//
// When a protocol hands two different extractors for the same kind (for example
// different field-name prefixes or an extra header field), a never-recorded
// customer ("cust-c") against repeating [cust-a, cust-a, cust-b] MUST be refused
// by BOTH callers and MUST NEVER receive another customer's recording.
func TestWholeShapeStats_TwoReadersBothOrders_NeverSilentlyAllowNeverRecorded(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("+1-555-019-4487")

	type protoCase struct {
		name     string
		kind     models.Kind
		makeMock func(name, last4, cust, traceID string) *models.Mock
	}
	protos := []protoCase{
		{
			name: "http2",
			kind: models.HTTP2,
			makeMock: func(name, last4, cust, traceID string) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.HTTP2,
					Spec: models.MockSpec{
						HTTP2Req: &models.HTTP2Req{
							Method:    models.Method("POST"),
							Authority: "shop.local",
							URL:       "/sms",
							Headers:   map[string]string{"content-type": "application/json", "x-trace": traceID},
							Body:      fmt.Sprintf(`{"phone_last4":%q,"customer":%q}`, last4, cust),
						},
						Metadata:     map[string]string{"last4": last4, "customer": cust, "trace": traceID},
						ReqBodyNoise: map[string][]string{"body.customer": nil, "customer": nil},
					},
				}
			},
		},
		{
			name: "http1",
			kind: models.HTTP,
			makeMock: func(name, last4, cust, traceID string) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.HTTP,
					Spec: models.MockSpec{
						HTTPReq: &models.HTTPReq{
							Method: models.Method("POST"),
							URL:    "http://shop.local/sms",
							Header: map[string]string{"Content-Type": "application/json", "X-Trace": traceID},
							Body:   fmt.Sprintf(`{"phone_last4":%q,"customer":%q}`, last4, cust),
						},
						Metadata:     map[string]string{"last4": last4, "customer": cust, "trace": traceID},
						ReqBodyNoise: map[string][]string{"body.customer": nil, "customer": nil},
					},
				}
			},
		},
		{
			name: "grpc",
			kind: models.GRPC_EXPORT,
			makeMock: func(name, last4, cust, traceID string) *models.Mock {
				return &models.Mock{
					Name: name,
					Kind: models.GRPC_EXPORT,
					Spec: models.MockSpec{
						GRPCReq: &models.GrpcReq{
							Headers: models.GrpcHeaders{
								PseudoHeaders:   map[string]string{":path": "/shop.Shop/Sms"},
								OrdinaryHeaders: map[string]string{"x-trace": traceID},
							},
							Body: models.GrpcLengthPrefixedMessage{
								DecodedData: fmt.Sprintf("1:{%q}\n2:{%q}", last4, cust),
							},
						},
						Metadata:     map[string]string{"last4": last4, "customer": cust, "trace": traceID},
						ReqBodyNoise: map[string][]string{"body.customer": nil, "customer": nil},
					},
				}
			},
		},
	}

	type readerPair struct {
		name           string
		marksExtract   func(*models.Mock) []ClearIDEntry
		marksLive      func(cust string) []ClearIDEntry
		fallbackExt    func(*models.Mock) []ClearIDEntry
		fallbackLive   func(cust string) []ClearIDEntry
		fallbackLookup func(field, val string) bool
	}

	readerPairs := []readerPair{
		{
			name: "different_field_prefixes",
			marksExtract: func(m *models.Mock) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "body.phone_last4", Value: m.Spec.Metadata["last4"]},
					{Field: "body.customer", Value: m.Spec.Metadata["customer"]},
				}
			},
			marksLive: func(cust string) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "body.phone_last4", Value: "4487"},
					{Field: "body.customer", Value: cust},
				}
			},
			fallbackExt: func(m *models.Mock) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "phone_last4", Value: m.Spec.Metadata["last4"]},
					{Field: "customer", Value: m.Spec.Metadata["customer"]},
				}
			},
			fallbackLive: func(cust string) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "phone_last4", Value: "4487"},
					{Field: "customer", Value: cust},
				}
			},
			fallbackLookup: func(field, val string) bool {
				return (field == "customer" && (val == "cust-a" || val == "cust-b")) ||
					(field == "phone_last4" && val == "7872")
			},
		},
		{
			name: "extra_header_field_in_marks_reader",
			marksExtract: func(m *models.Mock) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "body.phone_last4", Value: m.Spec.Metadata["last4"]},
					{Field: "body.customer", Value: m.Spec.Metadata["customer"]},
					{Field: "hdr.x-trace", Value: m.Spec.Metadata["trace"]},
				}
			},
			marksLive: func(cust string) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "body.phone_last4", Value: "4487"},
					{Field: "body.customer", Value: cust},
					{Field: "hdr.x-trace", Value: "trace-shared"},
				}
			},
			fallbackExt: func(m *models.Mock) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "body.phone_last4", Value: m.Spec.Metadata["last4"]},
					{Field: "body.customer", Value: m.Spec.Metadata["customer"]},
				}
			},
			fallbackLive: func(cust string) []ClearIDEntry {
				return []ClearIDEntry{
					{Field: "body.phone_last4", Value: "4487"},
					{Field: "body.customer", Value: cust},
				}
			},
			fallbackLookup: func(field, val string) bool {
				return (field == "body.customer" && (val == "cust-a" || val == "cust-b")) ||
					(field == "body.phone_last4" && val == "7872")
			},
		},
	}

	var nextGen uint64 = 1200
	newSet := func(storageMode string, pc protoCase) (MockMemDb, []*models.Mock) {
		nextGen++
		a1 := pc.makeMock(pc.name+"-a1", "7872", "cust-a", "trace-shared")
		a2 := pc.makeMock(pc.name+"-a2", "7872", "cust-a", "trace-shared")
		b1 := pc.makeMock(pc.name+"-b1", "7872", "cust-b", "trace-shared")
		all := []*models.Mock{a1, a2, b1}
		base := &recordedSetTestStore{
			fakes:      df,
			setGen:     nextGen,
			allMocks:   all,
			owned:      all,
			ownMock:    map[string]bool{a1.Name: true, a2.Name: true, b1.Name: true},
			usedMock:   map[string]bool{},
			rangeWhole: storageMode == "disk",
		}
		if storageMode == "memory" {
			return &residentSetTestStore{recordedSetTestStore: base}, all
		}
		return base, all
	}

	for _, storageMode := range []string{"disk", "memory"} {
		storageMode := storageMode
		t.Run("set_"+storageMode, func(t *testing.T) {
			for _, pc := range protos {
				pc := pc
				for _, rp := range readerPairs {
					rp := rp
					t.Run(pc.name+"/"+rp.name+"/marks_first_then_fallback", func(t *testing.T) {
						db, all := newSet(storageMode, pc)

						// 1. Marks helper runs FIRST with marksExtract -> primes whole-shape cache.
						if gotM, okM := SelectByLearnedMarkPrecedenceWithRule5(
							db, rp.marksLive("cust-c"), all, all, df, rp.marksExtract, nil, nil, nil,
						); okM || gotM != nil {
							t.Fatalf("step 1 (marks helper first): never-recorded cust-c must refuse, got (%v, %v)", gotM, okM)
						}

						// 2. Masked fallback runs SECOND on the SAME store/set/kind with fallbackExt.
						// Must NOT silently get nil summary -> "don't refuse" and serve a1 to cust-c.
						if gotF, okF := SelectOwnMaskedShapeFallbackWithLookup(
							db, rp.fallbackLive("cust-c"), all, rp.fallbackLookup, rp.fallbackExt,
						); okF || gotF != nil {
							t.Fatalf("step 2 (masked fallback second with different reader): never-recorded cust-c must refuse, got (%v, %v)", gotF, okF)
						}
					})

					t.Run(pc.name+"/"+rp.name+"/fallback_first_then_marks", func(t *testing.T) {
						db, all := newSet(storageMode, pc)

						// 1. Masked fallback runs FIRST with fallbackExt -> primes whole-shape cache.
						if gotF, okF := SelectOwnMaskedShapeFallbackWithLookup(
							db, rp.fallbackLive("cust-c"), all, rp.fallbackLookup, rp.fallbackExt,
						); okF || gotF != nil {
							t.Fatalf("step 1 (masked fallback first): never-recorded cust-c must refuse, got (%v, %v)", gotF, okF)
						}

						// 2. Marks helper runs SECOND on the SAME store/set/kind with marksExtract.
						// Must NOT silently get nil summary -> "don't refuse" and serve a1 to cust-c.
						if gotM, okM := SelectByLearnedMarkPrecedenceWithRule5(
							db, rp.marksLive("cust-c"), all, all, df, rp.marksExtract, nil, nil, nil,
						); okM || gotM != nil {
							t.Fatalf("step 2 (marks helper second with different reader): never-recorded cust-c must refuse, got (%v, %v)", gotM, okM)
						}
					})
				}

				// Control: when both callers share the SAME reader, both refuse cust-c
				// and still serve own cust-a/cust-b in either order.
				t.Run(pc.name+"/same_reader_control_both_orders", func(t *testing.T) {
					sharedExtract := func(m *models.Mock) []ClearIDEntry {
						return []ClearIDEntry{
							{Field: "body.phone_last4", Value: m.Spec.Metadata["last4"]},
							{Field: "body.customer", Value: m.Spec.Metadata["customer"]},
						}
					}
					live := func(cust string) []ClearIDEntry {
						return []ClearIDEntry{
							{Field: "body.phone_last4", Value: "4487"},
							{Field: "body.customer", Value: cust},
						}
					}
					lk := func(field, val string) bool {
						return (field == "body.customer" && (val == "cust-a" || val == "cust-b")) ||
							(field == "body.phone_last4" && val == "7872")
					}

					db1, all1 := newSet(storageMode, pc)
					if got, ok := SelectByLearnedMarkPrecedenceWithRule5(db1, live("cust-c"), all1, all1, df, sharedExtract, nil, nil, nil); ok || got != nil {
						t.Fatalf("same-reader marks first: cust-c must refuse, got (%v, %v)", got, ok)
					}
					if got, ok := SelectOwnMaskedShapeFallbackWithLookup(db1, live("cust-c"), all1, lk, sharedExtract); ok || got != nil {
						t.Fatalf("same-reader fallback second: cust-c must refuse, got (%v, %v)", got, ok)
					}
					if got, ok := SelectOwnMaskedShapeFallbackWithLookup(db1, live("cust-b"), all1, lk, sharedExtract); !ok || got != all1[2] {
						t.Fatalf("same-reader fallback own cust-b: got (%v, %v), want %s", got, ok, all1[2].Name)
					}

					db2, all2 := newSet(storageMode, pc)
					if got, ok := SelectOwnMaskedShapeFallbackWithLookup(db2, live("cust-c"), all2, lk, sharedExtract); ok || got != nil {
						t.Fatalf("same-reader fallback first: cust-c must refuse, got (%v, %v)", got, ok)
					}
					if got, ok := SelectByLearnedMarkPrecedenceWithRule5(db2, live("cust-c"), all2, all2, df, sharedExtract, nil, nil, nil); ok || got != nil {
						t.Fatalf("same-reader marks second: cust-c must refuse, got (%v, %v)", got, ok)
					}
					if got, ok := SelectByLearnedMarkPrecedenceWithRule5(db2, live("cust-b"), all2, all2, df, sharedExtract, nil, nil, nil); !ok || got != all2[2] {
						t.Fatalf("same-reader marks own cust-b: got (%v, %v), want %s", got, ok, all2[2].Name)
					}
				})
			}
		})
	}
}
