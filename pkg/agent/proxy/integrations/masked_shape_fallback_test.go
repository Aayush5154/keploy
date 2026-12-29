package integrations

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

type fakeDeliveredStore struct {
	MockMemDb
	fakes       *mocknoise.DeliveredFakes
	outside     bool
	mapped      map[string]bool
	outsideMock map[string]bool
	ownMock     map[string]bool
	usedMock    map[string]bool
}

func (f *fakeDeliveredStore) DeliveredPIIMaskedFakes() *mocknoise.DeliveredFakes { return f.fakes }
func (f *fakeDeliveredStore) IsOutsideTest() bool                                { return f.outside }
func (f *fakeDeliveredStore) MappedToOtherTest(name string) bool                 { return f.mapped[name] }
func (f *fakeDeliveredStore) IsOutsideEveryTestRecording(m *models.Mock) bool {
	return m != nil && f.outsideMock[m.Name]
}
func (f *fakeDeliveredStore) OwnedByOpenTest(m *models.Mock) bool {
	if m == nil || f.outside {
		return false
	}
	if f.ownMock != nil {
		return f.ownMock[m.Name]
	}
	return !f.outsideMock[m.Name] && !f.mapped[m.Name]
}
func (f *fakeDeliveredStore) IsOutsidePoolUsed(name string) bool { return f.usedMock[name] }

func TestSelectOwnMaskedShapeFallback_RulesAndClearIDGuard(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("Fake.Alice@Example.com")

	mOwn1 := &models.Mock{Name: "own-1", Spec: models.MockSpec{Metadata: map[string]string{
		"cid":      "cust-1001",
		"order_id": "11111111-1111-4111-8111-111111111111",
		"last4":    "1234",
	}}}
	mOwn2 := &models.Mock{Name: "own-2", Spec: models.MockSpec{Metadata: map[string]string{
		"cid":      "cust-1001",
		"order_id": "22222222-2222-4222-8222-222222222222",
		"last4":    "5678",
	}}}
	mOther := &models.Mock{Name: "other-2", Spec: models.MockSpec{Metadata: map[string]string{
		"cid":      "cust-1002",
		"order_id": "33333333-3333-4333-8333-333333333333",
		"last4":    "9999",
	}}}
	all := []*models.Mock{mOwn1, mOwn2, mOther}
	extract := func(m *models.Mock) map[string]string {
		return map[string]string{
			"customer_id": m.Spec.Metadata["cid"],
			"order_id":    m.Spec.Metadata["order_id"],
			"phone_last4": m.Spec.Metadata["last4"],
		}
	}

	db := &fakeDeliveredStore{fakes: df, mapped: map[string]bool{"other-2": true}}

	// 1. Cut/derived value with matching clear-text ID serves own unused in order.
	got, ok := SelectOwnMaskedShapeFallback(db, map[string]string{
		"customer_id": "cust-1001",
		"phone_last4": "8841",
	}, []*models.Mock{mOwn1, mOwn2}, all, extract)
	if !ok || got != mOwn1 {
		t.Fatalf("first call = (%v, %v), want own-1", got, ok)
	}
	// 1b. New app-made UUID in order_id beside derived phone_last4 MUST BE SERVED
	// (no field-name list refusal).
	gotUUID, okUUID := SelectOwnMaskedShapeFallback(db, map[string]string{
		"order_id":    "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
		"phone_last4": "8841",
	}, []*models.Mock{mOwn1, mOwn2}, all, extract)
	if !okUUID || gotUUID != mOwn1 {
		t.Fatalf("new app-made order_id UUID beside cut phone_last4 must serve own-1, got (%v, %v)", gotUUID, okUUID)
	}
	// 2. Recorded clear-text ID of another row (cust-1002) MUST REFUSE.
	if got2, ok2 := SelectOwnMaskedShapeFallback(db, map[string]string{
		"customer_id": "cust-1002",
		"phone_last4": "8841",
	}, []*models.Mock{mOwn1, mOwn2}, all, extract); ok2 || got2 != nil {
		t.Fatalf("recorded foreign clear-text ID must refuse, got (%v, %v)", got2, ok2)
	}
	// 2b. Recorded foreign UUID of another row MUST REFUSE.
	if gotForeignUUID, okForeignUUID := SelectOwnMaskedShapeFallback(db, map[string]string{
		"order_id":    "33333333-3333-4333-8333-333333333333",
		"phone_last4": "8841",
	}, []*models.Mock{mOwn1, mOwn2}, all, extract); okForeignUUID || gotForeignUUID != nil {
		t.Fatalf("recorded foreign order_id UUID must refuse, got (%v, %v)", gotForeignUUID, okForeignUUID)
	}
	// 2c. Never-recorded value inside an open test may consume at most own unused
	// recordings once; outside a test MUST REFUSE.
	dbOut := &fakeDeliveredStore{fakes: df, outside: true}
	if gotOutNever, okOutNever := SelectOwnMaskedShapeFallback(dbOut, map[string]string{
		"customer_id": "cust-never-9999",
	}, []*models.Mock{mOwn1}, all, extract); okOutNever || gotOutNever != nil {
		t.Fatalf("never-recorded clear-text ID outside test must refuse, got (%v, %v)", gotOutNever, okOutNever)
	}
	// 3. Outside an open test MUST REFUSE even with matching ID.
	if got3, ok3 := SelectOwnMaskedShapeFallback(dbOut, map[string]string{"customer_id": "cust-1001"}, []*models.Mock{mOwn1}, all, extract); ok3 || got3 != nil {
		t.Fatalf("outside test must refuse, got (%v, %v)", got3, ok3)
	}
	// 4. Without delivered fakes MUST REFUSE.
	dbEmpty := &fakeDeliveredStore{fakes: mocknoise.NewDeliveredFakes()}
	if got4, ok4 := SelectOwnMaskedShapeFallback(dbEmpty, map[string]string{"customer_id": "cust-1001"}, []*models.Mock{mOwn1}, all, extract); ok4 || got4 != nil {
		t.Fatalf("without delivered fakes must refuse, got (%v, %v)", got4, ok4)
	}
	// 5. Start-up / session / outside recording MUST NEVER be selected even if
	// present in the candidate slice alongside or instead of own recordings.
	mStartup := &models.Mock{
		Name:         "startup-rec-1",
		TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimeSession},
		Spec:         models.MockSpec{Metadata: map[string]string{"cid": "cust-1001", "last4": "1234"}},
	}
	dbStartup := &fakeDeliveredStore{
		fakes:       df,
		outsideMock: map[string]bool{"startup-rec-1": true},
		ownMock:     map[string]bool{"own-1": true},
		usedMock:    map[string]bool{"own-1": true},
	}
	if gotS, okS := SelectOwnMaskedShapeFallback(dbStartup, map[string]string{"phone_last4": "8841"}, []*models.Mock{mStartup, mOwn1}, []*models.Mock{mStartup, mOwn1}, extract); okS || gotS != nil {
		t.Fatalf("start-up and already-used recordings must never be selected, got (%v, %v)", gotS, okS)
	}
}

// TestSelectOwnMaskedShapeFallback_SixRowContractTable verifies all six contract
// rows of the shared masked-answer fallback:
//  1. A field the app leaves out (SQL: NULL / omitted JSON field), once and twice.
//  2. The same masked write twice: both confirmed, each with its own recording.
//  3. Two writes with a new UUID each: 1st call = 1st recording, 2nd = 2nd (in recorded order).
//  4. One write too many: refused.
//  5. Small sets (3..9 recordings) AND large sets (>256 recordings): identical verdicts.
//  6. Start-up row beside 3,000 masked recordings, 200 concurrent callers: start-up row never served.
func TestSelectOwnMaskedShapeFallback_SixRowContractTable(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("+1-555-019-8841")

	extract := func(m *models.Mock) []ClearIDEntry {
		if m == nil {
			return nil
		}
		out := make([]ClearIDEntry, 0, len(m.Spec.Metadata))
		for k, v := range m.Spec.Metadata {
			if k != "" && v != "" {
				out = append(out, ClearIDEntry{Field: k, Value: v})
			}
		}
		return out
	}

	buildLookup := func(all []*models.Mock) func(field, val string) bool {
		set := make(map[ClearIDEntry]struct{}, len(all)*3)
		for _, m := range all {
			for _, e := range extract(m) {
				set[e] = struct{}{}
			}
		}
		return func(field, val string) bool {
			_, ok := set[ClearIDEntry{Field: field, Value: val}]
			return ok
		}
	}

	t.Run("1_missing_field_once_and_twice", func(t *testing.T) {
		m1 := &models.Mock{Name: "own-miss-1", Spec: models.MockSpec{Metadata: map[string]string{
			"cluster_id": "c-1", "verified": "true", "capture_mode": "ebpf", "daemonset_enabled": "true",
		}}}
		m2 := &models.Mock{Name: "own-miss-2", Spec: models.MockSpec{Metadata: map[string]string{
			"cluster_id": "c-1", "verified": "true", "capture_mode": "ebpf", "daemonset_enabled": "true",
		}}}
		all := []*models.Mock{m1, m2}
		db := &fakeDeliveredStore{fakes: df, ownMock: map[string]bool{"own-miss-1": true, "own-miss-2": true}, usedMock: map[string]bool{}}
		lookup := buildLookup(all)
		// Live call leaves out verified (SQL NULL), capture_mode, daemonset_enabled.
		liveOmitted := []ClearIDEntry{{Field: "cluster_id", Value: "c-1"}}

		got1, ok1 := SelectOwnMaskedShapeFallbackWithLookup(db, liveOmitted, all, lookup, extract)
		if !ok1 || got1 != m1 {
			t.Fatalf("call 1 = (%v, %v), want own-miss-1", got1, ok1)
		}
		db.usedMock[got1.Name] = true
		got2, ok2 := SelectOwnMaskedShapeFallbackWithLookup(db, liveOmitted, all, lookup, extract)
		if !ok2 || got2 != m2 {
			t.Fatalf("call 2 = (%v, %v), want own-miss-2", got2, ok2)
		}
		db.usedMock[got2.Name] = true
		if got3, ok3 := SelectOwnMaskedShapeFallbackWithLookup(db, liveOmitted, all, lookup, extract); ok3 || got3 != nil {
			t.Fatalf("call 3 after exhaustion must refuse, got (%v, %v)", got3, ok3)
		}
	})

	t.Run("2_same_masked_write_twice_each_own_recording", func(t *testing.T) {
		m1 := &models.Mock{Name: "sms-1", Spec: models.MockSpec{Metadata: map[string]string{"user_id": "u-1", "phone_last4": "1234"}}}
		m2 := &models.Mock{Name: "sms-2", Spec: models.MockSpec{Metadata: map[string]string{"user_id": "u-1", "phone_last4": "1234"}}}
		all := []*models.Mock{m1, m2}
		db := &fakeDeliveredStore{fakes: df, ownMock: map[string]bool{"sms-1": true, "sms-2": true}, usedMock: map[string]bool{}}
		lookup := buildLookup(all)
		live := []ClearIDEntry{{Field: "user_id", Value: "u-1"}, {Field: "phone_last4", Value: "8841"}}

		got1, ok1 := SelectOwnMaskedShapeFallbackWithLookup(db, live, all, lookup, extract)
		if !ok1 || got1 != m1 {
			t.Fatalf("call 1 = (%v, %v), want sms-1", got1, ok1)
		}
		db.usedMock[got1.Name] = true
		got2, ok2 := SelectOwnMaskedShapeFallbackWithLookup(db, live, all, lookup, extract)
		if !ok2 || got2 != m2 {
			t.Fatalf("call 2 = (%v, %v), want sms-2", got2, ok2)
		}
	})

	t.Run("3_and_4_two_writes_new_uuid_in_recorded_order_then_one_too_many_refused", func(t *testing.T) {
		m1 := &models.Mock{Name: "ord-1", Spec: models.MockSpec{Metadata: map[string]string{"order_id": "11111111-1111-4111-8111-111111111111", "phone_last4": "1234"}}}
		m2 := &models.Mock{Name: "ord-2", Spec: models.MockSpec{Metadata: map[string]string{"order_id": "22222222-2222-4222-8222-222222222222", "phone_last4": "5678"}}}
		all := []*models.Mock{m1, m2}
		db := &fakeDeliveredStore{fakes: df, ownMock: map[string]bool{"ord-1": true, "ord-2": true}, usedMock: map[string]bool{}}
		lookup := buildLookup(all)

		got1, ok1 := SelectOwnMaskedShapeFallbackWithLookup(db, []ClearIDEntry{
			{Field: "order_id", Value: "aaaaaaaa-bbbb-4ccc-8ddd-111111111111"},
			{Field: "phone_last4", Value: "8841"},
		}, all, lookup, extract)
		if !ok1 || got1 != m1 {
			t.Fatalf("call 1 must return 1st recording ord-1 in recorded order, got (%v, %v)", got1, ok1)
		}
		db.usedMock[got1.Name] = true

		got2, ok2 := SelectOwnMaskedShapeFallbackWithLookup(db, []ClearIDEntry{
			{Field: "order_id", Value: "bbbbbbbb-cccc-4ddd-8eee-222222222222"},
			{Field: "phone_last4", Value: "8841"},
		}, all, lookup, extract)
		if !ok2 || got2 != m2 {
			t.Fatalf("call 2 must return 2nd recording ord-2 in recorded order, got (%v, %v)", got2, ok2)
		}
		db.usedMock[got2.Name] = true

		if got3, ok3 := SelectOwnMaskedShapeFallbackWithLookup(db, []ClearIDEntry{
			{Field: "order_id", Value: "cccccccc-dddd-4eee-8fff-333333333333"},
			{Field: "phone_last4", Value: "8841"},
		}, all, lookup, extract); ok3 || got3 != nil {
			t.Fatalf("one write too many must refuse, got (%v, %v)", got3, ok3)
		}
	})

	t.Run("5_small_set_and_over_256_same_verdict", func(t *testing.T) {
		runSet := func(otherCount int) (first, second string, thirdOK, foreignOK bool) {
			m1 := &models.Mock{Name: "own-1", Spec: models.MockSpec{Metadata: map[string]string{"order_id": "11111111-1111-4111-8111-111111111111", "customer_id": "cust-own", "phone_last4": "1234"}}}
			m2 := &models.Mock{Name: "own-2", Spec: models.MockSpec{Metadata: map[string]string{"order_id": "22222222-2222-4222-8222-222222222222", "customer_id": "cust-own", "phone_last4": "5678"}}}
			all := make([]*models.Mock, 0, 2+otherCount)
			all = append(all, m1, m2)
			mapped := make(map[string]bool, otherCount)
			for i := 0; i < otherCount; i++ {
				name := fmt.Sprintf("other-%04d", i)
				mapped[name] = true
				all = append(all, &models.Mock{Name: name, Spec: models.MockSpec{Metadata: map[string]string{
					"order_id":    fmt.Sprintf("99999999-9999-4999-8999-%012d", i),
					"customer_id": fmt.Sprintf("cust-other-%04d", i),
					"phone_last4": fmt.Sprintf("%04d", i%10000),
				}}})
			}
			db := &fakeDeliveredStore{
				fakes:    df,
				ownMock:  map[string]bool{"own-1": true, "own-2": true},
				mapped:   mapped,
				usedMock: map[string]bool{},
			}
			lookup := buildLookup(all)
			ownPool := []*models.Mock{m1, m2}

			if _, okF := SelectOwnMaskedShapeFallbackWithLookup(db, []ClearIDEntry{
				{Field: "customer_id", Value: "cust-other-0000"},
				{Field: "phone_last4", Value: "8841"},
			}, ownPool, lookup, extract); okF {
				foreignOK = true
			}
			if g1, ok1 := SelectOwnMaskedShapeFallbackWithLookup(db, []ClearIDEntry{
				{Field: "order_id", Value: "aaaaaaaa-0000-4000-8000-000000000001"},
				{Field: "phone_last4", Value: "8841"},
			}, ownPool, lookup, extract); ok1 && g1 != nil {
				first = g1.Name
				db.usedMock[g1.Name] = true
			}
			if g2, ok2 := SelectOwnMaskedShapeFallbackWithLookup(db, []ClearIDEntry{
				{Field: "order_id", Value: "aaaaaaaa-0000-4000-8000-000000000002"},
				{Field: "phone_last4", Value: "8841"},
			}, ownPool, lookup, extract); ok2 && g2 != nil {
				second = g2.Name
				db.usedMock[g2.Name] = true
			}
			_, thirdOK = SelectOwnMaskedShapeFallbackWithLookup(db, []ClearIDEntry{
				{Field: "order_id", Value: "aaaaaaaa-0000-4000-8000-000000000003"},
				{Field: "phone_last4", Value: "8841"},
			}, ownPool, lookup, extract)
			return
		}
		s1, s2, s3, sF := runSet(5)   // small set: 7 recordings total
		l1, l2, l3, lF := runSet(320) // large set: 322 recordings (> 256)
		if s1 != "own-1" || s2 != "own-2" || s3 || sF {
			t.Fatalf("small set (7 recs): got (%q,%q,%v,%v), want (own-1,own-2,false,false)", s1, s2, s3, sF)
		}
		if s1 != l1 || s2 != l2 || s3 != l3 || sF != lF {
			t.Fatalf("small vs >256 verdict mismatch: small=(%q,%q,%v,%v) large=(%q,%q,%v,%v)", s1, s2, s3, sF, l1, l2, l3, lF)
		}
	})

	t.Run("6_startup_row_beside_3000_masked_200_callers_never_served", func(t *testing.T) {
		mStartup := &models.Mock{
			Name:         "startup-own-1900001",
			TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimeSession},
			Spec:         models.MockSpec{Metadata: map[string]string{"email": "startup.fake@example.com"}},
		}
		const ownCount = 5
		const totalMasked = 3000
		all := make([]*models.Mock, 0, 1+totalMasked)
		all = append(all, mStartup)
		ownMock := make(map[string]bool, ownCount)
		mapped := make(map[string]bool, totalMasked-ownCount)
		ownPool := make([]*models.Mock, 0, 1+ownCount)
		ownPool = append(ownPool, mStartup) // deliberately include start-up row first to prove rejection
		for i := 0; i < totalMasked; i++ {
			name := fmt.Sprintf("masked-%04d", i)
			m := &models.Mock{
				Name:         name,
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
				Spec:         models.MockSpec{Metadata: map[string]string{"email": fmt.Sprintf("fake.%04d@example.com", i)}},
			}
			all = append(all, m)
			if i < ownCount {
				ownMock[name] = true
				ownPool = append(ownPool, m)
			} else {
				mapped[name] = true
			}
		}
		lookup := buildLookup(all)

		var claimMu sync.Mutex
		used := make(map[string]bool, ownCount)
		db := &concurrentDeliveredStore{
			fakes:       df,
			outsideMock: map[string]bool{mStartup.Name: true},
			ownMock:     ownMock,
			mapped:      mapped,
			mu:          &claimMu,
			usedMock:    used,
		}

		var servedOwn atomic.Int32
		var servedStartup atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 200; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				live := []ClearIDEntry{{Field: "email", Value: fmt.Sprintf("live.unrecorded.%04d@example.com", idx)}}
				picked, ok := SelectOwnMaskedShapeFallbackWithLookup(db, live, ownPool, lookup, extract)
				if !ok || picked == nil {
					return
				}
				if picked.Name == mStartup.Name {
					servedStartup.Add(1)
					return
				}
				claimMu.Lock()
				if !used[picked.Name] {
					used[picked.Name] = true
					servedOwn.Add(1)
				}
				claimMu.Unlock()
			}(i)
		}
		wg.Wait()

		if servedStartup.Load() != 0 {
			t.Fatalf("start-up row served %d times across 200 callers, want 0", servedStartup.Load())
		}
		if servedOwn.Load() != ownCount {
			t.Fatalf("own recordings served %d times across 200 callers, want %d", servedOwn.Load(), ownCount)
		}
	})
}

type concurrentDeliveredStore struct {
	MockMemDb
	fakes       *mocknoise.DeliveredFakes
	outsideMock map[string]bool
	ownMock     map[string]bool
	mapped      map[string]bool
	mu          *sync.Mutex
	usedMock    map[string]bool
}

func (c *concurrentDeliveredStore) DeliveredPIIMaskedFakes() *mocknoise.DeliveredFakes {
	return c.fakes
}
func (c *concurrentDeliveredStore) IsOutsideTest() bool                { return false }
func (c *concurrentDeliveredStore) MappedToOtherTest(name string) bool { return c.mapped[name] }
func (c *concurrentDeliveredStore) IsOutsideEveryTestRecording(m *models.Mock) bool {
	return m != nil && c.outsideMock[m.Name]
}
func (c *concurrentDeliveredStore) OwnedByOpenTest(m *models.Mock) bool {
	return m != nil && c.ownMock[m.Name]
}
func (c *concurrentDeliveredStore) IsOutsidePoolUsed(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.usedMock[name]
}
