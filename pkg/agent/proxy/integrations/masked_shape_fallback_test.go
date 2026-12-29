package integrations

import (
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

type fakeDeliveredStore struct {
	MockMemDb
	fakes   *mocknoise.DeliveredFakes
	outside bool
	mapped  map[string]bool
}

func (f *fakeDeliveredStore) DeliveredPIIMaskedFakes() *mocknoise.DeliveredFakes { return f.fakes }
func (f *fakeDeliveredStore) IsOutsideTest() bool                                { return f.outside }
func (f *fakeDeliveredStore) MappedToOtherTest(name string) bool                 { return f.mapped[name] }

func TestSelectOwnMaskedShapeFallback_RulesAndClearIDGuard(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("Fake.Alice@Example.com")

	mOwn1 := &models.Mock{Name: "own-1", Spec: models.MockSpec{Metadata: map[string]string{"cid": "cust-1001"}}}
	mOwn2 := &models.Mock{Name: "own-2", Spec: models.MockSpec{Metadata: map[string]string{"cid": "cust-1001"}}}
	mOther := &models.Mock{Name: "other-2", Spec: models.MockSpec{Metadata: map[string]string{"cid": "cust-1002"}}}
	all := []*models.Mock{mOwn1, mOwn2, mOther}
	extract := func(m *models.Mock) map[string]string {
		return map[string]string{"customer_id": m.Spec.Metadata["cid"]}
	}

	db := &fakeDeliveredStore{fakes: df, mapped: map[string]bool{"other-2": true}}

	// 1. Cut/derived value with matching clear-text ID serves own unused in order.
	got, ok := SelectOwnMaskedShapeFallback(db, map[string]string{"customer_id": "cust-1001"}, []*models.Mock{mOwn1, mOwn2}, all, extract)
	if !ok || got != mOwn1 {
		t.Fatalf("first call = (%v, %v), want own-1", got, ok)
	}
	// 2. Recorded clear-text ID of another row (cust-1002) MUST REFUSE.
	if got2, ok2 := SelectOwnMaskedShapeFallback(db, map[string]string{"customer_id": "cust-1002"}, []*models.Mock{mOwn1, mOwn2}, all, extract); ok2 || got2 != nil {
		t.Fatalf("recorded foreign clear-text ID must refuse, got (%v, %v)", got2, ok2)
	}
	// 3. Outside an open test MUST REFUSE.
	dbOut := &fakeDeliveredStore{fakes: df, outside: true}
	if got3, ok3 := SelectOwnMaskedShapeFallback(dbOut, map[string]string{"customer_id": "cust-1001"}, []*models.Mock{mOwn1}, all, extract); ok3 || got3 != nil {
		t.Fatalf("outside test must refuse, got (%v, %v)", got3, ok3)
	}
	// 4. Without delivered fakes MUST REFUSE.
	dbEmpty := &fakeDeliveredStore{fakes: mocknoise.NewDeliveredFakes()}
	if got4, ok4 := SelectOwnMaskedShapeFallback(dbEmpty, map[string]string{"customer_id": "cust-1001"}, []*models.Mock{mOwn1}, all, extract); ok4 || got4 != nil {
		t.Fatalf("without delivered fakes must refuse, got (%v, %v)", got4, ok4)
	}
}
