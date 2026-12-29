package http

import (
	"context"
	"fmt"
	"math/rand"
	nethttp "net/http"
	"net/url"
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

type parityRecordedSetStore struct {
	integrations.MockMemDb
	fakes      *mocknoise.DeliveredFakes
	setGen     uint64
	allMocks   []*models.Mock
	mapped     map[string]bool
	keepStore  map[any]any
	useSetIdx  bool
	rangeCalls int
}

func (s *parityRecordedSetStore) DeliveredPIIMaskedFakes() *mocknoise.DeliveredFakes { return s.fakes }
func (s *parityRecordedSetStore) IsOutsideTest() bool                                { return false }
func (s *parityRecordedSetStore) MappedToOtherTest(name string) bool                 { return s.mapped[name] }
func (s *parityRecordedSetStore) GetPerTestMocksInWindow() ([]*models.Mock, error) {
	return s.allMocks, nil
}
func (s *parityRecordedSetStore) GetStartupMocks() ([]*models.Mock, error)       { return nil, nil }
func (s *parityRecordedSetStore) GetSessionScopedMocks() ([]*models.Mock, error) { return nil, nil }
func (s *parityRecordedSetStore) RecordedSetGen() uint64 {
	if !s.useSetIdx {
		return 0
	}
	return s.setGen
}
func (s *parityRecordedSetStore) Keep(slot any, init func() any) (any, bool) {
	if !s.useSetIdx {
		return nil, false
	}
	if s.keepStore == nil {
		s.keepStore = make(map[any]any)
	}
	if v, ok := s.keepStore[slot]; ok {
		return v, true
	}
	v := init()
	s.keepStore[slot] = v
	return v, true
}
func (s *parityRecordedSetStore) WhenRestaged(_ any, _ func()) {}
func (s *parityRecordedSetStore) RangeAllRecordedSetRequestsOnly(_ integrations.MockMemDb, visit func(string, func() (*models.Mock, error)) bool) (bool, error) {
	if !s.useSetIdx {
		return false, nil
	}
	s.rangeCalls++
	for _, m := range s.allMocks {
		mockCopy := m
		if !visit(mockCopy.Name, func() (*models.Mock, error) { return mockCopy, nil }) {
			break
		}
	}
	return true, nil
}

// TestHTTPMaskedClearValLookup_HashIndexVsPoolParity verifies that the
// singleflight-shared 16-byte hash index path (RecordedSetGen wired) and the
// in-memory pool-fallback path produce identical fallback selections across
// 200 seeded random calls covering exact, foreign, missing-field, array, and
// app-minted UUID shapes.
func TestHTTPMaskedClearValLookup_HashIndexVsPoolParity(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("Fake.Parity@Example.com")

	mkMock := func(name, method, rawURL, body string) *models.Mock {
		return &models.Mock{
			Name: name,
			Kind: models.HTTP,
			Spec: models.MockSpec{
				HTTPReq: &models.HTTPReq{
					Method: models.Method(method),
					URL:    rawURL,
					Header: map[string]string{"Host": "api.local", "Content-Type": "application/json"},
					Body:   body,
				},
				HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"mock":"` + name + `"}`},
			},
		}
	}

	ownMocks := []*models.Mock{
		mkMock("own-post-1", "POST", "http://api.local/v1/notify", `{"customer_id":"cust-own-1","order_id":"11111111-1111-4111-8111-111111111111","phone_last4":"1234","capture_mode":"ebpf","items":["a-1"]}`),
		mkMock("own-post-2", "POST", "http://api.local/v1/notify", `{"customer_id":"cust-own-2","order_id":"22222222-2222-4222-8222-222222222222","phone_last4":"5678","capture_mode":"ebpf","items":["a-2"]}`),
		mkMock("own-get-1", "GET", "http://api.local/v1/orders?customer_id=cust-own-1&tag=alpha", ""),
	}
	otherMocks := []*models.Mock{
		mkMock("other-post-1", "POST", "http://api.local/v1/notify", `{"customer_id":"cust-other-9","order_id":"99999999-9999-4999-8999-999999999999","phone_last4":"9999","capture_mode":"ebpf","items":["z-9"]}`),
		mkMock("other-get-1", "GET", "http://api.local/v1/orders?customer_id=cust-other-9&tag=alpha", ""),
	}
	allMocks := append(append([]*models.Mock(nil), ownMocks...), otherMocks...)
	mapped := map[string]bool{"other-post-1": true, "other-get-1": true}

	dbIdx := &parityRecordedSetStore{fakes: df, setGen: 7, allMocks: allMocks, mapped: mapped, useSetIdx: true}
	dbPool := &parityRecordedSetStore{fakes: df, setGen: 0, allMocks: allMocks, mapped: mapped, useSetIdx: false}

	rng := rand.New(rand.NewSource(20261229))
	cids := []string{"cust-own-1", "cust-own-2", "cust-other-9", "cust-brand-new", "Fake.Parity@Example.com"}
	items := []string{"a-1", "a-2", "z-9", "new-item"}
	last4s := []string{"1234", "8841", "0000"}
	liveDest := destination{host: "api.local"}

	for step := 0; step < 200; step++ {
		var input *req
		var ownPool []*models.Mock
		if rng.Intn(3) == 0 {
			cid := cids[rng.Intn(len(cids))]
			u, _ := url.Parse(fmt.Sprintf("http://api.local/v1/orders?customer_id=%s&tag=alpha", url.QueryEscape(cid)))
			input = &req{
				method: nethttp.MethodGet,
				url:    u,
				header: nethttp.Header{"Host": {"api.local"}},
			}
			ownPool = []*models.Mock{ownMocks[2]}
		} else {
			cid := cids[rng.Intn(len(cids))]
			it := items[rng.Intn(len(items))]
			l4 := last4s[rng.Intn(len(last4s))]
			u, _ := url.Parse("http://api.local/v1/notify")
			var body string
			if rng.Intn(2) == 0 {
				// Omit capture_mode (cleared by app after masked answer).
				body = fmt.Sprintf(`{"customer_id":%q,"order_id":"aaaaaaaa-bbbb-4ccc-8ddd-%012d","phone_last4":%q,"items":[%q]}`, cid, step, l4, it)
			} else {
				body = fmt.Sprintf(`{"customer_id":%q,"order_id":"aaaaaaaa-bbbb-4ccc-8ddd-%012d","phone_last4":%q,"capture_mode":"ebpf","items":[%q]}`, cid, step, l4, it)
			}
			input = &req{
				method: nethttp.MethodPost,
				url:    u,
				header: nethttp.Header{"Host": {"api.local"}, "Content-Type": {"application/json"}},
				body:   []byte(body),
			}
			ownPool = []*models.Mock{ownMocks[0], ownMocks[1]}
		}

		sig := httpShapeSignatureOfInput(input)
		var matchedOwn []*models.Mock
		for _, m := range ownPool {
			if httpMockMatchesShape(dbIdx, m, liveDest, sig, df) {
				matchedOwn = append(matchedOwn, m)
			}
		}
		liveIDs := extractHTTPClearValuesFromInput(input)

		lkIdx := getOrBuildHTTPMaskedClearValLookup(context.Background(), dbIdx, allMocks, liveDest, sig, df)
		lkPool := getOrBuildHTTPMaskedClearValLookup(context.Background(), dbPool, allMocks, liveDest, sig, df)

		gotIdx, okIdx := integrations.SelectOwnMaskedShapeFallbackWithLookup(dbIdx, liveIDs, matchedOwn, lkIdx, extractHTTPClearValuesFromMock)
		gotPool, okPool := integrations.SelectOwnMaskedShapeFallbackWithLookup(dbPool, liveIDs, matchedOwn, lkPool, extractHTTPClearValuesFromMock)

		nameIdx, namePool := "", ""
		if gotIdx != nil {
			nameIdx = gotIdx.Name
		}
		if gotPool != nil {
			namePool = gotPool.Name
		}
		if okIdx != okPool || nameIdx != namePool {
			t.Fatalf("step %d parity mismatch: hashIdx=(%v,%q) pool=(%v,%q) req=%s %s body=%s",
				step, okIdx, nameIdx, okPool, namePool, input.method, input.url.String(), string(input.body))
		}
	}
	if dbIdx.rangeCalls != 1 {
		t.Fatalf("expected hash-index singleflight build to scan recorded set exactly once across 200 calls, got %d", dbIdx.rangeCalls)
	}
	if dbPool.rangeCalls != 0 {
		t.Fatalf("expected pool-fallback path to perform 0 recorded-set scans, got %d", dbPool.rangeCalls)
	}
}
