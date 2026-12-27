package http

import (
	"fmt"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
)

type stubHeldScopeDB struct {
	integrations.MockMemDb
	base integrations.MockMemDb
	gen  uint64
}

func (s *stubHeldScopeDB) BaseMockDb() integrations.MockMemDb    { return s.base }
func (s *stubHeldScopeDB) RootMockMemDb() integrations.MockMemDb { return s.base }
func (s *stubHeldScopeDB) ExactServing() bool                    { return true }
func (s *stubHeldScopeDB) StagingGeneration() uint64             { return s.gen }
func (s *stubHeldScopeDB) StagingGenerationByKind(models.Kind) uint64 {
	return s.gen
}
func (s *stubHeldScopeDB) MockSpent(string) bool { return false }

// TestDynamicPoolIndexCache_SubsetPoolDoesNotReuseSupersetAcrossScopes proves
// that a filtered subset pool (e.g. giantOpenPool with same first/last mock as
// a superset unfiltered pool) on another heldScope never reuses the superset's
// dynamicPoolBucketIndex and therefore never leaks excluded middle mocks.
func TestDynamicPoolIndexCache_SubsetPoolDoesNotReuseSupersetAcrossScopes(t *testing.T) {
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	fullPool := make([]*models.Mock, 0, 20)
	for i := 0; i < 20; i++ {
		nm := fmt.Sprintf("pool-%02d", i)
		m := &models.Mock{
			Version: models.GetVersion(),
			Name:    nm,
			Kind:    models.HTTP,
			Spec: models.MockSpec{
				HTTPReq: &models.HTTPReq{
					Method: models.Method("GET"),
					URL:    "http://api.internal/v1/items",
					Header: map[string]string{"Host": "api.internal"},
				},
				HTTPResp:         &models.HTTPResp{StatusCode: 200, Body: nm},
				ReqTimestampMock: base.Add(time.Duration(i+1) * time.Millisecond),
			},
		}
		m.TestModeInfo.Lifetime = models.LifetimePerTest
		fullPool = append(fullPool, m)
	}
	// Subset pool shares fullPool[0] and fullPool[19] (same firstM & lastM)
	// while excluding middle mocks [10] and [11].
	subsetPool := make([]*models.Mock, 0, 18)
	for i, m := range fullPool {
		if i == 10 || i == 11 {
			continue
		}
		subsetPool = append(subsetPool, m)
	}

	root := &stubHeldScopeDB{gen: 7}
	scopeA := &stubHeldScopeDB{base: root, gen: 7}
	scopeB := &stubHeldScopeDB{base: root, gen: 7}
	scopeC := &stubHeldScopeDB{base: root, gen: 7}

	var cache dynamicPoolIndexCache
	var n strictNoise

	ixFull := cache.get(scopeA, fullPool, n)
	if ixFull == nil || ixFull.totalCount != 20 {
		t.Fatalf("expected full index with totalCount=20, got %+v", ixFull)
	}
	// Another heldScope with the IDENTICAL full snapshot reuses ixFull.
	ixSame := cache.get(scopeB, fullPool, n)
	if ixSame != ixFull {
		t.Fatalf("expected identical full snapshot across heldScopes to reuse ixFull")
	}
	// Another heldScope with a filtered SUBSET pool (same first/last mock,
	// smaller len) must NOT reuse ixFull (otherwise excluded middle mocks leak).
	ixSub := cache.get(scopeC, subsetPool, n)
	if ixSub == nil {
		t.Fatalf("expected subset index, got nil")
	}
	if ixSub == ixFull {
		t.Fatalf("subset pool across heldScope reused superset index (leaks excluded middle mocks)")
	}
	if ixSub.totalCount != 18 {
		t.Fatalf("subset index totalCount=%d, want 18", ixSub.totalCount)
	}
}
