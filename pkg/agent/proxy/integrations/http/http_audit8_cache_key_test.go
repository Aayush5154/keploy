package http

import (
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
)

type audit8HeldScopeWrapper struct {
	integrations.MockMemDb
	base integrations.MockMemDb
}

func (w *audit8HeldScopeWrapper) BaseMockDb() integrations.MockMemDb {
	return w.base
}

// TestHTTP_Audit8_CacheKeyBaseUnwrapsTwoHeldScopesToOneBase verifies that two
// distinct per-call BaseMockDb() wrappers (like *heldScope) over the same base
// store resolve to the exact same cache key in both cacheKeyBase and
// unwrapHTTPRootMockDb.
func TestHTTP_Audit8_CacheKeyBaseUnwrapsTwoHeldScopesToOneBase(t *testing.T) {
	base := &mockMemDb{}
	w1 := &audit8HeldScopeWrapper{MockMemDb: base, base: base}
	w2 := &audit8HeldScopeWrapper{MockMemDb: base, base: base}

	k1, ok1 := cacheKeyBase(w1)
	k2, ok2 := cacheKeyBase(w2)
	if !ok1 || !ok2 {
		t.Fatalf("cacheKeyBase returned ok1=%v ok2=%v (want both true)", ok1, ok2)
	}
	if k1 != base || k2 != base || k1 != k2 {
		t.Fatalf("cacheKeyBase failed to unwrap heldScope wrappers: k1=%p k2=%p base=%p", k1, k2, base)
	}

	r1 := unwrapHTTPRootMockDb(w1)
	r2 := unwrapHTTPRootMockDb(w2)
	if r1 != base || r2 != base || r1 != r2 {
		t.Fatalf("unwrapHTTPRootMockDb failed to unwrap heldScope wrappers: r1=%p r2=%p base=%p", r1, r2, base)
	}
}
