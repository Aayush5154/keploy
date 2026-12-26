package generic

import (
	"context"
	"encoding/base64"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func makeGenericViewEndMock(name string, ts time.Time, req, resp []byte) *models.Mock {
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.GENERIC,
		Spec: models.MockSpec{
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			GenericRequests: []models.Payload{{
				Origin:  models.FromClient,
				Message: []models.OutputBinary{{Type: "binary", Data: base64.StdEncoding.EncodeToString(req)}},
			}},
			GenericResponses: []models.Payload{{
				Origin:  models.FromServer,
				Message: []models.OutputBinary{{Type: "binary", Data: base64.StdEncoding.EncodeToString(resp)}},
			}},
		},
		TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest, IsFiltered: true},
	}
}

type testMockCursor struct{ id int }

func (*testMockCursor) MockCursorIndex(string, int) int    { return 0 }
func (*testMockCursor) AdvanceMockCursor(string, int, int) {}

// viewEndGenericRoot simulates a MockManager-style store without creating an
// import cycle with pkg/agent/proxy: it provides ParserKeep, Restaged,
// StagingGenerations, StagingEpochReader, SequenceViewer, and ViewEnd.
type viewEndGenericRoot struct {
	integrations.MockMemDb
	mu      sync.Mutex
	epoch   uint64
	gen     uint64
	viewGen uint64
	mocks   []*models.Mock
	kept    map[any]any
	sv      integrations.SequenceView
	hasSV   bool
	ended   bool
	onEndFn []func()
}

func newViewEndGenericRoot(mocks []*models.Mock) *viewEndGenericRoot {
	return &viewEndGenericRoot{
		epoch: 1,
		gen:   1,
		mocks: append([]*models.Mock(nil), mocks...),
		kept:  make(map[any]any),
	}
}

func (r *viewEndGenericRoot) Keep(slot any, mk func() any) (any, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if v, ok := r.kept[slot]; ok {
		return v, true
	}
	v := mk()
	r.kept[slot] = v
	return v, true
}

func (r *viewEndGenericRoot) WhenRestaged(any, func()) {}

func (r *viewEndGenericRoot) StagingEpoch() uint64                       { return r.epoch }
func (r *viewEndGenericRoot) StagingGeneration() uint64                  { return r.gen }
func (r *viewEndGenericRoot) StagingGenerationByKind(models.Kind) uint64 { return r.gen }
func (r *viewEndGenericRoot) MockSpent(string) bool                      { return false }
func (r *viewEndGenericRoot) ExactServing() bool                         { return true }
func (r *viewEndGenericRoot) ExactMatching() bool                        { return true }
func (r *viewEndGenericRoot) ExactMatchingArmed() bool                   { return true }

func (r *viewEndGenericRoot) DynamicScopeKey() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hasSV && r.sv.Test != "" {
		return fmt.Sprintf("exact:%d", r.viewGen)
	}
	return ""
}

var (
	_ integrations.ParserKeep            = (*viewEndGenericRoot)(nil)
	_ integrations.Restaged              = (*viewEndGenericRoot)(nil)
	_ integrations.StagingGenerations    = (*viewEndGenericRoot)(nil)
	_ integrations.StagingEpochReader    = (*viewEndGenericRoot)(nil)
	_ integrations.SequenceViewer        = (*viewEndGenericRoot)(nil)
	_ integrations.ViewEnd               = (*viewEndGenericRoot)(nil)
	_ integrations.DynamicScopeKeyReader = (*viewEndGenericRoot)(nil)
)

func (r *viewEndGenericRoot) InOpenTest() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hasSV && r.sv.Test != ""
}

func (r *viewEndGenericRoot) SequenceView() (integrations.SequenceView, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sv, r.hasSV
}

func (r *viewEndGenericRoot) AtViewEnd(f func()) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.hasSV || r.ended {
		return false
	}
	r.onEndFn = append(r.onEndFn, f)
	return true
}

func (r *viewEndGenericRoot) openTest(name string, cur integrations.MockCursor, mocks []*models.Mock) {
	r.mu.Lock()
	fns := r.onEndFn
	r.onEndFn = nil
	r.viewGen++
	r.sv = integrations.SequenceView{Test: name, Cursor: cur}
	r.hasSV = true
	r.ended = false
	r.mocks = append([]*models.Mock(nil), mocks...)
	r.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

func (r *viewEndGenericRoot) closeToPool() {
	r.mu.Lock()
	fns := r.onEndFn
	r.onEndFn = nil
	r.sv = integrations.SequenceView{Test: "", Cursor: &testMockCursor{id: -1}}
	r.hasSV = true
	r.ended = false
	r.mocks = nil
	r.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

func (r *viewEndGenericRoot) GetFilteredMocks() ([]*models.Mock, error) {
	return nil, nil
}

func (r *viewEndGenericRoot) GetUnFilteredMocks() ([]*models.Mock, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*models.Mock(nil), r.mocks...), nil
}

func (r *viewEndGenericRoot) GetSessionMocks() ([]*models.Mock, error) {
	return r.GetUnFilteredMocks()
}

func (r *viewEndGenericRoot) GetAllMocks() ([]*models.Mock, error) {
	return r.GetUnFilteredMocks()
}

func (r *viewEndGenericRoot) UpdateUnFilteredMock(old *models.Mock, _ *models.Mock) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, m := range r.mocks {
		if m == old {
			r.mocks = append(r.mocks[:i], r.mocks[i+1:]...)
			return true
		}
	}
	return false
}

func (r *viewEndGenericRoot) UpdateFilteredMock(*models.Mock, *models.Mock) bool { return false }
func (r *viewEndGenericRoot) FlagMockAsUsed(models.Mock) error                   { return nil }
func (r *viewEndGenericRoot) DeleteFilteredMock(models.Mock) bool                { return false }
func (r *viewEndGenericRoot) DeleteUnFilteredMock(models.Mock) bool              { return false }
func (r *viewEndGenericRoot) GetMySQLCounts() (int, int, int)                    { return 0, 0, 0 }

// viewEndConcurrentView exposes an independent per-test SequenceView + ViewEnd
// backed by a shared viewEndGenericRoot so two tests can be open concurrently
// and closing one releases only its own snapshot and bindings.
type viewEndConcurrentView struct {
	*viewEndGenericRoot
	sv      integrations.SequenceView
	mu      sync.Mutex
	ended   bool
	onEndFn []func()
}

func (v *viewEndConcurrentView) RootMockMemDb() integrations.MockMemDb { return v.viewEndGenericRoot }

func (v *viewEndConcurrentView) DynamicScopeKey() string {
	if v.sv.Test != "" {
		return "exact:" + v.sv.Test
	}
	return ""
}

func (v *viewEndConcurrentView) SequenceView() (integrations.SequenceView, bool) {
	return v.sv, true
}

func (v *viewEndConcurrentView) AtViewEnd(f func()) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.ended {
		return false
	}
	v.onEndFn = append(v.onEndFn, f)
	return true
}

func (v *viewEndConcurrentView) closeView() {
	v.mu.Lock()
	v.ended = true
	fns := v.onEndFn
	v.onEndFn = nil
	v.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

// TestGeneric_PerTestSnapshotsAndScopesDropOnTestClose verifies that:
//  1. Closing a test immediately releases its staged snapshot and per-test
//     scope bindings so 20 sequential tests leave 0 closed snapshots/scopes.
//  2. When two tests are open concurrently, closing test A releases ONLY A's
//     snapshot and scope while open test B keeps its snapshot and scope.
//  3. An already-ended view never pins a closed snapshot or scope.
func TestGeneric_PerTestSnapshotsAndScopesDropOnTestClose(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 27, 5, 0, 0, 0, time.UTC)

	t.Run("sequential_tests_leave_zero_closed_snapshots_and_scopes", func(t *testing.T) {
		const numTests = 20
		allMocks := make([]*models.Mock, numTests)
		for i := 0; i < numTests; i++ {
			ts := base.Add(time.Duration(i+1) * time.Second)
			allMocks[i] = makeGenericViewEndMock(
				fmt.Sprintf("gen-t-%02d", i),
				ts,
				[]byte(fmt.Sprintf("GET item-%02d tok01 tok02 tok03 tok04 tok05", i)),
				[]byte(fmt.Sprintf("ans-%02d", i)),
			)
		}

		root := newViewEndGenericRoot(allMocks)
		var st *genericDynamicEchoState
		for i := 0; i < numTests; i++ {
			tName := fmt.Sprintf("t-%02d", i)
			root.openTest(tName, &testMockCursor{id: i + 1}, []*models.Mock{allMocks[i]})
			echo, _, scopeKey, hasScope := getGenericDynamicEcho(root)
			if echo == nil || !hasScope {
				t.Fatalf("test %s: expected echo state and scope", tName)
			}
			st = echo
			gen, okGen := integrations.StagingGenerationOf(root, models.GENERIC)
			if !okGen || gen == 0 {
				t.Fatalf("test %s: expected non-zero generic staging gen", tName)
			}
			snap, err := echo.getOrBuildStagedSnapshot(root, scopeKey, gen)
			if err != nil || snap == nil {
				t.Fatalf("test %s: getOrBuildStagedSnapshot: snap=%v err=%v", tName, snap, err)
			}
			echo.recordBindings(echo.epoch, scopeKey, []genericDynamicBinding{{
				rec:  fmt.Sprintf("rec-%02d", i),
				live: fmt.Sprintf("live-%02d", i),
			}})
			ok, resp, err := FuzzyMatchForTest(ctx, zap.NewNop(), [][]byte{[]byte(fmt.Sprintf("GET item-%02d tok01 tok02 tok03 tok04 tok05", i))}, root)
			if err != nil || !ok || len(resp) == 0 {
				t.Fatalf("test %s: match failed ok=%v err=%v", tName, ok, err)
			}
		}
		// Close the final test by returning to the outside pool.
		root.closeToPool()

		st.mu.Lock()
		gotSnaps := len(st.stagedSnaps)
		gotScopes := len(st.scopes)
		st.mu.Unlock()
		if gotSnaps != 0 || gotScopes != 0 {
			t.Fatalf("after closing %d tests: stagedSnaps=%d scopes=%d; want 0, 0", numTests, gotSnaps, gotScopes)
		}
	})

	t.Run("closing_test_A_keeps_concurrent_open_test_B", func(t *testing.T) {
		mA := makeGenericViewEndMock("gen-conc-a", base.Add(time.Second), []byte("GET conc-a tok01 tok02 tok03 tok04"), []byte("ans-a"))
		mB := makeGenericViewEndMock("gen-conc-b", base.Add(2*time.Second), []byte("GET conc-b tok01 tok02 tok03 tok04"), []byte("ans-b"))

		root := newViewEndGenericRoot([]*models.Mock{mA, mB})
		curA, curB := &testMockCursor{id: 1}, &testMockCursor{id: 2}
		dbA := &viewEndConcurrentView{viewEndGenericRoot: root, sv: integrations.SequenceView{Test: "test-A", Cursor: curA}}
		dbB := &viewEndConcurrentView{viewEndGenericRoot: root, sv: integrations.SequenceView{Test: "test-B", Cursor: curB}}

		stA, _, skA, okA := getGenericDynamicEcho(dbA)
		stB, _, skB, okB := getGenericDynamicEcho(dbB)
		if stA == nil || stA != stB || !okA || !okB {
			t.Fatalf("expected shared echo state and valid scopes: stA=%v stB=%v okA=%v okB=%v", stA, stB, okA, okB)
		}
		gen, _ := integrations.StagingGenerationOf(root, models.GENERIC)
		if snapA, err := stA.getOrBuildStagedSnapshot(dbA, skA, gen); err != nil || snapA == nil {
			t.Fatalf("build snapA: %v", err)
		}
		if snapB, err := stB.getOrBuildStagedSnapshot(dbB, skB, gen); err != nil || snapB == nil {
			t.Fatalf("build snapB: %v", err)
		}
		stA.recordBindings(stA.epoch, skA, []genericDynamicBinding{{rec: "rA", live: "lA"}})
		stB.recordBindings(stB.epoch, skB, []genericDynamicBinding{{rec: "rB", live: "lB"}})

		// Close test A while test B stays open.
		dbA.closeView()

		stA.mu.Lock()
		_, hasSnapA := stA.stagedSnaps[genericStagedSnapKey{scope: skA, gen: gen}]
		_, hasSnapB := stA.stagedSnaps[genericStagedSnapKey{scope: skB, gen: gen}]
		_, hasScopeA := stA.scopes[skA]
		_, hasScopeB := stA.scopes[skB]
		stA.mu.Unlock()
		if hasSnapA || hasScopeA {
			t.Fatalf("closed test A retained state: hasSnapA=%v hasScopeA=%v; want false, false", hasSnapA, hasScopeA)
		}
		if !hasSnapB || !hasScopeB {
			t.Fatalf("open test B lost state when test A closed: hasSnapB=%v hasScopeB=%v; want true, true", hasSnapB, hasScopeB)
		}
		if got, ok := stB.lookup(skB, true, "rB"); !ok || got != "lB" {
			t.Fatalf("open test B binding lookup = (%q, %v); want (lB, true)", got, ok)
		}

		// Closing test B now leaves zero snapshots and zero scopes.
		dbB.closeView()
		stA.mu.Lock()
		finalSnaps := len(stA.stagedSnaps)
		finalScopes := len(stA.scopes)
		stA.mu.Unlock()
		if finalSnaps != 0 || finalScopes != 0 {
			t.Fatalf("after closing both A and B: snaps=%d scopes=%d; want 0, 0", finalSnaps, finalScopes)
		}
	})

	t.Run("already_ended_view_never_retains_snapshot", func(t *testing.T) {
		m := makeGenericViewEndMock("gen-ended", base.Add(time.Second), []byte("GET ended tok01 tok02 tok03 tok04"), []byte("ans-ended"))
		root := newViewEndGenericRoot([]*models.Mock{m})
		endedView := &viewEndConcurrentView{
			viewEndGenericRoot: root,
			sv:                 integrations.SequenceView{Test: "ended-test", Cursor: &testMockCursor{id: 99}},
			ended:              true,
		}
		st, _, sk, ok := getGenericDynamicEcho(endedView)
		if st == nil || !ok {
			t.Fatalf("expected echo state and scope: st=%v ok=%v", st, ok)
		}
		gen, _ := integrations.StagingGenerationOf(root, models.GENERIC)
		snap, err := st.getOrBuildStagedSnapshot(endedView, sk, gen)
		if err != nil || snap == nil {
			t.Fatalf("already-ended view must still serve its call cleanly: snap=%v err=%v", snap, err)
		}
		st.mu.Lock()
		gotSnaps := len(st.stagedSnaps)
		gotScopes := len(st.scopes)
		st.mu.Unlock()
		if gotSnaps != 0 || gotScopes != 0 {
			t.Fatalf("already-ended view retained snaps=%d scopes=%d; want 0, 0", gotSnaps, gotScopes)
		}
	})
}
