package integrations

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
)

type appStartWarmTestDB struct {
	MockMemDb
	recGen      uint64
	stageEpoch  uint64
	beforeFirst atomic.Bool
	keep        map[any]any
}

func (d *appStartWarmTestDB) RecordedSetGen() uint64 { return d.recGen }
func (d *appStartWarmTestDB) StagingEpoch() uint64   { return d.stageEpoch }
func (d *appStartWarmTestDB) BeforeFirstTest() bool  { return d.beforeFirst.Load() }
func (d *appStartWarmTestDB) Keep(slot any, init func() any) (any, bool) {
	if d.keep == nil {
		d.keep = make(map[any]any)
	}
	if v, ok := d.keep[slot]; ok {
		return v, true
	}
	v := init()
	d.keep[slot] = v
	return v, true
}

func TestAppStartShapeBucketWarm_HitsCacheAndEvictsAfterFirstTest(t *testing.T) {
	db := &appStartWarmTestDB{recGen: 701, stageEpoch: 701}
	db.beforeFirst.Store(true)

	baseTime := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	m1 := &models.Mock{Name: "m-1", Kind: models.MySQL, Spec: models.MockSpec{ReqTimestampMock: baseTime}}
	m2 := &models.Mock{Name: "m-2", Kind: models.MySQL, Spec: models.MockSpec{ReqTimestampMock: baseTime.Add(time.Second)}}

	installed := BuildAppStartShapeBucketBatch(
		context.Background(), db, models.MySQL, 0, "out|start", false,
		func(_ context.Context, visit func(shape string, isWrite bool, m *models.Mock, ext ShapeBucketExtracted) bool) error {
			ext1 := ShapeBucketExtracted{
				Slots:         []ShapeBucketSlot{{FieldName: "id", Value: "101", Class: ShapeBucketSlotPlain}},
				AnswerHasData: true,
			}
			ext2 := ShapeBucketExtracted{
				Slots:         []ShapeBucketSlot{{FieldName: "id", Value: "102", Class: ShapeBucketSlotPlain}},
				AnswerHasData: true,
			}
			if !visit("q:select * from t where id = ?#1", false, m1, ext1) {
				return nil
			}
			visit("q:select * from t where id = ?#1", false, m2, ext2)
			return nil
		},
	)
	if installed != 1 {
		t.Fatalf("BuildAppStartShapeBucketBatch installed=%d, want 1", installed)
	}

	var streamCalls atomic.Int32
	idx, hit, err := GetOrBuildShapeBucketIndex(context.Background(), db, ShapeBucketConfig{
		Kind:           models.MySQL,
		SubKind:        0,
		IsWrite:        false,
		UUIDSafeInView: false,
		Shape:          "q:select * from t where id = ?#1",
		ViewTag:        "out|start",
		Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
			streamCalls.Add(1)
			visit(m1)
			visit(m2)
			return nil
		},
		Extract: func(m *models.Mock) ShapeBucketExtracted {
			return ShapeBucketExtracted{
				Slots:         []ShapeBucketSlot{{FieldName: "id", Value: m.Name, Class: ShapeBucketSlotPlain}},
				AnswerHasData: true,
			}
		},
	})
	if err != nil {
		t.Fatalf("GetOrBuildShapeBucketIndex err=%v", err)
	}
	if !hit || idx == nil || !idx.Complete || idx.NumRecs != 2 {
		t.Fatalf("expected warm cache hit with NumRecs=2; got hit=%v idx=%+v", hit, idx)
	}
	if got := streamCalls.Load(); got != 0 {
		t.Fatalf("expected 0 stream calls on warm app-start cache hit, got %d", got)
	}

	// Transition BeforeFirstTest true -> false (Test 1 opens): querying a
	// post-first-test index must evict the stale beforeFirst=true entry so zero
	// extra app-start bytes remain in shapeBucketStore.
	db.beforeFirst.Store(false)
	idx2, hit2, err2 := GetOrBuildShapeBucketIndex(context.Background(), db, ShapeBucketConfig{
		Kind:           models.MySQL,
		SubKind:        1,
		IsWrite:        false,
		UUIDSafeInView: true,
		Shape:          "q:select * from t where id = ?#1",
		ViewTag:        "open",
		Stream: func(_ context.Context, visit func(m *models.Mock) bool) error {
			streamCalls.Add(1)
			visit(m1)
			visit(m2)
			return nil
		},
		Extract: func(m *models.Mock) ShapeBucketExtracted {
			val := "101"
			if m.Name == "m-2" {
				val = "102"
			}
			return ShapeBucketExtracted{
				Slots:         []ShapeBucketSlot{{FieldName: "id", Value: val, Class: ShapeBucketSlotPlain}},
				AnswerHasData: true,
			}
		},
	})
	if err2 != nil || hit2 || idx2 == nil || !idx2.Complete {
		t.Fatalf("post-first-test build failed: hit=%v err=%v idx=%+v", hit2, err2, idx2)
	}
	st := getShapeBucketStore(db)
	st.mu.Lock()
	beforeFirstLeft := 0
	for k := range st.entries {
		if k.beforeFirst {
			beforeFirstLeft++
		}
	}
	st.mu.Unlock()
	if beforeFirstLeft != 0 {
		t.Fatalf("expected 0 stale beforeFirst=true entries after Test 1 opens, got %d", beforeFirstLeft)
	}
}
