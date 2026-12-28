package integrations

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
)

// sharedTableServingMode selects M0 (RAM / ExactServing=false) or
// M1 (disk-backed / ExactServing=true).
type sharedTableServingMode struct {
	name         string
	exactServing bool
}

var sharedTableModes = []sharedTableServingMode{
	{name: "M0_RAM", exactServing: false},
	{name: "M1_ExactServing", exactServing: true},
}

// sharedTableTestDB wraps shapeBucketTestDB with an explicit ExactServing()
// toggle so every table row and invariant runs under both M0 and M1.
type sharedTableTestDB struct {
	*shapeBucketTestDB
	exactServing bool
}

func newSharedTableTestDB(mocks []*models.Mock, exactServing bool) *sharedTableTestDB {
	return &sharedTableTestDB{
		shapeBucketTestDB: newShapeBucketTestDB(mocks),
		exactServing:      exactServing,
	}
}

func (d *sharedTableTestDB) ExactServing() bool { return d.exactServing }

// sharedTableState represents the four point-199 replay states.
type sharedTableState struct {
	name             string
	openTest         string
	outsideView      bool
	beforeFirst      bool
	excludeOutside   bool
	hasCurPause      bool
	curPause         int
	presentPauseOnly bool
}

var sharedTableStates = []sharedTableState{
	{
		name:             "own_test",
		openTest:         "test-2",
		outsideView:      false,
		beforeFirst:      false,
		excludeOutside:   true,
		hasCurPause:      false,
		presentPauseOnly: false,
	},
	{
		name:             "outside_test_open",
		openTest:         "test-2",
		outsideView:      true,
		beforeFirst:      false,
		excludeOutside:   false,
		hasCurPause:      false,
		presentPauseOnly: false,
	},
	{
		name:             "between_tests_gap",
		openTest:         "",
		outsideView:      true,
		beforeFirst:      false,
		excludeOutside:   false,
		hasCurPause:      true,
		curPause:         1,
		presentPauseOnly: true,
	},
	{
		name:             "start_before_first",
		openTest:         "",
		outsideView:      true,
		beforeFirst:      true,
		excludeOutside:   false,
		hasCurPause:      true,
		curPause:         0,
		presentPauseOnly: true,
	},
}

// sharedTableProtocolSpec encodes the 3.13.23 measured baseline truth for each
// of the 13 protocol families (16 concrete protocol entries) from baseline
// replay measurements and UUID/date truth tables.
type sharedTableProtocolSpec struct {
	name                    string
	kind                    models.Kind
	shapePrefix             string
	uuidOnlyRead31323       string // "answered" (UNSAFE) or "refused" (SAFE)
	uuidPlusDateRead31323   string // "answered" (UNSAFE) or "refused" (SAFE)
	write31323              string // "refused" or "receipt_answered"
	openReadOtherRows31323  bool   // true if 3.13.23 answers some open-test reads with other ids (e.g. PG 5/200)
	caseInsensitiveSlots    bool
}

var all13ProtocolSpecs = []sharedTableProtocolSpec{
	{
		name:                   "HTTP_1_1",
		kind:                   models.HTTP,
		shapePrefix:            "http11",
		uuidOnlyRead31323:      "answered", // 3.13.23 answers UUID-only reads
		uuidPlusDateRead31323:  "refused",  // 3.13.23 refuses 200|200
		write31323:             "refused",  // 3.13.23 refuses 200|200
	},
	{
		name:                   "PostgreSQL",
		kind:                   models.PostgresV3,
		shapePrefix:            "pgv3",
		uuidOnlyRead31323:      "refused",
		uuidPlusDateRead31323:  "refused", // 3.13.23 refuses 200|196 (open answers 5/200)
		write31323:             "refused",
		openReadOtherRows31323: true, // 3.13.23 baseline: order-N & 12-hex open reads 5/200 answered
	},
	{
		name:                  "MySQL",
		kind:                  models.MySQL,
		shapePrefix:           "mysql",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused", // 3.13.23 refuses 199|194
		write31323:            "refused",
	},
	{
		name:                  "MongoDB",
		kind:                  models.Mongo,
		shapePrefix:           "mongo",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused", // 3.13.23 refuses 200|194
		write31323:            "refused",
	},
	{
		name:                  "HTTP_2",
		kind:                  models.HTTP2,
		shapePrefix:           "http2",
		uuidOnlyRead31323:     "answered", // 3.13.23 answers 200|200
		uuidPlusDateRead31323: "answered", // 3.13.23 answers 200|200
		write31323:            "refused",  // 3.13.23 refuses 200|200
	},
	{
		name:                  "gRPC",
		kind:                  models.GRPC_EXPORT,
		shapePrefix:           "grpc",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused", // 3.13.23 refuses 199|195
		write31323:            "refused",
	},
	{
		name:                  "Generic",
		kind:                  models.GENERIC,
		shapePrefix:           "generic",
		uuidOnlyRead31323:     "refused", // 3.13.23 refuses with test open
		uuidPlusDateRead31323: "refused", // 3.13.23 refuses 200|200
		write31323:            "refused",
	},
	{
		name:                  "SQLServer_TDS",
		kind:                  models.GENERIC,
		shapePrefix:           "tds",
		uuidOnlyRead31323:     "answered", // 3.13.23 answers 200|200
		uuidPlusDateRead31323: "answered", // 3.13.23 answers 199|200
		write31323:            "refused",
	},
	{
		name:                  "SQS",
		kind:                  models.HTTP,
		shapePrefix:           "sqs",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused",
		write31323:            "refused",
	},
	{
		name:                  "Pulsar",
		kind:                  models.Kind("Pulsar"),
		shapePrefix:           "pulsar",
		uuidOnlyRead31323:     "answered", // 3.13.23 answers 200|200
		uuidPlusDateRead31323: "answered", // 3.13.23 answers 200|200
		write31323:            "receipt_answered", // 3.13.23 answers 200|200 receipts on Produce
	},
	{
		name:                  "Redis",
		kind:                  models.REDIS,
		shapePrefix:           "redis",
		uuidOnlyRead31323:     "answered", // 3.13.23 answers 200|200
		uuidPlusDateRead31323: "answered", // 3.13.23 answers 200|200 (all kit-vals reads answered)
		write31323:            "refused",
	},
	{
		name:                  "Kafka",
		kind:                  models.KAFKA,
		shapePrefix:           "kafka",
		uuidOnlyRead31323:     "refused", // 3.13.23 refuses 1/199|5/195
		uuidPlusDateRead31323: "refused",
		write31323:            "refused",
	},
	{
		name:                  "Memcached",
		kind:                  models.Kind("Memcached"),
		shapePrefix:           "memcached",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused",
		write31323:            "refused",
	},
	{
		name:                  "Couchbase",
		kind:                  models.Kind("Couchbase"),
		shapePrefix:           "couchbase",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused",
		write31323:            "refused",
	},
	{
		name:                  "ZooKeeper",
		kind:                  models.Kind("ZooKeeper"),
		shapePrefix:           "zookeeper",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused",
		write31323:            "refused",
	},
	{
		name:                  "Aerospike",
		kind:                  models.Aerospike,
		shapePrefix:           "aerospike",
		uuidOnlyRead31323:     "refused",
		uuidPlusDateRead31323: "refused",
		write31323:            "refused",
	},
}

// point193ValueCase defines one value pair from the positive-list value families
// and baseline replay measurements. Truth is NEVER derived from the index's own
// hash: we query dynamicval.MatchFieldValueVerdict directly plus 3.13.23 cells.
type point193ValueCase struct {
	name      string
	fieldName string
	recVal    string
	liveVal   string
	slotClass ShapeBucketSlotClass
	withDate  bool
	recDate   string
	liveDate  string
	extraDate bool // fixed birth date beside today's date
	recBirth  string
	liveBirth string
}

var point193ValueCases = []point193ValueCase{
	{
		name:      "date_plus_order_1001_1002",
		fieldName: "order_no",
		recVal:    "order-1001",
		liveVal:   "order-1002",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_order_1500001_8900100",
		fieldName: "order_id",
		recVal:    "order-1500001",
		liveVal:   "order-8900100",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_12hex_container",
		fieldName: "container_id",
		recVal:    "3f2a9c1b7d4e",
		liveVal:   "9b1c7d2e4f60",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_private_ip",
		fieldName: "client_ip",
		recVal:    "10.42.0.17",
		liveVal:   "10.42.0.23",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_day_of_week_5_6",
		fieldName: "day_of_week",
		recVal:    "5",
		liveVal:   "6",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_weekday_name",
		fieldName: "weekday",
		recVal:    "FRIDAY",
		liveVal:   "SATURDAY",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_batch_202612270001",
		fieldName: "batch_no",
		recVal:    "202612270001",
		liveVal:   "202612280001",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_sess_uuid",
		fieldName: "session_key",
		recVal:    "sess:550e8400-e29b-41d4-a716-446655440001",
		liveVal:   "sess:6ba7b810-9dad-41d1-80b4-00c04fd430c8",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "date_plus_json_in_one_value_reordered",
		fieldName: "payload",
		recVal:    `{"a":1,"b":2,"meta":{"k":"v","n":7}}`,
		liveVal:   `{"meta":{"n":7,"k":"v"},"b":2,"a":1}`,
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "fixed_birth_date_recorded_plus_today",
		fieldName: "user_id",
		recVal:    "1500001",
		liveVal:   "1500001",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
		extraDate: true,
		recBirth:  "1990-05-15",
		liveBirth: "1990-05-15",
	},
	{
		name:      "fixed_birth_date_never_recorded_plus_today",
		fieldName: "user_id",
		recVal:    "1500001",
		liveVal:   "1500001",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
		extraDate: true,
		recBirth:  "1990-05-15",
		liveBirth: "1985-03-04",
	},
	{
		name:      "new_uuid_alone",
		fieldName: "id",
		recVal:    "550e8400-e29b-41d4-a716-446655440001",
		liveVal:   "6ba7b810-9dad-41d1-80b4-00c04fd430c8",
		slotClass: ShapeBucketSlotUUID,
		withDate:  false,
	},
	{
		name:      "new_uuid_plus_today_date",
		fieldName: "id",
		recVal:    "550e8400-e29b-41d4-a716-446655440001",
		liveVal:   "6ba7b810-9dad-41d1-80b4-00c04fd430c8",
		slotClass: ShapeBucketSlotUUID,
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "new_uuid_plus_old_2019_date",
		fieldName: "id",
		recVal:    "550e8400-e29b-41d4-a716-446655440001",
		liveVal:   "6ba7b810-9dad-41d1-80b4-00c04fd430c8",
		slotClass: ShapeBucketSlotUUID,
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2019-03-04",
	},
	{
		name:      "control_different_currency_usd_eur",
		fieldName: "currency",
		recVal:    "USD",
		liveVal:   "EUR",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
	{
		name:      "control_different_email_alice_bob",
		fieldName: "email",
		recVal:    "alice@example.com",
		liveVal:   "bob@example.com",
		withDate:  true,
		recDate:   "2026-12-27",
		liveDate:  "2026-12-28",
	},
}

func makeSharedTableSchedule(base time.Time) *models.WindowSchedule {
	return models.NewWindowSchedule([]models.TestWindow{
		{TestCase: "test-1", Start: base.Add(10 * time.Minute), End: base.Add(20 * time.Minute)},
		{TestCase: "test-2", Start: base.Add(30 * time.Minute), End: base.Add(40 * time.Minute)},
	})
}

func configureSharedTableDB(db *sharedTableTestDB, st sharedTableState, base time.Time) {
	db.openTest = st.openTest
	db.outsideView = st.outsideView
	db.beforeFirst = st.beforeFirst
	db.hasPause = st.hasCurPause
	db.curPause = st.curPause
	db.sched = makeSharedTableSchedule(base)
	if st.openTest != "" {
		db.SetCurrentTestWindow(base.Add(30*time.Minute), base.Add(40*time.Minute))
	}
}

// TestShapeBucket_All13Protocols_Point193_SharedJudgeAnd31323_BothModes is the
// shared oracle table test across all 13 protocol families (16 kinds), both
// serving modes (M0 RAM + M1 ExactServing), all 4 replay states (point 199),
// reads & writes, and all point-193 value families.
//
// Truth is strictly:
//  1. Shared judge (dynamicval.MatchFieldValueVerdict / MatchDatedTextVerdict):
//     if the shared judge does NOT return VerdictDifferent on any non-date slot
//     (and any fixed birth date is equal), NeverRecorded MUST be false.
//  2. 3.13.23 baseline table (measured value + UUID/date cells):
//     whenever 3.13.23 answers in a (protocol, value, read/write, state) cell,
//     NeverRecorded MUST be false.
func TestShapeBucket_All13Protocols_Point193_SharedJudgeAnd31323_BothModes(t *testing.T) {
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	nowTS := recTS.Add(24 * time.Hour)
	ist := time.FixedZone("IST", 5*3600+30*60)

	for _, mode := range sharedTableModes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			for _, proto := range all13ProtocolSpecs {
				proto := proto
				t.Run(proto.name, func(t *testing.T) {
					for _, isWrite := range []bool{false, true} {
						rwName := "read"
						if isWrite {
							rwName = "write"
						}
						for _, st := range sharedTableStates {
							// For each protocol x mode x read/write x state, run every
							// point-193 value case.
							for _, vc := range point193ValueCases {
								caseName := fmt.Sprintf("%s/%s/%s", rwName, st.name, vc.name)
								t.Run(caseName, func(t *testing.T) {
									// Place recordings in the matching window for the state.
									mockTS := recTS.Add(25 * time.Minute) // pause 1 (between test-1 and test-2)
									flags := ShapeBucketRecOutside | ShapeBucketRecHasData
									if st.name == "own_test" {
										mockTS = recTS.Add(35 * time.Minute) // inside test-2
										flags = ShapeBucketRecHasData
									} else if st.name == "start_before_first" {
										mockTS = recTS.Add(2 * time.Minute) // pause 0 (before test-1)
									}
									if isWrite && proto.write31323 == "receipt_answered" {
										flags &^= ShapeBucketRecHasData
									}

									meta := map[string]string{
										"v": vc.recVal,
									}
									if vc.withDate {
										meta["day"] = vc.recDate
									}
									if vc.extraDate {
										meta["birth"] = vc.recBirth
									}
									mocks := []*models.Mock{
										makeTestRecMock("r0", mockTS, meta),
										makeTestRecMock("r1", mockTS.Add(time.Second), meta),
									}

									db := newSharedTableTestDB(mocks, mode.exactServing)
									configureSharedTableDB(db, st, recTS)

									uuidUnsafe := false
									if !isWrite {
										// HTTP/1.1 and HTTP/2 reads keep UUID UNSAFE in both states
										// (request-ID calls must stay answered); between-tests and
										// open-test follow the 3.13.23 baseline table.
										if proto.name == "HTTP_1_1" || proto.name == "HTTP_2" {
											uuidUnsafe = true
										} else if vc.withDate {
											uuidUnsafe = proto.uuidPlusDateRead31323 == "answered"
										} else {
											uuidUnsafe = proto.uuidOnlyRead31323 == "answered"
										}
									}
									answerHasData := (flags & ShapeBucketRecHasData) != 0

									cfg := ShapeBucketConfig{
										Kind:             proto.kind,
										IsWrite:          isWrite,
										UUIDUnsafeInView: uuidUnsafe,
										Shape:            fmt.Sprintf("%s:%s:%s:%s", proto.shapePrefix, rwName, st.name, vc.name),
										Stream: func(_ context.Context, visit func(*models.Mock) bool) error {
											for _, m := range mocks {
												if !visit(m) {
													break
												}
											}
											return nil
										},
										Extract: func(m *models.Mock) ShapeBucketExtracted {
											slots := []ShapeBucketSlot{
												{
													FieldName:       vc.fieldName,
													Value:           m.Spec.Metadata["v"],
													Class:           vc.slotClass,
													CaseInsensitive: proto.caseInsensitiveSlots,
												},
											}
											if vc.withDate {
												slots = append(slots, ShapeBucketSlot{
													FieldName: "day",
													Value:     m.Spec.Metadata["day"],
													Class:     ShapeBucketSlotDate,
												})
											}
											if vc.extraDate {
												slots = append(slots, ShapeBucketSlot{
													FieldName: "birth_date",
													Value:     m.Spec.Metadata["birth"],
													Class:     ShapeBucketSlotDate,
												})
											}
											return ShapeBucketExtracted{
												Slots:         slots,
												AnswerHasData: answerHasData,
												LoginHash:     1,
												Flags:         flags,
											}
										},
									}

									idx, _, err := GetOrBuildShapeBucketIndex(context.Background(), db, cfg)
									if err != nil || !idx.Complete {
										t.Fatalf("build failed: idx=%v err=%v", idx, err)
									}

									liveSlots := []ShapeBucketSlot{
										{
											FieldName:       vc.fieldName,
											Value:           vc.liveVal,
											Class:           vc.slotClass,
											CaseInsensitive: proto.caseInsensitiveSlots,
										},
									}
									if vc.withDate {
										liveSlots = append(liveSlots, ShapeBucketSlot{
											FieldName: "day",
											Value:     vc.liveDate,
											Class:     ShapeBucketSlotDate,
										})
									}
									if vc.extraDate {
										liveSlots = append(liveSlots, ShapeBucketSlot{
											FieldName: "birth_date",
											Value:     vc.liveBirth,
											Class:     ShapeBucketSlotDate,
										})
									}

									for _, zone := range []*time.Location{ist, nil} {
										opts := ShapeBucketQueryOpts{
											Now:              nowTS,
											AppZone:          zone,
											LoginHash:        1,
											CurPause:         st.curPause,
											HasCurPause:      st.hasCurPause,
											PresentPauseOnly: st.presentPauseOnly,
											ExcludeOutside:   st.excludeOutside,
										}
										res := idx.Query(liveSlots, opts)

										// Truth 1: Shared dynamicval judge on primary slot.
										vPrimary, _, rPrimary := dynamicval.MatchFieldValueVerdict(
											vc.fieldName, vc.recVal, vc.liveVal,
											dynamicval.Options{
												RecordedAt: mockTS,
												Now:        nowTS,
												FieldName:  vc.fieldName,
											},
										)
										// Check if any fixed birth date is genuinely different.
										birthDiff := false
										if vc.extraDate && vc.recBirth != vc.liveBirth {
											vb, _, _ := dynamicval.MatchFieldValueVerdict(
												"birth_date", vc.recBirth, vc.liveBirth,
												dynamicval.Options{
													RecordedAt: mockTS,
													Now:        nowTS,
													FieldName:  "birth_date",
												},
											)
											birthDiff = vb == dynamicval.VerdictDifferent
										}

										// Hard safety invariant (D1 / point 193):
										// If the shared judge does NOT call the primary value
										// Different (and birth date is not Different), the index
										// MUST NEVER return NeverRecorded=true, unless it is an
										// explicit UUID-safe view where 3.13.23 refuses.
										isPureUUIDCase := vc.slotClass == ShapeBucketSlotUUID
										mustNotRefuseByJudge := vPrimary != dynamicval.VerdictDifferent && !birthDiff && !isPureUUIDCase

										// Truth 2: 3.13.23 baseline cell.
										mustNotRefuseBy31323 := false
										if isPureUUIDCase && !isWrite && uuidUnsafe {
											mustNotRefuseBy31323 = true
										}
										if isPureUUIDCase && isWrite && proto.write31323 == "receipt_answered" {
											mustNotRefuseBy31323 = true
										}
										if vc.extraDate && vc.recBirth == vc.liveBirth {
											// Fixed birth date as recorded + today's date new:
											// identical birth date, only today's date moved -> NEVER refuse!
											mustNotRefuseByJudge = true
										}

										if (mustNotRefuseByJudge || mustNotRefuseBy31323) && res.NeverRecorded {
											t.Fatalf("zone=%v: FALSE NeverRecorded! judge(%q: %q->%q)=%v (%q) birthDiff=%v 31323_unsafe=%v res=%+v",
												zone, vc.fieldName, vc.recVal, vc.liveVal,
												vPrimary, rPrimary, birthDiff, mustNotRefuseBy31323, res)
										}
									}
								})
							}
						}
					}
				})
			}
		})
	}
}

// TestShapeBucket_All13Protocols_RecordedUUIDBeatsBetterDate_BothOrders_BothModes
// enforces UUID-first priority across all 13 protocol families, both reads and
// writes, both recording orders, and both serving modes (M0 and M1): a recorded
// UUID with an older date MUST beat another UUID with a better date.
func TestShapeBucket_All13Protocols_RecordedUUIDBeatsBetterDate_BothOrders_BothModes(t *testing.T) {
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	nowTS := recTS.Add(24 * time.Hour)
	ownUUID := "550e8400-e29b-41d4-a716-446655440040"
	otherUUID := "6ba7b810-9dad-41d1-80b4-00c04fd43001"

	for _, mode := range sharedTableModes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			for _, proto := range all13ProtocolSpecs {
				proto := proto
				for _, isWrite := range []bool{false, true} {
					for _, ownFirst := range []bool{true, false} {
						name := fmt.Sprintf("%s/write=%v/ownFirst=%v", proto.name, isWrite, ownFirst)
						t.Run(name, func(t *testing.T) {
							mOwn := makeTestRecMock("rec-own", recTS, map[string]string{
								"id":  ownUUID,
								"day": "2026-12-20", // older date
							})
							mOther := makeTestRecMock("rec-other", recTS.Add(time.Second), map[string]string{
								"id":  otherUUID,
								"day": "2026-12-27", // better date (exact 1d clock distance)
							})
							mocks := []*models.Mock{mOwn, mOther}
							if !ownFirst {
								mocks = []*models.Mock{mOther, mOwn}
							}
							db := newSharedTableTestDB(mocks, mode.exactServing)
							db.outsideView = true

							uuidUnsafe := !isWrite && proto.uuidPlusDateRead31323 == "answered"
							cfg := ShapeBucketConfig{
								Kind:             proto.kind,
								IsWrite:          isWrite,
								UUIDUnsafeInView: uuidUnsafe,
								Shape:            fmt.Sprintf("%s:uuid-first:%v:%v", proto.shapePrefix, isWrite, ownFirst),
								Stream: func(_ context.Context, visit func(*models.Mock) bool) error {
									for _, m := range mocks {
										if !visit(m) {
											break
										}
									}
									return nil
								},
								Extract: func(m *models.Mock) ShapeBucketExtracted {
									return ShapeBucketExtracted{
										Slots: []ShapeBucketSlot{
											{FieldName: "id", Value: m.Spec.Metadata["id"], Class: ShapeBucketSlotUUID},
											{FieldName: "day", Value: m.Spec.Metadata["day"], Class: ShapeBucketSlotDate},
										},
										AnswerHasData: true,
										LoginHash:     1,
										Flags:         ShapeBucketRecOutside | ShapeBucketRecHasData,
									}
								},
							}
							idx, _, err := GetOrBuildShapeBucketIndex(context.Background(), db, cfg)
							if err != nil || !idx.Complete {
								t.Fatalf("build failed: %v", err)
							}
							res := idx.Query([]ShapeBucketSlot{
								{FieldName: "id", Value: ownUUID, Class: ShapeBucketSlotUUID},
								{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
							}, ShapeBucketQueryOpts{
								Now:       nowTS,
								AppZone:   time.UTC,
								LoginHash: 1,
							})
							if res.NeverRecorded {
								t.Fatalf("recorded UUID must NOT be NeverRecorded: %+v", res)
							}
							if len(res.Candidates) == 0 {
								t.Fatalf("expected candidates containing rec-own, got %+v", res)
							}
							if got := idx.RecName(res.Candidates[0]); got != "rec-own" {
								t.Fatalf("first candidate = %q, want rec-own (UUID equality MUST beat other UUID's better date on both reads and writes, D6)", got)
							}
						})
					}
				}
			}
		})
	}
}

// TestShapeBucket_All13_SharedJudge_FuzzOracle_BothModes verifies the positive-
// list invariant across 1,000 seeded combinations spanning all 13 protocol
// families, both M0 and M1 modes, reads & writes, known IST & unknown AppZone:
// whenever ShapeBucketIndex returns NeverRecorded on a non-empty cohort,
// dynamicval.MatchFieldValueVerdict MUST return VerdictDifferent.
func TestShapeBucket_All13_SharedJudge_FuzzOracle_BothModes(t *testing.T) {
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	nowTS := recTS.Add(24 * time.Hour)
	ist := time.FixedZone("IST", 5*3600+30*60)

	fieldNames := []string{
		"", "id", "user_id", "region", "email", "order_no", "order_id",
		"container_id", "host", "client_ip", "ip", "day_of_week", "weekday",
		"hour", "month", "pid", "client_port", "expires_in", "otp", "batch_no",
		"session_key", "key", "payload", "thread", "score", "password", "file",
		"currency", "amount", "status",
	}
	pairPools := [][2]string{
		{"1001", "1002"},
		{"us", "eu"},
		{"alice@example.com", "bob@example.com"},
		{"user1@example.com", "user2@example.com"},
		{"order-1001", "order-1002"},
		{"order-1500001", "order-8900100"},
		{"3f2a9c1b7d4e", "9b1c7d2e4f60"},
		{"10.42.0.17", "10.42.0.23"},
		{"192.168.1.10", "192.168.1.25"},
		{"5", "6"},
		{"FRIDAY", "SATURDAY"},
		{"202612270001", "202612280001"},
		{"sess:550e8400-e29b-41d4-a716-446655440001", "sess:6ba7b810-9dad-41d1-80b4-00c04fd430c8"},
		{"http-nio-8080-exec-1", "http-nio-8080-exec-2"},
		{"1,2,3", "3,2,1"},
		{`{"a":1,"b":2}`, `{"b":2,"a":1}`},
		{`{"id":1,"meta":{"x":1,"y":2}}`, `{"meta":{"y":2,"x":1},"id":1}`},
		{"184467440737095516", "184467440737095517"},
		{"4123", "4125"},
		{"51001", "51002"},
		{"3598", "3597"},
		{"/downloads/INV-2026122701.pdf", "/downloads/INV-2026122801.pdf"},
		{"20261227103045", "20261228103045"},
		{"1798436000.123", "1798522400.456"},
		{"42", "43"},
		{"USD", "EUR"},
		{"1234", "cafe"},
		{"alice", "bob@example.com"},
		{"1001", "order-1002"},
		{"$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy", "$2a$10$7EqJtq98hPqEX7fNZaFWoOHi6X1Z8S5l2x8G9f9Q1v5Y3u9B2K1mC"},
	}

	for _, mode := range sharedTableModes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(2026122802))
			violations := 0
			const trials = 1000
			for trial := 0; trial < trials; trial++ {
				proto := all13ProtocolSpecs[rng.Intn(len(all13ProtocolSpecs))]
				fn := fieldNames[rng.Intn(len(fieldNames))]
				pair := pairPools[rng.Intn(len(pairPools))]
				isWrite := rng.Intn(2) == 1
				withDate := rng.Intn(2) == 1
				var zone *time.Location
				if rng.Intn(2) == 1 {
					zone = ist
				}

				verdict, _, reason := dynamicval.MatchFieldValueVerdict(fn, pair[0], pair[1], dynamicval.Options{
					RecordedAt: recTS,
					Now:        nowTS,
					FieldName:  fn,
				})
				if verdict == dynamicval.VerdictDifferent {
					continue
				}

				meta := map[string]string{"v": pair[0], "day": "2026-12-27"}
				mocks := []*models.Mock{
					makeTestRecMock("f0", recTS, meta),
					makeTestRecMock("f1", recTS.Add(time.Second), meta),
				}
				db := newSharedTableTestDB(mocks, mode.exactServing)
				db.outsideView = true
				cfg := ShapeBucketConfig{
					Kind:    proto.kind,
					IsWrite: isWrite,
					Shape:   fmt.Sprintf("fuzz-%s-%s-%d", mode.name, proto.shapePrefix, trial),
					Stream: func(_ context.Context, visit func(*models.Mock) bool) error {
						for _, m := range mocks {
							if !visit(m) {
								break
							}
						}
						return nil
					},
					Extract: func(m *models.Mock) ShapeBucketExtracted {
						slots := []ShapeBucketSlot{{FieldName: fn, Value: m.Spec.Metadata["v"]}}
						if withDate {
							slots = append(slots, ShapeBucketSlot{FieldName: "day", Value: m.Spec.Metadata["day"], Class: ShapeBucketSlotDate})
						}
						return ShapeBucketExtracted{
							Slots:         slots,
							AnswerHasData: true,
							LoginHash:     1,
							Flags:         ShapeBucketRecOutside | ShapeBucketRecHasData,
						}
					},
				}
				idx, _, err := GetOrBuildShapeBucketIndex(context.Background(), db, cfg)
				if err != nil || !idx.Complete {
					t.Fatalf("trial %d build failed: %v", trial, err)
				}
				liveSlots := []ShapeBucketSlot{{FieldName: fn, Value: pair[1]}}
				if withDate {
					liveSlots = append(liveSlots, ShapeBucketSlot{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate})
				}
				res := idx.Query(liveSlots, ShapeBucketQueryOpts{
					Now:       nowTS,
					AppZone:   zone,
					LoginHash: 1,
				})
				if res.NeverRecorded {
					violations++
					if violations <= 15 {
						t.Errorf("trial %d [%s %s write=%v date=%v zone=%v]: field=%q (%q -> %q) judge=%v (%q) yet NeverRecorded=true",
							trial, mode.name, proto.name, isWrite, withDate, zone, fn, pair[0], pair[1], verdict, reason)
					}
				}
			}
			if violations > 0 {
				t.Fatalf("[%s] shared-judge fuzz safety violations: %d / %d", mode.name, violations, trials)
			}
		})
	}
}

// TestShapeBucket_Point195_SingleRecordingOtherPause_All13_BothModes enforces
// distinct not-found semantics: a single recording in pause 0 asked in pause 1
// MUST NOT collapse into NeverRecorded across any of the 13 protocols or either
// serving mode.
func TestShapeBucket_Point195_SingleRecordingOtherPause_All13_BothModes(t *testing.T) {
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	nowTS := recTS.Add(24 * time.Hour)

	for _, mode := range sharedTableModes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			for _, proto := range all13ProtocolSpecs {
				proto := proto
				t.Run(proto.name, func(t *testing.T) {
					sched := makeSharedTableSchedule(recTS)
					// Recorded once in pause 0 (before test-1).
					mocks := []*models.Mock{
						makeTestRecMock("only-pause0", recTS.Add(2*time.Minute), map[string]string{
							"id":  "550e8400-e29b-41d4-a716-446655440001",
							"day": "2026-12-27",
						}),
					}
					db := newSharedTableTestDB(mocks, mode.exactServing)
					db.outsideView = true
					db.hasPause = true
					db.curPause = 1 // now in pause 1 (after test-1, before test-2)
					db.sched = sched

					cfg := ShapeBucketConfig{
						Kind:    proto.kind,
						IsWrite: false,
						Shape:   fmt.Sprintf("%s:other-pause", proto.shapePrefix),
						Stream: func(_ context.Context, visit func(*models.Mock) bool) error {
							for _, m := range mocks {
								if !visit(m) {
									break
								}
							}
							return nil
						},
						Extract: func(m *models.Mock) ShapeBucketExtracted {
							return ShapeBucketExtracted{
								Slots: []ShapeBucketSlot{
									{FieldName: "id", Value: m.Spec.Metadata["id"], Class: ShapeBucketSlotUUID},
									{FieldName: "day", Value: m.Spec.Metadata["day"], Class: ShapeBucketSlotDate},
								},
								AnswerHasData: true,
								LoginHash:     1,
								Flags:         ShapeBucketRecOutside | ShapeBucketRecHasData,
							}
						},
					}
					idx, _, err := GetOrBuildShapeBucketIndex(context.Background(), db, cfg)
					if err != nil || !idx.Complete {
						t.Fatalf("build failed: %v", err)
					}
					res := idx.Query([]ShapeBucketSlot{
						{FieldName: "id", Value: "550e8400-e29b-41d4-a716-446655440001", Class: ShapeBucketSlotUUID},
						{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
					}, ShapeBucketQueryOpts{
						Now:              nowTS,
						AppZone:          time.UTC,
						LoginHash:        1,
						CurPause:         1,
						HasCurPause:      true,
						PresentPauseOnly: true,
					})
					if res.NeverRecorded {
						t.Fatalf("point 195 / D3 violation: recording exists in pause 0, asked in pause 1, must NOT return NeverRecorded: %+v", res)
					}
				})
			}
		})
	}
}

// TestShapeBucket_Point196_SlowPath200ReturningWrites_NoSharedRecording_BothModes
// enforces that 200 concurrent equal INSERT ... RETURNING calls taking the
// shared fallback MUST receive 200 distinct recordings (fallback may share
// "nothing there", NEVER a recording).
func TestShapeBucket_Point196_SlowPath200ReturningWrites_NoSharedRecording_BothModes(t *testing.T) {
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	nowTS := recTS.Add(24 * time.Hour)

	for _, mode := range sharedTableModes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			const callers = 200
			db := newSharedTableTestDB(nil, mode.exactServing)
			liveSlots := []ShapeBucketSlot{
				{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate},
			}

			var nextID atomic.Int64
			results := make([]int64, callers)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(callers)
			for i := 0; i < callers; i++ {
				i := i
				go func() {
					defer wg.Done()
					<-start
					got, _, err := RunShapeBucketSharedFallback[int64](
						context.Background(), db, models.PostgresV3, "insert-returning-slow",
						liveSlots, nowTS, time.UTC, nil,
						func(_ context.Context) (int64, error) {
							time.Sleep(2 * time.Millisecond)
							return nextID.Add(1), nil
						},
					)
					if err != nil {
						t.Errorf("caller %d err: %v", i, err)
						return
					}
					results[i] = got
				}()
			}
			close(start)
			wg.Wait()

			seen := make(map[int64]int, callers)
			for _, id := range results {
				if id <= 0 {
					t.Fatalf("got zero/negative returned id %d", id)
				}
				seen[id]++
			}
			if len(seen) != callers {
				t.Fatalf("point 196 / D8 violation: 200 equal INSERT...RETURNING calls on slow path got only %d distinct IDs (shared a recording across callers!)", len(seen))
			}
		})
	}
}

// TestShapeBucket_Point197_RepeatableReadConcurrentClaim_BothModes enforces
// that being looked at is NOT being spent: two concurrent callers of the same
// repeatable read MUST both receive the best recording.
func TestShapeBucket_Point197_RepeatableReadConcurrentClaim_BothModes(t *testing.T) {
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	nowTS := recTS.Add(24 * time.Hour)

	for _, mode := range sharedTableModes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			// Build a giant dated cohort (>32 recordings) so ClaimNextOrdered is used.
			const total = 48
			mocks := make([]*models.Mock, 0, total)
			for i := 0; i < total; i++ {
				day := "2026-12-20"
				if i == 0 {
					day = "2026-12-27" // strictly best date (1d clock distance)
				}
				mocks = append(mocks, makeTestRecMock(fmt.Sprintf("rr-%02d", i), recTS.Add(time.Duration(i)*time.Second), map[string]string{
					"day": day,
				}))
			}
			db := newSharedTableTestDB(mocks, mode.exactServing)
			db.outsideView = true
			cfg := ShapeBucketConfig{
				Kind:    models.HTTP,
				IsWrite: false,
				Shape:   fmt.Sprintf("point197-repeatable-%s", mode.name),
				Stream: func(_ context.Context, visit func(*models.Mock) bool) error {
					for _, m := range mocks {
						if !visit(m) {
							break
						}
					}
					return nil
				},
				Extract: func(m *models.Mock) ShapeBucketExtracted {
					return ShapeBucketExtracted{
						Slots:         []ShapeBucketSlot{{FieldName: "day", Value: m.Spec.Metadata["day"], Class: ShapeBucketSlotDate}},
						AnswerHasData: true,
						LoginHash:     1,
						Flags:         ShapeBucketRecOutside | ShapeBucketRecHasData,
					}
				},
			}
			idx, _, err := GetOrBuildShapeBucketIndex(context.Background(), db, cfg)
			if err != nil || !idx.Complete {
				t.Fatalf("build failed: %v", err)
			}
			liveSlots := []ShapeBucketSlot{{FieldName: "day", Value: "2026-12-28", Class: ShapeBucketSlotDate}}
			opts := ShapeBucketQueryOpts{Now: nowTS, AppZone: time.UTC, LoginHash: 1}
			res := idx.Query(liveSlots, opts)
			if !res.GiantBucket {
				t.Fatalf("expected GiantBucket for %d recs, got %+v", total, res)
			}

			firstEntered := make(chan struct{})
			releaseFirst := make(chan struct{})
			var firstGot, secondGot string
			var wg sync.WaitGroup
			wg.Add(2)

			go func() {
				defer wg.Done()
				won, recIdx, err := idx.ClaimNextOrdered(context.Background(), res.BucketSig, liveSlots, opts, nil,
					func(cand uint32, _ string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
						if idx.RecName(cand) == "rr-00" {
							close(firstEntered)
							<-releaseFirst
						}
						return ShapeBucketClaimWonKeepUnspent, nil
					})
				if err != nil || !won {
					t.Errorf("caller 1 failed: won=%v err=%v", won, err)
					return
				}
				firstGot = idx.RecName(recIdx)
			}()

			go func() {
				defer wg.Done()
				<-firstEntered
				// Release caller 1 shortly after caller 2 begins ClaimNextOrdered
				// so caller 2 observes rr-00 while caller 1 is inspecting it.
				time.AfterFunc(15*time.Millisecond, func() { close(releaseFirst) })
				won, recIdx, err := idx.ClaimNextOrdered(context.Background(), res.BucketSig, liveSlots, opts, nil,
					func(_ uint32, _ string, _ ShapeBucketRecMeta) (ShapeBucketClaimStatus, error) {
						return ShapeBucketClaimWonKeepUnspent, nil
					})
				if err != nil || !won {
					t.Errorf("caller 2 failed: won=%v err=%v", won, err)
					return
				}
				secondGot = idx.RecName(recIdx)
			}()

			wg.Wait()
			if firstGot != "rr-00" || secondGot != "rr-00" {
				t.Fatalf("point 197 / D7 violation: caller1=%q caller2=%q, want both rr-00 (best recording)", firstGot, secondGot)
			}
		})
	}
}

// TestShapeBucket_Point198_FallbackDoesNotDeadlockNestedStreamSlot_BothModes
// enforces deadlock freedom when 4 stream slots are shared by 5 concurrent
// distinct fallback callers whose inner parser walk also acquires a stream slot.
func TestShapeBucket_Point198_FallbackDoesNotDeadlockNestedStreamSlot_BothModes(t *testing.T) {
	recTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	nowTS := recTS.Add(24 * time.Hour)

	for _, mode := range sharedTableModes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			db := newSharedTableTestDB(nil, mode.exactServing)
			const callers = 5 // exceeds the 4-slot stream limit
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			errCh := make(chan error, callers)
			start := make(chan struct{})
			var inside atomic.Int32
			allSlotsHeld := make(chan struct{})
			for i := 0; i < callers; i++ {
				i := i
				go func() {
					<-start
					_, _, err := RunShapeBucketSharedFallback[int](
						ctx, db, models.HTTP, fmt.Sprintf("nested-slot-shape-%d", i),
						[]ShapeBucketSlot{{FieldName: "id", Value: fmt.Sprintf("v-%d", i)}},
						nowTS, time.UTC, nil,
						func(innerCtx context.Context) (int, error) {
							if inside.Add(1) == shapeBucketFallbackSlots {
								close(allSlotsHeld)
							}
							select {
							case <-allSlotsHeld:
							case <-innerCtx.Done():
								return 0, innerCtx.Err()
							}
							rel, ok := AcquireShapeScanStreamSlot(innerCtx, db, models.HTTP, shapeBucketFallbackSlots)
							if !ok {
								return 0, innerCtx.Err()
							}
							defer rel()
							return i, nil
						},
					)
					errCh <- err
				}()
			}
			close(start)

			for i := 0; i < callers; i++ {
				if err := <-errCh; err != nil {
					t.Fatalf("point 198 / B10 violation (deadlock/timeout with 5 callers and nested AcquireShapeScanStreamSlot): %v", err)
				}
			}
		})
	}
}
