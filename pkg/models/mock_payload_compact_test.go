package models

import (
	"context"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"go.keploy.io/server/v3/pkg/models/mysql"
)

type compactDocSource struct {
	fileSource
	docs map[string][]byte
}

func (s *compactDocSource) LoadDocument(_ context.Context, at PayloadAt) ([]byte, error) {
	return s.docs[at.Name], nil
}

func (s *compactDocSource) DocumentFormat() string { return "yaml" }

// TestPayloadOnDisk_SizeAnd30kHeap verifies that payloadOnDisk stays compact
// (<= 112 bytes on 64-bit, with nil extra for common Postgres/MySQL mocks),
// that 30,000 slim mocks retain compact heap footprint and pass concurrent
// reads under -race, and that stateDigest allocates zero heap bytes on the
// common path while still detecting every field mutation.
func TestPayloadOnDisk_SizeAnd30kHeap(t *testing.T) {
	gotSize := unsafe.Sizeof(payloadOnDisk{})
	extraSize := unsafe.Sizeof(payloadOnDiskExtra{})
	t.Logf("sizeof(payloadOnDisk)=%d bytes, sizeof(payloadOnDiskExtra)=%d bytes", gotSize, extraSize)
	if gotSize > 112 {
		t.Fatalf("unsafe.Sizeof(payloadOnDisk) = %d, want <= 112", gotSize)
	}

	const count = 30000
	src := &fileSource{}
	baseTime := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)

	// Measure live heap delta for 30,000 slim Postgres/MySQL payloadOnDisk entries.
	mocks := make([]*Mock, count)
	for i := 0; i < count; i++ {
		kind := PostgresV3
		if i%3 == 0 {
			kind = MySQL
		}
		mocks[i] = &Mock{
			Version: "api.keploy.io/v1beta1",
			Name:    fmt.Sprintf("mock-%d", i),
			Kind:    kind,
			Spec: MockSpec{
				Metadata: map[string]string{
					"type":     "mocks",
					"destAddr": "db.internal:5432",
				},
				ReqTimestampMock: baseTime.Add(time.Duration(i) * time.Millisecond),
				ResTimestampMock: baseTime.Add(time.Duration(i)*time.Millisecond + 500*time.Microsecond),
			},
		}
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for i, m := range mocks {
		m.LeavePayloadOnDisk(src, PayloadAt{Offset: int64(i * 512), Length: 512, Name: m.Name})
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var nonNilExtra int
	var totalEstimatedBytes int64
	for _, m := range mocks {
		if m.onDisk == nil {
			t.Fatalf("mock %s missing payloadOnDisk", m.Name)
		}
		if m.onDisk.extra != nil {
			nonNilExtra++
		}
		totalEstimatedBytes += m.IndexEntryBytes()
	}
	if nonNilExtra != 0 {
		t.Fatalf("expected 0 non-nil payloadOnDisk.extra across %d Postgres/MySQL mocks, got %d", count, nonNilExtra)
	}

	var delta int64
	if after.HeapAlloc >= before.HeapAlloc {
		delta = int64(after.HeapAlloc - before.HeapAlloc)
	}
	t.Logf("30k slim mocks: payloadOnDisk heap delta=%d bytes (%.2f MB, %.1f B/mock), IndexEntryBytes avg=%.1f B/mock",
		delta, float64(delta)/(1024*1024), float64(delta)/float64(count), float64(totalEstimatedBytes)/float64(count))

	// 30,000 * 112B size class is ~3.36 MB plus tiny string headers; allow generous
	// headroom for -race shadow overhead while proving the ~12.5 MB 416B layout is gone.
	const maxDeltaBytes = 8 * 1024 * 1024
	if delta > maxDeltaBytes {
		t.Fatalf("30k LeavePayloadOnDisk heap delta = %d bytes (%.2f MB), want <= %d bytes", delta, float64(delta)/(1024*1024), maxDeltaBytes)
	}

	// Verify concurrent reads across all payloadOnDisk getters under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(start int) {
			defer wg.Done()
			for i := start; i < count; i += 4 {
				m := mocks[i]
				_ = MockSummaryFromSpec(m)
				_ = MockTargetFromSpec(m)
				_ = m.RequestFingerprint()
				_ = m.Replaces()
				_ = m.IsAuthored()
				_ = m.FaultOf()
				_ = ConsumerLoopOf(m)
				_, _ = WriteKindOf(m)
				_ = DepsOf(m)
				_, _, _, _, _, _ = m.OverlapKeysWithClass()
				_, _ = StatefulSequenceKey(m)
				_ = m.IsMySQLStatementLifecycle()
				_ = IsMessageDelivery(m)
			}
		}(g)
	}
	wg.Wait()
	runtime.KeepAlive(mocks)

	// stateDigest must allocate 0 heap bytes for mocks with <= 8 metadata keys
	// (with or without AsyncMeta).
	digestMock := &Mock{
		Version:      "api.keploy.io/v1beta1",
		Name:         "digest-0",
		Kind:         PostgresV3,
		ConnectionID: "conn-1",
		Spec: MockSpec{
			Metadata: map[string]string{
				"type":     "mocks",
				"destAddr": "db.internal:5432",
				"connID":   "c1",
				"lifetime": "per-test",
			},
			Created:          1730000000,
			ReqTimestampMock: baseTime,
			ResTimestampMock: baseTime.Add(time.Millisecond),
			Async: &AsyncMeta{
				Lane:        "lane-a",
				Seq:         3,
				AnchorAfter: "test-2",
				AnchorPos:   2,
				Poll:        true,
			},
		},
	}
	allocs := testing.AllocsPerRun(100, func() {
		if got := stateDigest(digestMock); got == 0 {
			t.Fatal("unexpected zero stateDigest")
		}
	})
	t.Logf("stateDigest allocs/op = %.2f", allocs)
	if allocs != 0 {
		t.Fatalf("stateDigest allocs/op = %.2f, want 0", allocs)
	}

	// Verify stateDigest changes on every field mutation (including >8 metadata keys).
	baseDigest := stateDigest(digestMock)
	mutations := []struct {
		name   string
		mutate func(*Mock)
	}{
		{"version", func(m *Mock) { m.Version = "v2" }},
		{"name", func(m *Mock) { m.Name = "digest-1" }},
		{"kind", func(m *Mock) { m.Kind = MySQL }},
		{"connID", func(m *Mock) { m.ConnectionID = "conn-2" }},
		{"metadata-val", func(m *Mock) { m.Spec.Metadata["connID"] = "c2" }},
		{"metadata-add", func(m *Mock) { m.Spec.Metadata["extra"] = "1" }},
		{"metadata-many", func(m *Mock) {
			for k := 0; k < 12; k++ {
				m.Spec.Metadata[fmt.Sprintf("k%02d", k)] = fmt.Sprintf("v%02d", k)
			}
		}},
		{"created", func(m *Mock) { m.Spec.Created++ }},
		{"req-time", func(m *Mock) { m.Spec.ReqTimestampMock = m.Spec.ReqTimestampMock.Add(time.Nanosecond) }},
		{"req-zone", func(m *Mock) {
			m.Spec.ReqTimestampMock = m.Spec.ReqTimestampMock.In(time.FixedZone("IST", 5*3600+1800))
		}},
		{"res-time", func(m *Mock) { m.Spec.ResTimestampMock = m.Spec.ResTimestampMock.Add(time.Nanosecond) }},
		{"async-nil", func(m *Mock) { m.Spec.Async = nil }},
		{"async-lane", func(m *Mock) { m.Spec.Async.Lane = "lane-b" }},
		{"async-seq", func(m *Mock) { m.Spec.Async.Seq = 4 }},
		{"async-anchor-after", func(m *Mock) { m.Spec.Async.AnchorAfter = "test-3" }},
		{"async-anchor-pos", func(m *Mock) { m.Spec.Async.AnchorPos = 9 }},
		{"async-poll", func(m *Mock) { m.Spec.Async.Poll = false }},
	}
	for _, tc := range mutations {
		cp := *digestMock
		cp.Spec.Metadata = make(map[string]string, len(digestMock.Spec.Metadata))
		for k, v := range digestMock.Spec.Metadata {
			cp.Spec.Metadata[k] = v
		}
		if digestMock.Spec.Async != nil {
			a := *digestMock.Spec.Async
			cp.Spec.Async = &a
		}
		tc.mutate(&cp)
		if got := stateDigest(&cp); got == baseDigest {
			t.Errorf("stateDigest did not change after %s mutation", tc.name)
		}
	}
}

// TestPayloadOnDisk_AllRareFieldsRoundTrip sets every flag bit and every rare
// field stored in payloadOnDiskExtra and asserts 100% lossless parity with the
// in-memory mock, IndexEntryFrom copy, IndexEntryBytes, OnDiskView, and
// RecordedDocument.
func TestPayloadOnDisk_AllRareFieldsRoundTrip(t *testing.T) {
	// Register hooks for writeKind, consumerLoop, mockDeps, and predicates.
	unregWrite := RegisterWriteKind(HTTP, func(m *Mock) (string, bool) {
		if m.Spec.HTTPReq != nil && m.Spec.HTTPReq.Method == "POST" {
			return "http-mutation", true
		}
		return "", false
	})
	t.Cleanup(unregWrite)

	unregLoop := RegisterConsumerLoop(HTTP, func(m *Mock) ConsumerLoopInfo {
		if m.Spec.HTTPReq != nil && strings.Contains(m.Spec.HTTPReq.URL, "/poll") {
			return ConsumerLoopInfo{Role: ConsumerLoopPoll, ClientID: "consumer-9"}
		}
		return ConsumerLoopInfo{}
	})
	t.Cleanup(unregLoop)

	unregMsg := RegisterMessageDelivery(HTTP, func(m *Mock) bool {
		return m.Spec.HTTPResp != nil && strings.Contains(m.Spec.HTTPResp.Body, "delivered-msg")
	})
	t.Cleanup(unregMsg)

	unregCarry := RegisterCarryOver(HTTP, func(m *Mock) bool {
		return m.Spec.HTTPReq != nil && strings.Contains(m.Spec.HTTPReq.URL, "/rare")
	})
	t.Cleanup(unregCarry)

	prevDeps := RegisterMockDeps(MySQL, func(m *Mock) MockDeps {
		if len(m.Spec.MySQLRequests) == 1 && m.Spec.MySQLRequests[0].PacketBundle.Header != nil &&
			m.Spec.MySQLRequests[0].PacketBundle.Header.Type == "COM_STMT_PREPARE" {
			return MockDeps{
				Provides: []string{"mysql-stmt:c1:42"},
				Requires: []MockRequirement{{Key: "mysql-close:c1:42"}},
			}
		}
		return MockDeps{}
	})
	t.Cleanup(func() { RegisterMockDeps(MySQL, prevDeps) })

	at := time.Date(2026, 10, 24, 11, 22, 33, 444, time.UTC)

	makeHTTPAllRare := func() *Mock {
		return &Mock{
			Version:      "api.keploy.io/v1beta1",
			Name:         "http-all-rare",
			Kind:         HTTP,
			ConnectionID: "c-http",
			Spec: MockSpec{
				Metadata: map[string]string{
					"type":     "mocks",
					"destAddr": "api.internal:8443",
				},
				HTTPReq: &HTTPReq{
					Method: "POST",
					URL:    "http://api.internal:8443/rare/poll?k=1",
					Header: map[string]string{"Host": "api.internal:8443", "Content-Type": "application/json"},
					Body:   `{"x":"` + strings.Repeat("a", 32) + `"}`,
				},
				HTTPResp: &HTTPResp{
					StatusCode: 200,
					Body:       `{"msg":"delivered-msg"}`,
				},
				Authored: &Authored{
					How:    AuthoredDerived,
					Source: "test-1/http-orig-1",
				},
				Fault: &Fault{
					Kind:     FaultReset,
					Observed: "peer reset connection",
				},
				Created:          42,
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(5 * time.Millisecond),
				Async: &AsyncMeta{
					Lane:        "events",
					Seq:         7,
					AnchorAfter: "test-1",
					AnchorPos:   1,
					Poll:        true,
				},
			},
			TestModeInfo: TestModeInfo{Lifetime: LifetimePerTest},
		}
	}

	makeMySQLRare := func() *Mock {
		return &Mock{
			Version: "api.keploy.io/v1beta1",
			Name:    "mysql-rare",
			Kind:    MySQL,
			Spec: MockSpec{
				Metadata: map[string]string{
					"type":             "mocks",
					"destAddr":         "mysql:3306",
					"requestOperation": "COM_STMT_PREPARE",
				},
				MySQLRequests: []mysql.Request{
					{PacketBundle: mysql.PacketBundle{Header: &mysql.PacketInfo{Type: "COM_STMT_PREPARE"}}},
				},
				MySQLResponses: []mysql.Response{
					{PacketBundle: mysql.PacketBundle{Header: &mysql.PacketInfo{Type: "OK"}}},
				},
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(time.Millisecond),
			},
			TestModeInfo: TestModeInfo{Lifetime: LifetimeSession},
		}
	}

	makeMySQLPing := func() *Mock {
		return &Mock{
			Version: "api.keploy.io/v1beta1",
			Name:    "mysql-ping",
			Kind:    MySQL,
			Spec: MockSpec{
				Metadata: map[string]string{
					"type":             "mocks",
					"requestOperation": "COM_PING",
				},
				MySQLRequests: []mysql.Request{
					{PacketBundle: mysql.PacketBundle{Header: &mysql.PacketInfo{Type: "COM_PING"}}},
				},
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(time.Millisecond),
			},
		}
	}

	makeLongMongo := func() *Mock {
		longOp := `{"insert":"items","documents":["` + strings.Repeat("z", 512) + `"]}`
		return &Mock{
			Version: "api.keploy.io/v1beta1",
			Name:    "mongo-long-rare",
			Kind:    Mongo,
			Spec: MockSpec{
				Metadata:         map[string]string{"type": "mocks", "operation": longOp},
				MongoRequests:    []MongoRequest{{ReadDelay: 1}},
				MongoResponses:   []MongoResponse{{ReadDelay: 2}},
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(time.Millisecond),
			},
		}
	}

	makeBuiltInSQS := func() *Mock {
		return &Mock{
			Version: "api.keploy.io/v1beta1",
			Name:    "sqs-delivery",
			Kind:    HTTP,
			Spec: MockSpec{
				Metadata: map[string]string{"type": "mocks"},
				HTTPReq: &HTTPReq{
					Method: "POST",
					URL:    "http://sqs.us-east-1.amazonaws.com/123/q",
					Body:   "Action=ReceiveMessage&Version=2012-11-05",
				},
				HTTPResp: &HTTPResp{
					StatusCode: 200,
					Body:       `<ReceiveMessageResponse><ReceiveMessageResult><Message><MessageId>m1</MessageId><Body>hello</Body></Message></ReceiveMessageResult></ReceiveMessageResponse>`,
				},
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(time.Millisecond),
			},
			TestModeInfo: TestModeInfo{Lifetime: LifetimePerTest},
		}
	}

	rawDoc := []byte("version: api.keploy.io/v1beta1\nname: http-all-rare\n")
	src := &compactDocSource{
		fileSource: fileSource{
			recorded: map[string]func() *Mock{
				"http-all-rare":   makeHTTPAllRare,
				"mysql-rare":      makeMySQLRare,
				"mysql-ping":      makeMySQLPing,
				"mongo-long-rare": makeLongMongo,
				"sqs-delivery":    makeBuiltInSQS,
			},
		},
		docs: map[string][]byte{"http-all-rare": rawDoc},
	}

	// 1. HTTP mock with all rare fields + overlap keys enabled.
	wholeHTTP := makeHTTPAllRare()
	slimHTTP := makeHTTPAllRare()
	slimHTTP.LeavePayloadOnDiskForOverlap(src, PayloadAt{Offset: 10, Length: len(rawDoc), Name: "http-all-rare"}, true)

	if slimHTTP.onDisk.extra == nil {
		t.Fatal("expected non-nil payloadOnDisk.extra for all-rare HTTP mock")
	}

	assertHTTPParity := func(label string, got *Mock) {
		t.Helper()
		if got.RequestFingerprint() != wholeHTTP.RequestFingerprint() || got.RequestFingerprint() == "" {
			t.Errorf("%s: fingerprint got=%q want=%q", label, got.RequestFingerprint(), wholeHTTP.RequestFingerprint())
		}
		if got.IsAuthored() != wholeHTTP.IsAuthored() || !got.IsAuthored() {
			t.Errorf("%s: IsAuthored got=%v want=true", label, got.IsAuthored())
		}
		if got.Replaces() != wholeHTTP.Replaces() || got.Replaces() != "http-orig-1" {
			t.Errorf("%s: Replaces got=%q want=%q", label, got.Replaces(), wholeHTTP.Replaces())
		}
		if !reflect.DeepEqual(got.FaultOf(), wholeHTTP.FaultOf()) {
			t.Errorf("%s: FaultOf got=%+v want=%+v", label, got.FaultOf(), wholeHTTP.FaultOf())
		}
		if got.FaultServed() != wholeHTTP.FaultServed() || got.FaultServed() == "" {
			t.Errorf("%s: FaultServed got=%q want=%q", label, got.FaultServed(), wholeHTTP.FaultServed())
		}
		if gotPT, wantPT := got.httpPassThrough(), wholeHTTP.httpPassThrough(); !reflect.DeepEqual(gotPT, wantPT) || gotPT == nil {
			t.Errorf("%s: httpPassThrough got=%+v want=%+v", label, gotPT, wantPT)
		}
		gm, gh, gp, gok := httpCallOf(got)
		wm, wh, wp, wok := httpCallOf(wholeHTTP)
		if gm != wm || gh != wh || gp != wp || gok != wok || !gok {
			t.Errorf("%s: httpCallOf got=(%q,%q,%q,%v) want=(%q,%q,%q,%v)", label, gm, gh, gp, gok, wm, wh, wp, wok)
		}
		gSeq, gSeqOK := StatefulSequenceKey(got)
		wSeq, wSeqOK := StatefulSequenceKey(wholeHTTP)
		if gSeq != wSeq || gSeqOK != wSeqOK {
			t.Errorf("%s: StatefulSequenceKey got=(%q,%v) want=(%q,%v)", label, gSeq, gSeqOK, wSeq, wSeqOK)
		}
		if gReqSeq, wReqSeq := httpRequestSequenceKey(got), httpRequestSequenceKey(wholeHTTP); gReqSeq != wReqSeq || gReqSeq == "" {
			t.Errorf("%s: httpRequestSequenceKey got=%q want=%q", label, gReqSeq, wReqSeq)
		}
		gs, ge, gc, gr, gcls, gokO := got.OverlapKeysWithClass()
		ws, we, wc, wr, wcls, wokO := wholeHTTP.OverlapKeysWithClass()
		if gs != ws || ge != we || gc != wc || gr != wr || gcls != wcls || gokO != wokO || !gokO {
			t.Errorf("%s: OverlapKeysWithClass got=(%d,%d,%d,%v,%v,%v) want=(%d,%d,%d,%v,%v,%v)",
				label, gs, ge, gc, gr, gcls, gokO, ws, we, wc, wr, wcls, wokO)
		}
		if gotCL, wantCL := ConsumerLoopOf(got), ConsumerLoopOf(wholeHTTP); gotCL != wantCL || gotCL.ClientID != "consumer-9" {
			t.Errorf("%s: ConsumerLoopOf got=%+v want=%+v", label, gotCL, wantCL)
		}
		gWK, gWKOK := WriteKindOf(got)
		wWK, wWKOK := WriteKindOf(wholeHTTP)
		if gWK != wWK || gWKOK != wWKOK || gWK != "http-mutation" {
			t.Errorf("%s: WriteKindOf got=(%q,%v) want=(%q,%v)", label, gWK, gWKOK, wWK, wWKOK)
		}
		if gotCarry, wantCarry := IsCarryOver(got), IsCarryOver(wholeHTTP); gotCarry != wantCarry || !gotCarry {
			t.Errorf("%s: IsCarryOver got=%v want=%v", label, gotCarry, wantCarry)
		}
		if gotDeliv, wantDeliv := IsMessageDelivery(got), IsMessageDelivery(wholeHTTP); gotDeliv != wantDeliv || !gotDeliv {
			t.Errorf("%s: IsMessageDelivery got=%v want=%v", label, gotDeliv, wantDeliv)
		}
		view := got.OnDiskView()
		if view == nil {
			t.Fatalf("%s: OnDiskView returned nil", label)
		}
		if view.Summary() != MockSummaryFromSpec(wholeHTTP) || view.Target() != MockTargetFromSpec(wholeHTTP) || view.RequestFingerprint() != wholeHTTP.RequestFingerprint() {
			t.Errorf("%s: OnDiskView mismatch summary=%q target=%q fp=%q", label, view.Summary(), view.Target(), view.RequestFingerprint())
		}
		if !view.RecordedAt().Equal(at) || view.Lifetime() != LifetimePerTest {
			t.Errorf("%s: OnDiskView time/lifetime got=(%v,%v)", label, view.RecordedAt(), view.Lifetime())
		}
	}

	assertHTTPParity("slimHTTP", slimHTTP)

	// IndexEntryFrom must preserve every rare field and keep extra immutable.
	copiedHTTP := slimHTTP.IndexEntryFrom(src)
	if copiedHTTP == nil {
		t.Fatal("IndexEntryFrom returned nil")
	}
	assertHTTPParity("IndexEntryFrom", copiedHTTP)

	// RecordedDocument returns original bytes while unmodified, and ok=false after mutation.
	doc, format, ok, err := slimHTTP.RecordedDocument(context.Background())
	if err != nil || !ok || format != "yaml" || string(doc) != string(rawDoc) {
		t.Fatalf("RecordedDocument unmodified got=(%q,%q,%v,%v), want (%q,yaml,true,nil)", string(doc), format, ok, err, string(rawDoc))
	}
	copiedHTTP.Spec.Async.Seq = 99
	if _, _, ok, err := copiedHTTP.RecordedDocument(context.Background()); err != nil || ok {
		t.Fatalf("RecordedDocument after Async mutation got ok=%v err=%v, want ok=false err=nil", ok, err)
	}

	// 2. MySQL statement lifecycle + deps + session reusable flags.
	wholeMySQL := makeMySQLRare()
	slimMySQL := makeMySQLRare()
	slimMySQL.LeavePayloadOnDisk(src, PayloadAt{Name: "mysql-rare"})
	if !slimMySQL.IsMySQLStatementLifecycle() || slimMySQL.IsMySQLStatementLifecycle() != wholeMySQL.IsMySQLStatementLifecycle() {
		t.Fatalf("IsMySQLStatementLifecycle got=%v want=%v", slimMySQL.IsMySQLStatementLifecycle(), wholeMySQL.IsMySQLStatementLifecycle())
	}
	if !reflect.DeepEqual(DepsOf(slimMySQL), DepsOf(wholeMySQL)) || len(DepsOf(slimMySQL).Provides) != 1 {
		t.Fatalf("DepsOf got=%+v want=%+v", DepsOf(slimMySQL), DepsOf(wholeMySQL))
	}

	wholePing := makeMySQLPing()
	slimPing := makeMySQLPing()
	slimPing.LeavePayloadOnDisk(src, PayloadAt{Name: "mysql-ping"})
	if slimPing.onDisk.extra != nil {
		t.Fatalf("expected nil extra for plain mysql-ping mock")
	}
	if mysqlIsSessionReusableCommand(slimPing) != mysqlIsSessionReusableCommand(wholePing) || !mysqlIsSessionReusableCommand(slimPing) {
		t.Fatalf("mysqlIsSessionReusableCommand got=%v want=true", mysqlIsSessionReusableCommand(slimPing))
	}

	// IndexEntryBytes must account for payloadOnDiskExtra when present.
	if slimHTTP.IndexEntryBytes() <= slimPing.IndexEntryBytes() {
		t.Fatalf("expected IndexEntryBytes with extra (%d) > without extra (%d)", slimHTTP.IndexEntryBytes(), slimPing.IndexEntryBytes())
	}

	// 3. Long summary + long target flags round-trip through payload reload.
	wholeMongo := makeLongMongo()
	slimMongo := makeLongMongo()
	slimMongo.LeavePayloadOnDisk(src, PayloadAt{Name: "mongo-long-rare"})
	if !slimMongo.onDisk.longSummary() || !slimMongo.onDisk.longTarget() {
		t.Fatalf("expected both longSummary and longTarget flags set, got (%v, %v)", slimMongo.onDisk.longSummary(), slimMongo.onDisk.longTarget())
	}
	if got := MockSummaryFromSpec(slimMongo); got != MockSummaryFromSpec(wholeMongo) {
		t.Fatalf("long summary mismatch: len got=%d want=%d", len(got), len(MockSummaryFromSpec(wholeMongo)))
	}
	if got := MockTargetFromSpec(slimMongo); got != MockTargetFromSpec(wholeMongo) {
		t.Fatalf("long target mismatch: len got=%d want=%d", len(got), len(MockTargetFromSpec(wholeMongo)))
	}
	viewMongo := slimMongo.OnDiskView()
	if viewMongo.Summary() != MockSummaryFromSpec(wholeMongo) || viewMongo.Target() != MockTargetFromSpec(wholeMongo) {
		t.Fatalf("OnDiskView long summary/target mismatch")
	}

	// 4. Built-in messageDelivery flag (SQS ReceiveMessage with Messages).
	wholeSQS := makeBuiltInSQS()
	slimSQS := makeBuiltInSQS()
	slimSQS.LeavePayloadOnDisk(src, PayloadAt{Name: "sqs-delivery"})
	if !slimSQS.onDisk.messageDelivery() || IsMessageDelivery(slimSQS) != IsMessageDelivery(wholeSQS) {
		t.Fatalf("built-in messageDelivery got=%v (flag=%v) want=%v", IsMessageDelivery(slimSQS), slimSQS.onDisk.messageDelivery(), IsMessageDelivery(wholeSQS))
	}
}
