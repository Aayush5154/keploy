package generic_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/generic"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func encodeAMQPShortStr(s string) []byte {
	out := make([]byte, 1+len(s))
	out[0] = byte(len(s))
	copy(out[1:], s)
	return out
}

func encodeAMQPLongStr(s string) []byte {
	out := make([]byte, 4+len(s))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(s)))
	copy(out[4:], s)
	return out
}

func encodeAMQPBoolEntry(k string, v bool) []byte {
	out := encodeAMQPShortStr(k)
	b := byte(0)
	if v {
		b = 1
	}
	return append(out, 't', b)
}

func encodeAMQPStrEntry(k, v string) []byte {
	out := encodeAMQPShortStr(k)
	out = append(out, 'S')
	return append(out, encodeAMQPLongStr(v)...)
}

func encodeAMQPTableEntry(k string, inner []byte) []byte {
	out := encodeAMQPShortStr(k)
	out = append(out, 'F')
	out = binary.BigEndian.AppendUint32(out, uint32(len(inner)))
	return append(out, inner...)
}

func buildAMQPStartOKWithCaps(t *testing.T, capKeys []string, capVal bool, user, pass, connName string) []byte {
	t.Helper()
	var caps []byte
	for _, k := range capKeys {
		caps = append(caps, encodeAMQPBoolEntry(k, capVal)...)
	}
	var props []byte
	props = append(props, encodeAMQPStrEntry("product", "AMQP 0.9.1 Client")...)
	props = append(props, encodeAMQPStrEntry("version", "1.10.0")...)
	props = append(props, encodeAMQPStrEntry("platform", "golang")...)
	if connName != "" {
		props = append(props, encodeAMQPStrEntry("connection_name", connName)...)
	}
	props = append(props, encodeAMQPTableEntry("capabilities", caps)...)

	var pay []byte
	pay = append(pay, 0x00, 0x0a, 0x00, 0x0b) // class 10, method 11 (connection.start-ok)
	pay = binary.BigEndian.AppendUint32(pay, uint32(len(props)))
	pay = append(pay, props...)
	pay = append(pay, encodeAMQPShortStr("PLAIN")...)
	pay = append(pay, encodeAMQPLongStr("\x00"+user+"\x00"+pass)...)
	pay = append(pay, encodeAMQPShortStr("")...)
	return buildAMQPFrameStrict(1, 0, pay)
}

func buildAMQPQueueDeclareWithArgs(t *testing.T, ch uint16, queue string, argOrder [][2]string) []byte {
	t.Helper()
	var args []byte
	for _, kv := range argOrder {
		args = append(args, encodeAMQPStrEntry(kv[0], kv[1])...)
	}
	var pay []byte
	pay = append(pay, 0x00, 0x32, 0x00, 0x0a) // class 50, method 10 (queue.declare)
	pay = append(pay, 0x00, 0x00)             // reserved-1 (ticket)
	pay = append(pay, encodeAMQPShortStr(queue)...)
	pay = append(pay, 0x00) // flags
	pay = binary.BigEndian.AppendUint32(pay, uint32(len(args)))
	pay = append(pay, args...)
	return buildAMQPFrameStrict(1, ch, pay)
}

// TestGenericAMQPReconnect_NestedCapabilitiesAndArgsColdCache reproduces
// #4547 RED-5: when a monotonic clock jump trips amqp091-go's heartbeat
// deadliner and the app reconnects inside a later test, amqp091-go serializes
// nested AMQP field tables ("capabilities" in connection.start-ok and
// "arguments" in queue.declare/exchange.declare) in random Go map order.
// ColdCacheReadPool must match the reconnect handshake like the first
// connection while strictly preserving credential and value isolation.
func TestGenericAMQPReconnect_NestedCapabilitiesAndArgsColdCache(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	yesterday := now.Add(-24 * time.Hour)

	capsOrderA := []string{"connection.blocked", "consumer_cancel_notify", "basic.nack", "publisher_confirms"}
	capsOrderB := []string{"basic.nack", "publisher_confirms", "connection.blocked", "consumer_cancel_notify"}

	startOKRec := buildAMQPStartOKWithCaps(t, capsOrderA, true, "guest", "guest", "")
	startOKTuneResp := buildAMQPFrameStrict(1, 0, []byte{0x00, 0x0a, 0x00, 0x1e, 0x07, 0xff, 0x00, 0x02, 0x00, 0x00, 0x00, 0x3c})
	startOKLivePermuted := buildAMQPStartOKWithCaps(t, capsOrderB, true, "guest", "guest", "")
	startOKLiveDiffCreds := buildAMQPStartOKWithCaps(t, capsOrderB, true, "bob", "secret", "")
	startOKLiveDiffCapVal := buildAMQPStartOKWithCaps(t, capsOrderB, false, "guest", "guest", "")

	qDeclRec := buildAMQPQueueDeclareWithArgs(t, 1, "clock3-q", [][2]string{
		{"x-dead-letter-exchange", "dlx"},
		{"x-queue-type", "quorum"},
	})
	qDeclResp := buildAMQPFrameStrict(1, 1, append([]byte{0x00, 0x32, 0x00, 0x0b}, append(encodeAMQPShortStr("clock3-q"), make([]byte, 8)...)...))
	qDeclLivePermuted := buildAMQPQueueDeclareWithArgs(t, 2, "clock3-q", [][2]string{
		{"x-queue-type", "quorum"},
		{"x-dead-letter-exchange", "dlx"},
	})

	hbFrame := []byte{0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xce}
	startOKWithHB := append(append([]byte(nil), hbFrame...), startOKLivePermuted...)

	t1StartOK := mkGenericBinaryMock("mock-1-startok", startOKRec, startOKTuneResp, models.LifetimePerTest, false, yesterday)
	t1QDecl := mkGenericBinaryMock("mock-4-qdecl", qDeclRec, qDeclResp, models.LifetimePerTest, false, yesterday.Add(time.Millisecond))
	t2Own := mkGenericTextMock("mock-10-publish", `{"op":"publish","i":2}`, `{"ok":1}`, models.LifetimePerTest, true, yesterday.Add(310*time.Second))

	all := []*models.Mock{t1StartOK, t1QDecl, t2Own}
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetColdCacheOwners(map[string]string{
		t1StartOK.Name: "get-rmq-1",
		t1QDecl.Name:   "get-rmq-1",
		t2Own.Name:     "get-rmq-2",
	}, []string{"get-rmq-1", "get-rmq-2"}, nil, false)
	mm.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, m := range all {
			cp := m.DeepCopy()
			if !visit(cp.Name, func() (*models.Mock, error) { return cp, nil }) {
				break
			}
		}
		return nil
	})
	mm.SetMocksWithWindow(nil, all, models.BaseTime, now.Add(time.Hour))
	mm.ServeExactTest("get-rmq-2", []*models.Mock{t2Own})

	// 1. Reconnect connection.start-ok with permuted nested capabilities table MUST match.
	ok, resp, err := generic.FuzzyMatchForTest(ctx, zap.NewNop(), [][]byte{startOKLivePermuted}, mm)
	if err != nil || !ok || !bytes.Equal(decodeMockRespBytes(t, resp), startOKTuneResp) {
		t.Fatalf("reconnect AMQP connection.start-ok with permuted nested capabilities MUST match via ColdCacheReadPool: ok=%v err=%v", ok, err)
	}

	// 2. Same start-ok with a coalesced AMQP heartbeat frame MUST also match.
	ok, resp, err = generic.FuzzyMatchForTest(ctx, zap.NewNop(), [][]byte{startOKWithHB}, mm)
	if err != nil || !ok || !bytes.Equal(decodeMockRespBytes(t, resp), startOKTuneResp) {
		t.Fatalf("reconnect AMQP connection.start-ok with coalesced heartbeat MUST match via ColdCacheReadPool: ok=%v err=%v", ok, err)
	}

	// 3. Reconnect queue.declare with permuted arguments table on a new channel MUST match and rewrite channel.
	ok, resp, err = generic.FuzzyMatchForTest(ctx, zap.NewNop(), [][]byte{qDeclLivePermuted}, mm)
	if err != nil || !ok || binary.BigEndian.Uint16(decodeMockRespBytes(t, resp)[1:3]) != 2 {
		t.Fatalf("reconnect AMQP queue.declare with permuted arguments MUST match on ch=2: ok=%v err=%v", ok, err)
	}

	// 4. Two-user credential isolation MUST remain strict.
	if ok, _, _ := generic.FuzzyMatchForTest(ctx, zap.NewNop(), [][]byte{startOKLiveDiffCreds}, mm); ok {
		t.Fatalf("different AMQP credentials MUST NOT match via ColdCacheReadPool")
	}

	// 5. Differing nested capability values MUST NOT falsely match.
	if ok, _, _ := generic.FuzzyMatchForTest(ctx, zap.NewNop(), [][]byte{startOKLiveDiffCapVal}, mm); ok {
		t.Fatalf("different AMQP capability values MUST NOT match via ColdCacheReadPool")
	}
}
