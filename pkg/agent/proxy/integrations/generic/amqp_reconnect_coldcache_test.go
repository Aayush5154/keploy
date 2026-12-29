package generic_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net"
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

func buildAMQPPublishFrames(channel uint16, queue, body string) []byte {
	// Method: Basic.Publish (class=60, method=40): reserved(2)=0, exchange="", routingKey=queue, flags=0.
	var meth []byte
	meth = binary.BigEndian.AppendUint16(meth, 60)
	meth = binary.BigEndian.AppendUint16(meth, 40)
	meth = binary.BigEndian.AppendUint16(meth, 0)
	meth = append(meth, encodeAMQPShortStr("")...)
	meth = append(meth, encodeAMQPShortStr(queue)...)
	meth = append(meth, 0)
	f1 := buildAMQPFrameStrict(1, channel, meth)

	// Content Header (type=2): class=60, weight=0, bodySize=len(body), propFlags=0.
	var hdr []byte
	hdr = binary.BigEndian.AppendUint16(hdr, 60)
	hdr = binary.BigEndian.AppendUint16(hdr, 0)
	hdr = binary.BigEndian.AppendUint64(hdr, uint64(len(body)))
	hdr = binary.BigEndian.AppendUint16(hdr, 0)
	f2 := buildAMQPFrameStrict(2, channel, hdr)

	// Content Body (type=3).
	f3 := buildAMQPFrameStrict(3, channel, []byte(body))
	out := make([]byte, 0, len(f1)+len(f2)+len(f3))
	out = append(out, f1...)
	out = append(out, f2...)
	out = append(out, f3...)
	return out
}

func buildAMQPBasicGetFrame(channel uint16, queue string) []byte {
	var meth []byte
	meth = binary.BigEndian.AppendUint16(meth, 60)
	meth = binary.BigEndian.AppendUint16(meth, 70)
	meth = binary.BigEndian.AppendUint16(meth, 0)
	meth = append(meth, encodeAMQPShortStr(queue)...)
	meth = append(meth, 1) // no-ack=true
	return buildAMQPFrameStrict(1, channel, meth)
}

func buildAMQPBasicAckFrame(channel uint16, deliveryTag uint64) []byte {
	var meth []byte
	meth = binary.BigEndian.AppendUint16(meth, 60)
	meth = binary.BigEndian.AppendUint16(meth, 80)
	meth = binary.BigEndian.AppendUint64(meth, deliveryTag)
	meth = append(meth, 0)
	return buildAMQPFrameStrict(1, channel, meth)
}

func buildAMQPConfirmSelectFrame(channel uint16) []byte {
	return buildAMQPFrameStrict(1, channel, []byte{0x00, 0x55, 0x00, 0x0a, 0x00})
}

func buildAMQPConfirmSelectOkFrame(channel uint16) []byte {
	return buildAMQPFrameStrict(1, channel, []byte{0x00, 0x55, 0x00, 0x0b})
}

func runGenericExchangeOnPipe(t *testing.T, mm *proxy.MockManager, connID string, preamble []byte, sendChunks [][]byte, closeWithoutRead bool, keepOpen bool) (resp []byte, closeFn func(), connErr error) {
	t.Helper()
	client, server := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	ctx = context.WithValue(ctx, models.ClientConnectionIDKey, connID)
	ctx = context.WithValue(ctx, models.DestConnectionIDKey, "dest-"+connID)
	g := generic.New(zap.NewNop())
	done := make(chan error, 1)
	go func() {
		err := g.MockOutgoing(ctx, server, &models.ConditionalDstCfg{Addr: "127.0.0.1:15672"}, mm, models.OutgoingOptions{})
		_ = server.Close()
		done <- err
	}()

	if len(preamble) > 0 {
		if _, err := client.Write(preamble); err != nil {
			cancel()
			_ = client.Close()
			_ = server.Close()
			t.Fatalf("preamble write on %s failed: %v", connID, err)
		}
		_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
		pbuf := make([]byte, 256)
		if _, err := client.Read(pbuf); err != nil {
			cancel()
			_ = client.Close()
			_ = server.Close()
			t.Fatalf("preamble read on %s failed: %v", connID, err)
		}
	}

	for _, ch := range sendChunks {
		if _, err := client.Write(ch); err != nil {
			cancel()
			_ = client.Close()
			_ = server.Close()
			t.Fatalf("write on %s failed: %v", connID, err)
		}
	}

	if closeWithoutRead {
		// Wait past generic's 10ms quietWindow so proxy reads + matches + attempts write,
		// then close client without reading (simulating Conn 1 heartbeat i/o timeout).
		time.Sleep(35 * time.Millisecond)
		_ = client.Close()
		err := <-done
		_ = server.Close()
		cancel()
		return nil, func() {}, err
	}

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 512)
	n, rerr := client.Read(buf)
	if !keepOpen {
		_ = client.Close()
		err := <-done
		_ = server.Close()
		cancel()
		if rerr != nil && rerr != io.EOF {
			return buf[:n], func() {}, rerr
		}
		return buf[:n], func() {}, err
	}
	return buf[:n], func() {
		_ = client.Close()
		<-done
		_ = server.Close()
		cancel()
	}, rerr
}

func TestGenericAMQPReconnect_EqualPublishResendAfterOldConnClosed(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	yesterday := now.Add(-24 * time.Hour)

	hbFrame := []byte{0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xce}
	pubMsg2Ch1 := buildAMQPPublishFrames(1, "clock3-q", "msg-2")
	getCh1 := buildAMQPBasicGetFrame(1, "clock3-q")
	getOkResp := buildAMQPFrameStrict(1, 1, append([]byte{0x00, 0x3c, 0x00, 0x47, 0, 0, 0, 0, 0, 0, 0, 2, 0}, append(encodeAMQPShortStr(""), encodeAMQPShortStr("clock3-q")...)...))

	// Exact RED-5 r5 mock-66 shape: unowned worker mock with leading coalesced
	// heartbeat + Basic.Publish("msg-2") + Basic.Get("clock3-q").
	mock66 := &models.Mock{
		Version: models.GetVersion(),
		Name:    "mock-66",
		Kind:    models.GENERIC,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"destAddr":                 "127.0.0.1:15672",
				"type":                     "config",
				models.MetadataLifetimeKey: models.MetadataLifetimePerTest,
			},
			GenericRequests: []models.Payload{
				{Origin: models.FromClient, Message: []models.OutputBinary{{Type: "binary", Data: base64.StdEncoding.EncodeToString(hbFrame)}}},
				{Origin: models.FromClient, Message: []models.OutputBinary{{Type: "binary", Data: base64.StdEncoding.EncodeToString(pubMsg2Ch1)}}},
				{Origin: models.FromClient, Message: []models.OutputBinary{{Type: "binary", Data: base64.StdEncoding.EncodeToString(getCh1)}}},
			},
			GenericResponses: []models.Payload{
				{Origin: models.FromServer, Message: []models.OutputBinary{{Type: "binary", Data: base64.StdEncoding.EncodeToString(getOkResp)}}},
			},
			ReqTimestampMock: yesterday.Add(309 * time.Second),
			ResTimestampMock: yesterday.Add(310 * time.Second),
		},
	}

	// Pure confirmed publish with bare Basic.Ack confirm (channel confirmed via Confirm.Select).
	confirmSel := buildAMQPConfirmSelectFrame(1)
	confirmSelOk := buildAMQPConfirmSelectOkFrame(1)
	mockConfirmSel := mkGenericBinaryMock("mock-confirm-select", confirmSel, confirmSelOk, models.LifetimeSession, false, yesterday.Add(300*time.Second))
	mockConfirmSel.Spec.Metadata["type"] = "config"
	mockConfirmSel.Spec.Metadata[models.MetadataLifetimeKey] = models.MetadataLifetimeSession
	pubConfirm := buildAMQPPublishFrames(1, "orders-q", "order-42")
	ackResp := buildAMQPBasicAckFrame(1, 1)
	mockConfirm := mkGenericBinaryMock("mock-confirm-1", pubConfirm, ackResp, models.LifetimePerTest, true, yesterday.Add(311*time.Second))

	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	all := []*models.Mock{mockConfirmSel, mock66, mockConfirm}
	mm.SetMocksWithWindow(nil, all, models.BaseTime, now.Add(time.Hour))
	mm.ServeExactTest("get-rmq-2", []*models.Mock{mock66, mockConfirm})

	// 1. RED-5 r5 scenario: Conn 1 sends [hb, Publish("msg-2"), Get] -> consumes
	//    mock-66 -> closes without reading reply -> Conn 2 resends equal
	//    [Publish("msg-2"), Get] (without heartbeat, on channel 2) -> MUST be served ONCE!
	_, _, _ = runGenericExchangeOnPipe(t, mm, "conn-1", nil, [][]byte{hbFrame, pubMsg2Ch1, getCh1}, true, false)

	pubMsg2Ch2 := buildAMQPPublishFrames(2, "clock3-q", "msg-2")
	getCh2 := buildAMQPBasicGetFrame(2, "clock3-q")
	gotResp, _, err := runGenericExchangeOnPipe(t, mm, "conn-2", nil, [][]byte{pubMsg2Ch2, getCh2}, false, false)
	if len(gotResp) == 0 || err != nil {
		t.Fatalf("equal AMQP publish resend on NEW conn after old conn closed MUST be served: gotLen=%d err=%v", len(gotResp), err)
	}
	if binary.BigEndian.Uint16(gotResp[1:3]) != 2 {
		t.Fatalf("response channel must be rewritten to new conn channel 2, got %d", binary.BigEndian.Uint16(gotResp[1:3]))
	}
	// A second resend on Conn 2b after Conn 2 already used the one-shot resend MUST be refused.
	gotSecondResend, _, _ := runGenericExchangeOnPipe(t, mm, "conn-2b", nil, [][]byte{pubMsg2Ch2, getCh2}, false, false)
	if len(gotSecondResend) > 0 {
		t.Fatalf("second AMQP publish resend after one-shot resend was used MUST be REFUSED, got %x", gotSecondResend)
	}

	// 2. Pure confirmed publish with bare Basic.Ack: Conn 3 sends publish and stays OPEN;
	//    concurrent Conn 4 sending same publish while Conn 3 is still open MUST be REFUSED!
	gotAck, closeConn3, err3 := runGenericExchangeOnPipe(t, mm, "conn-3", confirmSel, [][]byte{pubConfirm}, false, true)
	if !bytes.Equal(gotAck, ackResp) || err3 != nil {
		closeConn3()
		t.Fatalf("initial confirmed publish on conn-3 must succeed: got=%x err=%v", gotAck, err3)
	}
	gotConcurrent, _, _ := runGenericExchangeOnPipe(t, mm, "conn-4", confirmSel, [][]byte{pubConfirm}, false, false)
	if len(gotConcurrent) > 0 {
		closeConn3()
		t.Fatalf("concurrent publish on conn-4 while conn-3 is STILL OPEN must be REFUSED, got %x", gotConcurrent)
	}

	// 3. Now close Conn 3 -> Conn 5 resending equal confirmed publish MUST be served,
	//    while Conn 6 sending a DIFFERENT payload MUST be REFUSED.
	closeConn3()
	gotResendAck, _, err5 := runGenericExchangeOnPipe(t, mm, "conn-5", confirmSel, [][]byte{pubConfirm}, false, false)
	if !bytes.Equal(gotResendAck, ackResp) || err5 != nil {
		t.Fatalf("equal confirmed publish resend on conn-5 after conn-3 closed MUST be served: got=%x err=%v", gotResendAck, err5)
	}
	pubDiff := buildAMQPPublishFrames(1, "orders-q", "order-999")
	gotDiff, _, _ := runGenericExchangeOnPipe(t, mm, "conn-6", confirmSel, [][]byte{pubDiff}, false, false)
	if len(gotDiff) > 0 {
		t.Fatalf("different AMQP publish payload on new conn MUST be REFUSED, got %x", gotDiff)
	}
}

// TestAMQPClosedConnResend_AAB_WithBRecorded proves INBOX 01:59 #3 (e)
// Fix-along 6 / Question 20: when both A and B are recorded, Conn 1 consumes A
// and closes, Conn 2 resends A (receiving A's stored reply) and then sends B
// (receiving B's own recorded reply untouched).
func TestAMQPClosedConnResend_AAB_WithBRecorded(t *testing.T) {
	now := time.Now().UTC()
	yesterday := now.Add(-24 * time.Hour)
	confirmSel := buildAMQPConfirmSelectFrame(1)
	confirmSelOk := buildAMQPConfirmSelectOkFrame(1)
	mockConfirmSel := mkGenericBinaryMock("aab-confirm-select", confirmSel, confirmSelOk, models.LifetimeSession, false, yesterday.Add(1*time.Second))
	mockConfirmSel.Spec.Metadata["type"] = "config"
	mockConfirmSel.Spec.Metadata[models.MetadataLifetimeKey] = models.MetadataLifetimeSession

	pubA := buildAMQPPublishFrames(1, "orders-q", "order-A")
	pubB := buildAMQPPublishFrames(1, "orders-q", "order-B")
	ackA := buildAMQPBasicAckFrame(1, 1)
	ackB := buildAMQPBasicAckFrame(1, 2)

	recA := mkGenericBinaryMock("amqp-aab-rec-A", pubA, ackA, models.LifetimePerTest, true, yesterday.Add(2*time.Second))
	recB := mkGenericBinaryMock("amqp-aab-rec-B", pubB, ackB, models.LifetimePerTest, true, yesterday.Add(3*time.Second))

	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	all := []*models.Mock{mockConfirmSel, recA, recB}
	mm.SetMocksWithWindow(nil, all, models.BaseTime, now.Add(time.Hour))
	mm.ServeExactTest("tc-aab", []*models.Mock{recA, recB})

	// 1. Conn 1 sends A, receives ackA, and closes.
	gotA1, closeConn1, err := runGenericExchangeOnPipe(t, mm, "aab-conn-1", confirmSel, [][]byte{pubA}, false, true)
	if !bytes.Equal(gotA1, ackA) || err != nil {
		closeConn1()
		t.Fatalf("conn-1 publish A failed: got=%x want=%x err=%v", gotA1, ackA, err)
	}
	closeConn1()
	// 2. Conn 2 resends A -> served A's stored reply (tag 1).
	gotA2, _, err := runGenericExchangeOnPipe(t, mm, "aab-conn-2", confirmSel, [][]byte{pubA}, false, false)
	if !bytes.Equal(gotA2, ackA) || err != nil {
		t.Fatalf("conn-2 resend A failed: got=%x want=%x err=%v", gotA2, ackA, err)
	}
	// 3. Conn 3 sends B -> served B's own recorded reply (tag 2), untouched by A's resend.
	gotB, _, err := runGenericExchangeOnPipe(t, mm, "aab-conn-3", confirmSel, [][]byte{pubB}, false, false)
	if !bytes.Equal(gotB, ackB) || err != nil {
		t.Fatalf("conn-3 publish B failed: got=%x want=%x err=%v", gotB, ackB, err)
	}
	// 4. Conn 4 resending A a second time MUST be REFUSED (one-shot resend already spent).
	gotA3, _, _ := runGenericExchangeOnPipe(t, mm, "aab-conn-4", confirmSel, [][]byte{pubA}, false, false)
	if len(gotA3) > 0 {
		t.Fatalf("conn-4 second resend of A MUST be REFUSED, got=%x", gotA3)
	}
}
