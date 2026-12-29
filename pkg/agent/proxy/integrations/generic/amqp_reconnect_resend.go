package generic

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"sync"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
)

type amqpConnResendSlot struct{}

type amqpServedPublish struct {
	connID     string
	epoch      uint64
	testName   string
	reqSample  [][]byte
	responses  []models.Payload
	sizeBytes  int64
	usedResend bool
}

type amqpConnResendState struct {
	mu          sync.Mutex
	curEpoch    uint64
	curTest     string
	totalBytes  int64
	servedConns map[string]bool
	closed      map[string]bool
	served      map[string]*amqpServedPublish
}

func (st *amqpConnResendState) resetIfTestChangedLocked(epoch uint64, testName string) {
	if st.curEpoch != epoch || st.curTest != testName {
		clear(st.served)
		clear(st.servedConns)
		clear(st.closed)
		st.totalBytes = 0
		st.curEpoch = epoch
		st.curTest = testName
	}
}

func getAMQPConnResendState(db integrations.MockMemDb) *amqpConnResendState {
	if db == nil {
		return nil
	}
	kept, ok := integrations.Keep(db, amqpConnResendSlot{}, func() any {
		return &amqpConnResendState{}
	})
	if !ok {
		return nil
	}
	return kept.(*amqpConnResendState)
}

// ClearAMQPConnResendState frees all per-test AMQP reconnect resend entries
// when a test window closes so no publish bodies or connection IDs remain
// allocated between tests.
func ClearAMQPConnResendState(db integrations.MockMemDb) {
	st := getAMQPConnResendState(db)
	if st == nil {
		return
	}
	st.mu.Lock()
	clear(st.served)
	clear(st.servedConns)
	clear(st.closed)
	st.totalBytes = 0
	st.mu.Unlock()
}

func markGenericConnClosed(db integrations.MockMemDb, connID string) {
	if connID == "" {
		return
	}
	st := getAMQPConnResendState(db)
	if st == nil {
		return
	}
	st.mu.Lock()
	if st.servedConns[connID] {
		if st.closed == nil {
			st.closed = make(map[string]bool)
		}
		st.closed[connID] = true
	}
	st.mu.Unlock()
}

// canonicalAMQPPublishResendKey returns a canonical hash for an AMQP 0-9-1
// publish exchange (stripped of coalesced type-8 heartbeats, with 2-byte
// channel numbers zeroed so a reconnect on a new channel matches byte-for-byte
// on exchange, routing key, properties, body, and any pipelined basic.get).
// Returns "" for any non-AMQP or non-publish traffic.
func canonicalAMQPPublishResendKey(reqBuff [][]byte) string {
	total := totalBytes(reqBuff)
	if total < 12 || total > maxGenericDynamicValBytes {
		return ""
	}
	raw := joinChunksBounded(reqBuff, total)
	frames, ok := parseAMQP091Frames(raw)
	if !ok {
		return ""
	}
	frames = stripAMQP091Heartbeats(frames)
	if len(frames) == 0 {
		return ""
	}
	// First non-heartbeat frame must be Basic.Publish (type=1, class=60, method=40).
	f0 := frames[0]
	if f0.frameType != 1 || len(f0.payload) < 4 {
		return ""
	}
	if binary.BigEndian.Uint16(f0.payload[0:2]) != 60 || binary.BigEndian.Uint16(f0.payload[2:4]) != 40 {
		return ""
	}
	h := sha256.New()
	var hdr [7]byte
	for _, f := range frames {
		hdr[0] = f.frameType
		hdr[1] = 0 // channel zeroed
		hdr[2] = 0
		binary.BigEndian.PutUint32(hdr[3:7], uint32(len(f.payload)))
		_, _ = h.Write(hdr[:])
		_, _ = h.Write(f.payload)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func isEligibleAMQPPublishResendResponse(resps []models.Payload) bool {
	if len(resps) == 0 {
		return true
	}
	raw, ok := recordedPayloadsBytes(resps, maxGenericDynamicValBytes)
	if !ok {
		return false
	}
	if len(raw) == 0 {
		return true
	}
	frames, ok := parseAMQP091Frames(raw)
	if !ok {
		return false
	}
	frames = stripAMQP091Heartbeats(frames)
	if len(frames) == 0 {
		return true
	}
	// Allow bare confirm (Basic.Ack 60:80 / Basic.Nack 60:120) or pipelined
	// Basic.Publish + Basic.Get reply (Basic.Get-Ok 60:71 / Basic.Get-Empty 60:72).
	f0 := frames[0]
	if f0.frameType != 1 || len(f0.payload) < 4 {
		return false
	}
	classID := binary.BigEndian.Uint16(f0.payload[0:2])
	methodID := binary.BigEndian.Uint16(f0.payload[2:4])
	return classID == 60 && (methodID == 80 || methodID == 120 || methodID == 71 || methodID == 72)
}

func cloneGenericPayloads(in []models.Payload) []models.Payload {
	if len(in) == 0 {
		return nil
	}
	out := make([]models.Payload, len(in))
	for i, p := range in {
		cp := p
		if len(p.Message) > 0 {
			cp.Message = make([]models.OutputBinary, len(p.Message))
			copy(cp.Message, p.Message)
		}
		out[i] = cp
	}
	return out
}

func cloneByteSlices(in [][]byte) [][]byte {
	out := make([][]byte, len(in))
	for i, b := range in {
		out[i] = append([]byte(nil), b...)
	}
	return out
}

const (
	maxAMQPResendEntries       = 256
	maxAMQPResendBytes   int64 = 16 << 20
)

func amqpResendEntryBytes(key string, reqBuff [][]byte, resps []models.Payload) int64 {
	n := int64(len(key))
	for _, b := range reqBuff {
		n += int64(len(b))
	}
	for _, p := range resps {
		for _, m := range p.Message {
			n += int64(len(m.Data))
		}
	}
	return n
}

func recordAMQPPublishServed(db integrations.MockMemDb, connID string, call integrations.CallRound, reqBuff [][]byte, resps []models.Payload) {
	if connID == "" {
		return
	}
	key := canonicalAMQPPublishResendKey(reqBuff)
	if key == "" || !isEligibleAMQPPublishResendResponse(resps) {
		return
	}
	entryBytes := amqpResendEntryBytes(key, reqBuff, resps)
	if entryBytes > maxAMQPResendBytes {
		return
	}
	st := getAMQPConnResendState(db)
	if st == nil {
		return
	}
	st.mu.Lock()
	st.resetIfTestChangedLocked(call.Epoch(), call.Test())
	prev, exists := st.served[key]
	prevBytes := int64(0)
	if exists && prev != nil {
		prevBytes = prev.sizeBytes
	}
	if (!exists && len(st.served) >= maxAMQPResendEntries) || (st.totalBytes-prevBytes+entryBytes > maxAMQPResendBytes) {
		clear(st.served)
		clear(st.servedConns)
		clear(st.closed)
		st.totalBytes = 0
		prevBytes = 0
	}
	if st.served == nil {
		st.served = make(map[string]*amqpServedPublish)
	}
	if st.servedConns == nil {
		st.servedConns = make(map[string]bool)
	}
	st.served[key] = &amqpServedPublish{
		connID:    connID,
		epoch:     call.Epoch(),
		testName:  call.Test(),
		reqSample: cloneByteSlices(reqBuff),
		responses: cloneGenericPayloads(resps),
		sizeBytes: entryBytes,
	}
	st.totalBytes = st.totalBytes - prevBytes + entryBytes
	st.servedConns[connID] = true
	delete(st.closed, connID)
	st.mu.Unlock()
}

// claimAMQPClosedConnResend serves an equal AMQP publish again once when sent
// on a NEW connection within the same test after the prior connection that
// consumed the recording has closed (preventing false EOF refusals when a
// heartbeat/timeout closes Conn 1 before the client reads the reply and the
// app retries on Conn 2).
func claimAMQPClosedConnResend(db integrations.MockMemDb, connID string, call integrations.CallRound, reqBuff [][]byte) ([]models.Payload, bool) {
	if connID == "" {
		return nil, false
	}
	key := canonicalAMQPPublishResendKey(reqBuff)
	if key == "" {
		return nil, false
	}
	st := getAMQPConnResendState(db)
	if st == nil {
		return nil, false
	}
	st.mu.Lock()
	st.resetIfTestChangedLocked(call.Epoch(), call.Test())
	entry, ok := st.served[key]
	if !ok || entry.usedResend || entry.connID == "" || entry.connID == connID ||
		entry.epoch != call.Epoch() || entry.testName != call.Test() || !st.closed[entry.connID] {
		st.mu.Unlock()
		return nil, false
	}
	entry.usedResend = true
	resps := cloneGenericPayloads(entry.responses)
	sample := entry.reqSample
	st.mu.Unlock()

	// Rewrite 2-byte AMQP channel number in response frames to match the new connection's channel.
	var samplePayloads []models.Payload
	if len(sample) > 0 {
		samplePayloads = make([]models.Payload, len(sample))
		for i, b := range sample {
			samplePayloads[i] = models.Payload{
				Origin:  models.FromClient,
				Message: []models.OutputBinary{{Type: models.String, Data: string(b)}},
			}
		}
		resps = rewriteAMQP091ResponseChannel(samplePayloads, reqBuff, resps)
	}
	return resps, true
}
