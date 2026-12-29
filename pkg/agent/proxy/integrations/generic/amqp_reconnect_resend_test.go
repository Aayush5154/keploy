package generic

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
)

type stubResendMockDB struct {
	integrations.MockMemDb
	keep map[any]any
}

func (s *stubResendMockDB) Keep(key any, init func() any) (any, bool) {
	if s.keep == nil {
		s.keep = make(map[any]any)
	}
	if v, ok := s.keep[key]; ok {
		return v, true
	}
	v := init()
	s.keep[key] = v
	return v, true
}

func buildAMQPPublishForBoundTest(body string) []byte {
	var meth []byte
	meth = binary.BigEndian.AppendUint16(meth, 60)
	meth = binary.BigEndian.AppendUint16(meth, 40)
	meth = binary.BigEndian.AppendUint16(meth, 0)
	meth = append(meth, 0) // exchange ""
	meth = append(meth, byte(len("q")), 'q')
	meth = append(meth, 0)

	var hdr []byte
	hdr = binary.BigEndian.AppendUint16(hdr, 60)
	hdr = binary.BigEndian.AppendUint16(hdr, 0)
	hdr = binary.BigEndian.AppendUint64(hdr, uint64(len(body)))
	hdr = binary.BigEndian.AppendUint16(hdr, 0)

	frame := func(ft byte, ch uint16, pay []byte) []byte {
		out := make([]byte, 7+len(pay)+1)
		out[0] = ft
		binary.BigEndian.PutUint16(out[1:3], ch)
		binary.BigEndian.PutUint32(out[3:7], uint32(len(pay)))
		copy(out[7:], pay)
		out[len(out)-1] = 0xce
		return out
	}
	var all []byte
	all = append(all, frame(1, 1, meth)...)
	all = append(all, frame(2, 1, hdr)...)
	all = append(all, frame(3, 1, []byte(body))...)
	return all
}

// TestAMQPConnResendState_BoundedPerTest verifies that amqpConnResendState drops
// prior test entries whenever the test or epoch changes so 1,000+ tests never
// accumulate reqSample/responses/closed connIDs across a run.
func TestAMQPConnResendState_BoundedPerTest(t *testing.T) {
	db := &stubResendMockDB{}
	for i := 0; i < 1000; i++ {
		connID := fmt.Sprintf("conn-%d", i)
		req := [][]byte{buildAMQPPublishForBoundTest(fmt.Sprintf("msg-%d", i))}
		call := integrations.NewCallRound(1, nil).OfTest(fmt.Sprintf("test-%d", i))
		recordAMQPPublishServed(db, connID, call, req, nil)
		markGenericConnClosed(db, connID)
		// Also close an unrelated non-publish connection in each test.
		markGenericConnClosed(db, fmt.Sprintf("other-conn-%d", i))
	}

	st := getAMQPConnResendState(db)
	if st == nil {
		t.Fatal("expected amqpConnResendState to be initialized")
	}
	st.mu.Lock()
	servedN := len(st.served)
	closedN := len(st.closed)
	st.mu.Unlock()

	if servedN > 1 {
		t.Fatalf("amqpConnResendState.served leaked across 1000 tests: got %d entries, want <= 1", servedN)
	}
	if closedN > 1 {
		t.Fatalf("amqpConnResendState.closed leaked across 1000 tests: got %d entries, want <= 1", closedN)
	}

	// Window close must free all remaining entries immediately.
	ClearAMQPConnResendState(db)
	st.mu.Lock()
	afterServed, afterConns, afterClosed := len(st.served), len(st.servedConns), len(st.closed)
	st.mu.Unlock()
	if afterServed != 0 || afterConns != 0 || afterClosed != 0 {
		t.Fatalf("ClearAMQPConnResendState left entries: served=%d conns=%d closed=%d, want 0/0/0", afterServed, afterConns, afterClosed)
	}
}

// TestAMQPConnResendState_TotalByteCap proves INBOX 01:59 #3 (e) Fix-along 4:
// amqpConnResendState caps total retained bytes at maxAMQPResendBytes (16 MiB)
// across distinct large publishes within a single test.
func TestAMQPConnResendState_TotalByteCap(t *testing.T) {
	db := &stubResendMockDB{}
	call := integrations.NewCallRound(1, nil).OfTest("test-cap")
	pad := strings.Repeat("a", 1<<20) // ~1 MiB per distinct publish
	for i := 0; i < 24; i++ {
		connID := fmt.Sprintf("conn-%d", i)
		req := [][]byte{buildAMQPPublishForBoundTest(fmt.Sprintf("msg-%03d-%s", i, pad))}
		recordAMQPPublishServed(db, connID, call, req, nil)
		st := getAMQPConnResendState(db)
		st.mu.Lock()
		tot := st.totalBytes
		st.mu.Unlock()
		if tot > maxAMQPResendBytes {
			t.Fatalf("entry %d exceeded maxAMQPResendBytes: totalBytes=%d > %d", i, tot, maxAMQPResendBytes)
		}
	}
	ClearAMQPConnResendState(db)
	st := getAMQPConnResendState(db)
	st.mu.Lock()
	afterBytes := st.totalBytes
	st.mu.Unlock()
	if afterBytes != 0 {
		t.Fatalf("ClearAMQPConnResendState left totalBytes=%d, want 0", afterBytes)
	}
}
