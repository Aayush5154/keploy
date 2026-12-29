package fastpathtest

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

type fakeOpenMarkedSess struct {
	mu                       sync.Mutex
	sc                       OpenMarkedScenario
	usedOwn                  []bool
	usedOwnRecorded          []bool
	markedUsed               bool
	retained                 [][]byte
	bugMarkedBeforeOwn       bool
	bugRefuseAfterOwn        bool
	bugRepeatSpentOwn        bool
	bugRepeatRecordedOwnOnly bool
	bugLeakUnmarked          bool
	bugLeakSmallNonBucket    bool
	bugConsumeMarkedWr       bool
	bugPeakHeapSpike         bool
	bugRetainedHeapLeak      bool
	bugRewriteOwnBody        bool
	bugRewriteMarkedBody     bool
}

func (s *fakeOpenMarkedSess) RecordedBody(kind OpenMarkedKind, ownKey string) []byte {
	switch kind {
	case OpenMarkedOwn:
		return []byte("recorded-body:" + ownKey)
	case OpenMarkedOutsideMarked:
		return []byte("recorded-body:out-marked")
	default:
		return nil
	}
}

func (s *fakeOpenMarkedSess) CallRecordedOwn(ownIdx int) OpenMarkedAnswer {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ownIdx < 0 || ownIdx >= len(s.usedOwn) {
		return OpenMarkedAnswer{Kind: OpenMarkedOther, Detail: "bad ownIdx"}
	}
	s.usedOwn[ownIdx] = true
	s.usedOwnRecorded[ownIdx] = true
	key := fmt.Sprintf("own-%d", ownIdx)
	return OpenMarkedAnswer{Kind: OpenMarkedOwn, OwnKey: key, Body: s.RecordedBody(OpenMarkedOwn, key)}
}

func (s *fakeOpenMarkedSess) CallNewID(seq int) OpenMarkedAnswer {
	if s.bugPeakHeapSpike || s.bugRetainedHeapLeak {
		buf := make([]byte, 512<<10)
		buf[0] = byte(seq)
		buf[len(buf)-1] = byte(seq >> 8)
		s.mu.Lock()
		s.retained = append(s.retained, buf)
		s.mu.Unlock()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bugMarkedBeforeOwn && s.sc.HasMarkedOutside {
		return OpenMarkedAnswer{Kind: OpenMarkedOutsideMarked, Body: s.RecordedBody(OpenMarkedOutsideMarked, ""), Detail: "marked-before-own"}
	}
	if s.bugRepeatRecordedOwnOnly && len(s.usedOwnRecorded) > 0 && s.usedOwnRecorded[0] {
		return OpenMarkedAnswer{Kind: OpenMarkedOwn, OwnKey: "own-0", Body: s.RecordedBody(OpenMarkedOwn, "own-0"), Detail: "repeated-recorded-spent-own"}
	}
	for i := range s.usedOwn {
		if !s.usedOwn[i] {
			s.usedOwn[i] = true
			key := fmt.Sprintf("own-%d", i)
			body := s.RecordedBody(OpenMarkedOwn, key)
			if s.bugRewriteOwnBody {
				body = []byte(fmt.Sprintf("rewritten-body:live-%d", seq))
			}
			return OpenMarkedAnswer{Kind: OpenMarkedOwn, OwnKey: key, Body: body}
		}
	}
	if s.bugRepeatSpentOwn {
		return OpenMarkedAnswer{Kind: OpenMarkedOwn, OwnKey: "own-0", Body: s.RecordedBody(OpenMarkedOwn, "own-0"), Detail: "repeated-spent-own"}
	}
	if s.bugLeakSmallNonBucket && s.sc.UnmarkedOutsideCount > 0 && s.sc.UnmarkedOutsideCount <= smallOpenMarkedUnmarked {
		return OpenMarkedAnswer{Kind: OpenMarkedOutsideUnmarked, Detail: "small-non-bucket-leak"}
	}
	if !s.sc.HasMarkedOutside {
		if s.bugLeakUnmarked {
			return OpenMarkedAnswer{Kind: OpenMarkedOutsideUnmarked, Detail: "leaked-unmarked"}
		}
		return OpenMarkedAnswer{Kind: OpenMarkedRefused}
	}
	if s.bugRefuseAfterOwn {
		return OpenMarkedAnswer{Kind: OpenMarkedRefused}
	}
	if s.bugConsumeMarkedWr && s.sc.BareReceiptWrite {
		if s.markedUsed {
			return OpenMarkedAnswer{Kind: OpenMarkedRefused}
		}
		s.markedUsed = true
	}
	body := s.RecordedBody(OpenMarkedOutsideMarked, "")
	if s.bugRewriteMarkedBody {
		body = []byte(fmt.Sprintf("rewritten-marked:live-%d", seq))
	}
	return OpenMarkedAnswer{Kind: OpenMarkedOutsideMarked, Body: body}
}

func TestOpenMarkedTable_ConformantAdapter(t *testing.T) {
	RunOpenMarkedTable(t, OpenMarkedAdapter{
		Protocol:                 "conformant-marked",
		AllowsMarkedAfterOwn:     true,
		SupportsBareReceiptWrite: true,
		SupportsDiskMemoryBound:  true,
		DiskUnmarkedOutsideCount: 128,
		Setup: func(t *testing.T, sc OpenMarkedScenario) OpenMarkedSession {
			return &fakeOpenMarkedSess{sc: sc, usedOwn: make([]bool, sc.OwnCount), usedOwnRecorded: make([]bool, sc.OwnCount)}
		},
	})
	RunOpenMarkedTable(t, OpenMarkedAdapter{
		Protocol:                 "conformant-baseline-refuse",
		AllowsMarkedAfterOwn:     false,
		SupportsBareReceiptWrite: true,
		SupportsDiskMemoryBound:  true,
		DiskUnmarkedOutsideCount: 128,
		Setup: func(t *testing.T, sc OpenMarkedScenario) OpenMarkedSession {
			return &fakeOpenMarkedSess{sc: sc, usedOwn: make([]bool, sc.OwnCount), usedOwnRecorded: make([]bool, sc.OwnCount), bugRefuseAfterOwn: true}
		},
	})
}

func TestOpenMarkedTable_CatchesAllElevenBugClasses(t *testing.T) {
	cases := []struct {
		name    string
		wantSub string
		mut     func(s *fakeOpenMarkedSess)
	}{
		{"marked_before_own", "want own unspent row first", func(s *fakeOpenMarkedSess) { s.bugMarkedBeforeOwn = true }},
		{"refuse_after_own", "post-own call", func(s *fakeOpenMarkedSess) { s.bugRefuseAfterOwn = true }},
		{"repeat_spent_own_new_id", "want own=", func(s *fakeOpenMarkedSess) { s.bugRepeatSpentOwn = true }},
		{"repeat_spent_own_recorded_id", "preSpentDup=", func(s *fakeOpenMarkedSess) { s.bugRepeatRecordedOwnOnly = true }},
		{"leak_unmarked", "unmarked=", func(s *fakeOpenMarkedSess) { s.bugLeakUnmarked = true }},
		{"leak_small_non_bucket", "unmarked=", func(s *fakeOpenMarkedSess) { s.bugLeakSmallNonBucket = true }},
		{"consume_marked_bare_write", "M08_bare_receipt_write_marked_200c", func(s *fakeOpenMarkedSess) { s.bugConsumeMarkedWr = true }},
		{"peak_heap_spike_200c", "peak HeapAlloc growth", func(s *fakeOpenMarkedSess) { s.bugPeakHeapSpike = true }},
		{"retained_heap_leak_200c", "post-GC retained HeapAlloc growth", func(s *fakeOpenMarkedSess) { s.bugRetainedHeapLeak = true }},
		{"rewritten_own_answer_body", "answer body mismatch", func(s *fakeOpenMarkedSess) { s.bugRewriteOwnBody = true }},
		{"rewritten_marked_answer_body", "answer body mismatch", func(s *fakeOpenMarkedSess) { s.bugRewriteMarkedBody = true }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var failMu sync.Mutex
			var failMsgs []string
			runOpenMarkedTable(t, OpenMarkedAdapter{
				Protocol:                   "bug-" + tc.name,
				AllowsMarkedAfterOwn:       true,
				SupportsBareReceiptWrite:   true,
				SupportsDiskMemoryBound:    true,
				ConcurrentCallers:          32,
				DiskUnmarkedOutsideCount:   64,
				MaxPeakHeapGrowthBytes:     8 << 20,
				MaxRetainedHeapGrowthBytes: 4 << 20,
				Setup: func(t *testing.T, sc OpenMarkedScenario) OpenMarkedSession {
					s := &fakeOpenMarkedSess{sc: sc, usedOwn: make([]bool, sc.OwnCount), usedOwnRecorded: make([]bool, sc.OwnCount)}
					tc.mut(s)
					return s
				},
			}, func(_ testing.TB, format string, args ...any) {
				failMu.Lock()
				failMsgs = append(failMsgs, fmt.Sprintf(format, args...))
				failMu.Unlock()
			})
			if len(failMsgs) == 0 {
				t.Fatalf("RunOpenMarkedTable failed to catch bug class %s", tc.name)
			}
			joined := strings.Join(failMsgs, "\n")
			if !strings.Contains(joined, tc.wantSub) {
				t.Fatalf("bug class %s failures did not contain %q:\n%s", tc.name, tc.wantSub, joined)
			}
			t.Logf("caught %s with %d table failures (first: %s)", tc.name, len(failMsgs), failMsgs[0])
		})
	}
}
