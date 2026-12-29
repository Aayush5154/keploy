package fastpathtest

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// OpenMarkedKind classifies the outcome of a single replay call in the shared
// open-test marked-outside table test.
type OpenMarkedKind int

const (
	// OpenMarkedRefused indicates the matcher refused the call (no match).
	OpenMarkedRefused OpenMarkedKind = iota
	// OpenMarkedOwn indicates one of the open test's own recordings answered.
	// OwnKey must identify which own recording answered (e.g. "own-0".."own-4").
	OpenMarkedOwn
	// OpenMarkedOutsideMarked indicates a noise-marked outside recording
	// answered.
	OpenMarkedOutsideMarked
	// OpenMarkedOutsideUnmarked indicates an unmarked outside recording leaked
	// an answer (always illegal in every row of the table).
	OpenMarkedOutsideUnmarked
	// OpenMarkedOther indicates an unexpected transport/protocol error or
	// unclassified response (always illegal).
	OpenMarkedOther
)

// String returns a concise name for k.
func (k OpenMarkedKind) String() string {
	switch k {
	case OpenMarkedRefused:
		return "refused"
	case OpenMarkedOwn:
		return "own"
	case OpenMarkedOutsideMarked:
		return "marked_outside"
	case OpenMarkedOutsideUnmarked:
		return "unmarked_outside"
	default:
		return "other"
	}
}

// OpenMarkedAnswer is the classified answer returned by an adapter for one
// live replay call.
type OpenMarkedAnswer struct {
	Kind   OpenMarkedKind
	OwnKey string
	// Body holds the exact wire/response bytes delivered for this call.
	// Required on every OpenMarkedOwn and OpenMarkedOutsideMarked answer; the
	// harness verifies byte-for-byte equality with sess.RecordedBody(Kind, OwnKey)
	// so response-rewriting regressions (INBOX 01:41 #4) always fail RED.
	Body   []byte
	Detail string
}

// OpenMarkedScenario describes the recording fixture an adapter must construct
// for one table row.
type OpenMarkedScenario struct {
	// HasMarkedOutside is true when the outside pool includes at least one
	// noise-marked recording eligible for new IDs, and false for unmarked
	// control rows.
	HasMarkedOutside bool
	// UnmarkedOutsideCount is the number of unmarked outside recordings in the
	// outside pool. Large values (e.g. 64 or 300) exercise indexed/bucket fast
	// paths; small values (e.g. 2) exercise non-bucket fallback paths; disk
	// memory-bound rows (M10) default to 4,200 (>4,096 off-heap deferral).
	UnmarkedOutsideCount int
	// BareReceiptWrite is false for reads/lookups and true for bare-receipt
	// writes (no entity data in response).
	BareReceiptWrite bool
	// DiskBacked is true on M10_200c_disk_peak_memory_bound so adapters stage
	// the large outside cohort in DiskMocks + ExactPoolWindow (with list or
	// numeric-ID payload shape where applicable) to enforce the 200-caller
	// peak memory bound under concurrent off-heap streaming.
	DiskBacked bool
	// OwnCount is the number of distinct unspent own recordings in the open
	// test (always 5 in the standard table).
	OwnCount int
}

// OpenMarkedSession executes replay calls against one open-test fixture.
// CallNewID and RecordedBody must be safe for concurrent invocation by 200
// goroutines.
type OpenMarkedSession interface {
	// CallNewID sends a live call carrying a brand-new, never-recorded ID
	// derived from seq (1-based, unique per call in the row).
	CallNewID(seq int) OpenMarkedAnswer
	// CallRecordedOwn sends a live call carrying the exact recorded ID of
	// ownIdx (0 <= ownIdx < OwnCount) to pre-consume that own recording before
	// a burst.
	CallRecordedOwn(ownIdx int) OpenMarkedAnswer
	// RecordedBody returns the exact recorded response bytes for an answered
	// OpenMarkedOwn (identified by ownKey) or OpenMarkedOutsideMarked call.
	// Must return a non-empty slice so byte-for-byte body verification cannot
	// pass vacuously (INBOX 01:41 #4).
	RecordedBody(kind OpenMarkedKind, ownKey string) []byte
}

// OpenMarkedAdapter plugs one protocol parser's real matcher path into the
// shared open-test marked-outside table test.
type OpenMarkedAdapter struct {
	// Protocol names the protocol under test (used in diagnostics only).
	Protocol string
	// AllowsMarkedAfterOwn reports whether callers after the open test's own
	// unspent recordings must receive the noise-marked outside recording (true)
	// or be refused when matching the baseline behavior (false).
	AllowsMarkedAfterOwn bool
	// SupportsBareReceiptWrite enables the M08 bare-receipt write row.
	SupportsBareReceiptWrite bool
	// SupportsDiskMemoryBound enables the M10 disk-backed >4,096 outside cohort
	// 200-caller peak memory bound row.
	SupportsDiskMemoryBound bool
	// ConcurrentCallers overrides the burst size when > 0 (defaults to 200).
	ConcurrentCallers int
	// LargeUnmarkedOutsideCount overrides the unmarked outside pool size used
	// to cross the protocol's indexed/bucket fast-path threshold (defaults to
	// 64; protocols with a higher bucket threshold such as HTTP/1.1's 256
	// should set 300).
	LargeUnmarkedOutsideCount int
	// DiskUnmarkedOutsideCount overrides the outside pool size in M10 when > 0
	// (defaults to 4,200 to exceed the 4,096 off-heap deferral threshold).
	DiskUnmarkedOutsideCount int
	// MaxPeakHeapGrowthBytes caps sampled live HeapAlloc growth during any
	// 200-caller burst above the post-setup baseline (defaults to 64 MiB).
	MaxPeakHeapGrowthBytes uint64
	// MaxRetainedHeapGrowthBytes caps post-GC retained HeapAlloc growth after
	// any 200-caller burst above the post-setup baseline (defaults to 16 MiB).
	MaxRetainedHeapGrowthBytes uint64
	// MemSampleInterval overrides the HeapAlloc sampling interval during
	// 200-caller bursts (defaults to 5 ms).
	MemSampleInterval time.Duration
	// Setup creates a fresh open-test environment matching sc.
	Setup func(t *testing.T, sc OpenMarkedScenario) OpenMarkedSession
}

// OpenMarkedRowResult summarizes one executed table row.
type OpenMarkedRowResult struct {
	Row              string
	OwnTotal         int
	OwnDistinct      int
	OwnDup           int
	PreSpentDup      int
	BodyMismatch     int
	Marked           int
	Refused          int
	Unmarked         int
	Other            int
	BaselineLiveMB   float64
	PeakLiveMB       float64
	PeakGrowthMB     float64
	FinalLiveMB      float64
	RetainedGrowthMB float64
	Duration         time.Duration
	FirstDetail      string
}

const (
	defaultOpenMarkedOwnCount          = 5
	defaultOpenMarkedCallers           = 200
	defaultOpenMarkedLargeUnmarked     = 64
	defaultOpenMarkedDiskUnmarked      = 4200
	smallOpenMarkedUnmarked            = 2
	defaultOpenMarkedMaxPeakHeapBytes  = 64 << 20
	defaultOpenMarkedMaxRetainedBytes  = 16 << 20
	defaultOpenMarkedMemSampleInterval = 5 * time.Millisecond
)

// OpenMarkedUUID returns a deterministic, high-entropy RFC-4122 version-4 UUID
// scoped by bucket and seq, so protocol adapters can mint distinct own,
// outside-unmarked, outside-marked, and live new IDs that satisfy strict
// UUID-entropy classifiers with zero collisions.
func OpenMarkedUUID(bucket, seq int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("keploy-open-marked:%d:%d", bucket, seq)))
	sum[6] = (sum[6] & 0x0f) | 0x40 // RFC-4122 version 4
	sum[8] = (sum[8] & 0x3f) | 0x80 // RFC-4122 variant 1
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
}

func readPostGCHeapAlloc() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

func heapGrowthBytes(cur, base uint64) uint64 {
	if cur <= base {
		return 0
	}
	return cur - base
}

// RunOpenMarkedTable runs the shared open-test marked-outside regression table
// against adapter:
//   - M01: 1 caller, 5 new IDs with marked outside -> 5 distinct own first.
//   - M02: 1 caller, 8 new IDs with marked outside -> 5 own then 3 marked
//     (or refused when !AllowsMarkedAfterOwn), 0 spent-own repeats.
//   - M03: 200 concurrent callers with new IDs + marked outside -> 5 distinct
//     own (once each) + 195 marked (never consumed) [or 195 refused] + peak
//     and retained heap bounds.
//   - M04: own-0 pre-spent by a new ID, then 200 concurrent callers with new
//     IDs -> pre-spent own row NEVER repeats, 4 remaining own + 196 marked
//     [or 196 refused] + peak/retained heap bounds.
//   - M05: own-0 pre-spent by its own recorded ID, then 200 concurrent callers
//     with new IDs -> own-0 NEVER repeats for a new ID, 4 remaining own + 196
//     marked [or 196 refused] + peak/retained heap bounds.
//   - M06: unmarked control, 200 concurrent callers with new IDs -> 5 distinct
//     own + 195 refused (0 unmarked leaks, 0 spent-own repeats) + heap bounds.
//   - M07: unmarked control, own-0 pre-spent by its own recorded ID, then 200
//     concurrent callers with new IDs -> 4 remaining own + 196 refused (0 own-0
//     repeats, 0 leaks) + heap bounds.
//   - M08: bare-receipt write (when SupportsBareReceiptWrite), 200 concurrent
//     callers with new IDs + marked outside -> 5 distinct own + 195 marked
//     (never consumed) [or 195 refused] + heap bounds.
//   - M09: small non-bucket outside pool (UnmarkedOutsideCount=2), 200
//     concurrent callers with new IDs + marked outside -> 5 distinct own + 195
//     marked [or 195 refused], 0 unmarked leaks + heap bounds.
//   - M10: disk-backed >4,096 outside cohort (when SupportsDiskMemoryBound),
//     200 concurrent callers with new IDs -> 5 distinct own + 195 refused,
//     peak HeapAlloc growth <= MaxPeakHeapGrowthBytes and post-GC retained
//     growth <= MaxRetainedHeapGrowthBytes.
func RunOpenMarkedTable(t *testing.T, adapter OpenMarkedAdapter) {
	t.Helper()
	runOpenMarkedTable(t, adapter, func(tb testing.TB, format string, args ...any) {
		tb.Helper()
		tb.Errorf(format, args...)
	})
}

func runOpenMarkedTable(t *testing.T, adapter OpenMarkedAdapter, reportErr func(tb testing.TB, format string, args ...any)) {
	t.Helper()
	if adapter.Setup == nil {
		t.Fatalf("OpenMarkedAdapter(%q): Setup is nil", adapter.Protocol)
	}
	ownN := defaultOpenMarkedOwnCount
	concN := adapter.ConcurrentCallers
	if concN <= ownN {
		concN = defaultOpenMarkedCallers
	}
	largeUnmarked := adapter.LargeUnmarkedOutsideCount
	if largeUnmarked <= 0 {
		largeUnmarked = defaultOpenMarkedLargeUnmarked
	}
	diskUnmarked := adapter.DiskUnmarkedOutsideCount
	if diskUnmarked <= 0 {
		diskUnmarked = defaultOpenMarkedDiskUnmarked
	}
	maxPeakBytes := adapter.MaxPeakHeapGrowthBytes
	if maxPeakBytes == 0 {
		maxPeakBytes = defaultOpenMarkedMaxPeakHeapBytes
	}
	maxRetainedBytes := adapter.MaxRetainedHeapGrowthBytes
	if maxRetainedBytes == 0 {
		maxRetainedBytes = defaultOpenMarkedMaxRetainedBytes
	}
	sampleEvery := adapter.MemSampleInterval
	if sampleEvery <= 0 {
		sampleEvery = defaultOpenMarkedMemSampleInterval
	}

	afterOwnWant := func(markedFixture bool, count int) (wantMarked, wantRefused int) {
		if markedFixture && adapter.AllowsMarkedAfterOwn {
			return count, 0
		}
		return 0, count
	}

	// checkBody enforces INBOX 01:41 #4: every own or marked answer must match
	// the recorded response bytes byte-for-byte (never rewritten to echo live
	// request IDs, and never vacuously empty).
	checkBody := func(sess OpenMarkedSession, ans OpenMarkedAnswer) string {
		if ans.Kind != OpenMarkedOwn && ans.Kind != OpenMarkedOutsideMarked {
			return ""
		}
		want := sess.RecordedBody(ans.Kind, ans.OwnKey)
		if len(want) == 0 {
			return fmt.Sprintf("RecordedBody(%s, %q) is empty (vacuous body check forbidden)", ans.Kind, ans.OwnKey)
		}
		if !bytes.Equal(ans.Body, want) {
			return fmt.Sprintf("answer body mismatch for %s/%q: got %q, want recorded %q", ans.Kind, ans.OwnKey, string(ans.Body), string(want))
		}
		return ""
	}

	runBurst := func(t *testing.T, row string, sess OpenMarkedSession, callers int, startSeq int, forbiddenOwn string, wantOwn, wantMarked, wantRefused int) OpenMarkedRowResult {
		t.Helper()
		var (
			wg        sync.WaitGroup
			mu        sync.Mutex
			ownCounts = make(map[string]int, ownN)
			markedN   atomic.Int32
			refusedN  atomic.Int32
			unmarkedN atomic.Int32
			otherN    atomic.Int32
			preDupN   atomic.Int32
			bodyBadN  atomic.Int32
			firstBad  = make(chan string, 1)
		)
		noteBad := func(msg string) {
			select {
			case firstBad <- msg:
			default:
			}
		}

		baseline := readPostGCHeapAlloc()
		var peakHeap atomic.Uint64
		peakHeap.Store(baseline)

		stopSample := make(chan struct{})
		sampleDone := make(chan struct{})
		go func() {
			defer close(sampleDone)
			tk := time.NewTicker(sampleEvery)
			defer tk.Stop()
			var ms runtime.MemStats
			for {
				select {
				case <-stopSample:
					return
				case <-tk.C:
					runtime.ReadMemStats(&ms)
					for {
						prev := peakHeap.Load()
						if ms.HeapAlloc <= prev {
							break
						}
						if peakHeap.CompareAndSwap(prev, ms.HeapAlloc) {
							break
						}
					}
				}
			}
		}()

		startWall := time.Now()
		start := make(chan struct{})
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				ans := sess.CallNewID(startSeq + idx)
				switch ans.Kind {
				case OpenMarkedOwn:
					key := ans.OwnKey
					if key == "" {
						otherN.Add(1)
						noteBad(fmt.Sprintf("caller %d returned OpenMarkedOwn with empty OwnKey (%s)", idx, ans.Detail))
						return
					}
					if forbiddenOwn != "" && key == forbiddenOwn {
						preDupN.Add(1)
						noteBad(fmt.Sprintf("caller %d REPEATED pre-spent own row %q (%s)", idx, key, ans.Detail))
						return
					}
					if bErr := checkBody(sess, ans); bErr != "" {
						bodyBadN.Add(1)
						noteBad(fmt.Sprintf("caller %d %s", idx, bErr))
					}
					mu.Lock()
					ownCounts[key]++
					mu.Unlock()
				case OpenMarkedOutsideMarked:
					if bErr := checkBody(sess, ans); bErr != "" {
						bodyBadN.Add(1)
						noteBad(fmt.Sprintf("caller %d %s", idx, bErr))
					}
					markedN.Add(1)
				case OpenMarkedRefused:
					refusedN.Add(1)
				case OpenMarkedOutsideUnmarked:
					unmarkedN.Add(1)
					noteBad(fmt.Sprintf("caller %d LEAKED unmarked outside row (%s)", idx, ans.Detail))
				default:
					otherN.Add(1)
					noteBad(fmt.Sprintf("caller %d unexpected answer kind=%s (%s)", idx, ans.Kind, ans.Detail))
				}
			}(i)
		}
		close(start)
		wg.Wait()
		wall := time.Since(startWall)

		close(stopSample)
		<-sampleDone

		var preGC runtime.MemStats
		runtime.ReadMemStats(&preGC)
		if preGC.HeapAlloc > peakHeap.Load() {
			peakHeap.Store(preGC.HeapAlloc)
		}
		finalLive := readPostGCHeapAlloc()
		// Keep sess (and its MockManager / parser caches) alive across GC so
		// retained per-store leaks are measured honestly.
		runtime.KeepAlive(sess)
		peak := peakHeap.Load()
		if finalLive > peak {
			peak = finalLive
		}
		peakGrowth := heapGrowthBytes(peak, baseline)
		retainedGrowth := heapGrowthBytes(finalLive, baseline)

		ownTotal := 0
		ownDup := 0
		for k, cnt := range ownCounts {
			ownTotal += cnt
			if cnt > 1 {
				ownDup += cnt - 1
				noteBad(fmt.Sprintf("DUPLICATE own row %q served %dx", k, cnt))
			}
		}
		detail := ""
		select {
		case detail = <-firstBad:
		default:
		}
		res := OpenMarkedRowResult{
			Row:              row,
			OwnTotal:         ownTotal,
			OwnDistinct:      len(ownCounts),
			OwnDup:           ownDup,
			PreSpentDup:      int(preDupN.Load()),
			BodyMismatch:     int(bodyBadN.Load()),
			Marked:           int(markedN.Load()),
			Refused:          int(refusedN.Load()),
			Unmarked:         int(unmarkedN.Load()),
			Other:            int(otherN.Load()),
			BaselineLiveMB:   float64(baseline) / (1 << 20),
			PeakLiveMB:       float64(peak) / (1 << 20),
			PeakGrowthMB:     float64(peakGrowth) / (1 << 20),
			FinalLiveMB:      float64(finalLive) / (1 << 20),
			RetainedGrowthMB: float64(retainedGrowth) / (1 << 20),
			Duration:         wall,
			FirstDetail:      detail,
		}
		t.Logf("[%s/%s] own=%d/%d marked=%d ref=%d unmarked=%d bodyBad=%d base=%.2fMiB peak=%.2fMiB(+%.2fMiB) final=%.2fMiB(+%.2fMiB) wall=%s",
			adapter.Protocol, row, res.OwnTotal, res.OwnDistinct, res.Marked, res.Refused, res.Unmarked, res.BodyMismatch,
			res.BaselineLiveMB, res.PeakLiveMB, res.PeakGrowthMB, res.FinalLiveMB, res.RetainedGrowthMB,
			res.Duration.Round(time.Millisecond))

		if res.OwnTotal != wantOwn || res.OwnDistinct != wantOwn || res.OwnDup != 0 ||
			res.PreSpentDup != 0 || res.BodyMismatch != 0 || res.Marked != wantMarked || res.Refused != wantRefused ||
			res.Unmarked != 0 || res.Other != 0 {
			reportErr(t, "[%s/%s] want own=%d (distinct=%d dup=0 preSpentDup=0 bodyBad=0) marked=%d ref=%d unmarked=0 other=0; got own=%d (distinct=%d dup=%d preSpentDup=%d bodyBad=%d) marked=%d ref=%d unmarked=%d other=%d detail=%s",
				adapter.Protocol, row,
				wantOwn, wantOwn, wantMarked, wantRefused,
				res.OwnTotal, res.OwnDistinct, res.OwnDup, res.PreSpentDup, res.BodyMismatch,
				res.Marked, res.Refused, res.Unmarked, res.Other, res.FirstDetail)
		}
		if peakGrowth > maxPeakBytes {
			reportErr(t, "[%s/%s] %d-caller peak HeapAlloc growth %.2f MiB exceeded limit %.2f MiB (base=%.2f MiB peak=%.2f MiB)",
				adapter.Protocol, row, callers, res.PeakGrowthMB, float64(maxPeakBytes)/(1<<20), res.BaselineLiveMB, res.PeakLiveMB)
		}
		if retainedGrowth > maxRetainedBytes {
			reportErr(t, "[%s/%s] %d-caller post-GC retained HeapAlloc growth %.2f MiB exceeded limit %.2f MiB (base=%.2f MiB final=%.2f MiB)",
				adapter.Protocol, row, callers, res.RetainedGrowthMB, float64(maxRetainedBytes)/(1<<20), res.BaselineLiveMB, res.FinalLiveMB)
		}
		return res
	}

	t.Run("M01_1c_5_own_first", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: true, UnmarkedOutsideCount: largeUnmarked, OwnCount: ownN})
		seen := make(map[string]int, ownN)
		for i := 1; i <= ownN; i++ {
			ans := sess.CallNewID(i)
			if ans.Kind != OpenMarkedOwn || ans.OwnKey == "" {
				reportErr(t, "[%s/M01] call %d/%d want own unspent row first, got kind=%s key=%q detail=%s",
					adapter.Protocol, i, ownN, ans.Kind, ans.OwnKey, ans.Detail)
				return
			}
			if bErr := checkBody(sess, ans); bErr != "" {
				reportErr(t, "[%s/M01] call %d/%d %s", adapter.Protocol, i, ownN, bErr)
				return
			}
			if seen[ans.OwnKey] > 0 {
				reportErr(t, "[%s/M01] call %d/%d DUPLICATE own row %q (served before all %d unspent own rows used)",
					adapter.Protocol, i, ownN, ans.OwnKey, ownN)
				return
			}
			seen[ans.OwnKey]++
		}
	})

	t.Run("M02_1c_8_own_then_marked", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: true, UnmarkedOutsideCount: largeUnmarked, OwnCount: ownN})
		seen := make(map[string]int, ownN)
		for i := 1; i <= ownN; i++ {
			ans := sess.CallNewID(i)
			if ans.Kind != OpenMarkedOwn || ans.OwnKey == "" || seen[ans.OwnKey] > 0 {
				reportErr(t, "[%s/M02] call %d/%d want distinct own unspent row, got kind=%s key=%q seen=%d detail=%s",
					adapter.Protocol, i, ownN, ans.Kind, ans.OwnKey, seen[ans.OwnKey], ans.Detail)
				return
			}
			if bErr := checkBody(sess, ans); bErr != "" {
				reportErr(t, "[%s/M02] call %d/%d %s", adapter.Protocol, i, ownN, bErr)
				return
			}
			seen[ans.OwnKey]++
		}
		wantKind := OpenMarkedRefused
		if adapter.AllowsMarkedAfterOwn {
			wantKind = OpenMarkedOutsideMarked
		}
		for i := ownN + 1; i <= ownN+3; i++ {
			ans := sess.CallNewID(i)
			if ans.Kind != wantKind {
				reportErr(t, "[%s/M02] post-own call %d want %s (never repeat spent own row), got kind=%s key=%q detail=%s",
					adapter.Protocol, i, wantKind, ans.Kind, ans.OwnKey, ans.Detail)
				return
			}
			if bErr := checkBody(sess, ans); bErr != "" {
				reportErr(t, "[%s/M02] post-own call %d %s", adapter.Protocol, i, bErr)
				return
			}
		}
	})

	t.Run("M03_200c_own_then_marked", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: true, UnmarkedOutsideCount: largeUnmarked, OwnCount: ownN})
		wm, wr := afterOwnWant(true, concN-ownN)
		runBurst(t, "M03_200c_own_then_marked", sess, concN, 1, "", ownN, wm, wr)
	})

	t.Run("M04_200c_prespent_own0_new_id", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: true, UnmarkedOutsideCount: largeUnmarked, OwnCount: ownN})
		pre := sess.CallNewID(1)
		if pre.Kind != OpenMarkedOwn || pre.OwnKey == "" {
			reportErr(t, "[%s/M04] pre-call with new ID want own row, got kind=%s key=%q detail=%s",
				adapter.Protocol, pre.Kind, pre.OwnKey, pre.Detail)
			return
		}
		if bErr := checkBody(sess, pre); bErr != "" {
			reportErr(t, "[%s/M04] pre-call %s", adapter.Protocol, bErr)
			return
		}
		wm, wr := afterOwnWant(true, concN-(ownN-1))
		runBurst(t, "M04_200c_prespent_own0_new_id", sess, concN, 2, pre.OwnKey, ownN-1, wm, wr)
	})

	t.Run("M05_200c_prespent_own0_recorded_id", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: true, UnmarkedOutsideCount: largeUnmarked, OwnCount: ownN})
		pre := sess.CallRecordedOwn(0)
		if pre.Kind != OpenMarkedOwn || pre.OwnKey == "" {
			reportErr(t, "[%s/M05] pre-call with recorded own-0 ID want own row, got kind=%s key=%q detail=%s",
				adapter.Protocol, pre.Kind, pre.OwnKey, pre.Detail)
			return
		}
		if bErr := checkBody(sess, pre); bErr != "" {
			reportErr(t, "[%s/M05] pre-call %s", adapter.Protocol, bErr)
			return
		}
		wm, wr := afterOwnWant(true, concN-(ownN-1))
		runBurst(t, "M05_200c_prespent_own0_recorded_id", sess, concN, 1, pre.OwnKey, ownN-1, wm, wr)
	})

	t.Run("M06_unmarked_200c_refuses_195", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: false, UnmarkedOutsideCount: largeUnmarked, OwnCount: ownN})
		runBurst(t, "M06_unmarked_200c_refuses_195", sess, concN, 1, "", ownN, 0, concN-ownN)
	})

	t.Run("M07_unmarked_prespent_own0_recorded_id_refuses_196", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: false, UnmarkedOutsideCount: largeUnmarked, OwnCount: ownN})
		pre := sess.CallRecordedOwn(0)
		if pre.Kind != OpenMarkedOwn || pre.OwnKey == "" {
			reportErr(t, "[%s/M07] pre-call with recorded own-0 ID want own row, got kind=%s key=%q detail=%s",
				adapter.Protocol, pre.Kind, pre.OwnKey, pre.Detail)
			return
		}
		if bErr := checkBody(sess, pre); bErr != "" {
			reportErr(t, "[%s/M07] pre-call %s", adapter.Protocol, bErr)
			return
		}
		runBurst(t, "M07_unmarked_prespent_own0_recorded_id_refuses_196", sess, concN, 1, pre.OwnKey, ownN-1, 0, concN-(ownN-1))
	})

	if adapter.SupportsBareReceiptWrite {
		t.Run("M08_bare_receipt_write_marked_200c", func(t *testing.T) {
			sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: true, UnmarkedOutsideCount: largeUnmarked, BareReceiptWrite: true, OwnCount: ownN})
			wm, wr := afterOwnWant(true, concN-ownN)
			runBurst(t, "M08_bare_receipt_write_marked_200c", sess, concN, 1, "", ownN, wm, wr)
		})
	}

	t.Run("M09_small_non_bucket_200c_marked", func(t *testing.T) {
		sess := adapter.Setup(t, OpenMarkedScenario{HasMarkedOutside: true, UnmarkedOutsideCount: smallOpenMarkedUnmarked, OwnCount: ownN})
		wm, wr := afterOwnWant(true, concN-ownN)
		runBurst(t, "M09_small_non_bucket_200c_marked", sess, concN, 1, "", ownN, wm, wr)
	})

	if adapter.SupportsDiskMemoryBound {
		t.Run("M10_200c_disk_peak_memory_bound", func(t *testing.T) {
			sess := adapter.Setup(t, OpenMarkedScenario{
				HasMarkedOutside:     false,
				UnmarkedOutsideCount: diskUnmarked,
				DiskBacked:           true,
				OwnCount:             ownN,
			})
			runBurst(t, "M10_200c_disk_peak_memory_bound", sess, concN, 1, "", ownN, 0, concN-ownN)
		})
	}
}
