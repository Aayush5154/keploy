package mocknoise

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/util"
	"go.keploy.io/server/v3/pkg/models"
)

const (
	// maxDeliveredFakesCount bounds how many distinct fake literals are indexed
	// per open test so large answers cannot grow memory unboundedly.
	maxDeliveredFakesCount = 256
	// maxDeliveredFakesBytes bounds total indexed literal bytes per open test.
	maxDeliveredFakesBytes = 32 << 10
	// minDeliveredFakeSubstringLen prevents short tokens (e.g. "cust", "user",
	// "1001") from matching unrelated identifiers via substring search. Exact
	// matches, case-insensitive exact matches, and SHA-256 hex hashes apply to
	// all literal lengths.
	minDeliveredFakeSubstringLen = 6
)

// DeliveredFakes tracks fake personal-data values delivered to the currently
// open test by masked dependency answers, so subsequent calls in the same test
// can recognize the delivered fake (plain, lower-cased, SHA-256 hex, or
// URL-encoded/embedded) without disabling exact matching.
//
// All methods are safe for concurrent use and nil-receiver safe.
type DeliveredFakes struct {
	hasAny atomic.Bool

	mu         sync.RWMutex
	exact      map[string]struct{}
	lower      map[string]struct{}
	sha256Hex  map[string]struct{}
	literals   []string
	lowerLits  []string
	hashes     []string
	totalBytes int
	hasLegacy  bool
	overflow   bool
}

// NewDeliveredFakes returns an empty DeliveredFakes tracker.
func NewDeliveredFakes() *DeliveredFakes {
	return &DeliveredFakes{}
}

// HasAny reports whether at least one masked answer was delivered in this scope.
// O(1) lock-free.
func (d *DeliveredFakes) HasAny() bool {
	return d != nil && d.hasAny.Load()
}

// HasLegacy reports whether a delivered masked answer carried no literal
// patterns in Mock.Noise (for example a legacy field-list-only recording).
func (d *DeliveredFakes) HasLegacy() bool {
	if d == nil || !d.hasAny.Load() {
		return false
	}
	d.mu.RLock()
	v := d.hasLegacy
	d.mu.RUnlock()
	return v
}

// AddFromMock extracts fake literal values from a served mock whose answer
// carries masked personal-data values and records them (plus lower-cased and
// SHA-256 hex forms) for the current test scope. Returns true if m carried
// masked values.
func (d *DeliveredFakes) AddFromMock(m *models.Mock) bool {
	if d == nil || m == nil || !models.MockHasPIIMaskedValues(m) {
		return false
	}
	var lits []string
	for _, pat := range m.Noise {
		if lit, ok := extractAnchoredLiteral(pat); ok && lit != "" {
			lits = append(lits, lit)
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(lits) == 0 {
		d.hasLegacy = true
		d.hasAny.Store(true)
		return true
	}
	for _, lit := range lits {
		d.addLiteralLocked(lit)
	}
	d.hasAny.Store(true)
	return true
}

// AddLiteral records a single delivered fake literal directly (used when
// merging or testing).
func (d *DeliveredFakes) AddLiteral(lit string) {
	if d == nil || lit == "" {
		return
	}
	d.mu.Lock()
	d.addLiteralLocked(lit)
	d.hasAny.Store(true)
	d.mu.Unlock()
}

func (d *DeliveredFakes) addLiteralLocked(lit string) {
	if lit == "" {
		return
	}
	if d.exact == nil {
		d.exact = make(map[string]struct{}, 8)
		d.lower = make(map[string]struct{}, 8)
		d.sha256Hex = make(map[string]struct{}, 16)
	}
	if _, dup := d.exact[lit]; dup {
		return
	}
	if len(d.exact) >= maxDeliveredFakesCount || d.totalBytes+len(lit) > maxDeliveredFakesBytes {
		d.overflow = true
		return
	}
	d.exact[lit] = struct{}{}
	d.totalBytes += len(lit)
	low := strings.ToLower(lit)
	d.lower[low] = struct{}{}

	rawSum := sha256.Sum256([]byte(lit))
	rawHex := hex.EncodeToString(rawSum[:])
	d.addHashLocked(rawHex)

	if low != lit {
		lowSum := sha256.Sum256([]byte(low))
		lowHex := hex.EncodeToString(lowSum[:])
		d.addHashLocked(lowHex)
	}

	if len(lit) >= minDeliveredFakeSubstringLen {
		d.literals = append(d.literals, lit)
		d.lowerLits = append(d.lowerLits, low)
	}
}

func (d *DeliveredFakes) addHashLocked(h string) {
	if _, dup := d.sha256Hex[h]; dup {
		return
	}
	d.sha256Hex[h] = struct{}{}
	d.hashes = append(d.hashes, h)
}

// Merge copies all literals and legacy/overflow markers from other into d.
func (d *DeliveredFakes) Merge(other *DeliveredFakes) {
	if d == nil || other == nil || !other.HasAny() {
		return
	}
	other.mu.RLock()
	lits := make([]string, 0, len(other.exact))
	for k := range other.exact {
		lits = append(lits, k)
	}
	legacy := other.hasLegacy
	overflow := other.overflow
	other.mu.RUnlock()

	d.mu.Lock()
	for _, lit := range lits {
		d.addLiteralLocked(lit)
	}
	if legacy {
		d.hasLegacy = true
	}
	if overflow {
		d.overflow = true
	}
	d.hasAny.Store(true)
	d.mu.Unlock()
}

// ContainsLiveFake reports whether liveVal matches or embeds a fake value
// delivered to this test (exact, lower-cased, SHA-256 hex of exact/lower-cased,
// or URL query/path-unescaped form).
func (d *DeliveredFakes) ContainsLiveFake(liveVal string) bool {
	if d == nil || !d.hasAny.Load() || liveVal == "" {
		return false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.exact) == 0 {
		return false
	}
	if d.matchesCandidateLocked(liveVal) {
		return true
	}
	if strings.ContainsAny(liveVal, "%+") {
		if q, err := url.QueryUnescape(liveVal); err == nil && q != liveVal && d.matchesCandidateLocked(q) {
			return true
		}
		if p, err := url.PathUnescape(liveVal); err == nil && p != liveVal && d.matchesCandidateLocked(p) {
			return true
		}
	}
	return false
}

func (d *DeliveredFakes) matchesCandidateLocked(s string) bool {
	if s == "" {
		return false
	}
	if _, ok := d.exact[s]; ok {
		return true
	}
	low := strings.ToLower(s)
	if _, ok := d.lower[low]; ok {
		return true
	}
	if len(low) == 64 {
		if _, ok := d.sha256Hex[low]; ok {
			return true
		}
	}
	if len(s) >= minDeliveredFakeSubstringLen {
		for _, lit := range d.literals {
			if strings.Contains(s, lit) {
				return true
			}
		}
		for _, ll := range d.lowerLits {
			if strings.Contains(low, ll) {
				return true
			}
		}
	}
	if len(low) >= 64 {
		for _, h := range d.hashes {
			if strings.Contains(low, h) {
				return true
			}
		}
	}
	return false
}

// MatchDiff reports whether a difference between recVal and liveVal is
// explained either because liveVal contains a fake delivered to this test or
// because recVal on recMock is itself a recorded fake value.
func (d *DeliveredFakes) MatchDiff(recVal, liveVal string, recMock *models.Mock) bool {
	if d != nil && d.ContainsLiveFake(liveVal) {
		return true
	}
	return MockMatchesRecordedFake(recMock, recVal)
}

// MockMatchesRecordedFake reports whether recVal on m matches a recorded fake
// pattern carried in m.Noise (anchored exact literal, URL-unescaped, embedded
// literal, or regex pattern).
func MockMatchesRecordedFake(m *models.Mock, recVal string) bool {
	if m == nil || len(m.Noise) == 0 || recVal == "" {
		return false
	}
	candidates := make([]string, 1, 3)
	candidates[0] = recVal
	if strings.ContainsAny(recVal, "%+") {
		if q, err := url.QueryUnescape(recVal); err == nil && q != recVal {
			candidates = append(candidates, q)
		}
		if p, err := url.PathUnescape(recVal); err == nil && p != recVal {
			candidates = append(candidates, p)
		}
	}
	var regexPats []string
	for _, pat := range m.Noise {
		if strings.TrimSpace(pat) == "" {
			continue
		}
		if lit, ok := extractAnchoredLiteral(pat); ok {
			lowLit := strings.ToLower(lit)
			for _, c := range candidates {
				if c == lit || strings.EqualFold(c, lit) {
					return true
				}
				if len(lit) >= minDeliveredFakeSubstringLen &&
					(strings.Contains(c, lit) || strings.Contains(strings.ToLower(c), lowLit)) {
					return true
				}
			}
			continue
		}
		regexPats = append(regexPats, pat)
	}
	if len(regexPats) > 0 {
		nc := util.NewNoiseChecker(regexPats)
		for _, c := range candidates {
			if nc.IsNoisy(c) || nc.IsNoisyWithin(c) {
				return true
			}
		}
	}
	return false
}
