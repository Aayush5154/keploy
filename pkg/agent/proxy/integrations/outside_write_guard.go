package integrations

import "go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"

// OutsideWriteDiff describes one difference observed between a live write and
// a candidate outside-of-test recording, carrying the dynamicval judge result
// so every protocol uses one shared definition of "changed".
//
// Changed (causes a used data-bearing outside write to be refused):
//   - VerdictDifferent
//   - VerdictUnclear (when neither MarkedOrMasked nor ListOrderOnly)
//   - VerdictAppMinted with a new app-made id/token (Kind != KindTimestamp)
//
// NOT changed (allowed to reuse like released Keploy):
//   - A moved timestamp (VerdictAppMinted with KindTimestamp)
//   - A marked or masked field (MarkedOrMasked)
//   - List-order-only difference (ListOrderOnly)
type OutsideWriteDiff struct {
	Verdict        dynamicval.Verdict
	Kind           dynamicval.Kind
	MarkedOrMasked bool
	ListOrderOnly  bool
}

// IsOutsideWriteDiffChanged reports whether diff counts as a real request
// change for outside-of-test used-write reuse.
//
// A moved timestamp, a marked or masked field, and list-order-only
// differences are not considered changed. Any VerdictDifferent,
// VerdictUnclear, or new app-made id/token is considered changed.
func IsOutsideWriteDiffChanged(diff OutsideWriteDiff) bool {
	if diff.MarkedOrMasked || diff.ListOrderOnly {
		return false
	}
	if diff.Verdict == dynamicval.VerdictAppMinted && diff.Kind == dynamicval.KindTimestamp {
		return false
	}
	return true
}

// AllowOutsideChangedWriteReuse reports whether an outside-of-test write
// recording may be reused for a live call whose differences from the recording
// are given by diffs (judged by dynamicval).
//
// It decides itself whether diffs contain any real change via
// IsOutsideWriteDiffChanged:
//   - Returns false ONLY when isWrite && used && answerHasData AND at least
//     one entry in diffs is a real change (VerdictDifferent, VerdictUnclear,
//     or a new app-made id/token).
//   - Returns true when the call is not a write, the recording is unused, the
//     recorded answer carries no data (pure ack/receipt), diffs is empty, or
//     every diff is only a moved timestamp, a marked/masked field, or list
//     order only.
func AllowOutsideChangedWriteReuse(isWrite, used, answerHasData bool, diffs ...OutsideWriteDiff) bool {
	if !isWrite || !used || !answerHasData {
		return true
	}
	for _, d := range diffs {
		if IsOutsideWriteDiffChanged(d) {
			return false
		}
	}
	return true
}
