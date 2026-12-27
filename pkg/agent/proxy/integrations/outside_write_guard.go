package integrations

import "go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"

// OutsideWriteDiff describes one difference observed between a live write and
// a candidate outside-of-test recording, carrying the dynamicval judge result
// so every protocol uses one shared definition of "changed".
//
// Changed (triggers the outside changed-write guard when answerHasData is true):
//   - VerdictDifferent
//   - VerdictUnclear (when neither MarkedOrMasked nor ListOrderOnly)
//   - VerdictAppMinted with a new app-made id/token (Kind != KindTimestamp)
//   - A moved timestamp (VerdictAppMinted with KindTimestamp) when the shape's
//     recorded answers differ in more than their times (answerHasData == true)
//
// NOT changed (stays as in released Keploy):
//   - A moved timestamp when recorded answers are equal apart from times
//     (answerHasData == false, e.g. heartbeats answered N+1 times)
//   - A marked or masked field (MarkedOrMasked)
//   - List-order-only difference (ListOrderOnly)
type OutsideWriteDiff struct {
	Verdict        dynamicval.Verdict
	Kind           dynamicval.Kind
	MarkedOrMasked bool
	ListOrderOnly  bool
}

// IsOutsideWriteDiffTimeOnly reports whether diff is solely a moved timestamp
// (neither marked/masked nor list-order-only).
func IsOutsideWriteDiffTimeOnly(diff OutsideWriteDiff) bool {
	return !diff.MarkedOrMasked && !diff.ListOrderOnly &&
		diff.Verdict == dynamicval.VerdictAppMinted && diff.Kind == dynamicval.KindTimestamp
}

// IsOutsideWriteDiffChanged reports whether diff counts as a real request
// change for an outside-of-test write given whether the shape's recorded
// answers carry data (differ in more than their times).
//
// Marked/masked fields and list-order-only differences are never considered
// changed. A moved timestamp is NOT changed when answerHasData is false
// (heartbeat / pure ack), and IS treated under the changed-write rule when
// answerHasData is true. Any VerdictDifferent, VerdictUnclear, or new app-made
// id/token is always considered changed.
func IsOutsideWriteDiffChanged(diff OutsideWriteDiff, answerHasData bool) bool {
	if diff.MarkedOrMasked || diff.ListOrderOnly {
		return false
	}
	if diff.Verdict == dynamicval.VerdictAppMinted && diff.Kind == dynamicval.KindTimestamp {
		return answerHasData
	}
	return true
}

// AllowOutsideChangedWriteReuse reports whether an outside-of-test write
// recording may be reused for a live call whose differences from the recording
// are given by diffs (judged by dynamicval), where answerHasData reports
// whether the shape's recorded answers differ in more than their times.
//
//   - Returns false ONLY when isWrite && used && answerHasData AND at least
//     one entry in diffs is changed under IsOutsideWriteDiffChanged.
//   - Returns true when the call is not a write, the recording is unused,
//     recorded answers carry no data (equal apart from times, e.g. heartbeats
//     reused N+1 times), diffs is empty, or every diff is only a marked/masked
//     field or list order only.
func AllowOutsideChangedWriteReuse(isWrite, used, answerHasData bool, diffs ...OutsideWriteDiff) bool {
	if !isWrite || !used || !answerHasData {
		return true
	}
	for _, d := range diffs {
		if IsOutsideWriteDiffChanged(d, answerHasData) {
			return false
		}
	}
	return true
}
