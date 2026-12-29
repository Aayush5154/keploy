package http

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
)

type httpDeliveredFakesKey struct{}

func withHTTPDeliveredFakes(ctx context.Context, df *mocknoise.DeliveredFakes) context.Context {
	if df == nil || !df.HasAny() {
		return ctx
	}
	return context.WithValue(ctx, httpDeliveredFakesKey{}, df)
}

func httpDeliveredFakesFrom(ctx context.Context) *mocknoise.DeliveredFakes {
	if ctx == nil {
		return nil
	}
	df, _ := ctx.Value(httpDeliveredFakesKey{}).(*mocknoise.DeliveredFakes)
	if df == nil || !df.HasAny() {
		return nil
	}
	return df
}

// strictMaskedOwnFallbackServe implements the bounded Tier (c) fallback after
// exact matching and delivered-fake diff matching miss:
//   - Only runs inside an open test after this test has already been served a
//     masked dependency answer (integrations.DeliveredPIIMaskedFakes != nil).
//   - Considers ONLY the open test's own not-yet-used recordings of the same
//     HTTP call shape (method, destination, path segment count, query key set,
//     and JSON body key set), in recorded order, claiming each at most once.
//   - Enforces the clear-text ID guard via integrations.SelectOwnMaskedShapeFallback:
//     if the live call carries a clear-text value recorded at that field in
//     this shape (including on another test's recording), only a recording
//     carrying that exact value may match; otherwise the call is refused.
func (h *HTTP) strictMaskedOwnFallbackServe(
	ctx context.Context,
	input *req,
	live destination,
	pool []*models.Mock,
	own func(*models.Mock) bool,
	mockDb integrations.MockMemDb,
	n strictNoise,
) (served *models.Mock, retry bool, err error) {
	fakes := integrations.DeliveredPIIMaskedFakes(mockDb)
	if fakes == nil || !fakes.HasAny() || input == nil || isDryMatch(ctx) {
		return nil, false, nil
	}
	if integrations.IsOutsideTest(mockDb) {
		return nil, false, nil
	}

	liveShape := httpShapeSignatureOfInput(input)
	mockSpent := mockSpentOf(mockDb)
	spent := spentReaderOf(mockDb)

	var ownUnused []*models.Mock
	var allShape []*models.Mock
	seenShape := make(map[string]struct{}, len(pool))
	for _, m := range pool {
		if m == nil || m.Spec.HTTPReq == nil || hasVariables(m) {
			continue
		}
		if !httpMockMatchesShape(m, live, liveShape, n) {
			continue
		}
		allShape = append(allShape, m)
		if m.Name != "" {
			seenShape[m.Name] = struct{}{}
		}
		if own != nil && !own(m) {
			continue
		}
		if integrations.MappedToOtherTest(mockDb, m.Name) {
			continue
		}
		if mockSpent(m.Name) || spent(m) {
			continue
		}
		ownUnused = append(ownUnused, m)
	}
	if len(ownUnused) == 0 {
		return nil, false, nil
	}

	// Include other recordings of the same shape across the staged recorded set
	// so clear-text IDs belonging to another test's row are always visible to
	// the clear-text ID guard.
	visit := func(_ string, load func() (*models.Mock, error)) bool {
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		m, loadErr := load()
		if loadErr != nil || m == nil || m.Kind != models.HTTP || m.Spec.HTTPReq == nil {
			return true
		}
		if m.Name != "" {
			if _, dup := seenShape[m.Name]; dup {
				return true
			}
		}
		if !httpMockMatchesShape(m, live, liveShape, n) {
			return true
		}
		allShape = append(allShape, m)
		if m.Name != "" {
			seenShape[m.Name] = struct{}{}
		}
		return true
	}
	if whole, rErr := integrations.RangeAllRecordedSetRequestsOnly(mockDb, visit); rErr == nil && !whole {
		_, _ = integrations.RangeRecordedSet(mockDb, models.HTTP, visit)
	}

	liveIDs := extractHTTPClearValuesFromInput(input)
	picked, ok := integrations.SelectOwnMaskedShapeFallback(
		mockDb,
		liveIDs,
		ownUnused,
		allShape,
		extractHTTPClearValuesFromMock,
	)
	if !ok || picked == nil {
		return nil, false, nil
	}
	sv, claimed, cErr := h.claim(ctx, picked, mockDb, nil, nil)
	if cErr != nil {
		return nil, false, cErr
	}
	if !claimed {
		return nil, true, nil
	}
	return sv, false, nil
}

type httpCallShapeSig struct {
	method       string
	pathSegCount int
	queryKeys    []string
	hasBody      bool
	jsonKeys     []string
	isJSON       bool
}

func httpShapeSignatureOfInput(input *req) httpCallShapeSig {
	sig := httpCallShapeSig{
		method:  input.method,
		hasBody: len(strings.TrimSpace(string(input.body))) > 0,
	}
	if input.url != nil {
		p := strings.Trim(input.url.Path, "/")
		if p != "" {
			sig.pathSegCount = strings.Count(p, "/") + 1
		}
		q := input.url.Query()
		if len(q) > 0 {
			sig.queryKeys = make([]string, 0, len(q))
			for k := range q {
				sig.queryKeys = append(sig.queryKeys, k)
			}
			sort.Strings(sig.queryKeys)
		}
	}
	if sig.hasBody {
		if keys, ok := topLevelJSONKeys(input.body); ok {
			sig.isJSON = true
			sig.jsonKeys = keys
		}
	}
	return sig
}

func httpMockMatchesShape(m *models.Mock, live destination, sig httpCallShapeSig, _ strictNoise) bool {
	if m == nil || m.Spec.HTTPReq == nil {
		return false
	}
	if string(m.Spec.HTTPReq.Method) != sig.method {
		return false
	}
	if !sameDestination(live, recordedDestination(m)) {
		return false
	}
	rp, rq := recordedStrictURL(m)
	p := strings.Trim(rp, "/")
	segCount := 0
	if p != "" {
		segCount = strings.Count(p, "/") + 1
	}
	if segCount != sig.pathSegCount {
		return false
	}
	if len(rq) != len(sig.queryKeys) {
		return false
	}
	if len(rq) > 0 {
		mKeys := make([]string, 0, len(rq))
		for k := range rq {
			mKeys = append(mKeys, k)
		}
		sort.Strings(mKeys)
		if !slices.Equal(mKeys, sig.queryKeys) {
			return false
		}
	}
	recBody := strings.TrimSpace(m.Spec.HTTPReq.Body)
	if (len(recBody) > 0) != sig.hasBody {
		return false
	}
	if sig.isJSON {
		mJSONKeys, ok := topLevelJSONKeys([]byte(recBody))
		if !ok || !slices.Equal(mJSONKeys, sig.jsonKeys) {
			return false
		}
	}
	return true
}

func topLevelJSONKeys(raw []byte) ([]string, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") {
		return nil, false
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return nil, false
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, true
}

func extractHTTPClearValuesFromInput(input *req) map[string]string {
	out := make(map[string]string, 8)
	if input == nil {
		return out
	}
	if input.url != nil {
		addPathClearValues(out, input.url.Path)
		addQueryClearValues(out, input.url.Query())
	}
	addJSONClearValues(out, input.body)
	return out
}

func extractHTTPClearValuesFromMock(m *models.Mock) map[string]string {
	out := make(map[string]string, 8)
	if m == nil || m.Spec.HTTPReq == nil {
		return out
	}
	rp, rq := recordedStrictURL(m)
	addPathClearValues(out, rp)
	addQueryClearValues(out, rq)
	addJSONClearValues(out, []byte(m.Spec.HTTPReq.Body))
	return out
}

func addPathClearValues(out map[string]string, p string) {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return
	}
	for i, seg := range strings.Split(trimmed, "/") {
		if seg != "" {
			out[fmt.Sprintf("path.%d", i)] = seg
		}
	}
}

func addQueryClearValues(out map[string]string, q url.Values) {
	for k, vs := range q {
		if len(vs) > 0 && vs[0] != "" {
			out["query."+k] = vs[0]
		}
	}
}

func addJSONClearValues(out map[string]string, raw []byte) {
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") {
		return
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return
	}
	collectJSONClearValues(out, "body", obj, 0)
}

func collectJSONClearValues(out map[string]string, prefix string, v any, depth int) {
	if depth > 4 || v == nil {
		return
	}
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			collectJSONClearValues(out, prefix+"."+k, val, depth+1)
		}
	case string:
		if x != "" {
			out[prefix] = x
		}
	case float64:
		out[prefix] = fmt.Sprintf("%g", x)
	case bool:
		if x {
			out[prefix] = "true"
		} else {
			out[prefix] = "false"
		}
	}
}
