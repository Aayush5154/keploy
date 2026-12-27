package http

import (
	"context"
	nethttp "net/http"
	"net/url"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.uber.org/zap"
)

// CheckBackgroundCallForTest exposes HTTP.backgroundCall to package http_test
// tests that wire a real proxy.MockManager + proxy.ExactPoolWindow.
func CheckBackgroundCallForTest(ctx context.Context, method, rawURL string, hdr nethttp.Header, body []byte, mockDb integrations.MockMemDb, mark integrations.CallRound) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	h := &HTTP{Logger: zap.NewNop()}
	input := &req{
		method: method,
		url:    u,
		header: hdr,
		body:   body,
	}
	ok, _, _ := h.backgroundCall(ctx, input, mockDb, mockDb, mark, false, nil, nil, nil)
	return ok
}
