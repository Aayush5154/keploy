package mocknoise

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"strings"
	"testing"

	"go.keploy.io/server/v3/pkg/models"
)

func testSHA256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestDeliveredFakes_PlainLowerSHA256URLAndIsolation(t *testing.T) {
	df := NewDeliveredFakes()
	if df.HasAny() {
		t.Fatalf("empty DeliveredFakes reported HasAny=true")
	}

	// Bare keployPII stamp without masked fields must NOT populate DeliveredFakes.
	bare := &models.Mock{
		Name: "bare-stamp",
		Spec: models.MockSpec{
			Metadata: map[string]string{models.PIIMetadataKey: "v1:deadbeef"},
		},
	}
	if df.AddFromMock(bare) {
		t.Fatalf("bare stamp mock should not be added to DeliveredFakes")
	}
	if df.HasAny() {
		t.Fatalf("bare stamp must leave HasAny=false")
	}

	fakeEmail := "Fake.Alice@Example.com"
	ans := &models.Mock{
		Name: "masked-ans",
		Spec: models.MockSpec{
			Metadata: map[string]string{
				models.PIIMetadataKey:       "v1:deadbeef",
				models.PIIFieldsMetadataKey: "response.body.email",
			},
		},
		Noise: []string{`^Fake\.Alice@Example\.com$`},
	}
	if !df.AddFromMock(ans) {
		t.Fatalf("expected AddFromMock to return true for masked answer")
	}
	if !df.HasAny() {
		t.Fatalf("expected HasAny=true after AddFromMock")
	}

	wantMatches := []string{
		fakeEmail,
		strings.ToLower(fakeEmail),
		testSHA256Hex(fakeEmail),
		testSHA256Hex(strings.ToLower(fakeEmail)),
		strings.ToUpper(testSHA256Hex(fakeEmail)),
		url.QueryEscape(fakeEmail),
		"/v1/users/" + url.PathEscape(fakeEmail),
		"/v1/avatar/" + testSHA256Hex(fakeEmail),
		"mailto:" + fakeEmail,
	}
	for _, live := range wantMatches {
		if !df.ContainsLiveFake(live) {
			t.Errorf("ContainsLiveFake(%q) = false, want true", live)
		}
	}

	wantMisses := []string{
		"",
		"other.user@example.com",
		"cust-1002",
		testSHA256Hex("other.user@example.com"),
		"Fake",
	}
	for _, live := range wantMisses {
		if df.ContainsLiveFake(live) {
			t.Errorf("ContainsLiveFake(%q) = true, want false", live)
		}
	}
}

func TestDeliveredFakes_LegacyAndRecordedFakeMatchDiff(t *testing.T) {
	df := NewDeliveredFakes()
	legacy := &models.Mock{
		Name: "legacy-masked",
		Spec: models.MockSpec{
			Metadata: map[string]string{
				models.PIIMetadataKey:       "v1:1111",
				models.PIIFieldsMetadataKey: "body.email",
			},
		},
	}
	if !df.AddFromMock(legacy) {
		t.Fatalf("expected legacy masked mock to return true")
	}
	if !df.HasAny() || !df.HasLegacy() {
		t.Fatalf("expected HasAny=true and HasLegacy=true")
	}

	recMock := &models.Mock{
		Name:  "rec-with-fake",
		Noise: []string{`^Recorded\.Fake@Example\.com$`},
	}
	if !df.MatchDiff("Recorded.Fake@Example.com", "unrelated-live-value", recMock) {
		t.Fatalf("MatchDiff should accept when recorded value is a fake in recMock.Noise")
	}
	if df.MatchDiff("cust-1001", "cust-1002", recMock) {
		t.Fatalf("MatchDiff must reject clear-text ID mismatch not in DeliveredFakes or recMock.Noise")
	}
}
