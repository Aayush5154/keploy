package generic

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"
	"unicode/utf16"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func buildInternalTDSUUIDBatch(u string) []byte {
	sql := "SELECT val FROM dbo.p1_uuid WHERE req_id = '" + u + "'"
	u16 := utf16.Encode([]rune(sql))
	payload := make([]byte, len(u16)*2)
	for i, w := range u16 {
		payload[2*i] = byte(w)
		payload[2*i+1] = byte(w >> 8)
	}
	pkt := make([]byte, 8+len(payload))
	pkt[0] = 0x01
	pkt[1] = 0x01
	binary.BigEndian.PutUint16(pkt[2:4], uint16(len(pkt)))
	copy(pkt[8:], payload)
	return pkt
}

func buildInternalTDSTabularResp(val string) []byte {
	u16 := utf16.Encode([]rune(val))
	body := make([]byte, 0, 6+len(u16)*2+3)
	body = append(body, 0x81, 0x01, 0x00, 0xd1, byte(len(u16)*2), 0x00)
	for _, w := range u16 {
		body = append(body, byte(w), byte(w>>8))
	}
	body = append(body, 0xfd, 0x00, 0x00)
	pkt := make([]byte, 8+len(body))
	pkt[0] = 0x04
	pkt[1] = 0x01
	binary.BigEndian.PutUint16(pkt[2:4], uint16(len(pkt)))
	copy(pkt[8:], body)
	return pkt
}

// TestTryGenericShapeBucketOpenRead_RefusedDoesNotPoisonAndKeepUnspent proves
// that per-caller refused mocks skip via ShapeBucketClaimSkipCaller without
// setting shared spentBits, and non-consuming presentOnly=false reads preserve
// spentBits via ShapeBucketClaimWonKeepUnspent.
func TestTryGenericShapeBucketOpenRead_RefusedDoesNotPoisonAndKeepUnspent(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	recDay := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	liveDay := recDay.Add(24 * time.Hour)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: recDay.Add(5 * time.Second), End: recDay.Add(10 * time.Second)},
		{TestCase: "test-2", Start: recDay.Add(40 * time.Second), End: recDay.Add(45 * time.Second)},
	}

	const poolN = 70
	bg := make([]*models.Mock, poolN)
	bgNames := make([]string, poolN)
	for i := 0; i < poolN; i++ {
		u := fmt.Sprintf("aaaaaaaa-4444-4444-8444-%012d", i)
		nm := fmt.Sprintf("bg-u-%02d", i)
		bg[i] = makeBinaryGenericMock(nm, buildInternalTDSUUIDBatch(u), buildInternalTDSTabularResp(fmt.Sprintf("val-%02d", i)), recDay.Add(15*time.Second+time.Duration(i)*time.Millisecond))
		bg[i].Spec.Metadata["type"] = "config"
		bg[i].TestModeInfo.Lifetime = models.LifetimeSession
		bgNames[i] = nm
	}
	t1Own := makePlainLineGenericMock("own-t1", "READ own 1\n", "own-1\n", recDay.Add(7*time.Second), true)
	t2Own := makePlainLineGenericMock("own-t2", "READ own 2\n", "own-2\n", recDay.Add(42*time.Second), true)

	mm := proxy.NewMockManager(nil, nil, logger)
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveDay, true })
	mm.SeedRecordedWindows(windows)
	mm.SetMocksWithWindow([]*models.Mock{t1Own, t2Own}, bg, models.BaseTime, liveDay.Add(time.Hour))
	mm.SetMocksWithWindow([]*models.Mock{t2Own}, bg, windows[1].Start, windows[1].End)
	mm.ServeExactBackground(models.RecordedWithS12Routing, bgNames, nil)
	mm.ServeExactTest("test-2", []*models.Mock{t2Own})

	live1 := buildInternalTDSUUIDBatch("bbbbbbbb-4444-4444-8444-000000000001")
	live2 := buildInternalTDSUUIDBatch("bbbbbbbb-4444-4444-8444-000000000002")
	opts := dynamicval.Options{Now: liveDay, AppZone: time.UTC}

	// Caller 1 refuses bg[0] locally, with presentOnly=false (non-consuming).
	refused := map[any]struct{}{genericRefusedKey(bg[0]): {}}
	handled1, _, chosen1, _ := tryGenericShapeBucketOpenRead(ctx, mm, [][]byte{live1}, live1, bg, []*models.Mock{t2Own}, refused, opts, false)
	if !handled1 || chosen1 == nil {
		t.Fatalf("caller 1 (refused bg[0]): handled=%v chosen=%v, want bg[1]", handled1, chosen1)
	}
	if chosen1.Name == bg[0].Name {
		t.Fatalf("caller 1 must not win locally refused mock %q", bg[0].Name)
	}

	// Caller 2 has NO refusal on bg[0]: bg[0] must NOT have been poisoned in
	// shared spentBits by caller 1, so caller 2 must win bg[0].
	handled2, _, chosen2, _ := tryGenericShapeBucketOpenRead(ctx, mm, [][]byte{live2}, live2, bg, []*models.Mock{t2Own}, nil, opts, false)
	if !handled2 || chosen2 == nil || chosen2.Name != bg[0].Name {
		gotName := "<nil>"
		if chosen2 != nil {
			gotName = chosen2.Name
		}
		t.Fatalf("caller 2 must win unpoisoned %q, got handled=%v chosen=%q", bg[0].Name, handled2, gotName)
	}

	// Because presentOnly=false used ShapeBucketClaimWonKeepUnspent, a second
	// non-consuming call must still be able to win bg[0].
	handled3, _, chosen3, _ := tryGenericShapeBucketOpenRead(ctx, mm, [][]byte{live2}, live2, bg, []*models.Mock{t2Own}, nil, opts, false)
	if !handled3 || chosen3 == nil || chosen3.Name != bg[0].Name {
		gotName := "<nil>"
		if chosen3 != nil {
			gotName = chosen3.Name
		}
		t.Fatalf("repeatable presentOnly=false call must still win %q, got handled=%v chosen=%q", bg[0].Name, handled3, gotName)
	}
}
