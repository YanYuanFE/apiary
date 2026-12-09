package claudebridge

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParseTapLineAndAnthropicRateLimitHeaders(t *testing.T) {
	openLine := []byte(`{"s":1,"open":true,"h":{"anthropic-ratelimit-unified-5h-utilization":"0.42","anthropic-ratelimit-unified-5h-reset":"1796900000","anthropic-ratelimit-unified-7d-utilization":"0.81","anthropic-ratelimit-unified-7d-reset":"1797200000","anthropic-ratelimit-unified-overage-status":"allowed"}}`)
	ev := parseTapLine(openLine)
	if ev == nil || ev.kind != "quota" || ev.quota == nil {
		t.Fatalf("expected quota tapEvent, got %+v", ev)
	}
	if ev.quota.Quota5hUsedPct != 42 || ev.quota.Quota7dUsedPct != 81 || !ev.quota.HasCredits {
		t.Fatalf("unexpected parsed headers quota: %+v", ev.quota)
	}

	thinkEv := parseTapLine([]byte(`{"s":1,"e":{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"step 1"}}}`))
	if thinkEv == nil || thinkEv.kind != "thinking_delta" || thinkEv.text != "step 1" {
		t.Fatalf("unexpected thinking tapEvent: %+v", thinkEv)
	}
	sigEv := parseTapLine([]byte(`{"s":1,"e":{"type":"content_block_delta","delta":{"type":"signature_delta","signature":"sig123"}}}`))
	if sigEv == nil || sigEv.kind != "signature_delta" || sigEv.text != "sig123" {
		t.Fatalf("unexpected signature tapEvent: %+v", sigEv)
	}
	redEv := parseTapLine([]byte(`{"s":1,"e":{"type":"content_block_start","content_block":{"type":"redacted_thinking","data":"enc_blob"}}}`))
	if redEv == nil || redEv.kind != "redacted_thinking" || redEv.redactedThinking != "enc_blob" {
		t.Fatalf("unexpected redacted_thinking tapEvent: %+v", redEv)
	}
	txtEv := parseTapLine([]byte(`{"s":1,"e":{"type":"content_block_delta","delta":{"type":"text_delta","text":"hello"}}}`))
	if txtEv == nil || txtEv.kind != "text_delta" || txtEv.text != "hello" {
		t.Fatalf("unexpected text_delta tapEvent: %+v", txtEv)
	}
}

func TestSSEWriterEmitsThinkingRedactedAndQuota(t *testing.T) {
	rec := httptest.NewRecorder()
	sw := newSSEWriter(rec, EndpointMessages, "claude-opus-4-6", "sess-1")
	sw.WriteThinkingDelta("pondering")
	sw.WriteTextDelta("answer")
	sw.Finish("sess-1", &TurnResult{
		Text:             "answer",
		Thinking:         "pondering",
		ThinkingSig:      "sig_abc",
		RedactedThinking: []string{"red_xyz"},
		Quota:            &UsageReport{UsageScope: "passive", Quota5hUsedPct: 33},
	})
	body := rec.Body.String()
	for _, want := range []string{`"thinking_delta"`, `"pondering"`, `"text_delta"`, `"answer"`, `"redacted_thinking"`, `"red_xyz"`, `: apiary-quota `} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected SSE body to contain %s, got:\n%s", want, body)
		}
	}
}
