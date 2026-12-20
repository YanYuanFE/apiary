package provider

import "testing"

func TestVendorPolicySignals(t *testing.T) {
	for _, tc := range []struct {
		body    string
		refused bool
	}{
		{`{"error":{"code":"bio_policy","message":"denied"}}`, true},
		{`{"error":{"code":"network_policy_configuration","message":"bad"}}`, false},
		{`{"error":{"code":"1301","message":"内容敏感"}}`, true},
		{`{"error":{"code":"1301","message":"busy"}}`, false},
		{`{"error":{"code":100041,"message":"Inappropriate input/output rejected for security reasons"}}`, true},
		{`{"error":{"code":100041,"message":"too many requests"}}`, false},
		{`{"detail":"Input rejected by content safety screening."}`, true},
		{`{"detail":"quoted input rejected by content safety screening"}`, false},
		{`{"error":{"message":"server error"},"input":"bio_policy"}`, false},
		{`{"error":{"code":"cyber_policy"},"response":{"status":"failed"}}`, true},
	} {
		e := DecodeStreamError([]byte(tc.body))
		if IsPolicyRefusal(e.Code, e.Type, e.Message) != tc.refused || tc.refused && e.Status != 400 {
			t.Error(tc.body, e)
		}
	}
}

func TestErrorClassifiersIgnoreEchoedRequests(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int
	}{
		{`{"error":{"message":"server error; request payload: {\"input\":\"credit, invalid_encrypted_content, safeguards flagged this message\"}"}}`, 502},
		{`{"error":{"message":"rate limit | Request Body: [\"credit\",\"invalid_encrypted_content\"]"}}`, 429},
		{`{"error":{"message":"backend error\nREQUEST PAYLOAD:\n{\"input\":\"credit\"}"}}`, 502},
		{`{"error":{"message":"Signed GenAI history contains content outside its Part layout; sent credit"}}`, 502},
		{`{"request_body":{"input":"credit"},"error":{"code":"cyber_policy","message":"denied"}}`, 400},
		{`{"error":{"message":"the request body is invalid"}}`, 400},
	} {
		e := DecodeStreamError([]byte(tc.raw))
		if e.Status != tc.want || RejectedHistory(e) {
			t.Fatal(tc, e)
		}
	}
	for _, s := range []string{"bad prerequest body: {}", "the request payload: none", "request body is too large"} {
		if ErrorWords(s) != s {
			t.Fatal(s)
		}
	}
}

func TestWholeResponseFailureEnvelope(t *testing.T) {
	for _, body := range []string{
		`{"status":"completed","error":null,"output":[]}`,
		`{"status":"completed","error":{"message":"no"},"output":[{"type":"message"}]}`,
		`{"error":false,"choices":[]}`,
		`{"error":{}}`,
		`{"output":[{"type":"function_call","arguments":"{\"error\":\"failed\"}"}]}`,
	} {
		if e := WholeResponseError([]byte(body)); e != nil {
			t.Fatal(body, e)
		}
	}
	for _, body := range []string{
		`{"type":"error","status":400,"error":{"code":"cyber_policy","headers":{"X-Should-Retry":"false"}}}`,
		`{"noRetry":true,"error":{"code":"cyber_policy","noRetry":false}}`,
		`{"type":"response.failed","response":{"noRetry":true,"error":{"code":"cyber_policy"}}}`,
		`{"status":"failed","error":{"code":"cyber_policy","noRetry":true}}`,
	} {
		if e := WholeResponseError([]byte(body)); e == nil || !e.NoRetry || e.Status != 400 || e.Code != "cyber_policy" {
			t.Fatal(body, e)
		}
	}
}
