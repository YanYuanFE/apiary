package gateway

import (
	"bytes"
	"encoding/json"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Policy stops can arrive in an otherwise successful response. Only an
// empty answer may be turned into an error before committing to the client.
func policyStop(kind string, raw []byte) *provider.StreamError {
	if !bytes.Contains(raw, []byte("stop_reason")) && !bytes.Contains(raw, []byte("finish_reason")) && !bytes.Contains(raw, []byte("incomplete_details")) && !bytes.Contains(raw, []byte(`\u`)) {
		return nil
	}
	type answer struct {
		Status  string
		Output  []provider.ResponseOutputItem
		Text    string                  `json:"output_text"`
		Details struct{ Reason string } `json:"incomplete_details"`
	}
	type chat struct {
		Content any
		Refusal string
		Tools   []json.RawMessage `json:"tool_calls"`
		Call    *json.RawMessage  `json:"function_call"`
	}
	type stop struct {
		Reason string `json:"stop_reason"`
	}
	var v struct {
		answer
		stop
		Response answer
		Delta    json.RawMessage
		Content  []json.RawMessage
		Choices  []struct {
			Finish         string `json:"finish_reason"`
			Delta, Message chat
		}
	}
	if json.Unmarshal(raw, &v) != nil {
		return nil
	}
	reason := ""
	if kind == "message_delta" {
		var d stop
		if json.Unmarshal(v.Delta, &d) == nil && d.Reason == "refusal" {
			reason = d.Reason
		}
	} else if kind == "" && v.Reason == "refusal" && len(v.Content) == 0 {
		reason = v.Reason
	}
	a := v.answer
	if kind != "" {
		a = v.Response
	}
	if kind == "response.incomplete" || a.Status == "incomplete" {
		if a.Text != "" {
			return nil
		}
		for _, it := range a.Output {
			if it.HasOutput() {
				return nil
			}
		}
		reason = a.Details.Reason
	}
	for _, ch := range v.Choices {
		for _, m := range []chat{ch.Delta, ch.Message} {
			if (m.Content != nil && m.Content != "") || m.Refusal != "" || len(m.Tools) > 0 || m.Call != nil {
				return nil
			}
		}
		if provider.IsPolicyError(ch.Finish) {
			reason = ch.Finish
		}
	}
	if !provider.IsPolicyError(reason) {
		return nil
	}
	return &provider.StreamError{Code: reason, Type: "invalid_request_error", Status: 400, NoRetry: true, Message: "Upstream stopped the response under its content policy."}
}
