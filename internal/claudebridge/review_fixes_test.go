package claudebridge

import "testing"

func TestSanitizePasteTextNeutralizesTUIPrefixes(t *testing.T) {
	cases := map[string]string{
		"/login":         "\n/login",
		"  !rm -rf /":    "\n!rm -rf /",
		"#remember this": "\n#remember this",
		"&bg task":       "\n&bg task",
		"hello /x !y #z": "hello /x !y #z",
		"\x03\x1b!cmd":   "\n!cmd",
	}
	for in, want := range cases {
		if got := sanitizePasteText(in); got != want {
			t.Errorf("sanitizePasteText(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestInferUpstreamStatusFromTextMagpieParity(t *testing.T) {
	cases := []struct {
		msg  string
		want int
	}{
		{"You've hit your limit · resets 5pm (UTC)", 429},
		{"You're out of extra usage for this billing period", 429},
		{"OAuth session expired, please run /login", 401},
		{"OAuth access token has been revoked", 401},
		{"Your account is on hold and cannot use Claude", 403},
		{"Organization has disabled Claude subscription access", 403},
		{"overloaded_error: Overloaded", 529},
		{"something unknown failed", 502},
	}
	for _, tc := range cases {
		if got := inferUpstreamStatusFromText(tc.msg); got != tc.want {
			t.Errorf("inferUpstreamStatusFromText(%q) = %d, want %d", tc.msg, got, tc.want)
		}
	}
}
