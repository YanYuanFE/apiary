package claudebridge

import "testing"

func TestSanitizePasteTextNeutralizesTUIPrefixes(t *testing.T) {
	cases := map[string]string{
		"/login":        " /login",
		"  !rm -rf /":   " !rm -rf /",
		"#remember this": " #remember this",
		"hello /x !y #z": "hello /x !y #z",
		"\x03\x1b!cmd":  " !cmd",
	}
	for in, want := range cases {
		if got := sanitizePasteText(in); got != want {
			t.Errorf("sanitizePasteText(%q) = %q, want %q", in, got, want)
		}
	}
}
