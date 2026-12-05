package crypto

import (
	"bytes"
	"testing"
)

func TestBoxRoundTrip(t *testing.T) {
	box, err := NewBox("test-master-key-32-bytes")
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("socks5://user:pass@1.2.3.4:1080")
	enc, err := box.Seal(plain)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := box.Open(enc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dec, plain) {
		t.Fatalf("got %q, want %q", dec, plain)
	}

	other, _ := NewBox("wrong-key")
	if _, err := other.Open(enc); err == nil {
		t.Fatal("expected decryption with wrong key to fail")
	}
}
