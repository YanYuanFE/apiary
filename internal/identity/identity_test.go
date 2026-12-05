package identity

import "testing"

func TestGenerateAndValidate(t *testing.T) {
	seenHosts := make(map[string]bool)
	for i := 1; i <= 20; i++ {
		id, err := Generate(i, "America/New_York", "en_US.UTF-8")
		if err != nil {
			t.Fatalf("Generate(%d) error: %v", i, err)
		}
		if err := id.Validate(); err != nil {
			t.Fatalf("Validate(%d) error: %v", i, err)
		}
		if len(id.Hostname) > 15 {
			t.Fatalf("hostname %q exceeds 15 chars", id.Hostname)
		}
		if seenHosts[id.Hostname] {
			t.Fatalf("unexpected duplicate hostname %q", id.Hostname)
		}
		seenHosts[id.Hostname] = true
	}
}

func TestValidateRejectsUnsafeIdentity(t *testing.T) {
	bad := &Identity{
		Generation:    1,
		Hostname:      "apiary-pod-1",
		ContainerUUID: "00000000-0000-4000-8000-000000000001",
		GuestMAC:      "02:11:22:33:44:55",
		GatewayMAC:    "02:11:22:33:44:56",
		LinuxUser:     "alex21",
		LinuxUID:      10001,
	}
	if err := bad.Validate(); err == nil {
		t.Fatal("expected forbidden prefix hostname to fail validation")
	}
	bad.Hostname = "DESKTOP-7Q4N8K2"
	bad.LinuxUID = 0
	if err := bad.Validate(); err == nil {
		t.Fatal("expected root UID to fail validation")
	}
}
