package hive

import (
	"context"
	"slices"
	"testing"

	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
)

func TestOrchestratorBuildRunArgsStrictIsolation(t *testing.T) {
	id, err := identity.Generate(2, "America/New_York", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	o := NewOrchestrator(DockerConfig{
		HiveImage:   "apiary-hive:test",
		RuntimesDir: "/opt/apiary/runtimes",
	})
	args, err := o.BuildRunArgs(PodSpec{
		AccountID:  "acc-01",
		Provider:   provider.ProviderClaudeCode,
		Identity:   id,
		FrameSock:  "/run/apiary/frames/acc-01.sock",
		WorkerSock: "/run/apiary/workers/acc-01/worker.sock",
		VolumeDir:  "/opt/apiary/data/volumes/acc-01",
	})
	if err != nil {
		t.Fatalf("BuildRunArgs: %v", err)
	}
	// Must enforce --network none, --cap-drop ALL, read-only parent runtimes mount, and never --privileged.
	if slices.Contains(args, "--privileged") {
		t.Fatal("hive container must never be privileged")
	}
	if !slices.Contains(args, "none") || !slices.Contains(args, "/opt/apiary/runtimes:/runtimes:ro") {
		t.Fatalf("missing strict network=none or runtimes :ro mount in args: %v", args)
	}

	var calls [][]string
	o.runner = func(ctx context.Context, a []string) ([]byte, error) {
		calls = append(calls, a)
		return []byte("cid-123"), nil
	}
	if err := o.StartPod(context.Background(), PodSpec{
		AccountID:  "acc-01",
		Provider:   provider.ProviderClaudeCode,
		Identity:   id,
		FrameSock:  "/run/apiary/frames/acc-01.sock",
		WorkerSock: "/run/apiary/workers/acc-01/worker.sock",
		VolumeDir:  "/opt/apiary/data/volumes/acc-01",
	}); err != nil {
		t.Fatalf("StartPod: %v", err)
	}
	if len(calls) != 2 || calls[0][0] != "rm" || calls[1][0] != "run" {
		t.Fatalf("unexpected docker calls: %v", calls)
	}
}

func TestNormalizeDockerHost(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"/run/user/1000/docker.sock", "unix:///run/user/1000/docker.sock"},
		{"  /var/run/docker.sock  ", "unix:///var/run/docker.sock"},
		{"unix:///run/user/1000/docker.sock", "unix:///run/user/1000/docker.sock"},
		{"tcp://127.0.0.1:2375", "tcp://127.0.0.1:2375"},
	}
	for _, tc := range cases {
		if got := normalizeDockerHost(tc.in); got != tc.want {
			t.Errorf("normalizeDockerHost(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	o := NewOrchestrator(DockerConfig{Socket: "/run/user/1000/docker.sock"})
	if o.cfg.Socket != "unix:///run/user/1000/docker.sock" {
		t.Fatalf("NewOrchestrator did not normalize socket: %q", o.cfg.Socket)
	}
}
