package agybridge

import (
	"testing"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestFoldAgyModels(t *testing.T) {
	raw := []provider.ModelOption{
		{ID: "gemini-4-neon-high", Name: "Gemini 4 Neon (High)"},
		{ID: "gemini-4-neon-xhigh", Name: "Gemini 4 Neon (XHigh)"},
		{ID: "gemini-4-neon-medium", Name: "Gemini 4 Neon (Medium)"},
		{ID: "gemini-4-neon-low", Name: "Gemini 4 Neon (Low)"},
		{ID: "gemini-pro-orchestrator-neon", Name: "Orchestrator Neon"},
		{ID: "gemini-pro-orchestrator", Name: "Orchestrator"},
		{ID: "claude-opus-5-5-low", Name: "Claude Opus 5.5 (Low)"},
		{ID: "claude-opus-5-5-medium", Name: "Claude Opus 5.5 (Medium)"},
		{ID: "claude-opus-5-5-high", Name: "Claude Opus 5.5 (High)"},
		{ID: "gpt-oss-120b-medium", Name: "GPT-OSS 120B (Medium)"},
	}

	folded, routes := foldAgyModels(raw)
	wantIDs := []string{
		"gemini-4-neon",
		"gemini-pro-orchestrator-neon",
		"gemini-pro-orchestrator",
		"claude-opus-5-5",
		"gpt-oss-120b-medium",
	}
	if len(folded) != len(wantIDs) {
		t.Fatalf("expected %d folded models, got %d: %+v", len(wantIDs), len(folded), folded)
	}
	for i, want := range wantIDs {
		if folded[i].ID != want {
			t.Fatalf("folded[%d].ID = %q, want %q", i, folded[i].ID, want)
		}
	}
	if folded[0].Name != "Gemini 4 Neon" {
		t.Fatalf("expected clean name 'Gemini 4 Neon', got %q", folded[0].Name)
	}
	if folded[3].Name != "Claude Opus 5.5" {
		t.Fatalf("expected clean name 'Claude Opus 5.5', got %q", folded[3].Name)
	}

	neonRoute := routes["gemini-4-neon"]
	if neonRoute.defaultEffort != "high" {
		t.Fatalf("expected defaultEffort=high, got %q", neonRoute.defaultEffort)
	}
	if got := closestAgyEffort("none", neonRoute.efforts); got != "low" {
		t.Fatalf("closestAgyEffort(none) = %q, want low", got)
	}
	if got := closestAgyEffort("max", neonRoute.efforts); got != "xhigh" {
		t.Fatalf("closestAgyEffort(max) = %q, want xhigh", got)
	}
	if got := neonRoute.byEffort["medium"]; got != "gemini-4-neon-medium" {
		t.Fatalf("route[medium] = %q, want gemini-4-neon-medium", got)
	}
}
