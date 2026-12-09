package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestOverload529PatienceRetriesAcrossCooldownSeats(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "patience.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-patience", "codex-patience", nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	cooldowns := map[string]time.Time{}
	var attempts []string

	gw := &Gateway{
		Store:             st,
		Guard:             guard.New(guard.Config{}),
		Strategy:          scheduler.StrategyLeastUsed,
		OverloadPatience:  2 * time.Second,
		OverloadRetryBase: 20 * time.Millisecond,
		OverloadMaxRounds: 1, // Only 1 patience round: must walk BOTH codex-1 and codex-2 in Round 1!
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			mu.Lock()
			defer mu.Unlock()
			mk := func(id string, pct float64) scheduler.Seat {
				s := scheduler.Seat{
					AccountID:      id,
					Provider:       provider.ProviderCodex,
					Status:         hive.StatusReady,
					MaxActive:      4,
					Quota5hUsedPct: pct,
				}
				if until, ok := cooldowns[id]; ok {
					s.FamilyCooldowns = map[string]time.Time{"default": until}
				}
				return s
			}
			return []scheduler.Seat{mk("codex-1", 10), mk("codex-2", 20)}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			mu.Lock()
			attempts = append(attempts, seat.AccountID)
			n := len(attempts)
			mu.Unlock()
			// First 3 attempts return 529 (both seats fail in round 0, then 1st seat fails in round 1),
			// 4th attempt succeeds!
			if n <= 3 {
				if onErr := getErrorCallback(ctx); onErr != nil {
					onErr("server_is_overloaded", "Our servers are currently overloaded. Please try again later.", "")
				}
				return 529, true
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"resp_ok","status":"completed"}`))
			return http.StatusOK, false
		},
		OnUpstreamStatus: func(ctx context.Context, accountID, model string, statusCode int) {
			if statusCode == 529 {
				mu.Lock()
				cooldowns[accountID] = time.Now().Add(5 * time.Second)
				mu.Unlock()
			}
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	reqBody, _ := json.Marshal(map[string]any{
		"model": "gpt-6.2-sol",
		"input": "hello",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 after 529 patience retry across cooled-down seats, got %d body=%s attempts=%v", rec.Code, rec.Body.String(), attempts)
	}
	if len(attempts) != 4 {
		t.Fatalf("expected 4 attempts across 2 rounds, got %d: %v", len(attempts), attempts)
	}
}
