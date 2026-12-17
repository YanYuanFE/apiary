package codexbridge

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestFetchUsageFreshConnection(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.URL.Path != "/wham/usage" || r.Method != "GET" || r.Header.Get("Authorization") != "Bearer test-access-token" || r.Header.Get("Chatgpt-Account-Id") != "acct_test" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if n == 1 {
			panic(http.ErrAbortHandler)
		}
		if r.Close != (n == 2) {
			t.Errorf("request %d Close=%t", n, r.Close)
		}
		fmt.Fprint(w, `{"plan_type":"plus"}`)
	}))
	defer server.Close()
	h := socketWorker(t, server)
	for range 2 {
		rep, code, err := FetchUsage(t.Context(), h.cfg, h.tm)
		if err != nil || code != 200 || rep.PlanType != "plus" {
			t.Fatalf("usage %v, %d: %v", rep, code, err)
		}
	}
	if calls.Load() != 3 {
		t.Fatal(calls.Load())
	}
}

type usageTransport func(*http.Request) (*http.Response, error)

func (f usageTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestUsageGetRetry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tries  int
		status int
	}{
		{"header timeout", 2, 200},
		{"dropped twice", 2, 0},
		{"cancelled", 1, 0},
		{"certificate", 1, 0},
		{"vendor", 1, 503},
		{"unauthorized", 1, 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.org/wham/usage", nil)
				calls := 0
				started := time.Now()
				var bodyCtx context.Context
				client := &http.Client{Transport: usageTransport(func(r *http.Request) (*http.Response, error) {
					calls++
					switch tc.name {
					case "header timeout":
						if calls == 1 {
							<-r.Context().Done()
							return nil, r.Context().Err()
						}
						if elapsed := time.Since(started); elapsed < 8250*time.Millisecond || elapsed > 8500*time.Millisecond || !r.Close {
							t.Errorf("retry after %s, close %t", elapsed, r.Close)
						}
					case "dropped twice":
						if calls == 1 {
							return nil, io.EOF
						}
						return nil, io.ErrUnexpectedEOF
					case "cancelled":
						cancel()
						return nil, io.EOF
					case "certificate":
						return nil, x509.UnknownAuthorityError{}
					}
					bodyCtx = r.Context()
					return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				})}
				res, err := getUsage(client, req)
				if calls != tc.tries || (err == nil) != (tc.status != 0) {
					t.Fatalf("calls=%d, err=%v", calls, err)
				}
				if tc.name == "dropped twice" && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatal(err)
				}
				if err == nil {
					time.Sleep(9 * time.Second)
					if bodyCtx.Err() != nil || res.StatusCode != tc.status {
						t.Errorf("response %v, body ctx %v", res, bodyCtx.Err())
					}
					res.Body.Close()
					if bodyCtx.Err() == nil {
						t.Error("leaked request context")
					}
				}
			})
		})
	}
}

func TestUsageGetHeaderTimeoutRaceRetriesFresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.org/wham/usage", nil)
		calls := 0
		closedFirst := false
		client := &http.Client{Transport: usageTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				// Wait until the 8s header timer fires, then simulate client.Do returning (res, nil) right on the race boundary.
				<-r.Context().Done()
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       &trackCloseReader{Reader: strings.NewReader(`{"plan_type":"plus"}`), onClose: func() { closedFirst = true }},
				}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"plan_type":"pro"}`))}, nil
		})}
		res, err := getUsage(client, req)
		if err != nil {
			t.Fatalf("expected retry to succeed, got %v", err)
		}
		defer res.Body.Close()
		if calls != 2 || !closedFirst {
			t.Fatalf("expected 2 calls and first body closed, got calls=%d closedFirst=%v", calls, closedFirst)
		}
		b, _ := io.ReadAll(res.Body)
		if !strings.Contains(string(b), `"pro"`) {
			t.Fatalf("unexpected body: %s", b)
		}
	})
}

type trackCloseReader struct {
	io.Reader
	onClose func()
}

func (r *trackCloseReader) Close() error {
	if r.onClose != nil {
		r.onClose()
	}
	return nil
}
