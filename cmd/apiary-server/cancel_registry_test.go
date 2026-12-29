package main

import (
	"context"
	"sync"
	"testing"
)

func TestCancelRegistryReplaceReleaseCancelNoPanic(t *testing.T) {
	var reg cancelRegistry

	ctx1, cancel1 := context.WithCancel(context.Background())
	h1 := reg.Replace("acc-1", cancel1)

	// Releasing the active handle must not panic (regression for CompareAndDelete on context.CancelFunc).
	reg.Release("acc-1", h1)
	if ctx1.Err() != nil {
		t.Fatalf("Release should not cancel ctx1, got %v", ctx1.Err())
	}

	// Replacing cancels the previous active task, and releasing the stale handle must not evict the new one.
	ctx2, cancel2 := context.WithCancel(context.Background())
	h2 := reg.Replace("acc-1", cancel2)
	ctx3, cancel3 := context.WithCancel(context.Background())
	h3 := reg.Replace("acc-1", cancel3)

	if ctx2.Err() == nil {
		t.Fatal("Replace must cancel previous context")
	}
	if ctx3.Err() != nil {
		t.Fatalf("new context should remain active, got %v", ctx3.Err())
	}
	reg.Release("acc-1", h2)
	reg.Cancel("acc-1")
	if ctx3.Err() == nil {
		t.Fatal("Cancel must still find and cancel h3 after stale h2 Release")
	}
	reg.Release("acc-1", h3)
}

func TestCancelRegistryConcurrent(t *testing.T) {
	var reg cancelRegistry
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, cancel := context.WithCancel(context.Background())
			h := reg.Replace("acc-race", cancel)
			defer func() {
				reg.Release("acc-race", h)
				cancel()
			}()
		}()
	}
	wg.Wait()
	reg.Cancel("acc-race")
}
