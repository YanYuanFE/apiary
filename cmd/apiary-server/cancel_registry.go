package main

import (
	"context"
	"sync"
)

// cancelHandle wraps context.CancelFunc in a comparable pointer type so
// sync.Map.CompareAndDelete compares task identity instead of panicking on
// uncomparable function values.
type cancelHandle struct {
	cancel context.CancelFunc
}

type cancelRegistry struct {
	tasks sync.Map // accountID -> *cancelHandle
}

func (r *cancelRegistry) Replace(accountID string, cancel context.CancelFunc) *cancelHandle {
	h := &cancelHandle{cancel: cancel}
	if prev, loaded := r.tasks.Swap(accountID, h); loaded {
		if prevHandle, ok := prev.(*cancelHandle); ok && prevHandle != nil && prevHandle.cancel != nil {
			prevHandle.cancel()
		}
	}
	return h
}

func (r *cancelRegistry) Cancel(accountID string) {
	if prev, ok := r.tasks.LoadAndDelete(accountID); ok {
		if prevHandle, ok := prev.(*cancelHandle); ok && prevHandle != nil && prevHandle.cancel != nil {
			prevHandle.cancel()
		}
	}
}

func (r *cancelRegistry) Release(accountID string, h *cancelHandle) {
	if h == nil {
		return
	}
	r.tasks.CompareAndDelete(accountID, h)
}
