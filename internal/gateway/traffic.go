package gateway

import (
	"sync"
	"time"
)

type trafficBucket struct {
	sec            int64
	requests       int64
	totalTokens    int64
	uncachedTokens int64
}

// TrafficSnapshot captures the rolling 60-second platform-wide request and token rates.
type TrafficSnapshot struct {
	RPM         int64 `json:"rpm"`
	TPMTotal    int64 `json:"tpm_total"`
	TPMUncached int64 `json:"tpm_uncached"`
}

// TrafficMeter tracks real-time 60-second rolling RPM, total TPM (with cache), and uncached TPM
// in a fixed-size 60-second ring buffer with O(1) updates and zero heap growth.
type TrafficMeter struct {
	mu      sync.Mutex
	buckets [60]trafficBucket
}

func NewTrafficMeter() *TrafficMeter {
	return &TrafficMeter{}
}

func (m *TrafficMeter) bucketAtLocked(sec int64) *trafficBucket {
	b := &m.buckets[((sec%60)+60)%60]
	if b.sec != sec {
		*b = trafficBucket{sec: sec}
	}
	return b
}

func (m *TrafficMeter) RecordRequest(now time.Time) {
	if m == nil {
		return
	}
	sec := now.Unix()
	m.mu.Lock()
	b := m.bucketAtLocked(sec)
	b.requests++
	m.mu.Unlock()
}

func (m *TrafficMeter) RecordTokens(now time.Time, input, output, cacheCreate, cacheRead int64) {
	if m == nil {
		return
	}
	uncached := max(0, input) + max(0, output)
	total := uncached + max(0, cacheCreate) + max(0, cacheRead)
	if total == 0 {
		return
	}
	sec := now.Unix()
	m.mu.Lock()
	b := m.bucketAtLocked(sec)
	b.uncachedTokens += uncached
	b.totalTokens += total
	m.mu.Unlock()
}

func (m *TrafficMeter) Snapshot(now time.Time) TrafficSnapshot {
	if m == nil {
		return TrafficSnapshot{}
	}
	nowSec := now.Unix()
	var out TrafficSnapshot
	m.mu.Lock()
	for i := range m.buckets {
		b := m.buckets[i]
		if b.sec > 0 && nowSec-b.sec >= 0 && nowSec-b.sec < 60 {
			out.RPM += b.requests
			out.TPMTotal += b.totalTokens
			out.TPMUncached += b.uncachedTokens
		}
	}
	m.mu.Unlock()
	return out
}
