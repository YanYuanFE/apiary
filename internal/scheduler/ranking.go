package scheduler

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func ParseStrategy(raw string) (Strategy, error) {
	s := Strategy(strings.ToLower(strings.TrimSpace(raw)))
	switch s {
	case "":
		return StrategySmart, nil
	case StrategySmart, StrategyDrain, StrategyPace, StrategyLeastUsed, StrategyFastest:
		return s, nil
	}
	return "", fmt.Errorf("unsupported routing strategy %q", raw)
}

// Compare the longest window first. Only a short window at 90% is
// deprioritized. A week close to renewal is still useful until 98%.
func (s Seat) smartRank(now time.Time) (int, float64, [2]time.Time) {
	var windows [2]time.Time
	used5, used7 := s.Quota5hUsedPct, s.Quota7dUsedPct
	if !s.Reset7dAt.IsZero() && !s.Reset7dAt.After(now) {
		used7 = 0
	}
	if !s.Reset5hAt.IsZero() && !s.Reset5hAt.After(now) {
		used5 = 0
	}
	if s.Reset7dAt.After(now) {
		windows[0] = s.Reset7dAt.Truncate(time.Hour)
	}
	if s.Reset5hAt.After(now) {
		i := 0
		if !windows[0].IsZero() {
			i = 1
		}
		windows[i] = s.Reset5hAt.Truncate(time.Hour)
	}
	used := max(used5, used7)
	tier := 0
	if used >= 98 {
		tier = 2
	} else if used5 >= 90 {
		tier = 1
	}
	return tier, used, windows
}

// CompareQuality orders suspected accounts behind other available accounts.
func CompareQuality(a, b Seat) int {
	if a.QualitySuspect != b.QualitySuspect {
		if a.QualitySuspect {
			return 1
		}
		return -1
	}
	return 0
}

// CompareSmart orders two eligible seats using their live concurrency.
func CompareSmart(a, b Seat, now time.Time) int {
	if c := CompareQuality(a, b); c != 0 {
		return c
	}
	if c := compareSmartPriority(a, b, now); c != 0 {
		return c
	}
	// Share concurrent turns within a renewal bucket, including accounts
	// without reset data. Preserve pool order when load and pace also tie.
	if c := cmp.Compare(a.ActiveConcurrency, b.ActiveConcurrency); c != 0 {
		return c
	}
	return cmp.Compare(b.Pace(now), a.Pace(now))
}

func compareSmartPriority(a, b Seat, now time.Time) int {
	ta, ua, wa := a.smartRank(now)
	tb, ub, wb := b.smartRank(now)
	if ta != tb {
		return cmp.Compare(ta, tb)
	}
	if ta != 0 {
		return cmp.Compare(ua, ub)
	}
	for i, x := range wa {
		y := wb[i]
		if x.Equal(y) {
			continue
		}
		if x.IsZero() {
			return 1
		}
		if y.IsZero() {
			return -1
		}
		return x.Compare(y)
	}
	return 0
}

type drainPool struct {
	group    string
	provider provider.ProviderName
	family   string
}
type cursor struct {
	account string
	spent   bool
}

// DrainState belongs to one gateway. Transient cooldown and concurrency
// only affect eligibility, never the pool's position.
type DrainState struct {
	mu    sync.Mutex
	pools map[drainPool]cursor
}

func (r RequestContext) pool() drainPool {
	return drainPool{r.RequiredGroupID, r.Provider, provider.ModelPool(r.Provider, r.Model)}
}

func (d *DrainState) Exhausted(req RequestContext, account string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := req.pool()
	if d.pools[k].account == account && account != "" {
		d.pools[k] = cursor{account, true}
	}
}

func (d *DrainState) order(seats []Seat, req RequestContext) []Seat {
	if d == nil || req.RequiredAccountID != "" {
		return seats
	}
	k := req.pool()
	var members []Seat
	for _, s := range seats {
		// Keep the cursor through cooldown, concurrent use and validation of a
		// different tool session. Removing or disabling a member moves it on.
		if s.CanServe(req) {
			members = append(members, s)
		}
	}
	if len(members) == 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.pools == nil {
		d.pools = make(map[drainPool]cursor)
	}
	cur := d.pools[k]
	start := max(0, slices.IndexFunc(members, func(s Seat) bool { return s.AccountID == cur.account }))
	for i := range members {
		idx := (start + i) % len(members)
		s := members[idx]
		if (cur.spent && s.AccountID == cur.account) || s.quotaExhausted(k.family, req.Now) {
			continue
		}
		d.pools[k] = cursor{account: s.AccountID}
		start = idx
		break
	}
	return append(members[start:], members[:start]...)
}
