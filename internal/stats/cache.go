// Package stats keeps a hot-path, in-memory view of per-account call totals.
//
// The durable copy of these numbers lives in Postgres; this cache exists so
// the stats endpoint does not hit the database on every read.
package stats

import "sync"

// AccountStats is a point-in-time view of one account's totals.
type AccountStats struct {
	CallCount        int64
	TotalDurationSec int64
}

// Cache holds per-account running totals.
type Cache struct {
	mu sync.RWMutex
	m  map[string]*AccountStats
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{m: make(map[string]*AccountStats)}
}

// Get returns a snapshot of an account's totals. Unknown accounts read as zero.
func (c *Cache) Get(accountID string) AccountStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	s, ok := c.m[accountID]
	if !ok {
		return AccountStats{}
	}
	return *s
}

// Record folds one completed call into an account's running totals.
// Callers may be concurrent request goroutines, so the write is guarded by
// the same lock Get reads under.
func (c *Cache) Record(accountID string, durationSec int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.m[accountID]
	if !ok {
		s = &AccountStats{}
		c.m[accountID] = s
	}
	s.CallCount++
	s.TotalDurationSec += int64(durationSec)
}

// Hydrate replaces the cache contents with the durable totals read from
// Postgres. It is called at startup so a restart does not reset the numbers
// the stats endpoint serves.
func (c *Cache) Hydrate(totals map[string]AccountStats) {
	c.mu.Lock()
	defer c.mu.Unlock()

	m := make(map[string]*AccountStats, len(totals))
	for id, st := range totals {
		m[id] = &AccountStats{CallCount: st.CallCount, TotalDurationSec: st.TotalDurationSec}
	}
	c.m = m
}
