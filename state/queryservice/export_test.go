/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice

import "github.com/Chaguar/sdk/blocks"

// CostSum returns the sum of entry costs over all shards, and the sum of the
// shards' byte counters, which must be equal.
func CostSum(s *CachedStore) (costs, bytes int64) {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for _, e := range sh.entries {
			costs += e.cost
		}
		bytes += sh.bytes.Load()
		sh.mu.Unlock()
	}
	return costs, bytes
}

// EntryCost is entryCost, for tests that size budgets.
func EntryCost(namespace, key string, rec *blocks.WriteRecord) int64 {
	return entryCost(cacheKey(namespace, key), rec)
}

// fifo is SIEVE that ignores hits, so it evicts in insertion order.
type fifo struct{ sieve }

func (*fifo) hit(*entry) {}

// UseFIFO gives every bounded shard a FIFO evictor. Call it before any read.
func UseFIFO(s *CachedStore) {
	for i := range s.shards {
		if s.shards[i].ev != nil {
			s.shards[i].ev = &fifo{}
		}
	}
}
