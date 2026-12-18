/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"runtime/metrics"
	"testing"

	"github.com/Chaguar/sdk/blocks"
	"github.com/Chaguar/sdk/state/queryservice"
)

// staticClient answers every key in namespace basic with a fresh value of
// size bytes at version 0, or with no row when size is negative. It records
// nothing, so its own memory stays out of the measurements.
type staticClient struct{ size int }

func (c staticClient) BeginView(context.Context) (string, error) {
	return "", errors.New("cached store must not open views")
}

func (c staticClient) EndView(context.Context, string) error { return nil }

func (c staticClient) GetRows(_ context.Context, _, ns string, keys [][]byte) ([]queryservice.Row, error) {
	if c.size < 0 || ns != "basic" {
		return nil, nil
	}
	out := make([]queryservice.Row, len(keys))
	for i, k := range keys {
		out[i] = queryservice.Row{Key: k, Value: make([]byte, c.size)}
	}
	return out, nil
}

func (c staticClient) Close() error { return nil }

func benchKey(i int) string { return fmt.Sprintf("key%07d", i) }

// liveHeap returns the bytes of live heap objects after a full collection.
func liveHeap() float64 {
	runtime.GC()
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	return float64(s[0].Value.Uint64())
}

// fill reads keys [from, to) through store, so the store caches them as it
// would in production.
func fill(tb testing.TB, store *queryservice.CachedStore, from, to int) {
	tb.Helper()
	for i := from; i < to; i++ {
		if _, err := store.Get("basic", benchKey(i)); err != nil {
			tb.Fatal(err)
		}
	}
}

func BenchmarkCachedStoreEntryMemory(b *testing.B) {
	const n = 100_000
	for _, tc := range []struct {
		name string
		size int // -1: never written
	}{{"nil", -1}, {"32B", 32}, {"24KiB", 24 << 10}} {
		b.Run(tc.name, func(b *testing.B) {
			store := queryservice.NewCachedStore(staticClient{tc.size})
			before := liveHeap()
			fill(b, store, 0, n)
			after := liveHeap()
			runtime.KeepAlive(store)
			for b.Loop() {
			}

			var rec *blocks.WriteRecord
			if tc.size >= 0 {
				rec = &blocks.WriteRecord{Namespace: "basic", Key: benchKey(0), Value: make([]byte, tc.size)}
			}
			b.ReportMetric((after-before)/n, "bytes/entry")
			b.ReportMetric(float64(queryservice.EntryCost("basic", benchKey(0), rec)), "est-bytes/entry")
		})
	}
}

func TestCachedStoreMemoryBound(t *testing.T) {
	const budget = 8 << 20
	n := int(10 * budget / entryCost32())

	store := queryservice.NewCachedStore(staticClient{32}, queryservice.WithMaxBytes(budget))
	before := liveHeap()
	fill(t, store, 0, n)
	growth := liveHeap() - before
	st := store.Stats()
	runtime.KeepAlive(store)

	t.Logf("filled %d keys: live heap grew %.0f bytes (%.2fx budget), Stats().Bytes = %d, evictions = %d",
		n, growth, growth/budget, st.Bytes, st.Evictions)
	if growth >= budget*3/2 {
		t.Errorf("live heap grew %.0f bytes, want under 1.5x the %d byte budget", growth, budget)
	}
	if st.Bytes > budget {
		t.Errorf("Stats().Bytes = %d, want at most %d", st.Bytes, budget)
	}
}

func BenchmarkCachedStoreHit(b *testing.B) {
	const n = 10_000
	keys := make([]string, n)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	for _, tc := range []struct {
		name string
		opts []queryservice.CachedStoreOption
	}{
		{"unbounded", nil},
		// Twice what n entries take, so the shards' uneven split still holds all.
		{"bounded", []queryservice.CachedStoreOption{queryservice.WithMaxBytes(2 * n * entryCost32())}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			store := queryservice.NewCachedStore(staticClient{32}, tc.opts...)
			fill(b, store, 0, n)
			before := store.Stats()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := store.Get("basic", keys[rand.N(n)]); err != nil { //nolint:gosec // Benchmark workload, not security.
						b.Error(err)
						return
					}
				}
			})
			if st := store.Stats(); st.Misses != before.Misses {
				b.Fatalf("%d misses on cached keys", st.Misses-before.Misses)
			}
		})
	}
}

func entryCost32() int64 {
	return queryservice.EntryCost("basic", benchKey(0), &blocks.WriteRecord{Namespace: "basic", Key: benchKey(0), Value: make([]byte, 32)})
}

func BenchmarkCachedStoreHitRate(b *testing.B) {
	const n = 100_000
	keys := make([]string, n)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	for _, policy := range []string{"sieve", "fifo"} {
		for _, pct := range []int64{10, 50, 100} {
			b.Run(fmt.Sprintf("%s/%d%%", policy, pct), func(b *testing.B) {
				store := queryservice.NewCachedStore(staticClient{32}, queryservice.WithMaxBytes(pct*n*entryCost32()/100))
				if policy == "fifo" {
					queryservice.UseFIFO(store)
				}
				zipf := rand.NewZipf(rand.New(rand.NewPCG(1, 2)), 1.1, 1, n-1) //nolint:gosec // Fixed seed for a reproducible workload.
				cold := 0
				op := func(i int) {
					if _, err := store.Get("basic", keys[zipf.Uint64()]); err != nil {
						b.Fatal(err)
					}
					if i%1000 == 999 {
						for range 500 {
							if _, err := store.Get("basic", fmt.Sprintf("cold%09d", cold)); err != nil {
								b.Fatal(err)
							}
							cold++
						}
					}
				}
				for i := range n { // warm up
					op(i)
				}
				before := store.Stats()
				ops := 0
				for b.Loop() {
					op(ops)
					ops++
				}
				st := store.Stats()
				hits, misses := st.Hits-before.Hits, st.Misses-before.Misses
				b.ReportMetric(float64(hits)/float64(hits+misses), "hit-rate")
				// One reader at a time, so every miss is one query-service read.
				b.ReportMetric(float64(misses)/float64(ops), "qs-reads/op")
			})
		}
	}
}

func BenchmarkCachedStoreHandleUnderEviction(b *testing.B) {
	const n = 10_000
	for _, tc := range []struct {
		name string
		opts []queryservice.CachedStoreOption
	}{
		{"unbounded", nil},
		// Holds every key at 32 bytes, so 4 KiB writes evict. Each block's
		// keys are read back first, untimed, so every block evicts.
		{"bounded", []queryservice.CachedStoreOption{queryservice.WithMaxBytes(n * entryCost32())}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			store := queryservice.NewCachedStore(staticClient{32}, tc.opts...)
			fill(b, store, 0, n)
			small, large := make([]byte, 32), make([]byte, 4<<10)
			ctx := context.Background()
			var version uint64
			evictions := store.Stats().Evictions
			for b.Loop() {
				version++
				writes := make([]blocks.KVWrite, 100)
				first := rand.N(n - len(writes)) //nolint:gosec // Distinct keys: one value per key and version.
				b.StopTimer()
				fill(b, store, first, first+len(writes))
				b.StartTimer()
				for i := range writes {
					v := version
					value := small
					if i%2 == 1 {
						value = large
					}
					writes[i] = blocks.KVWrite{Key: benchKey(first + i), Value: value, Version: &v}
				}
				block := blocks.Block{Number: version, Transactions: []blocks.Transaction{{
					ID:     "tx",
					Status: blocks.StatusCommitted,
					NsRWS:  []blocks.NsReadWriteSet{{Namespace: "basic", RWS: blocks.ReadWriteSet{Writes: writes}}},
				}}}
				if err := store.Handle(ctx, block); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(store.Stats().Evictions-evictions)/float64(b.N), "evictions/op")
		})
	}
}
