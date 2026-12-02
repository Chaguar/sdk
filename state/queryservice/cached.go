/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice

import (
	"bytes"
	"context"
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/state"
)

// numShards is the number of independently locked parts of the cache.
const numShards = 64

// fillTimeout bounds a query-service read that fills the cache. The read does
// not stop when the caller that started it gives up, since others may wait for
// it, so it needs a bound of its own.
const fillTimeout = 30 * time.Second

// CachedStore reads world state from the query service and keeps what it read
// in memory, so a key costs one query-service read the first time it is used
// and none after that while it stays cached. It keeps nothing across a restart
// and needs no replay: an empty cache is never stale.
//
// A miss is read without a view, so the answer reflects every block committed
// before the read arrived. Reads are therefore current but not consistent with
// each other: a snapshot can see one key before a block and another after it.
// That is safe for endorsement, where any such mix includes a read whose
// version the committer rejects. It is not safe for read-only calls, which
// nothing validates: serve those from Store, which reads through a view.
//
// Committed blocks keep the cache current. When a write carries the version
// the committer gave it, as writes from the Fabric-X notification stream do,
// a cached key takes the new value if the version is higher than the one it
// holds. Otherwise the key is removed, and the next read fetches it again. A
// block never adds a key to the cache, so it can never install an old value,
// however far behind the delivered blocks are, and no start height is needed.
// Hand it only blocks the committer has already applied, such as those from
// its deliver or notification service: a key evicted before the write is
// visible would be read back stale. Hand it every block, with all the
// namespaces it reads and their read-write sets: a write it never sees leaves
// the key stale until the next one.
//
// A snapshot remembers each key it has read, so a transaction that reads a key
// twice sees the same record both times, even if a block changed the cache in
// between. The read set then reports the version the transaction computed on.
//
// The cache does not evict on its own: it grows with the set of keys read,
// including keys that were never written. Do not use it where untrusted
// callers choose the keys read.
//
// Records never have IsDelete set. Under Fabric-X a deleted key keeps its row
// and its version with an empty value, and a read of it must report that
// version.
type CachedStore struct {
	client Client
	seed   maphash.Seed
	shards [numShards]cacheShard
	height atomic.Uint64

	hits, misses, evictions, updates, conflicts atomic.Uint64
}

var _ state.KVS = (*CachedStore)(nil)

// cacheShard holds one part of the cache. An absent key is unknown. A key
// mapped to nil is known never written. A key mapped to a record is present,
// possibly with an empty value.
type cacheShard struct {
	mu      sync.Mutex
	entries map[string]*blocks.WriteRecord
	fills   map[string]*fill // the read in flight for a key, if any
}

// fill is one query-service read of a key that is not cached. Concurrent
// misses on the key wait for it instead of reading again.
type fill struct {
	done chan struct{}
	rec  *blocks.WriteRecord
	err  error
	// stale is set when a block writes the key while the read is in flight.
	// The read may predate that block, so it must not enter the cache, and a
	// new miss must not wait for it. Guarded by the shard's mutex.
	stale bool
}

// CacheStats counts cache events since the store was created.
type CacheStats struct {
	// Hits and Misses count reads of the cache. A miss reads the query service
	// or waits for a read already in flight.
	Hits, Misses uint64
	// Evictions counts cached keys removed because a block wrote them with
	// no version.
	Evictions uint64
	// Updates counts cached keys a block moved to a newer version in place.
	Updates uint64
	// Conflicts counts block writes that reported the version a key already
	// had in the cache, but with a different value. Such a key is removed. It
	// should always be zero.
	Conflicts uint64
}

// NewCachedStore returns a CachedStore reading through client.
func NewCachedStore(client Client) *CachedStore {
	s := &CachedStore{client: client, seed: maphash.MakeSeed()}
	for i := range s.shards {
		s.shards[i].entries = map[string]*blocks.WriteRecord{}
		s.shards[i].fills = map[string]*fill{}
	}
	return s
}

// Snapshot opens a view of the latest state. Reads through it use ctx. It
// holds no query-service resources, so Close does nothing.
func (s *CachedStore) Snapshot(ctx context.Context) (state.Snapshot, error) {
	return &cachedSnapshot{ctx: ctx, store: s, memo: map[string]*blocks.WriteRecord{}}, nil
}

// SnapshotAt opens a view of the latest state if block is at or above the last
// block seen, so a caller that names the current block explicitly still gets
// an answer. Older blocks return state.ErrHistoryUnavailable. The snapshot is
// not isolated from later blocks: a key it has not read yet is read at its
// latest state. Only the keys it has read stay fixed.
func (s *CachedStore) SnapshotAt(ctx context.Context, block uint64) (state.Snapshot, error) {
	if block < s.height.Load() {
		return nil, state.ErrHistoryUnavailable
	}
	return s.Snapshot(ctx)
}

// Get reads the latest committed record, or nil if the key was never written.
func (s *CachedStore) Get(namespace, key string) (*blocks.WriteRecord, error) {
	rec, err := s.read(context.Background(), namespace, key)
	return cloneRecord(rec), err
}

// Handle applies to the cache every write of a valid transaction in the
// block: it updates a cached key in place if the write carries a newer
// version, and removes the key if the write carries no version. It records
// the block's height. Blocks arrive one at a time.
func (s *CachedStore) Handle(_ context.Context, b blocks.Block) error {
	for _, tx := range b.Transactions {
		if !tx.Valid() {
			continue
		}
		for _, ns := range tx.NsRWS {
			for _, w := range ns.RWS.Writes {
				ck := cacheKey(ns.Namespace, w.Key)
				if w.Version == nil {
					s.invalidate(ck)
					continue
				}
				s.update(ck, &blocks.WriteRecord{
					Namespace: ns.Namespace, Key: w.Key, Version: *w.Version, Value: bytes.Clone(w.Value),
				})
			}
		}
	}
	if b.Number > s.height.Load() {
		s.height.Store(b.Number)
	}
	return nil
}

// SetBlockNumber sets the last block seen, so a synchronizer resumes after it
// rather than replaying blocks this store has no use for. Pass the last
// committed block, that is the committer's height minus one: a block skipped
// here never evicts the keys it wrote. Call before the synchronizer starts.
func (s *CachedStore) SetBlockNumber(n uint64) { s.height.Store(n) }

// BlockNumber returns the last block seen.
func (s *CachedStore) BlockNumber(context.Context) (uint64, error) { return s.height.Load(), nil }

// Stats returns the cache counters.
func (s *CachedStore) Stats() CacheStats {
	return CacheStats{
		Hits:      s.hits.Load(),
		Misses:    s.misses.Load(),
		Evictions: s.evictions.Load(),
		Updates:   s.updates.Load(),
		Conflicts: s.conflicts.Load(),
	}
}

// Close closes the client.
func (s *CachedStore) Close() error { return s.client.Close() }

func cacheKey(namespace, key string) string { return namespace + "\x00" + key }

func (s *CachedStore) shard(ck string) *cacheShard {
	return &s.shards[maphash.String(s.seed, ck)%numShards]
}

// read returns the record for a key from the cache, or from the query service
// on a miss. The record is shared with the cache: callers must not modify it.
func (s *CachedStore) read(ctx context.Context, namespace, key string) (*blocks.WriteRecord, error) {
	ck := cacheKey(namespace, key)
	sh := s.shard(ck)

	sh.mu.Lock()
	if rec, ok := sh.entries[ck]; ok {
		sh.mu.Unlock()
		s.hits.Add(1)
		return rec, nil
	}
	s.misses.Add(1)
	f := sh.fills[ck]
	if f == nil || f.stale {
		f = &fill{done: make(chan struct{})}
		sh.fills[ck] = f
		// The read runs on its own so that it serves every waiter even if
		// the caller that started it gives up.
		go s.runFill(context.WithoutCancel(ctx), sh, ck, f, namespace, key)
	}
	sh.mu.Unlock()

	select {
	case <-f.done:
		return f.rec, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// runFill reads a key from the query service, without a view, and puts the
// answer in the cache unless a block wrote the key in the meantime.
func (s *CachedStore) runFill(ctx context.Context, sh *cacheShard, ck string, f *fill, namespace, key string) {
	ctx, cancel := context.WithTimeout(ctx, fillTimeout)
	rec, err := s.fetch(ctx, namespace, key)
	cancel()

	sh.mu.Lock()
	if sh.fills[ck] == f {
		delete(sh.fills, ck)
	}
	f.rec, f.err = rec, err
	if err == nil && !f.stale {
		// Only a fill adds keys, one fill per key at a time, and a block
		// that wrote the key would have marked it stale: the key is unknown.
		sh.entries[ck] = rec
	}
	sh.mu.Unlock()
	close(f.done)
}

// fetch reads one key from the query service without a view.
func (s *CachedStore) fetch(ctx context.Context, namespace, key string) (*blocks.WriteRecord, error) {
	rows, err := s.client.GetRows(ctx, "", namespace, [][]byte{[]byte(key)})
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		if string(r.Key) == key {
			return &blocks.WriteRecord{Namespace: namespace, Key: key, Version: r.Version, Value: r.Value}, nil
		}
	}
	return nil, nil
}

// invalidate removes a key from the cache and marks any read of it in flight
// as stale.
func (s *CachedStore) invalidate(ck string) {
	sh := s.shard(ck)
	sh.mu.Lock()
	if _, ok := sh.entries[ck]; ok {
		delete(sh.entries, ck)
		s.evictions.Add(1)
	}
	if f := sh.fills[ck]; f != nil {
		f.stale = true
	}
	sh.mu.Unlock()
}

// update applies a committed write to a cached key: a higher version replaces
// the cached record, an older one is ignored. A key not in the cache stays out
// of it. A read of the key in flight is marked stale, as in invalidate.
func (s *CachedStore) update(ck string, rec *blocks.WriteRecord) {
	sh := s.shard(ck)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if f := sh.fills[ck]; f != nil {
		f.stale = true
	}
	cur, ok := sh.entries[ck]
	switch {
	case !ok:
		// Not cached: adding it here could install a value a later block has
		// already replaced.
	case cur == nil || rec.Version > cur.Version:
		sh.entries[ck] = rec
		s.updates.Add(1)
	case rec.Version == cur.Version && !bytes.Equal(rec.Value, cur.Value):
		// One of the two answers is wrong: let the next read fetch the truth.
		delete(sh.entries, ck)
		s.conflicts.Add(1)
	}
}

func cloneRecord(rec *blocks.WriteRecord) *blocks.WriteRecord {
	if rec == nil {
		return nil
	}
	c := *rec
	c.Value = bytes.Clone(rec.Value)
	return &c
}

// cachedSnapshot reads through the store's cache, and remembers each key it
// read so that a second read returns the same record.
type cachedSnapshot struct {
	ctx   context.Context
	store *CachedStore
	mu    sync.Mutex
	memo  map[string]*blocks.WriteRecord // nil value: known never written
}

// Get reads a record in the snapshot, or nil if the key was never written.
func (s *cachedSnapshot) Get(namespace, key string) (*blocks.WriteRecord, error) {
	ck := cacheKey(namespace, key)

	s.mu.Lock()
	rec, ok := s.memo[ck]
	s.mu.Unlock()
	if ok {
		return rec, nil
	}

	rec, err := s.store.read(s.ctx, namespace, key)
	if err != nil {
		return nil, err
	}
	rec = cloneRecord(rec)

	s.mu.Lock()
	defer s.mu.Unlock()
	// A concurrent read of the same key may have won: keep the first answer.
	if first, ok := s.memo[ck]; ok {
		return first, nil
	}
	s.memo[ck] = rec
	return rec, nil
}

// Close does nothing: the snapshot holds no query-service resources.
func (s *cachedSnapshot) Close() error { return nil }
