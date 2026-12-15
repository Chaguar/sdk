/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice

import (
	"bytes"
	"context"
	"fmt"
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/state"
)

// DefaultShards is the number of independently locked parts of the cache,
// unless WithShards sets another number.
const DefaultShards = 64

// DefaultFillTimeout bounds a query-service read that fills the cache, unless
// WithFillTimeout sets another bound. The read does not stop when the caller
// that started it gives up, since others may wait for it, so it needs a bound
// of its own.
const DefaultFillTimeout = 30 * time.Second

// maxRefetches bounds how often one fill reads again because blocks keep
// writing the key without a version while it is in flight. Past it, the fill
// answers its waiters but leaves the key out of the cache.
const maxRefetches = 3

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
// holds. A write without a version, as from the deliver service, removes the
// key, and the next read fetches it again. A block never adds a key to the
// cache on its own, so it can never install an old value, however far behind
// the delivered blocks are, and no start height is needed.
//
// A block can write a key while a read of it is in flight. A write with a
// version is held by the read, and the newer of the two answers enters the
// cache when the read returns. A write without a version makes the read fetch
// again before it returns, since its answer may predate the write. Readers of
// the key wait for the read in flight either way.
//
// Hand it only blocks the committer has already applied, such as those from
// its deliver or notification service: a key evicted before the write is
// visible would be read back stale. Hand it every block, with all the
// namespaces it reads and their read-write sets: a write it never sees leaves
// the key stale until the next one.
//
// A snapshot remembers each key it has read, so a transaction that reads a key
// twice sees the same record both times, even if a block changed the cache in
// between. The read set then reports the version the transaction computed on.
// That is all a snapshot fixes: a key it reads for the first time is read at
// its latest state, so a snapshot is not isolated from later blocks. Records
// are shared with the cache and with other callers: do not modify them.
//
// The cache does not evict on its own: it grows with the set of keys read,
// including keys that were never written. Do not use it where untrusted
// callers choose the keys read.
//
// Records never have IsDelete set. Under Fabric-X a deleted key keeps its row
// and its version with an empty value, and a read of it must report that
// version.
type CachedStore struct {
	client      Client
	fillTimeout time.Duration
	seed        maphash.Seed
	shards      []cacheShard
	height      atomic.Uint64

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
// reads of the key wait for it instead of reading again. While a fill is in
// flight its key has no cache entry. Fields other than done are guarded by the
// shard's mutex until done is closed, and read-only after.
type fill struct {
	done chan struct{}
	// rec and err are the answer, set before done is closed.
	rec *blocks.WriteRecord
	err error
	// block is the newest record a block wrote, with its version, while the
	// read was in flight. It wins over the read's answer if it is newer.
	block *blocks.WriteRecord
	// refetch is set when a block writes the key without a version while the
	// read is in flight: the answer may predate that write, so the fill reads
	// again before it returns.
	refetch bool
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
	// Conflicts counts two answers for one key at the same version with
	// different values. Each one is reported as an error. It must stay zero.
	Conflicts uint64
}

// CachedStoreOption configures a CachedStore.
type CachedStoreOption func(*CachedStore)

// WithFillTimeout bounds each query-service read that fills the cache.
// The default is DefaultFillTimeout, which a d of zero or less keeps.
func WithFillTimeout(d time.Duration) CachedStoreOption {
	return func(s *CachedStore) {
		if d > 0 {
			s.fillTimeout = d
		}
	}
}

// WithShards sets the number of independently locked parts of the cache. More
// parts let more readers and blocks work on the cache at once. The default is
// DefaultShards, which an n of zero or less keeps.
func WithShards(n int) CachedStoreOption {
	return func(s *CachedStore) {
		if n > 0 {
			s.shards = make([]cacheShard, n)
		}
	}
}

// NewCachedStore returns a CachedStore reading through client.
func NewCachedStore(client Client, opts ...CachedStoreOption) *CachedStore {
	s := &CachedStore{client: client, fillTimeout: DefaultFillTimeout, seed: maphash.MakeSeed()}
	for _, opt := range opts {
		opt(s)
	}
	if s.shards == nil {
		s.shards = make([]cacheShard, DefaultShards)
	}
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

// SnapshotAt returns state.ErrHistoryUnavailable: the store keeps no history,
// and its reads are not fixed at any block, so it cannot serve the state as of
// one. Use Snapshot.
func (s *CachedStore) SnapshotAt(context.Context, uint64) (state.Snapshot, error) {
	return nil, state.ErrHistoryUnavailable
}

// Get reads the latest committed record, or nil if the key was never written.
// The record is shared with the cache: do not modify it.
func (s *CachedStore) Get(namespace, key string) (*blocks.WriteRecord, error) {
	return s.read(context.Background(), namespace, key)
}

// Handle applies to the cache every write of a valid transaction in the
// block: a write with a version updates the key if it is newer, and a write
// without one removes the key so that the next read fetches it. It records the
// block's height. Blocks arrive one at a time.
//
// It returns an error if a write reports the version the store already holds
// for the key but a different value. The committer assigns each version once,
// so that means the store or its sources are broken, and processing must stop.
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
				rec := &blocks.WriteRecord{Namespace: ns.Namespace, Key: w.Key, Version: *w.Version, Value: bytes.Clone(w.Value)}
				if err := s.update(ck, rec); err != nil {
					return fmt.Errorf("block %d: %w", b.Number, err)
				}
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
	return &s.shards[maphash.String(s.seed, ck)%uint64(len(s.shards))]
}

// read returns the record for a key from the cache, or from the query service
// on a miss. The record is shared with the cache: callers must not modify it.
func (s *CachedStore) read(ctx context.Context, namespace, key string) (*blocks.WriteRecord, error) {
	ck := cacheKey(namespace, key)
	sh := s.shard(ck)

	sh.mu.Lock()
	f := sh.fills[ck]
	if f == nil {
		if rec, ok := sh.entries[ck]; ok {
			sh.mu.Unlock()
			s.hits.Add(1)
			return rec, nil
		}
		f = &fill{done: make(chan struct{})}
		sh.fills[ck] = f
		// The read runs on its own so that it serves every waiter even if
		// the caller that started it gives up.
		go s.runFill(context.WithoutCancel(ctx), sh, ck, f, namespace, key)
	}
	s.misses.Add(1)
	sh.mu.Unlock()

	select {
	case <-f.done:
		return f.rec, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// runFill reads a key from the query service, without a view, and puts the
// newer of its answer and any record a block wrote meanwhile in the cache.
func (s *CachedStore) runFill(ctx context.Context, sh *cacheShard, ck string, f *fill, namespace, key string) {
	var rec *blocks.WriteRecord
	var err error
	for attempt := 0; ; attempt++ {
		fetchCtx, cancel := context.WithTimeout(ctx, s.fillTimeout)
		rec, err = s.fetch(fetchCtx, namespace, key)
		cancel()

		sh.mu.Lock()
		if err != nil || !f.refetch || attempt == maxRefetches {
			break // with the lock held
		}
		// A block wrote the key without a version while the read was out,
		// so the answer may predate it: read again.
		f.refetch = false
		sh.mu.Unlock()
	}

	delete(sh.fills, ck)
	b := f.block
	switch {
	case err != nil:
		f.err = err
	case f.refetch:
		// Still overtaken after maxRefetches: answer, but do not cache.
		f.rec = newer(rec, b)
	case b != nil && rec != nil && b.Version == rec.Version && !bytes.Equal(b.Value, rec.Value):
		s.conflicts.Add(1)
		f.err = conflictError(namespace, key, rec.Version)
	default:
		f.rec = newer(rec, b)
		sh.entries[ck] = f.rec
	}
	sh.mu.Unlock()
	close(f.done)
}

// newer returns the later of the query service's answer and a block's record,
// either of which may be nil; a nil answer means never written, which any
// record supersedes.
func newer(fetched, block *blocks.WriteRecord) *blocks.WriteRecord {
	if block != nil && (fetched == nil || block.Version > fetched.Version) {
		return block
	}
	return fetched
}

// conflictError reports two values committed under one version of a key. The
// committer assigns each version once, so this means a broken store or source,
// and state can no longer be trusted. Handle returns it, which stops block
// processing; a read that finds it returns it to its waiters.
func conflictError(namespace, key string, version uint64) error {
	return fmt.Errorf("queryservice: key %q in namespace %q has two values at version %d", key, namespace, version)
}

// fetch reads one key from the query service without a view.
func (s *CachedStore) fetch(ctx context.Context, namespace, key string) (*blocks.WriteRecord, error) {
	rows, err := s.client.GetRows(ctx, "", namespace, [][]byte{[]byte(key)})
	if err != nil {
		return nil, err
	}
	switch {
	case len(rows) == 0:
		return nil, nil // never written
	case len(rows) > 1:
		return nil, fmt.Errorf("queryservice: asked for key %q in namespace %q, got %d rows", key, namespace, len(rows))
	case string(rows[0].Key) != key:
		return nil, fmt.Errorf("queryservice: asked for key %q in namespace %q, got key %q", key, namespace, rows[0].Key)
	}
	return &blocks.WriteRecord{Namespace: namespace, Key: key, Version: rows[0].Version, Value: rows[0].Value}, nil
}

// invalidate applies a write without a version: it removes the key from the
// cache, and makes a read of it in flight fetch again.
func (s *CachedStore) invalidate(ck string) {
	sh := s.shard(ck)
	sh.mu.Lock()
	if _, ok := sh.entries[ck]; ok {
		delete(sh.entries, ck)
		s.evictions.Add(1)
	}
	if f := sh.fills[ck]; f != nil {
		f.refetch = true
	}
	sh.mu.Unlock()
}

// update applies a write with a version: a newer version replaces the cached
// record, or is held by the read in flight. An older one is ignored, and a key
// neither cached nor being read stays out, since a later block may already
// have replaced the version. The same version with a different value is an
// error.
func (s *CachedStore) update(ck string, rec *blocks.WriteRecord) error {
	sh := s.shard(ck)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if f := sh.fills[ck]; f != nil {
		if f.block != nil && rec.Version == f.block.Version && !bytes.Equal(rec.Value, f.block.Value) {
			s.conflicts.Add(1)
			return conflictError(rec.Namespace, rec.Key, rec.Version)
		}
		if f.block == nil || rec.Version > f.block.Version {
			f.block = rec
		}
		return nil
	}
	cur, ok := sh.entries[ck]
	switch {
	case !ok:
		// Neither cached nor being read: see above.
	case cur == nil || rec.Version > cur.Version:
		sh.entries[ck] = rec
		s.updates.Add(1)
	case rec.Version == cur.Version && !bytes.Equal(rec.Value, cur.Value):
		s.conflicts.Add(1)
		return conflictError(rec.Namespace, rec.Key, rec.Version)
	}
	return nil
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
// The record is shared with the cache: do not modify it.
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
