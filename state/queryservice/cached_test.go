/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package queryservice_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/state"
	"github.com/hyperledger/fabric-x-sdk/state/queryservice"
)

// liveClient is a concurrency-safe fake whose rows can change between reads.
// When hold is set, each GetRows reports on started and waits on hold.
type liveClient struct {
	mu        sync.Mutex
	rows      map[string]queryservice.Row // key -> row, for namespace "basic"
	reads     int
	readViews []string
	hold      chan struct{}
	started   chan struct{}
	err       error // returned by GetRows when set
}

func newLiveClient(rows ...queryservice.Row) *liveClient {
	c := &liveClient{rows: map[string]queryservice.Row{}}
	for _, r := range rows {
		c.rows[string(r.Key)] = r
	}
	return c
}

func (c *liveClient) set(key, value string, version uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rows[key] = queryservice.Row{Key: []byte(key), Value: []byte(value), Version: version}
}

// setHold sets the channel that each later GetRows waits on; nil stops holding.
func (c *liveClient) setHold(hold chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hold = hold
}

func (c *liveClient) readCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads
}

func (c *liveClient) BeginView(context.Context) (string, error) {
	return "", errors.New("cached store must not open views")
}

func (c *liveClient) EndView(context.Context, string) error { return nil }

func (c *liveClient) GetRows(ctx context.Context, viewID, ns string, keys [][]byte) ([]queryservice.Row, error) {
	c.mu.Lock()
	c.reads++
	c.readViews = append(c.readViews, viewID)
	hold, started, failure := c.hold, c.started, c.err
	// Take the answer now, as a database would when the request arrives.
	var out []queryservice.Row
	for _, k := range keys {
		if r, ok := c.rows[string(k)]; ok && ns == "basic" {
			out = append(out, r)
		}
	}
	c.mu.Unlock()

	if hold != nil {
		started <- struct{}{}
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if failure != nil {
		return nil, failure
	}
	return out, nil
}

func (c *liveClient) Close() error { return nil }

func row(key, value string, version uint64) queryservice.Row {
	return queryservice.Row{Key: []byte(key), Value: []byte(value), Version: version}
}

// writeBlock is a block whose single transaction writes keys in namespace basic.
func writeBlock(number uint64, status blocks.Status, keys ...string) blocks.Block {
	var writes []blocks.KVWrite
	for _, k := range keys {
		writes = append(writes, blocks.KVWrite{Key: k, Value: []byte("new")})
	}
	return blocks.Block{Number: number, Transactions: []blocks.Transaction{{
		ID:     "tx",
		Status: status,
		NsRWS:  []blocks.NsReadWriteSet{{Namespace: "basic", RWS: blocks.ReadWriteSet{Writes: writes}}},
	}}}
}

func mustGet(t *testing.T, snap state.Snapshot, key string) *blocks.WriteRecord {
	t.Helper()
	rec, err := snap.Get("basic", key)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	return rec
}

func mustSnapshot(t *testing.T, s *queryservice.CachedStore) state.Snapshot {
	t.Helper()
	snap, err := s.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return snap
}

func TestCachedStoreCachesReadsWithoutView(t *testing.T) {
	client := newLiveClient(row("k1", "v1", 3))
	store := queryservice.NewCachedStore(client)

	for range 2 {
		snap := mustSnapshot(t, store)
		if rec := mustGet(t, snap, "k1"); rec == nil || string(rec.Value) != "v1" || rec.Version != 3 {
			t.Fatalf("Get k1 = %+v, want v1 at version 3", rec)
		}
		if rec := mustGet(t, snap, "absent"); rec != nil {
			t.Fatalf("Get absent = %+v, want nil", rec)
		}
	}
	if got := client.readCount(); got != 2 {
		t.Errorf("client reads = %d, want 2 (one per key across both snapshots)", got)
	}
	for i, v := range client.readViews {
		if v != "" {
			t.Errorf("read %d used view %q, want none", i, v)
		}
	}
	if st := store.Stats(); st.Hits != 2 || st.Misses != 2 {
		t.Errorf("stats = %+v, want 2 hits and 2 misses", st)
	}
}

// A deleted key under Fabric-X keeps its row: an empty value at a version. It
// must read as present, with that version, and never as a delete.
func TestCachedStoreEmptyValueIsPresent(t *testing.T) {
	client := newLiveClient(queryservice.Row{Key: []byte("zeroed"), Version: 4})
	store := queryservice.NewCachedStore(client)

	for range 2 { // once from the query service, once from the cache
		rec := mustGet(t, mustSnapshot(t, store), "zeroed")
		if rec == nil || rec.Version != 4 || len(rec.Value) != 0 || rec.IsDelete {
			t.Fatalf("Get zeroed = %+v, want an empty value at version 4, not a delete", rec)
		}
	}
}

func TestCachedStoreBlockEvictsWrittenKeys(t *testing.T) {
	client := newLiveClient(row("k1", "v1", 0), row("k2", "v2", 0))
	store := queryservice.NewCachedStore(client)
	ctx := context.Background()

	snap := mustSnapshot(t, store)
	mustGet(t, snap, "k1")
	mustGet(t, snap, "k2")

	// An invalid transaction's writes were never applied: k1 stays cached.
	if err := store.Handle(ctx, writeBlock(1, blocks.StatusMVCCConflict, "k1")); err != nil {
		t.Fatal(err)
	}
	client.set("k2", "v2b", 1)
	if err := store.Handle(ctx, writeBlock(2, blocks.StatusCommitted, "k2")); err != nil {
		t.Fatal(err)
	}

	before := client.readCount()
	snap = mustSnapshot(t, store)
	if rec := mustGet(t, snap, "k1"); rec.Version != 0 {
		t.Errorf("k1 version = %d, want 0", rec.Version)
	}
	if rec := mustGet(t, snap, "k2"); string(rec.Value) != "v2b" || rec.Version != 1 {
		t.Errorf("k2 = %+v, want v2b at version 1", rec)
	}
	if got := client.readCount() - before; got != 1 {
		t.Errorf("reads after the blocks = %d, want 1 (only the evicted k2)", got)
	}
	if st := store.Stats(); st.Evictions != 1 {
		t.Errorf("evictions = %d, want 1", st.Evictions)
	}
	if h, _ := store.BlockNumber(ctx); h != 2 {
		t.Errorf("BlockNumber = %d, want 2", h)
	}
}

// Old blocks delivered in any order must never put an old version in the
// cache: a block only evicts, so reads stay current.
func TestCachedStoreReplayOfOldBlocksKeepsReadsCurrent(t *testing.T) {
	client := newLiveClient(row("k1", "v37", 37))
	store := queryservice.NewCachedStore(client)
	ctx := context.Background()

	// Replay before any read: nothing is cached, nothing is installed.
	for n := range uint64(5) {
		if err := store.Handle(ctx, writeBlock(n, blocks.StatusCommitted, "k1")); err != nil {
			t.Fatal(err)
		}
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 37 {
		t.Fatalf("k1 version after replay = %d, want 37", rec.Version)
	}

	// Replay after a read: the key is evicted and read again, still current.
	if err := store.Handle(ctx, writeBlock(3, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 37 {
		t.Fatalf("k1 version after second replay = %d, want 37", rec.Version)
	}
}

// A transaction that reads a key twice must see the same record both times,
// even if a block changes the key in between, so its read set reports the
// version it computed on.
func TestCachedStoreSnapshotFreezesKeysAtFirstRead(t *testing.T) {
	client := newLiveClient(row("k1", "old", 5))
	store := queryservice.NewCachedStore(client)

	snap := mustSnapshot(t, store)
	if rec := mustGet(t, snap, "k1"); rec.Version != 5 {
		t.Fatalf("first read version = %d, want 5", rec.Version)
	}

	client.set("k1", "new", 6)
	if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}

	if rec := mustGet(t, snap, "k1"); rec.Version != 5 || string(rec.Value) != "old" {
		t.Errorf("second read in the same snapshot = %+v, want old at version 5", rec)
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 6 {
		t.Errorf("read in a new snapshot: version = %d, want 6", rec.Version)
	}
}

// A read issued before a block that writes the key can answer after the block
// was handled. Its answer may be from before the block, so it must not enter
// the cache, or the key would read stale until it is written again.
func TestCachedStoreReadInFlightDuringBlockIsNotCached(t *testing.T) {
	client := newLiveClient(row("k1", "old", 5))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	got := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k1")
		got <- rec
	}()
	waitStarted(t, client) // the read has taken its answer: version 5

	client.set("k1", "new", 6)
	if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}
	client.hold <- struct{}{}
	if rec := <-got; rec.Version != 5 {
		t.Fatalf("in-flight read version = %d, want 5", rec.Version)
	}

	client.setHold(nil)
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 6 {
		t.Errorf("read after the block: version = %d, want 6 (the stale answer was cached)", rec.Version)
	}
}

// A miss that arrives after a block has written the key must not wait for a
// read issued before the block: it reads again.
func TestCachedStoreMissDoesNotJoinStaleRead(t *testing.T) {
	client := newLiveClient(row("k1", "old", 5))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	first := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k1")
		first <- rec
	}()
	waitStarted(t, client)

	client.set("k1", "new", 6)
	if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}

	second := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k1")
		second <- rec
	}()
	waitStarted(t, client) // a second read went out

	client.hold <- struct{}{}
	client.hold <- struct{}{}
	r1, r2 := <-first, <-second
	if r1.Version != 5 || r2.Version != 6 {
		t.Errorf("versions = %d, %d; want 5 for the read before the block and 6 after", r1.Version, r2.Version)
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 6 {
		t.Errorf("cached version = %d, want 6", rec.Version)
	}
}

// Concurrent misses on one key share one query-service read.
func TestCachedStoreConcurrentMissesShareOneRead(t *testing.T) {
	client := newLiveClient(row("k1", "v1", 2))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	const readers = 5
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	for range readers {
		wg.Go(func() {
			rec, err := snapshotGet(store, "k1")
			if err == nil && (rec == nil || rec.Version != 2) {
				err = errors.New("wrong record")
			}
			errs <- err
		})
	}
	waitStarted(t, client)
	waitFor(t, func() bool { return store.Stats().Misses == readers })
	close(client.hold)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := client.readCount(); got != 1 {
		t.Errorf("client reads = %d, want 1", got)
	}
}

// A caller that gives up stops waiting, but the read it started still serves
// the other callers and fills the cache.
func TestCachedStoreCancelledReaderDoesNotFailOthers(t *testing.T) {
	client := newLiveClient(row("k1", "v1", 2))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	ctx, cancel := context.WithCancel(context.Background())
	snap, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancelled := make(chan error)
	go func() {
		_, err := snap.Get("basic", "k1")
		cancelled <- err
	}()
	waitStarted(t, client)

	other := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k1")
		other <- rec
	}()
	waitFor(t, func() bool { return store.Stats().Misses == 2 })

	cancel()
	if err := <-cancelled; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled reader error = %v, want context.Canceled", err)
	}
	close(client.hold)
	if rec := <-other; rec == nil || rec.Version != 2 {
		t.Fatalf("other reader got %+v, want version 2", rec)
	}
	if got := client.readCount(); got != 1 {
		t.Errorf("client reads = %d, want 1", got)
	}
}

func TestCachedStoreSnapshotAt(t *testing.T) {
	store := queryservice.NewCachedStore(newLiveClient())
	store.SetBlockNumber(10)
	ctx := context.Background()

	for _, block := range []uint64{10, 11} {
		if _, err := store.SnapshotAt(ctx, block); err != nil {
			t.Errorf("SnapshotAt(%d) at height 10: %v, want the latest state", block, err)
		}
	}
	if _, err := store.SnapshotAt(ctx, 9); !errors.Is(err, state.ErrHistoryUnavailable) {
		t.Errorf("SnapshotAt(9) at height 10: error = %v, want state.ErrHistoryUnavailable", err)
	}
}

func TestCachedStoreGetReturnsCopy(t *testing.T) {
	store := queryservice.NewCachedStore(newLiveClient(row("k1", "v1", 1)))

	rec, err := store.Get("basic", "k1")
	if err != nil {
		t.Fatal(err)
	}
	rec.Value[0] = 'X'
	rec.Version = 99
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); string(rec.Value) != "v1" || rec.Version != 1 {
		t.Errorf("cached record changed through a returned copy: %+v", rec)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(time.Millisecond)
	}
}

// waitStarted waits for the client to receive a read.
func waitStarted(t *testing.T, c *liveClient) {
	t.Helper()
	select {
	case <-c.started:
	case <-time.After(5 * time.Second):
		t.Fatal("no query-service read started")
	}
}

// snapshotGet reads key through a new snapshot. It is safe to call from any
// goroutine.
func snapshotGet(store *queryservice.CachedStore, key string) (*blocks.WriteRecord, error) {
	snap, err := store.Snapshot(context.Background())
	if err != nil {
		return nil, err
	}
	defer func() { _ = snap.Close() }()
	return snap.Get("basic", key)
}

// A stale read that finishes while a newer read of the key is in flight must
// leave that newer read in place, so later misses still wait for it.
func TestCachedStoreStaleReadKeepsNewerReadInFlight(t *testing.T) {
	client := newLiveClient(row("k1", "old", 5))
	hold1 := make(chan struct{})
	client.hold, client.started = hold1, make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	results := make(chan *blocks.WriteRecord, 3)
	read := func() {
		rec, _ := snapshotGet(store, "k1")
		results <- rec
	}

	go read()
	waitStarted(t, client) // read 1, about to go stale
	client.set("k1", "new", 6)
	if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}
	hold2 := make(chan struct{})
	client.setHold(hold2)
	go read()
	waitStarted(t, client) // read 2, current

	close(hold1) // read 1 finishes, stale
	if rec := <-results; rec.Version != 5 {
		t.Fatalf("stale read version = %d, want 5", rec.Version)
	}
	go read() // must wait for read 2, not start a third
	waitFor(t, func() bool { return store.Stats().Misses == 3 })
	close(hold2)
	for range 2 {
		if rec := <-results; rec.Version != 6 {
			t.Errorf("read version = %d, want 6", rec.Version)
		}
	}
	if got := client.readCount(); got != 2 {
		t.Errorf("client reads = %d, want 2", got)
	}
}

// A failed read is reported to every caller waiting for it and is not cached:
// the next read tries again.
func TestCachedStoreFailedReadIsNotCached(t *testing.T) {
	client := newLiveClient(row("k1", "v1", 2))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	client.err = errors.New("unavailable")
	store := queryservice.NewCachedStore(client)

	errs := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := snapshotGet(store, "k1")
			errs <- err
		}()
	}
	waitStarted(t, client)
	waitFor(t, func() bool { return store.Stats().Misses == 2 })
	close(client.hold)
	for range 2 {
		if err := <-errs; err == nil || err.Error() != "unavailable" {
			t.Errorf("waiter error = %v, want unavailable", err)
		}
	}

	client.mu.Lock()
	client.err, client.hold = nil, nil
	client.mu.Unlock()
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec == nil || rec.Version != 2 {
		t.Fatalf("read after the failure = %+v, want version 2", rec)
	}
	if got := client.readCount(); got != 2 {
		t.Errorf("client reads = %d, want 2 (one failed, one retried)", got)
	}
}

// An answer of "never written" that races the key's first write must not be
// cached, or the key would read as absent until it is written again.
func TestCachedStoreAbsentReadDuringFirstWriteIsNotCached(t *testing.T) {
	client := newLiveClient()
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	got := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k1")
		got <- rec
	}()
	waitStarted(t, client)
	client.set("k1", "first", 0)
	if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}
	close(client.hold)
	if rec := <-got; rec != nil {
		t.Fatalf("in-flight read = %+v, want nil (never written when it was read)", rec)
	}

	client.setHold(nil)
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec == nil || rec.Version != 0 {
		t.Errorf("read after the first write = %+v, want version 0", rec)
	}
}

// versionedBlock is a block whose single committed transaction writes key at
// version in namespace basic, as the notification stream reports it.
func versionedBlock(number uint64, key, value string, version uint64) blocks.Block {
	return blocks.Block{Number: number, Transactions: []blocks.Transaction{{
		ID:     "tx",
		Status: blocks.StatusCommitted,
		NsRWS: []blocks.NsReadWriteSet{{Namespace: "basic", RWS: blocks.ReadWriteSet{
			Writes: []blocks.KVWrite{{Key: key, Value: []byte(value), Version: &version}},
		}}},
	}}}
}

// A write that carries its committed version updates a cached key in place,
// so the next read needs no query-service read.
func TestCachedStoreVersionedWriteUpdatesInPlace(t *testing.T) {
	client := newLiveClient(row("k1", "old", 5))
	store := queryservice.NewCachedStore(client)
	ctx := context.Background()

	snap := mustSnapshot(t, store)
	mustGet(t, snap, "k1")
	mustGet(t, snap, "absent")

	for _, b := range []blocks.Block{
		versionedBlock(1, "k1", "new", 6),
		versionedBlock(2, "absent", "first", 0), // known never written, now written
	} {
		if err := store.Handle(ctx, b); err != nil {
			t.Fatal(err)
		}
	}

	before := client.readCount()
	snap = mustSnapshot(t, store)
	if rec := mustGet(t, snap, "k1"); string(rec.Value) != "new" || rec.Version != 6 {
		t.Errorf("k1 = %+v, want new at version 6", rec)
	}
	if rec := mustGet(t, snap, "absent"); rec == nil || string(rec.Value) != "first" || rec.Version != 0 {
		t.Errorf("absent = %+v, want first at version 0", rec)
	}
	if got := client.readCount() - before; got != 0 {
		t.Errorf("reads after the blocks = %d, want 0", got)
	}
	if st := store.Stats(); st.Updates != 2 || st.Evictions != 0 {
		t.Errorf("stats = %+v, want 2 updates and no evictions", st)
	}
}

// A replayed write with an older version must not move a cached key back, and
// a write with the cached version must not change it.
func TestCachedStoreOlderVersionedWriteIsIgnored(t *testing.T) {
	client := newLiveClient(row("k1", "v37", 37))
	store := queryservice.NewCachedStore(client)
	ctx := context.Background()
	mustGet(t, mustSnapshot(t, store), "k1")

	for _, b := range []blocks.Block{
		versionedBlock(12, "k1", "v0", 0),
		versionedBlock(13, "k1", "v37", 37), // same version, same value: no conflict
		versionedBlock(14, "k1", "other", 37),
	} {
		if err := store.Handle(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	// The conflicting write evicted k1, so it is read again from the query service.
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); string(rec.Value) != "v37" || rec.Version != 37 {
		t.Errorf("k1 = %+v, want v37 at version 37", rec)
	}
	if st := store.Stats(); st.Updates != 0 || st.Conflicts != 1 || client.readCount() != 2 {
		t.Errorf("stats = %+v, reads = %d; want no updates, 1 conflict and the key read again", st, client.readCount())
	}
}

// A versioned write for a key that is not cached must not add it: a later
// block may already have replaced that version.
func TestCachedStoreVersionedWriteDoesNotInsert(t *testing.T) {
	client := newLiveClient(row("k1", "v9", 9))
	store := queryservice.NewCachedStore(client)
	if err := store.Handle(context.Background(), versionedBlock(1, "k1", "v0", 0)); err != nil {
		t.Fatal(err)
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 9 {
		t.Errorf("k1 version = %d, want 9 from the query service", rec.Version)
	}
	if got := client.readCount(); got != 1 {
		t.Errorf("client reads = %d, want 1", got)
	}
}

// A read in flight when a versioned write lands is stale too, and must not
// enter the cache.
func TestCachedStoreReadInFlightDuringVersionedWriteIsNotCached(t *testing.T) {
	client := newLiveClient(row("k1", "old", 5))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	got := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k1")
		got <- rec
	}()
	waitStarted(t, client)
	client.set("k1", "new", 6)
	if err := store.Handle(context.Background(), versionedBlock(1, "k1", "new", 6)); err != nil {
		t.Fatal(err)
	}
	close(client.hold)
	if rec := <-got; rec.Version != 5 {
		t.Fatalf("in-flight read version = %d, want 5", rec.Version)
	}

	client.setHold(nil)
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 6 {
		t.Errorf("read after the block: version = %d, want 6", rec.Version)
	}
}

// A versioned delete leaves a present record with an empty value at the new
// version, which a read must report, not a missing key.
func TestCachedStoreVersionedDeleteKeepsTheRow(t *testing.T) {
	store := queryservice.NewCachedStore(newLiveClient(row("k1", "v0", 0)))
	mustGet(t, mustSnapshot(t, store), "k1")

	version := uint64(1)
	if err := store.Handle(context.Background(), blocks.Block{Number: 1, Transactions: []blocks.Transaction{{
		ID:     "tx",
		Status: blocks.StatusCommitted,
		NsRWS: []blocks.NsReadWriteSet{{Namespace: "basic", RWS: blocks.ReadWriteSet{
			Writes: []blocks.KVWrite{{Key: "k1", IsDelete: true, Version: &version}},
		}}},
	}}}); err != nil {
		t.Fatal(err)
	}
	rec := mustGet(t, mustSnapshot(t, store), "k1")
	if rec == nil || rec.Version != 1 || len(rec.Value) != 0 || rec.IsDelete {
		t.Fatalf("k1 = %+v, want an empty value at version 1, not a delete", rec)
	}
}
