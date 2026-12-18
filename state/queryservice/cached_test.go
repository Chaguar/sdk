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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Chaguar/sdk/blocks"
	"github.com/Chaguar/sdk/state"
	"github.com/Chaguar/sdk/state/queryservice"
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

// A deleted key under Chaguar keeps its row: an empty value at a version. It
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

func TestCachedStoreBlockInvalidatesWrittenKeys(t *testing.T) {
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
		t.Errorf("reads after the blocks = %d, want 1 (only the invalidated k2)", got)
	}
	if st := store.Stats(); st.Invalidations != 1 {
		t.Errorf("invalidations = %d, want 1", st.Invalidations)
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

// A read issued before a block that writes the key without a version can
// answer after the block was handled, from before the block. Its waiters get
// that answer, but it stays out of the cache, so the next read fetches again.
func TestCachedStoreVersionlessWriteDuringReadIsNotCached(t *testing.T) {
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
	close(client.hold)
	if rec := <-got; rec.Version != 5 {
		t.Fatalf("in-flight read version = %d, want 5", rec.Version)
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 6 || client.readCount() != 2 {
		t.Errorf("next read = version %d after %d reads, want version 6 fetched again", rec.Version, client.readCount())
	}
}

// A miss that arrives while a read of the key is in flight waits for it,
// even after a block has written the key, instead of reading again.
func TestCachedStoreMissWaitsForReadInFlight(t *testing.T) {
	client := newLiveClient(row("k1", "old", 5))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	results := make(chan *blocks.WriteRecord, 2)
	read := func() {
		rec, _ := snapshotGet(store, "k1")
		results <- rec
	}
	go read()
	waitStarted(t, client)

	client.set("k1", "new", 6)
	if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}
	go read()
	waitFor(t, func() bool { return store.Stats().Misses == 2 })

	close(client.hold)
	for range 2 {
		if rec := <-results; rec.Version != 5 {
			t.Errorf("read version = %d, want 5 from the shared read", rec.Version)
		}
	}
	if got := client.readCount(); got != 1 {
		t.Errorf("client reads = %d, want 1", got)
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

// The store keeps no history and its reads are not fixed at any block, so it
// serves no snapshot at a height, not even the current one.
func TestCachedStoreSnapshotAtHasNoHistory(t *testing.T) {
	store := queryservice.NewCachedStore(newLiveClient())
	store.SetBlockNumber(10)
	for _, block := range []uint64{0, 9, 10, 11} {
		if _, err := store.SnapshotAt(context.Background(), block); !errors.Is(err, state.ErrHistoryUnavailable) {
			t.Errorf("SnapshotAt(%d): error = %v, want state.ErrHistoryUnavailable", block, err)
		}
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
	if st := store.Stats(); st.Updates != 2 || st.Invalidations != 0 {
		t.Errorf("stats = %+v, want 2 updates and no invalidations", st)
	}
}

// A replayed write with an older version must not move a cached key back, and
// a write with the cached version and value changes nothing.
func TestCachedStoreOlderVersionedWriteIsIgnored(t *testing.T) {
	client := newLiveClient(row("k1", "v37", 37))
	store := queryservice.NewCachedStore(client)
	ctx := context.Background()
	mustGet(t, mustSnapshot(t, store), "k1")

	for _, b := range []blocks.Block{
		versionedBlock(12, "k1", "v0", 0),
		versionedBlock(13, "k1", "v37", 37),
	} {
		if err := store.Handle(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); string(rec.Value) != "v37" || rec.Version != 37 {
		t.Errorf("k1 = %+v, want v37 at version 37", rec)
	}
	if st := store.Stats(); st.Updates != 0 || st.Conflicts != 0 || client.readCount() != 1 {
		t.Errorf("stats = %+v, reads = %d; want no updates, no conflicts and one read", st, client.readCount())
	}
}

// Two values at one version mean a broken store or source, so Handle reports
// it as an error.
func TestCachedStoreConflictingWriteIsAnError(t *testing.T) {
	store := queryservice.NewCachedStore(newLiveClient(row("k1", "v37", 37)))
	mustGet(t, mustSnapshot(t, store), "k1")

	err := store.Handle(context.Background(), versionedBlock(14, "k1", "other", 37))
	if err == nil || !strings.Contains(err.Error(), "two values at version 37") {
		t.Fatalf("Handle error = %v, want a conflict at version 37", err)
	}
	if st := store.Stats(); st.Conflicts != 1 {
		t.Errorf("conflicts = %d, want 1", st.Conflicts)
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

// A block can write the key with a version while a read of it is in flight.
// The newer of the two answers is returned and cached, with no further read.
func TestCachedStoreVersionedWriteDuringReadKeepsTheNewer(t *testing.T) {
	for _, tc := range []struct {
		name         string
		blockVersion uint64
		wantValue    string
		wantVersion  uint64
	}{
		{"block newer", 6, "block", 6},
		{"block older, a replay", 3, "fetched", 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newLiveClient(row("k1", "fetched", 5))
			client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
			store := queryservice.NewCachedStore(client)

			got := make(chan *blocks.WriteRecord)
			go func() {
				rec, _ := snapshotGet(store, "k1")
				got <- rec
			}()
			waitStarted(t, client) // the read has taken its answer: version 5
			if err := store.Handle(context.Background(), versionedBlock(1, "k1", "block", tc.blockVersion)); err != nil {
				t.Fatal(err)
			}
			close(client.hold)
			if rec := <-got; string(rec.Value) != tc.wantValue || rec.Version != tc.wantVersion {
				t.Fatalf("read = %+v, want %s at version %d", rec, tc.wantValue, tc.wantVersion)
			}
			if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != tc.wantVersion || client.readCount() != 1 {
				t.Errorf("cached = %+v after %d reads, want version %d from the cache", rec, client.readCount(), tc.wantVersion)
			}
		})
	}
}

// A block's value and the read's answer at the same version but different
// values are a conflict: the waiting reader gets an error and nothing is cached.
func TestCachedStoreConflictDuringReadIsAnError(t *testing.T) {
	client := newLiveClient(row("k1", "fetched", 5))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	errs := make(chan error)
	go func() {
		_, err := snapshotGet(store, "k1")
		errs <- err
	}()
	waitStarted(t, client)
	if err := store.Handle(context.Background(), versionedBlock(1, "k1", "block", 5)); err != nil {
		t.Fatal(err)
	}
	close(client.hold)
	if err := <-errs; err == nil || !strings.Contains(err.Error(), "two values at version 5") {
		t.Fatalf("read error = %v, want a conflict at version 5", err)
	}
	if store.Stats().Conflicts != 1 {
		t.Errorf("conflicts = %d, want 1", store.Stats().Conflicts)
	}
	mustGet(t, mustSnapshot(t, store), "k1")
	if got := client.readCount(); got != 2 {
		t.Errorf("client reads = %d, want 2 (the conflict was not cached)", got)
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

// rowsClient answers every read with the same rows, whatever key is asked for.
type rowsClient struct{ rows []queryservice.Row }

func (c rowsClient) BeginView(context.Context) (string, error) { return "", nil }
func (c rowsClient) EndView(context.Context, string) error     { return nil }
func (c rowsClient) Close() error                              { return nil }
func (c rowsClient) GetRows(context.Context, string, string, [][]byte) ([]queryservice.Row, error) {
	return c.rows, nil
}

// An answer with a row for another key, or with more than one row, is not
// something the query service may return for a one-key read: report it, and
// do not cache "never written" for the key.
func TestCachedStoreRejectsUnexpectedRows(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows []queryservice.Row
		want string
	}{
		{"other key", []queryservice.Row{row("k2", "v", 1)}, `got key "k2"`},
		{"two rows", []queryservice.Row{row("k1", "v", 1), row("k1", "w", 2)}, "got 2 rows"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := queryservice.NewCachedStore(rowsClient{rows: tc.rows})
			if _, err := snapshotGet(store, "k1"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

// WithFillTimeout bounds a read that the query service never answers.
func TestCachedStoreFillTimeout(t *testing.T) {
	client := newLiveClient(row("k1", "v", 1))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4) // never released
	store := queryservice.NewCachedStore(client, queryservice.WithFillTimeout(50*time.Millisecond))

	start := time.Now()
	if _, err := snapshotGet(store, "k1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("read took %v, want about the 50ms timeout", d)
	}
}

// A block that writes the key with a version and then one without, both while
// a read is in flight: the waiter gets the newer of the read and the versioned
// write, and nothing is cached, since the version-less write may be newer still.
func TestCachedStoreVersionedThenVersionlessWriteDuringRead(t *testing.T) {
	client := newLiveClient(row("k1", "v5", 5))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	got := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k1")
		got <- rec
	}()
	waitStarted(t, client)
	ctx := context.Background()
	if err := store.Handle(ctx, versionedBlock(1, "k1", "v6", 6)); err != nil {
		t.Fatal(err)
	}
	client.set("k1", "v7", 7)
	if err := store.Handle(ctx, writeBlock(2, blocks.StatusCommitted, "k1")); err != nil {
		t.Fatal(err)
	}
	close(client.hold)
	if rec := <-got; rec.Version != 6 {
		t.Fatalf("read version = %d, want 6", rec.Version)
	}
	if rec := mustGet(t, mustSnapshot(t, store), "k1"); rec.Version != 7 || client.readCount() != 2 {
		t.Errorf("next read = version %d after %d reads, want version 7 fetched again", rec.Version, client.readCount())
	}
}

// Two blocks reporting different values at one version while a read is in
// flight are a conflict, which Handle reports.
func TestCachedStoreBlockConflictDuringReadIsAnError(t *testing.T) {
	client := newLiveClient(row("k1", "v", 4))
	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	store := queryservice.NewCachedStore(client)

	done := make(chan struct{})
	go func() {
		_, _ = snapshotGet(store, "k1")
		close(done)
	}()
	waitStarted(t, client)
	ctx := context.Background()
	if err := store.Handle(ctx, versionedBlock(1, "k1", "x", 5)); err != nil {
		t.Fatal(err)
	}
	if err := store.Handle(ctx, versionedBlock(2, "k1", "y", 5)); err == nil || !strings.Contains(err.Error(), "two values at version 5") {
		t.Fatalf("Handle error = %v, want a conflict at version 5", err)
	}
	close(client.hold)
	<-done
}

// WithShards changes how the cache is split, not what it holds: a single part
// and many parts serve the same reads and updates.
func TestCachedStoreWithShards(t *testing.T) {
	for _, n := range []int{1, 7, 0} { // 0 keeps the default
		client := newLiveClient(row("k1", "v5", 5), row("k2", "w", 1))
		store := queryservice.NewCachedStore(client, queryservice.WithShards(n))
		snap := mustSnapshot(t, store)
		mustGet(t, snap, "k1")
		mustGet(t, snap, "k2")
		if err := store.Handle(context.Background(), versionedBlock(1, "k1", "v6", 6)); err != nil {
			t.Fatal(err)
		}
		snap = mustSnapshot(t, store)
		if rec := mustGet(t, snap, "k1"); rec.Version != 6 {
			t.Errorf("shards %d: k1 version = %d, want 6", n, rec.Version)
		}
		if rec := mustGet(t, snap, "k2"); rec.Version != 1 || client.readCount() != 2 {
			t.Errorf("shards %d: k2 = %+v after %d reads, want version 1 from the cache", n, rec, client.readCount())
		}
	}
}

// Bytes counts every cached entry, including an empty value and a key known
// never written, and drops to zero when a block invalidates them all.
func TestCachedStoreBytesTracksEntries(t *testing.T) {
	client := newLiveClient(row("a", "1", 1), row("b", "", 0))
	store := queryservice.NewCachedStore(client)

	snap := mustSnapshot(t, store)
	for _, k := range []string{"a", "b", "missing"} {
		mustGet(t, snap, k)
	}
	st := store.Stats()
	if st.Bytes <= 0 {
		t.Fatalf("Bytes = %d, want > 0", st.Bytes)
	}
	if costs, bytes := queryservice.CostSum(store); costs != bytes || bytes != st.Bytes {
		t.Fatalf("CostSum = %d, %d, want both %d", costs, bytes, st.Bytes)
	}

	if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "a", "b", "missing")); err != nil {
		t.Fatal(err)
	}
	if st := store.Stats(); st.Bytes != 0 || st.Invalidations != 3 {
		t.Errorf("stats = %+v, want 0 bytes and 3 invalidations", st)
	}
}

// An update in place moves Bytes by the difference in size.
func TestCachedStoreBytesFollowUpdates(t *testing.T) {
	client := newLiveClient(row("a", "x", 1))
	store := queryservice.NewCachedStore(client)
	mustGet(t, mustSnapshot(t, store), "a")
	before := store.Stats().Bytes

	if err := store.Handle(context.Background(), versionedBlock(2, "a", strings.Repeat("y", 1000), 2)); err != nil {
		t.Fatal(err)
	}
	after := store.Stats().Bytes
	if after-before < 999 {
		t.Errorf("Bytes grew by %d, want at least 999", after-before)
	}
	if costs, bytes := queryservice.CostSum(store); costs != bytes || bytes != after {
		t.Errorf("CostSum = %d, %d, want both %d", costs, bytes, after)
	}
}

// A read that fails, or is overtaken by a versionless write, caches nothing
// and so costs nothing.
func TestCachedStoreFailedFillCostsNothing(t *testing.T) {
	t.Run("error", func(t *testing.T) {
		client := newLiveClient(row("k1", "v1", 2))
		client.err = errors.New("unavailable")
		store := queryservice.NewCachedStore(client)
		if _, err := snapshotGet(store, "k1"); err == nil {
			t.Fatal("read succeeded, want an error")
		}
		if b := store.Stats().Bytes; b != 0 {
			t.Errorf("Bytes = %d, want 0", b)
		}
	})
	t.Run("overtaken", func(t *testing.T) {
		client := newLiveClient(row("k1", "old", 5))
		client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
		store := queryservice.NewCachedStore(client)

		got := make(chan *blocks.WriteRecord)
		go func() {
			rec, _ := snapshotGet(store, "k1")
			got <- rec
		}()
		waitStarted(t, client)
		if err := store.Handle(context.Background(), writeBlock(1, blocks.StatusCommitted, "k1")); err != nil {
			t.Fatal(err)
		}
		close(client.hold)
		<-got
		if b := store.Stats().Bytes; b != 0 {
			t.Errorf("Bytes = %d, want 0", b)
		}
	})
}

// v32 and v64 are values whose length is a size class, so their capacity, and
// with it the entry's cost, does not depend on how they were allocated.
var (
	v32 = strings.Repeat("x", 32)
	v64 = strings.Repeat("y", 64)
)

// costOf is the cost of caching key in namespace basic with value.
func costOf(key, value string) int64 {
	return queryservice.EntryCost("basic", key, &blocks.WriteRecord{Namespace: "basic", Key: key, Value: []byte(value)})
}

// boundedStore is a single-shard store whose budget fits exactly k entries of
// a one-letter key with a 32-byte value.
func boundedStore(client *liveClient, k int64) (*queryservice.CachedStore, int64) {
	budget := k * costOf("a", v32)
	return queryservice.NewCachedStore(client, queryservice.WithShards(1), queryservice.WithMaxBytes(budget)), budget
}

// read reads key through a new snapshot and fails the test on an error.
func read(t *testing.T, store *queryservice.CachedStore, key string) *blocks.WriteRecord {
	t.Helper()
	return mustGet(t, mustSnapshot(t, store), key)
}

// handle applies b and fails the test on an error.
func handle(t *testing.T, store *queryservice.CachedStore, b blocks.Block) {
	t.Helper()
	if err := store.Handle(context.Background(), b); err != nil {
		t.Fatal(err)
	}
}

// checkCosts fails the test unless the entries' costs, the byte counter and
// Stats agree, and stay within budget.
func checkCosts(t *testing.T, store *queryservice.CachedStore, budget int64) {
	t.Helper()
	costs, bytes := queryservice.CostSum(store)
	if costs != bytes || bytes != store.Stats().Bytes || bytes > budget {
		t.Errorf("costs %d, bytes %d, Stats %d, want all equal and at most %d", costs, bytes, store.Stats().Bytes, budget)
	}
}

// cached reports whether a read of key is served without a query-service read.
func cached(t *testing.T, store *queryservice.CachedStore, client *liveClient, key string) bool {
	t.Helper()
	before := client.readCount()
	read(t, store, key)
	return client.readCount() == before
}

// Adding an entry past the budget evicts the oldest unvisited one.
func TestCachedStoreEvictsOverBudget(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1), row("c", v32, 1))
	store, budget := boundedStore(client, 2)
	for _, k := range []string{"a", "b", "c"} {
		read(t, store, k)
	}
	if st := store.Stats(); st.Evictions != 1 || st.Invalidations != 0 {
		t.Errorf("stats = %+v, want 1 eviction and no invalidations", st)
	}
	checkCosts(t, store, budget)
	if cached(t, store, client, "a") {
		t.Error("a is still cached, want it evicted")
	}
}

// A key hit since it was added survives the next eviction.
func TestCachedStoreEvictionKeepsHotKeys(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1), row("c", v32, 1))
	store, budget := boundedStore(client, 2)
	read(t, store, "a")
	read(t, store, "a") // a hit
	read(t, store, "b")
	read(t, store, "c")
	checkCosts(t, store, budget)
	if !cached(t, store, client, "a") {
		t.Error("a was evicted, want it kept as a hot key")
	}
	if cached(t, store, client, "b") {
		t.Error("b is still cached, want it evicted")
	}
}

// A fill makes room before it adds its entry, so it never evicts itself: with
// a and b both hit since they were added, the scan clears a's bit and b's,
// wraps to the tail and evicts a. c and b stay cached.
func TestCachedStoreFillEvictsBeforeInsert(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1), row("c", v32, 1))
	store, budget := boundedStore(client, 2)
	read(t, store, "a")
	read(t, store, "b")
	read(t, store, "a") // a hit: visited
	read(t, store, "b") // b hit: visited

	rec := read(t, store, "c")
	if rec == nil || rec.Version != 1 || string(rec.Value) != v32 {
		t.Fatalf("c = %+v, want version 1 with value v32", rec)
	}
	if st := store.Stats(); st.Evictions != 1 {
		t.Errorf("Evictions = %d, want 1 (a)", st.Evictions)
	}
	checkCosts(t, store, budget)
	if !cached(t, store, client, "c") {
		t.Error("c was evicted, want it kept: a fill never evicts its own entry")
	}
	if !cached(t, store, client, "b") {
		t.Error("b was evicted, want it kept: the scan only cleared its bit")
	}
	if cached(t, store, client, "a") { // last: this read evicts again
		t.Error("a is still cached, want it evicted")
	}
}

// A block never brings back an evicted key: the next read fetches it.
func TestCachedStoreEvictedKeyIsNotReinsertedByBlock(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1))
	store, budget := boundedStore(client, 1)
	read(t, store, "a")
	read(t, store, "b") // evicts a
	handle(t, store, versionedBlock(2, "a", "new", 2))
	client.set("a", "new", 2)
	checkCosts(t, store, budget)

	before := client.readCount()
	if rec := read(t, store, "a"); rec.Version != 2 {
		t.Errorf("a version = %d, want 2", rec.Version)
	}
	if client.readCount() == before {
		t.Error("a was served from the cache, want a query-service read")
	}
}

// Eviction while a fill is in flight cannot touch the key being read, which
// has no entry, and the fill caches its answer when it returns.
func TestCachedStoreEvictionSparesFillInFlight(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1), row("k", v32, 1))
	store, budget := boundedStore(client, 2)
	read(t, store, "a")
	read(t, store, "b")

	client.hold, client.started = make(chan struct{}), make(chan struct{}, 4)
	got := make(chan *blocks.WriteRecord)
	go func() {
		rec, _ := snapshotGet(store, "k")
		got <- rec
	}()
	waitStarted(t, client)

	handle(t, store, versionedBlock(1, "b", v64, 2)) // b fits only alone
	if st := store.Stats(); st.Evictions != 1 {
		t.Errorf("evictions = %d, want 1 (a)", st.Evictions)
	}

	close(client.hold)
	if rec := <-got; rec == nil || rec.Version != 1 {
		t.Fatalf("k = %+v, want version 1", rec)
	}
	client.mu.Lock()
	client.hold = nil
	client.mu.Unlock()
	if !cached(t, store, client, "k") {
		t.Error("k is not cached after its fill")
	}
	checkCosts(t, store, budget)
}

// A block growing an entry past the shard's share removes it, and one growing
// an entry to fill the share evicts the others.
func TestCachedStoreUpdateGrowsPastShare(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1))
	store, budget := boundedStore(client, 2)
	read(t, store, "a")
	read(t, store, "b")

	before := store.Stats()
	handle(t, store, versionedBlock(1, "b", strings.Repeat("z", 24<<10), 2))
	if st := store.Stats(); st.Evictions != before.Evictions+1 || st.Oversized != before.Oversized+1 || st.Updates != before.Updates {
		t.Errorf("stats = %+v, want one more eviction and oversized, and no more updates than %+v", st, before)
	}
	if b := store.Stats().Bytes; b != costOf("a", v32) {
		t.Errorf("Bytes = %d, want %d for a alone", b, costOf("a", v32))
	}
	checkCosts(t, store, budget)

	read(t, store, "b") // b back at its small size: a and b fill the budget
	read(t, store, "a") // a hit, so the eviction below passes over a to b
	before = store.Stats()
	handle(t, store, versionedBlock(2, "a", v64, 2)) // a fits only alone
	if st := store.Stats(); st.Evictions != before.Evictions+1 {
		t.Errorf("evictions = %d, want %d (b)", st.Evictions, before.Evictions+1)
	}
	checkCosts(t, store, budget)
	if costs, _ := queryservice.CostSum(store); costs != costOf("a", v64) {
		t.Errorf("costs = %d, want %d for a alone", costs, costOf("a", v64))
	}
	if !cached(t, store, client, "a") {
		t.Error("a is not cached")
	}
}

// Stats reads Bytes without the shard lock, so put must never let it pass the
// budget, not even while a block write grows an entry and evicts for it.
func TestCachedStoreBytesNeverOverBudget(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1))
	store, budget := boundedStore(client, 2)
	big := strings.Repeat("z", 200)
	var over atomic.Int64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				if b := store.Stats().Bytes; b > budget {
					over.Store(b)
				}
			}
		}
	}()
	v := uint64(1)
	for range 2000 {
		read(t, store, "a")
		read(t, store, "b")
		v++
		handle(t, store, versionedBlock(v, "a", big, v)) // a grows and evicts b
		v++
		handle(t, store, versionedBlock(v, "a", v32, v)) // a shrinks back
	}
	close(stop)
	<-done
	if b := over.Load(); b != 0 {
		t.Errorf("Stats().Bytes = %d seen, want at most the %d byte budget", b, budget)
	}
}

// An entry larger than the shard's share is returned to its readers but not
// cached.
func TestCachedStoreOversizedEntryIsServedNotCached(t *testing.T) {
	big := strings.Repeat("c", 24<<10)
	client := newLiveClient(row("code", big, 1))
	store := queryservice.NewCachedStore(client, queryservice.WithShards(1), queryservice.WithMaxBytes(1<<10))
	for range 2 {
		if rec := read(t, store, "code"); string(rec.Value) != big {
			t.Fatalf("code = %d bytes, want %d", len(rec.Value), len(big))
		}
	}
	if got := client.readCount(); got != 2 {
		t.Errorf("client reads = %d, want 2", got)
	}
	if st := store.Stats(); st.Bytes != 0 || st.Oversized != 2 {
		t.Errorf("Bytes = %d, Oversized = %d, want 0 and 2", st.Bytes, st.Oversized)
	}
}

// A block write is not a hit: it does not save the key from eviction.
func TestCachedStoreBlockWriteIsNotAHit(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1), row("c", v32, 1))
	store, budget := boundedStore(client, 2)
	read(t, store, "a")
	read(t, store, "b")
	for v := uint64(2); v <= 6; v++ {
		handle(t, store, versionedBlock(v, "a", v32, v))
	}
	read(t, store, "c")
	checkCosts(t, store, budget)
	if !cached(t, store, client, "b") {
		t.Error("b was evicted, want a evicted first")
	}
	if cached(t, store, client, "a") {
		t.Error("a is still cached, want it evicted")
	}
}

// A snapshot keeps the record it read after the cache evicts it.
func TestCachedStoreMemoSurvivesEviction(t *testing.T) {
	client := newLiveClient(row("a", v32, 1), row("b", v32, 1))
	store, budget := boundedStore(client, 1)
	first := mustSnapshot(t, store)
	mustGet(t, first, "a")
	read(t, store, "b") // evicts a
	if st := store.Stats().Evictions; st != 1 {
		t.Fatalf("Evictions = %d, want 1 (a evicted)", st)
	}
	checkCosts(t, store, budget)
	client.set("a", v32, 2)
	if rec := mustGet(t, first, "a"); rec.Version != 1 {
		t.Errorf("a version = %d, want 1 from the snapshot", rec.Version)
	}
}

// A conflicting block write changes neither the entry nor Bytes.
func TestCachedStoreConflictLeavesEntry(t *testing.T) {
	client := newLiveClient(row("a", "x", 1))
	store, _ := boundedStore(client, 2)
	read(t, store, "a")
	before := store.Stats().Bytes
	if err := store.Handle(context.Background(), versionedBlock(2, "a", "other", 1)); err == nil {
		t.Fatal("Handle succeeded, want a conflict error")
	}
	if b := store.Stats().Bytes; b != before {
		t.Errorf("Bytes = %d, want %d", b, before)
	}
	n := client.readCount()
	if rec := read(t, store, "a"); string(rec.Value) != "x" || rec.Version != 1 || client.readCount() != n {
		t.Errorf("a = %+v, want x at version 1 from the cache", rec)
	}
}

// A budget too small for any entry caches nothing, and every read still
// succeeds.
func TestCachedStoreTinyBudgetCachesNothing(t *testing.T) {
	client := newLiveClient(row("a", "1", 1), row("b", "2", 1))
	store := queryservice.NewCachedStore(client, queryservice.WithMaxBytes(10))
	for i := range 2 {
		for _, k := range []string{"a", "b"} {
			read(t, store, k)
		}
		if got := client.readCount(); got != 2*(i+1) {
			t.Errorf("client reads = %d, want %d", got, 2*(i+1))
		}
	}
	if b := store.Stats().Bytes; b != 0 {
		t.Errorf("Bytes = %d, want 0", b)
	}
}

// The budget is split across shards after all options apply, whatever their
// order: a 200 KiB entry fits a quarter of 1 MiB, a 300 KiB one does not.
func TestCachedStoreOptionOrder(t *testing.T) {
	rows := []queryservice.Row{row("fits", strings.Repeat("f", 200<<10), 1), row("big", strings.Repeat("b", 300<<10), 1)}
	var stats []queryservice.CacheStats
	for _, opts := range [][]queryservice.CachedStoreOption{
		{queryservice.WithMaxBytes(1 << 20), queryservice.WithShards(4)},
		{queryservice.WithShards(4), queryservice.WithMaxBytes(1 << 20)},
	} {
		store := queryservice.NewCachedStore(newLiveClient(rows...), opts...)
		for _, k := range []string{"fits", "big", "fits", "big"} {
			read(t, store, k)
		}
		checkCosts(t, store, 1<<20)
		stats = append(stats, store.Stats())
	}
	if stats[0] != stats[1] {
		t.Errorf("stats differ by option order: %+v and %+v", stats[0], stats[1])
	}
	if st := stats[0]; st.Hits != 1 || st.Bytes <= 0 {
		t.Errorf("stats = %+v, want fits cached and big not", st)
	}
}

// slowClient takes its answer and then waits, as a network read would, so
// that blocks land while fills are in flight.
type slowClient struct{ *liveClient }

func (c slowClient) GetRows(ctx context.Context, viewID, ns string, keys [][]byte) ([]queryservice.Row, error) {
	rows, err := c.liveClient.GetRows(ctx, viewID, ns, keys)
	time.Sleep(100 * time.Microsecond)
	return rows, err
}

// Readers and one writer racing under a tight budget never leave a cached
// entry that disagrees with the query service once every block is handled.
// The writer updates the client before handing the store the block, as the
// committer applies a write before notifying.
func TestCachedStoreEvictionStress(t *testing.T) {
	const keys, readers, reads, writes = 500, 8, 2000, 2000
	key := func(i uint64) string { return fmt.Sprintf("k%03d", i) }
	client := newLiveClient()
	for i := range uint64(keys) {
		client.set(key(i), "init", 1)
	}
	budget := 50 * costOf(key(0), strings.Repeat("x", 256))
	store := queryservice.NewCachedStore(slowClient{client}, queryservice.WithShards(4), queryservice.WithMaxBytes(budget))
	clientRow := func(k string) queryservice.Row {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.rows[k]
	}

	var wg sync.WaitGroup
	for r := range uint64(readers) {
		wg.Go(func() {
			zipf := rand.NewZipf(rand.New(rand.NewPCG(1, r)), 1.2, 1, keys-1) //nolint:gosec // Fixed seeds for a reproducible workload.
			for n := range reads {
				k := key(zipf.Uint64())
				rec, err := snapshotGet(store, k)
				if err != nil {
					t.Errorf("Get %s: %v", k, err)
					return
				}
				// The client moves first, so a read is never ahead of it.
				if rec == nil || rec.Version > clientRow(k).Version {
					t.Errorf("Get %s = %+v, want a record no newer than the client's", k, rec)
					return
				}
				if n%100 == 0 {
					store.Stats()
				}
			}
		})
	}
	wg.Go(func() {
		rng := rand.New(rand.NewPCG(2, 0)) //nolint:gosec // Fixed seed for a reproducible workload.
		zipf := rand.NewZipf(rng, 1.2, 1, keys-1)
		for n := range uint64(writes) {
			k := key(zipf.Uint64())
			v := clientRow(k).Version + 1
			b := writeBlock(n+1, blocks.StatusCommitted, k)
			if n%10 == 9 {
				client.set(k, "new", v) // writeBlock's value
			} else {
				value := strings.Repeat(string(rune('a'+n%26)), 1+rng.IntN(512))
				client.set(k, value, v)
				b = versionedBlock(n+1, k, value, v)
			}
			if err := store.Handle(context.Background(), b); err != nil {
				t.Errorf("Handle block %d: %v", n+1, err)
				return
			}
			time.Sleep(20 * time.Microsecond) // let readers run between blocks
		}
	})
	wg.Wait()

	for i := range uint64(keys) {
		k := key(i)
		rec, want := read(t, store, k), clientRow(k)
		if rec == nil || rec.Version != want.Version || string(rec.Value) != string(want.Value) {
			t.Errorf("Get %s = %+v, want version %d value %q", k, rec, want.Version, want.Value)
		}
	}
	if c := store.Stats().Conflicts; c != 0 {
		t.Errorf("Conflicts = %d, want 0", c)
	}
	checkCosts(t, store, budget)
}
