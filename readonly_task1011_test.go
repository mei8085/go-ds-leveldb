package leveldb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ds "github.com/ipfs/go-datastore"
	dsq "github.com/ipfs/go-datastore/query"
	"github.com/syndtr/goleveldb/leveldb/util"
)

// task1011Within runs fn and reports whether it returns within the given
// timeout. It is used to assert that a read-only transaction never blocks
// writers or other transactions.
func task1011Within(t *testing.T, timeout time.Duration, fn func()) bool {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// task1011QueryMap drains a query with the given prefix into a key->value map.
func task1011QueryMap(t *testing.T, r ds.Read, prefix string) map[string]string {
	t.Helper()
	res, err := r.Query(context.Background(), dsq.Query{Prefix: prefix})
	if err != nil {
		t.Fatalf("query %q failed: %v", prefix, err)
	}
	defer res.Close()
	entries, err := res.Rest()
	if err != nil {
		t.Fatalf("query %q rest failed: %v", prefix, err)
	}
	m := make(map[string]string, len(entries))
	for _, e := range entries {
		m[e.Key] = string(e.Value)
	}
	return m
}

// task1011AliveSnapshots reads the number of live leveldb snapshots.
func task1011AliveSnapshots(t *testing.T, d *Datastore) int {
	t.Helper()
	s, err := d.DB.GetProperty("leveldb.alivesnaps")
	if err != nil {
		t.Fatalf("GetProperty(leveldb.alivesnaps) failed: %v", err)
	}
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		t.Fatalf("parse alivesnaps %q: %v", s, err)
	}
	return n
}

// Read-only transactions must reject every mutating operation and leave the
// underlying data untouched, for both in-memory and disk-backed stores.
func TestTask1011ReadOnlyRejectsWrites(t *testing.T) {
	cases := []struct {
		name string
		disk bool
	}{
		{name: "mem", disk: false},
		{name: "disk", disk: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var d *Datastore
			if tc.disk {
				d = newDS(t)
			} else {
				d = newDSMem(t)
			}
			ctx := t.Context()

			key := ds.NewKey("/task1011/ro/key")
			if err := d.Put(ctx, key, []byte("v1")); err != nil {
				t.Fatal(err)
			}

			txn, err := d.NewTransaction(ctx, true)
			if err != nil {
				t.Fatalf("NewTransaction(readOnly=true): %v", err)
			}
			// The idiomatic cleanup; Commit below also releases the snapshot,
			// and Discard after Commit must be safe.
			defer txn.Discard(ctx)

			if err := txn.Put(ctx, key, []byte("v2")); !errors.Is(err, ErrReadOnlyTransaction) {
				t.Fatalf("txn.Put on read-only txn: expected ErrReadOnlyTransaction, got %v", err)
			}
			if err := txn.Delete(ctx, key); !errors.Is(err, ErrReadOnlyTransaction) {
				t.Fatalf("txn.Delete on read-only txn: expected ErrReadOnlyTransaction, got %v", err)
			}

			// Rejected mutations must not be visible through the datastore.
			got, err := d.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "v1" {
				t.Fatalf("underlying value changed by rejected write: got %q want %q", got, "v1")
			}

			// Reads through the read-only transaction keep working.
			got, err = txn.Get(ctx, key)
			if err != nil {
				t.Fatalf("txn.Get: %v", err)
			}
			if string(got) != "v1" {
				t.Fatalf("txn.Get = %q, want %q", got, "v1")
			}
			has, err := txn.Has(ctx, key)
			if err != nil || !has {
				t.Fatalf("txn.Has = %v, %v; want true, nil", has, err)
			}
			size, err := txn.GetSize(ctx, key)
			if err != nil || size != len("v1") {
				t.Fatalf("txn.GetSize = %d, %v; want %d, nil", size, err, len("v1"))
			}
			entries := task1011QueryMap(t, txn, "/task1011/ro")
			if len(entries) != 1 || entries["/task1011/ro/key"] != "v1" {
				t.Fatalf("read-only query returned %v", entries)
			}

			// Committing a read-only transaction is a successful no-op that
			// ends (and releases) the transaction.
			if err := txn.Commit(ctx); err != nil {
				t.Fatalf("Commit on read-only txn: %v", err)
			}
			if n := task1011AliveSnapshots(t, d); n != 0 {
				t.Fatalf("after Commit, %d snapshot(s) still alive; want 0", n)
			}
		})
	}
}

// A read-only transaction must keep the LSM view it had at creation even
// after writer commits, deletes, new keys and forced compactions.
func TestTask1011ReadOnlySnapshotIsolation(t *testing.T) {
	opts := &Options{WriteBuffer: 64 << 10} // small memtable to force flushes
	d, err := NewDatastore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	ctx := t.Context()

	const n = 32
	orig := make(map[string]string, n)
	keyAt := func(i int) ds.Key { return ds.NewKey(fmt.Sprintf("/task1011/iso/k%03d", i)) }
	for i := range n {
		v := fmt.Sprintf("orig-%03d-%s", i, strings.Repeat("x", 64))
		orig[keyAt(i).String()] = v
		if err := d.Put(ctx, keyAt(i), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}

	ro, err := d.NewTransaction(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Discard(ctx)

	// The view at transaction start contains exactly the seeded data.
	view := task1011QueryMap(t, ro, "/task1011/iso")
	if len(view) != n {
		t.Fatalf("initial RO view has %d entries, want %d", len(view), n)
	}
	for k, v := range orig {
		if view[k] != v {
			t.Fatalf("initial RO view[%q] = %q, want %q", k, view[k], v)
		}
	}
	if n := task1011AliveSnapshots(t, d); n != 1 {
		t.Fatalf("with RO txn open, alive snapshots = %d, want 1", n)
	}

	// Concurrent-ish writer churn: overwrite even keys, delete every fourth
	// odd key, add new keys, and run repeated full-range compactions. None of
	// this may alter the frozen read-only view.
	for round := 0; round < 3; round++ {
		for i := 0; i < n; i += 2 {
			if err := d.Put(ctx, keyAt(i), []byte(fmt.Sprintf("updated-r%d-%03d", round, i))); err != nil {
				t.Fatal(err)
			}
		}
		for i := 1; i < n; i += 4 {
			if err := d.Delete(ctx, keyAt(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := d.Put(ctx, ds.NewKey(fmt.Sprintf("/task1011/iso/new-r%d", round)), []byte("new")); err != nil {
			t.Fatal(err)
		}
		if err := d.DB.CompactRange(util.Range{}); err != nil {
			t.Fatalf("CompactRange round %d: %v", round, err)
		}
	}

	// Point reads through the RO transaction still return the start-of-txn
	// values, including keys that were later deleted.
	for i := range n {
		k := keyAt(i)
		got, err := ro.Get(ctx, k)
		if err != nil {
			t.Fatalf("RO Get %s after churn/compaction: %v", k.String(), err)
		}
		if string(got) != orig[k.String()] {
			t.Fatalf("RO Get %s = %q, want frozen %q", k.String(), got, orig[k.String()])
		}
	}

	// Queries through the RO transaction still see the exact original set.
	view = task1011QueryMap(t, ro, "/task1011/iso")
	if len(view) != n {
		t.Fatalf("post-churn RO view has %d entries, want %d", len(view), n)
	}
	for k, v := range orig {
		if view[k] != v {
			t.Fatalf("post-churn RO view[%q] = %q, want frozen %q", k, view[k], v)
		}
	}
	for k := range view {
		if strings.Contains(k, "/new-r") {
			t.Fatalf("RO view leaked post-snapshot key %q", k)
		}
	}

	// The main datastore has moved on to the latest state.
	if got, err := d.Get(ctx, keyAt(0)); err != nil || !strings.HasPrefix(string(got), "updated-") {
		t.Fatalf("main DB key[0] = %q, %v; want updated value", got, err)
	}
	deleted := keyAt(1)
	if _, err := d.Get(ctx, deleted); !errors.Is(err, ds.ErrNotFound) {
		t.Fatalf("main DB deleted key %s: err=%v, want ds.ErrNotFound", deleted.String(), err)
	}
	if got, err := d.Get(ctx, ds.NewKey("/task1011/iso/new-r2")); err != nil || string(got) != "new" {
		t.Fatalf("main DB new key = %q, %v; want %q", got, err, "new")
	}

	// End the read transaction and confirm the snapshot reference is gone,
	// allowing compaction to reclaim the pinned LSM state. The deferred
	// Discard below is then a safe no-op because Snapshot.Release is idempotent.
	ro.Discard(ctx)
	if n := task1011AliveSnapshots(t, d); n != 0 {
		t.Fatalf("after Discard, %d snapshot(s) still alive; want 0", n)
	}
	if err := d.DB.CompactRange(util.Range{}); err != nil {
		t.Fatalf("post-release CompactRange: %v", err)
	}
	if n := task1011AliveSnapshots(t, d); n != 0 {
		t.Fatalf("after post-release compaction, %d snapshot(s) alive; want 0", n)
	}
	// Current data remains readable after release + compaction.
	if got, err := d.Get(ctx, keyAt(0)); err != nil || !strings.HasPrefix(string(got), "updated-") {
		t.Fatalf("post-compaction main key[0] = %q, %v", got, err)
	}
}

// While a read-only transaction is open, normal datastore writes and the
// opening of another (read-write) transaction must not block. The old
// implementation opened every transaction through OpenTransaction, which
// holds the single leveldb write lock for the transaction's lifetime.
func TestTask1011ReadOnlyDoesNotBlockOthers(t *testing.T) {
	d := newDS(t)
	ctx := t.Context()
	if err := d.Put(ctx, ds.NewKey("/task1011/block/base"), []byte("base")); err != nil {
		t.Fatal(err)
	}

	ro, err := d.NewTransaction(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Discard(ctx)

	// A normal writer must proceed immediately while the RO txn is alive.
	ok := task1011Within(t, 10*time.Second, func() {
		if err := d.Put(ctx, ds.NewKey("/task1011/block/writer"), []byte("w")); err != nil {
			t.Errorf("concurrent writer Put: %v", err)
		}
	})
	if !ok {
		t.Fatal("normal d.Put blocked while a read-only transaction was open")
	}

	// A second read-only transaction must open and read the same snapshot.
	ro2, err := d.NewTransaction(ctx, true)
	if err != nil {
		t.Fatalf("second read-only txn open blocked/failed: %v", err)
	}
	defer ro2.Discard(ctx)
	if got, err := ro2.Get(ctx, ds.NewKey("/task1011/block/base")); err != nil || string(got) != "base" {
		t.Fatalf("ro2.Get base = %q, %v", got, err)
	}

	// A read-write transaction must also be able to open, commit and become
	// visible while the read-only transactions stay on their old views.
	rw, err := d.NewTransaction(ctx, false)
	if err != nil {
		t.Fatalf("read-write txn open while RO txns alive: %v", err)
	}
	if err := rw.Put(ctx, ds.NewKey("/task1011/block/rw"), []byte("rw")); err != nil {
		t.Fatal(err)
	}
	if err := rw.Commit(ctx); err != nil {
		t.Fatalf("rw commit while RO txns alive: %v", err)
	}

	// RO views predate the rw commit and must not see the rw key.
	if _, err := ro.Get(ctx, ds.NewKey("/task1011/block/rw")); !errors.Is(err, ds.ErrNotFound) {
		t.Fatalf("RO txn saw post-snapshot rw key: err=%v", err)
	}
	if _, err := ro2.Get(ctx, ds.NewKey("/task1011/block/rw")); !errors.Is(err, ds.ErrNotFound) {
		t.Fatalf("second RO txn saw post-snapshot rw key: err=%v", err)
	}
	// The main datastore sees the committed write.
	if got, err := d.Get(ctx, ds.NewKey("/task1011/block/rw")); err != nil || string(got) != "rw" {
		t.Fatalf("main Get rw = %q, %v", got, err)
	}
}

// Many read-only transactions and many writers must be able to run
// concurrently without deadlock or race conditions.
func TestTask1011ReadOnlyConcurrent(t *testing.T) {
	d := newDSMem(t)
	ctx := t.Context()

	const baseKeys = 64
	for i := range baseKeys {
		if err := d.Put(ctx, ds.NewKey(fmt.Sprintf("/task1011/conc/k%02d", i)), []byte("base")); err != nil {
			t.Fatal(err)
		}
	}

	const roCount = 8
	ros := make([]ds.Txn, roCount)
	for i := range roCount {
		txn, err := d.NewTransaction(ctx, true)
		if err != nil {
			t.Fatalf("open RO txn %d: %v", i, err)
		}
		ros[i] = txn
	}
	defer func() {
		for _, txn := range ros {
			txn.Discard(ctx)
		}
	}()

	var wg sync.WaitGroup

	// Readers: repeatedly point-read and query through every RO txn.
	for r := range roCount {
		wg.Add(1)
		go func(idx int, txn ds.Txn) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				k := ds.NewKey(fmt.Sprintf("/task1011/conc/k%02d", iter%baseKeys))
				v, err := txn.Get(ctx, k)
				if err != nil || !bytes.Equal(v, []byte("base")) {
					t.Errorf("RO reader %d iter %d: v=%q err=%v", idx, iter, v, err)
					return
				}
				if iter%10 == 0 {
					res, err := txn.Query(ctx, dsq.Query{Prefix: "/task1011/conc"})
					if err != nil {
						t.Errorf("RO reader %d query: %v", idx, err)
						return
					}
					entries, err := res.Rest()
					res.Close()
					if err != nil || len(entries) != baseKeys {
						t.Errorf("RO reader %d query: entries=%d err=%v", idx, len(entries), err)
						return
					}
				}
			}
		}(r, ros[r])
	}

	// Writers: concurrently add distinct keys via the datastore.
	const writerCount = 8
	for w := range writerCount {
		wg.Add(1)
		go func(widx int) {
			defer wg.Done()
			for i := range 40 {
				k := ds.NewKey(fmt.Sprintf("/task1011/conc/w%d-%03d", widx, i))
				if err := d.Put(ctx, k, []byte(fmt.Sprintf("w%d-%d", widx, i))); err != nil {
					t.Errorf("writer %d put %s: %v", widx, k, err)
					return
				}
			}
		}(w)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("concurrent RO readers and writers deadlocked")
	}

	// All snapshots must be released after discarding the transactions.
	for _, txn := range ros {
		txn.Discard(ctx)
	}
	ros = nil
	if n := task1011AliveSnapshots(t, d); n != 0 {
		t.Fatalf("alive snapshots after concurrent test: %d, want 0", n)
	}
}
