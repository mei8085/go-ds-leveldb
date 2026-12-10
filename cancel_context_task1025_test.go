package leveldb

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	ds "github.com/ipfs/go-datastore"
	dsq "github.com/ipfs/go-datastore/query"
)

// These tests pin down the cancellation/durable-commit acknowledgement
// contract for batches (task 1025). Names carry the Task1025 prefix so
// they cannot collide with externally supplied regression tests.

func task1025Open(t *testing.T, path string) *Datastore {
	t.Helper()
	d, err := NewDatastore(path, nil)
	if err != nil {
		t.Fatalf("NewDatastore(%q): %v", path, err)
	}
	return d
}

func task1025MustGet(t *testing.T, d *Datastore, key string, want string) {
	t.Helper()
	v, err := d.Get(context.Background(), ds.NewKey(key))
	if err != nil {
		t.Fatalf("Get(%s): unexpected error %v", key, err)
	}
	if string(v) != want {
		t.Fatalf("Get(%s) = %q, want %q", key, v, want)
	}
}

func task1025MustNotFound(t *testing.T, d *Datastore, key string) {
	t.Helper()
	v, err := d.Get(context.Background(), ds.NewKey(key))
	if !errors.Is(err, ds.ErrNotFound) {
		t.Fatalf("Get(%s) = %q, err = %v; want ds.ErrNotFound", key, v, err)
	}
}

// A batch whose context is already cancelled (or already past deadline)
// before Commit enters the durable write path must be rejected with the
// context error, must not be visible in the live store, and must not
// reappear after the database is closed and reopened (i.e. it never made
// it into the LevelDB log / LSM).
func TestTask1025BatchCanceledBeforePublishRejected(t *testing.T) {
	cases := []struct {
		name    string
		ctxFn   func() (context.Context, context.CancelFunc)
		wantErr error
	}{
		{
			name: "canceled",
			ctxFn: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name: "deadline-exceeded",
			ctxFn: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				return ctx, cancel
			},
			wantErr: context.DeadlineExceeded,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d := task1025Open(t, dir)

			ctx, cancel := tc.ctxFn()
			defer cancel()

			b, err := d.Batch(context.Background())
			if err != nil {
				t.Fatalf("Batch: %v", err)
			}
			key := "/task1025/rejected/" + tc.name
			if err := b.Put(context.Background(), ds.NewKey(key), []byte("must-not-be-logged")); err != nil {
				t.Fatalf("Batch.Put: %v", err)
			}

			err = b.Commit(ctx)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Commit with already-done ctx: err = %v, want errors.Is %v", err, tc.wantErr)
			}

			task1025MustNotFound(t, d, key)

			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen from disk: the rejected batch must not be recoverable.
			d2 := task1025Open(t, dir)
			defer func() { _ = d2.Close() }()
			task1025MustNotFound(t, d2, key)

			rs, err := d2.Query(context.Background(), dsq.Query{Prefix: "/task1025/rejected"})
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			entries, err := rs.Rest()
			if err != nil {
				t.Fatalf("Results.Rest: %v", err)
			}
			if len(entries) != 0 {
				t.Fatalf("rejected batch entries survived reopen: %+v", entries)
			}
		})
	}
}

// Same rejection guarantee for the in-memory backend.
func TestTask1025BatchCanceledBeforePublishRejectedMem(t *testing.T) {
	d := task1025Open(t, "")
	defer func() { _ = d.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	b, err := d.Batch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	key := "/task1025/rejected/mem"
	if err := b.Put(context.Background(), ds.NewKey(key), []byte("nope")); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Commit: err = %v, want context.Canceled", err)
	}
	task1025MustNotFound(t, d, key)
}

// Cancellation may arrive through the context passed to Batch itself;
// Commit is then called with a fresh live context. The batch must still
// be rejected and must not be persisted.
func TestTask1025BatchCancelContextFromBatchCallRejected(t *testing.T) {
	d := task1025Open(t, t.TempDir())
	defer func() { _ = d.Close() }()

	batchCtx, cancel := context.WithCancel(context.Background())
	b, err := d.Batch(batchCtx)
	if err != nil {
		t.Fatal(err)
	}
	key := "/task1025/rejected/batch-ctx"
	if err := b.Put(context.Background(), ds.NewKey(key), []byte("from-batch-ctx")); err != nil {
		t.Fatal(err)
	}
	cancel()

	if err := b.Commit(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Commit with live ctx after Batch ctx cancelled: err = %v, want context.Canceled", err)
	}
	task1025MustNotFound(t, d, key)
}

// A successfully acknowledged batch must be durably recoverable from the
// LSM after close + reopen, including deletes contained in the batch.
func TestTask1025BatchCommitSuccessRecoverableAfterReopen(t *testing.T) {
	dir := t.TempDir()
	d := task1025Open(t, dir)
	ctx := t.Context()

	seedKey := "/task1025/ok/removed"
	if err := d.Put(ctx, ds.NewKey(seedKey), []byte("seed")); err != nil {
		t.Fatalf("seed Put: %v", err)
	}

	b, err := d.Batch(ctx)
	if err != nil {
		t.Fatalf("Batch: %v", err)
	}
	want := map[string]string{
		"/task1025/ok/1": "one",
		"/task1025/ok/2": "two",
		"/task1025/ok/3": "three",
	}
	for k, v := range want {
		if err := b.Put(ctx, ds.NewKey(k), []byte(v)); err != nil {
			t.Fatalf("Batch.Put(%s): %v", k, err)
		}
	}
	if err := b.Delete(ctx, ds.NewKey(seedKey)); err != nil {
		t.Fatalf("Batch.Delete: %v", err)
	}

	if err := b.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	for k, v := range want {
		task1025MustGet(t, d, k, v)
	}
	task1025MustNotFound(t, d, seedKey)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	d2 := task1025Open(t, dir)
	defer func() { _ = d2.Close() }()
	for k, v := range want {
		task1025MustGet(t, d2, k, v)
	}
	task1025MustNotFound(t, d2, seedKey)
}

// Concurrent commits racing with cancellation must satisfy the linearization
// invariant:
//   - a nil (successful) acknowledgement means the batch content is in the
//     store and survives reopen;
//   - a context error means the batch was rejected before durable
//     publication and its content is absent, also after reopen;
//   - every Commit call returns (no leaked waiter / stuck writer) and a
//     fresh batch afterwards still commits promptly, proving no waiter
//     left behind blocks other batches.
func TestTask1025ConcurrentBatchCancelCommitNoLeakedWaiter(t *testing.T) {
	dir := t.TempDir()
	d := task1025Open(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	const n = 64

	type outcome struct {
		key       string
		value     string
		committed bool
		err       error
	}

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		outcomes  []outcome
		sawCommit bool
		sawReject bool
	)

	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start

			key := fmt.Sprintf("/task1025/race/%04d", i)
			value := fmt.Sprintf("v%d", i)

			b, err := d.Batch(context.Background())
			if err != nil {
				t.Errorf("Batch(%d): %v", i, err)
				return
			}
			if err := b.Put(context.Background(), ds.NewKey(key), []byte(value)); err != nil {
				t.Errorf("Batch.Put(%d): %v", i, err)
				return
			}

			ctx, cancel := context.WithCancel(context.Background())
			if i%2 == 0 {
				// Deterministically cancelled before Commit.
				cancel()
			} else {
				// Cancel concurrently, shortly after Commit starts, so the
				// cancellation can land either before the publish gate or
				// while/after the durable write.
				delay := time.Duration(i%5) * 50 * time.Microsecond
				go func() {
					time.Sleep(delay)
					cancel()
				}()
			}

			err = b.Commit(ctx)
			cancel()

			mu.Lock()
			outcomes = append(outcomes, outcome{
				key:       key,
				value:     value,
				committed: err == nil,
				err:       err,
			})
			if err == nil {
				sawCommit = true
			} else if errors.Is(err, context.Canceled) {
				sawReject = true
			}
			mu.Unlock()
		}(i)
	}
	close(start)

	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(60 * time.Second):
		t.Fatal("concurrent Commit calls did not return within 60s; a commit waiter may be leaked or blocked")
	}

	mu.Lock()
	gotOutcomes := append([]outcome(nil), outcomes...)
	sawCommitLocal := sawCommit
	sawRejectLocal := sawReject
	mu.Unlock()

	if !sawCommitLocal || !sawRejectLocal {
		t.Fatalf("race did not exercise both branches: committed=%v rejected=%v", sawCommitLocal, sawRejectLocal)
	}

	ctx := context.Background()
	for _, o := range gotOutcomes {
		v, err := d.Get(ctx, ds.NewKey(o.key))
		switch {
		case o.committed:
			if err != nil {
				t.Errorf("successful ack for %s but Get failed: %v", o.key, err)
				continue
			}
			if string(v) != o.value {
				t.Errorf("successful ack for %s has value %q, want %q", o.key, v, o.value)
			}
		default:
			if !errors.Is(o.err, context.Canceled) {
				t.Errorf("non-success Commit for %s returned %v; want context.Canceled", o.key, o.err)
			}
			if !errors.Is(err, ds.ErrNotFound) {
				t.Errorf("rejected batch %s is visible in live DB: value=%q err=%v", o.key, v, err)
			}
		}
	}

	// A brand-new batch after the cancellation storm must commit and be
	// readable immediately: no residual waiter may block other batches.
	afterKey := "/task1025/race/after-storm"
	b, err := d.Batch(ctx)
	if err != nil {
		t.Fatalf("post-storm Batch: %v", err)
	}
	if err := b.Put(ctx, ds.NewKey(afterKey), []byte("after")); err != nil {
		t.Fatalf("post-storm Put: %v", err)
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatalf("post-storm Commit blocked/failed: %v", err)
	}
	task1025MustGet(t, d, afterKey, "after")

	// Close and reopen: the ack/persist-vs-reject split must hold on disk.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d2 := task1025Open(t, dir)
	defer func() { _ = d2.Close() }()

	for _, o := range gotOutcomes {
		v, err := d2.Get(ctx, ds.NewKey(o.key))
		if o.committed {
			if err != nil || string(v) != o.value {
				t.Errorf("committed %s not recoverable after reopen: v=%q err=%v", o.key, v, err)
			}
		} else if !errors.Is(err, ds.ErrNotFound) {
			t.Errorf("rejected %s reappeared after reopen: v=%q err=%v", o.key, v, err)
		}
	}
	task1025MustGet(t, d2, afterKey, "after")
}

// Cancelled commits issued one after another on the same datastore must not
// leave any per-datastore blocking state; a normal batch interleaved between
// them always succeeds.
func TestTask1025RepeatedCanceledCommitsDoNotBlock(t *testing.T) {
	d := task1025Open(t, t.TempDir())
	defer func() { _ = d.Close() }()
	ctx := context.Background()

	for i := range 8 {
		cctx, cancel := context.WithCancel(ctx)
		cancel()

		b, err := d.Batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprintf("/task1025/seq/rejected/%02d", i)
		if err := b.Put(ctx, ds.NewKey(key), []byte("x")); err != nil {
			t.Fatal(err)
		}
		if err := b.Commit(cctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("iter %d: Commit err = %v, want context.Canceled", i, err)
		}
		cancel()

		// Interleave a healthy batch; it must always go through.
		okKey := fmt.Sprintf("/task1025/seq/ok/%02d", i)
		ob, err := d.Batch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := ob.Put(ctx, ds.NewKey(okKey), []byte("ok")); err != nil {
			t.Fatal(err)
		}
		if err := ob.Commit(ctx); err != nil {
			t.Fatalf("iter %d: healthy interleaved Commit failed: %v", i, err)
		}
		task1025MustGet(t, d, okKey, "ok")
		task1025MustNotFound(t, d, key)
	}
}
