package idgen

import (
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// newTestGenerator builds a generator on a fresh temp state file, a memory
// registry and the given fake clock.
func newTestGenerator(t *testing.T, clock *FakeClock) *Generator {
	t.Helper()
	reg := NewMemoryRegistry(clock)
	g, err := New(Options{
		Clock:     clock,
		Registry:  reg,
		StatePath: filepath.Join(t.TempDir(), "state.bin"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// newGeneratorOnNode5 occupies nodes 0..4 with throwaway leases so the
// returned generator owns node 5, matching the spec's worked examples.
func newGeneratorOnNode5(t *testing.T, clock *FakeClock) (*Generator, *MemoryRegistry) {
	t.Helper()
	reg := NewMemoryRegistry(clock)
	occupyNodes(t, reg, 5)
	g, err := New(Options{Clock: clock, Registry: reg, StatePath: filepath.Join(t.TempDir(), "state.bin")})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = g.Close() })
	if g.Node() != 5 {
		t.Fatalf("node = %d, want 5", g.Node())
	}
	return g, reg
}

func TestSequenceExhaustionWaitsExactlyOneSleep(t *testing.T) {
	clock := NewFakeClockAtOffset(7)
	g, _ := newGeneratorOnNode5(t, clock)

	before := clock.SleepCount()
	ids, err := g.NextBatch(4098)
	if err != nil {
		t.Fatalf("NextBatch: %v", err)
	}
	if got := clock.SleepCount() - before; got != 1 {
		t.Fatalf("sleep calls = %d, want exactly 1", got)
	}

	// First 4096 ids: offset 7, sequences 0..4095.
	for i := int64(0); i < 4096; i++ {
		o, n, s := ids[i].Decode()
		if o != 7 || n != g.Node() || s != i {
			t.Fatalf("id %d = offset %d node %d seq %d", i, o, n, s)
		}
	}
	if ids[0] != 29380608 {
		t.Errorf("first id = %d, want 29380608", ids[0])
	}
	if ids[4095] != 29384703 {
		t.Errorf("4096th id = %d, want 29384703", ids[4095])
	}
	// 4097th and 4098th land on offset 8, sequences 0 and 1.
	if ids[4096] != 33574912 {
		t.Errorf("4097th id = %d, want 33574912", ids[4096])
	}
	if ids[4097] != 33574913 {
		t.Errorf("4098th id = %d, want 33574913", ids[4097])
	}
	if clock.Offset() != 8 {
		t.Errorf("clock offset = %d, want 8", clock.Offset())
	}
}

func TestStrictlyIncreasingAcrossBatches(t *testing.T) {
	clock := NewFakeClockAtOffset(100)
	g := newTestGenerator(t, clock)
	var prev ID = -1
	for b := 0; b < 5; b++ {
		ids, err := g.NextBatch(1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			if id <= prev {
				t.Fatalf("id %d not greater than %d", id, prev)
			}
			prev = id
		}
	}
}

// occupyNodes fills the first count node numbers of reg with throwaway
// instances so the next general allocation is node `count`.
func occupyNodes(t *testing.T, reg Registry, count int64) {
	t.Helper()
	for i := int64(0); i < count; i++ {
		tk, err := newInstanceToken()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := reg.Acquire(-1, tk); err != nil {
			t.Fatal(err)
		}
	}
}

func TestClockRollbackSmallHealsAndSequenceContinues(t *testing.T) {
	// The spec narrative uses node 5: occupy nodes 0..4 first.
	clock := NewFakeClockAtOffset(1000)
	reg := NewMemoryRegistry(clock)
	occupyNodes(t, reg, 5)

	g, err := New(Options{Clock: clock, Registry: reg, StatePath: filepath.Join(t.TempDir(), "state.bin")})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if g.Node() != 5 {
		t.Fatalf("node = %d, want 5", g.Node())
	}

	// Issue sequence 3 at offset 1000 (four calls consume seq 0..3).
	for i := 0; i < 4; i++ {
		if _, err := g.Next(); err != nil {
			t.Fatal(err)
		}
	}

	// Clock jumps back 3 ms (to offset 997): within tolerance.
	sleepsBefore := clock.SleepCount()
	clock.SetOffset(997)
	id, err := g.Next()
	if err != nil {
		t.Fatalf("small rollback should heal, got %v", err)
	}
	if clock.SleepCount()-sleepsBefore != 3 {
		t.Fatalf("sleep calls = %d, want 3", clock.SleepCount()-sleepsBefore)
	}
	if id != 4194324484 {
		t.Errorf("id after rollback = %d, want 4194324484", id)
	}
	o, _, s := id.Decode()
	if o != 1000 || s != 4 {
		t.Errorf("got offset %d seq %d, want offset 1000 seq 4", o, s)
	}
}

func TestClockRollbackLargeReturnsTypedErrorAndPreservesState(t *testing.T) {
	clock := NewFakeClockAtOffset(1000)
	g, _ := newGeneratorOnNode5(t, clock)
	for i := 0; i < 4; i++ {
		if _, err := g.Next(); err != nil {
			t.Fatal(err)
		}
	}

	// 6 ms backwards: beyond the 5 ms tolerance.
	clock.SetOffset(994)
	_, rollbackErr := g.Next()
	var rbErr *ClockRollbackError
	if !errors.As(rollbackErr, &rbErr) {
		t.Fatalf("want *ClockRollbackError, got %v", rollbackErr)
	}
	if !errors.Is(rollbackErr, ErrClockRollback) || rbErr.RollbackMs != 6 || rbErr.Node != g.Node() {
		t.Fatalf("bad rollback error: %+v", rbErr)
	}

	// State untouched: once the clock is past the last issued offset, the next
	// ID is offset 1001, sequence 0.
	clock.SetOffset(1001)
	id, err := g.Next()
	if err != nil {
		t.Fatalf("issue after recovery: %v", err)
	}
	o, _, s := id.Decode()
	if o != 1001 || s != 0 {
		t.Errorf("got offset %d seq %d, want 1001/0", o, s)
	}

	// Error text must never carry a token.
	if strings.Contains(rollbackErr.Error(), g.token) {
		t.Error("error message leaked instance token")
	}
}

func TestBatchAtomicityOnRollbackLeavesNoConsumption(t *testing.T) {
	clock := NewFakeClockAtOffset(500)
	g := newTestGenerator(t, clock)
	if _, err := g.NextBatch(10); err != nil {
		t.Fatal(err)
	}
	lastTs, seq, wm := g.lastTs, g.seq, g.watermark

	clock.SetOffset(400) // 100 ms backwards
	if _, err := g.NextBatch(50); !errors.Is(err, ErrClockRollback) {
		t.Fatalf("want rollback error, got %v", err)
	}
	if g.lastTs != lastTs || g.seq != seq || g.watermark != wm {
		t.Fatal("generator state changed after failed batch")
	}

	// After recovery, issuing continues exactly where it would have without
	// the failed attempt.
	clock.SetOffset(500)
	ids, err := g.NextBatch(3)
	if err != nil {
		t.Fatal(err)
	}
	wantSeq := seq + 1
	for i, id := range ids {
		o, _, s := id.Decode()
		if o != 500 || s != wantSeq+int64(i) {
			t.Fatalf("id %d = offset %d seq %d", i, o, s)
		}
	}
}

func TestBatchRejectsNonPositive(t *testing.T) {
	clock := NewFakeClockAtOffset(0)
	g := newTestGenerator(t, clock)
	for _, n := range []int{0, -1} {
		if _, err := g.NextBatch(n); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("NextBatch(%d) = %v", n, err)
		}
	}
}

func TestConcurrentIssuance(t *testing.T) {
	clock := NewFakeClockAtOffset(10)
	g := newTestGenerator(t, clock)

	const goroutines, perGoroutine = 1000, 100
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([][]ID, goroutines)
	errs := make(chan error, goroutines)
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start // barrier: everyone begins at once
			ids := make([]ID, perGoroutine)
			for j := range ids {
				id, err := g.Next()
				if err != nil {
					errs <- err
					return
				}
				ids[j] = id
			}
			results[idx] = ids
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Next: %v", err)
	}

	seen := make(map[ID]struct{}, goroutines*perGoroutine)
	total := 0
	for _, ids := range results {
		var prev ID = -1
		for _, id := range ids {
			if id <= prev {
				t.Fatal("per-goroutine sequence not strictly increasing")
			}
			prev = id
			if _, dup := seen[id]; dup {
				t.Fatalf("duplicate id %d", id)
			}
			seen[id] = struct{}{}
			total++
		}
	}
	if total != goroutines*perGoroutine {
		t.Fatalf("got %d ids, want %d", total, goroutines*perGoroutine)
	}
}

func TestLeaseExpiryGuardBlocksThenRenewalResumes(t *testing.T) {
	clock := NewFakeClock(OffsetToTime(0))
	reg := NewMemoryRegistry(clock)
	g, err := New(Options{Clock: clock, Registry: reg, StatePath: filepath.Join(t.TempDir(), "state.bin")})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()

	if _, err := g.Next(); err != nil {
		t.Fatal(err)
	}
	// Advance until fewer than 3 seconds of lease remain: the guard kicks in.
	clock.Advance(LeaseDuration - LeaseExpiryGuard + time.Millisecond)
	if _, err := g.Next(); !errors.Is(err, ErrLeaseExpiring) {
		t.Fatalf("want ErrLeaseExpiring, got %v", err)
	}
	// A successful renewal restores issuing.
	g.renewOnce()
	if _, err := g.Next(); err != nil {
		t.Fatalf("issue after renewal: %v", err)
	}
}

func TestBatchAbortsIfLeaseGuardEnteredDuringWait(t *testing.T) {
	clock := NewFakeClockAtOffset(0)
	reg := NewMemoryRegistry(clock)
	// Each one-ms sleep inside the generator jumps the fake clock far enough
	// that the 30 s lease enters its 3 s guard window while the batch waits
	// for the next millisecond.
	g, err := New(Options{
		Clock:     clock,
		Registry:  reg,
		StatePath: filepath.Join(t.TempDir(), "state.bin"),
		Sleep:     func(time.Duration) { clock.Advance(LeaseDuration) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()

	// Consume the whole first millisecond, then the 4097th id must sleep...
	ids, err := g.NextBatch(MaxSequence + 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != MaxSequence+1 {
		t.Fatalf("got %d ids", len(ids))
	}
	// ...and the next batch's wait lands inside the lease guard.
	if _, err := g.Next(); !errors.Is(err, ErrLeaseExpiring) {
		t.Fatalf("want ErrLeaseExpiring after guard sleep, got %v", err)
	}
}

func TestBackgroundRenewerKeepsLeaseAlive(t *testing.T) {
	clock := NewFakeClockAtOffset(0)
	reg := NewMemoryRegistry(clock)
	g, err := New(Options{Clock: clock, Registry: reg, StatePath: filepath.Join(t.TempDir(), "state.bin")})
	if err != nil {
		t.Fatal(err)
	}

	// Wait for two real-time renewal cycles (RenewInterval is 10 s): the
	// background goroutine must have pushed the lease expiry past the
	// original 30 s deadline even though the fake clock never moved.
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		g.mu.Lock()
		expiry := g.expiry
		g.mu.Unlock()
		if expiry > 30_000 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	g.mu.Lock()
	finalExpiry := g.expiry
	g.mu.Unlock()
	if finalExpiry <= 30_000 {
		t.Fatalf("background renewal never ran, expiry still %d", finalExpiry)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseStopsRenewerReleasesLeaseAndIsIdempotent(t *testing.T) {
	clock := NewFakeClockAtOffset(0)
	reg := NewMemoryRegistry(clock)
	g, err := New(Options{Clock: clock, Registry: reg, StatePath: filepath.Join(t.TempDir(), "state.bin")})
	if err != nil {
		t.Fatal(err)
	}
	node, token := g.Node(), g.token
	if err := g.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := g.Close(); err != nil {
		t.Fatalf("repeated Close must be nil, got %v", err)
	}
	if _, err := g.Next(); !errors.Is(err, ErrGeneratorClosed) {
		t.Fatalf("Next after close = %v", err)
	}
	// The old owner's token no longer renews anything.
	if _, err := reg.Renew(node, token); !errors.Is(err, ErrLeaseNotHeld) {
		t.Fatalf("renew after release = %v", err)
	}
	select {
	case <-g.done:
	default:
		t.Fatal("renewal goroutine did not stop")
	}
}

func TestQuarantineDelaysReassignment(t *testing.T) {
	clock := NewFakeClockAtOffset(0)
	reg := NewMemoryRegistry(clock)

	first, err := newInstanceToken()
	if err != nil {
		t.Fatal(err)
	}
	node, _, err := reg.Acquire(-1, first)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Release(node, first); err != nil {
		t.Fatal(err)
	}

	// During the 1 s quarantine, an explicit foreign reclaim is refused and
	// general allocation skips the node entirely.
	second, _ := newInstanceToken()
	if _, _, err := reg.Acquire(node, second); !errors.Is(err, ErrNodeStillLeased) {
		t.Fatalf("foreign reclaim during quarantine = %v", err)
	}
	other, _, err := reg.Acquire(-1, second)
	if err != nil {
		t.Fatal(err)
	}
	if other == node {
		t.Fatal("quarantined node was reassigned immediately")
	}

	// The original instance can still take its own node back immediately.
	got, _, err := reg.Acquire(node, first)
	if err != nil || got != node {
		t.Fatalf("same-instance reclaim = %d, %v", got, err)
	}

	// Release again, pass the quarantine window: general allocation may now
	// reuse the node, overwriting the stale entry.
	if err := reg.Release(node, first); err != nil {
		t.Fatal(err)
	}
	clock.Advance(LeaseQuarantine + time.Millisecond)
	third, _ := newInstanceToken()
	// Explicit foreign reclaim is still token-checked; only allocation may
	// reassign.
	if _, _, err := reg.Acquire(node, third); !errors.Is(err, ErrNodeStillLeased) {
		t.Fatalf("foreign explicit reclaim after quarantine = %v", err)
	}
	reused, _, err := reg.Acquire(-1, third)
	if err != nil {
		t.Fatal(err)
	}
	if reused != node {
		t.Fatalf("node %d not reused after quarantine, got %d", node, reused)
	}
}
