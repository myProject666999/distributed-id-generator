package idgen

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

// Rollback / restart / watermark tuning.
const (
	// MaxRollbackTolerance: clock jumps at or below this many milliseconds
	// are healed by sleeping until the clock catches the last issued time.
	// Larger jumps return ErrClockRollback without changing any state.
	MaxRollbackTolerance int64 = 5

	// StartupMaxLag: at construction, if the persisted watermark is more than
	// this many milliseconds ahead of the clock, the clock or storage is
	// considered untrustworthy and startup fails.
	StartupMaxLag int64 = 2000

	// WatermarkAheadMs is how far beyond the current timestamp the persisted
	// upper bound is reserved.
	WatermarkAheadMs int64 = 1000

	// defaultStateFileName is the state file name used by New when
	// Options.StatePath is empty.
	defaultStateFileName = "idgen-state.bin"
)

// Options configures a Generator. Clock and Registry are required; everything
// else has a safe default.
type Options struct {
	// Clock supplies time and is used by Sleep below when Sleep is nil.
	Clock Clock
	// Registry owns node-number leases.
	Registry Registry
	// StatePath holds the framed, checksummed watermark file. Empty means
	// "idgen-state.bin" in the working directory.
	StatePath string
	// Sleep waits until the next millisecond; nil uses Clock.Sleep. The
	// generator always calls it with exactly one millisecond.
	Sleep func(time.Duration)
	// Logger receives operational diagnostics; nil discards them. It never
	// receives instance tokens.
	Logger Logger
}

// Generator issues snowflake-style IDs under a leased node number. A Generator
// is safe for concurrent use.
type Generator struct {
	clock   Clock
	sleep   func(time.Duration)
	logger  Logger
	reg     Registry
	stateFn string

	mu        sync.Mutex
	node      int64
	token     string
	lastTs    int64 // last issued offset, -1 before the first successful issue
	seq       int64
	watermark int64 // persisted reserved upper bound (offset scale)
	expiry    int64 // current lease expiry as Unix milliseconds

	closeMu sync.Mutex
	closed  bool
	stop    chan struct{}
	done    chan struct{}
}

// New constructs a Generator, reclaiming or acquiring its node lease and
// replaying the persisted watermark.
//
// On a same-instance restart (state file present) the saved node is reclaimed
// with the saved token immediately. If that lease is no longer reclaimable the
// call fails rather than silently taking a different node. On a first run a
// fresh node is allocated. When the clock lags behind the watermark the call
// waits (in one-millisecond steps) until the clock passes it; a lag beyond
// StartupMaxLag fails with ErrStartupBehind.
func New(opts Options) (*Generator, error) {
	if opts.Clock == nil {
		return nil, invalidArgument("Options.Clock is required")
	}
	if opts.Registry == nil {
		return nil, invalidArgument("Options.Registry is required")
	}
	statePath := opts.StatePath
	if statePath == "" {
		statePath = defaultStateFileName
	}
	logger := opts.Logger
	if logger == nil {
		logger = DiscardLogger()
	}
	sleepFn := opts.Sleep
	if sleepFn == nil {
		sleepFn = opts.Clock.Sleep
	}

	g := &Generator{
		clock:   opts.Clock,
		sleep:   sleepFn,
		logger:  logger,
		reg:     opts.Registry,
		stateFn: statePath,
		lastTs:  -1,
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}

	state, found, err := loadState(statePath)
	if err != nil {
		return nil, err
	}
	fail := func(cause error) (*Generator, error) {
		// Do not leak the freshly acquired lease if startup fails later.
		if g.token != "" {
			_ = opts.Registry.Release(g.node, g.token)
		}
		return nil, cause
	}

	if found && state.token != "" {
		// Same-instance restart: take our own node back while the lease
		// entry still carries our token.
		node, expiry, err := opts.Registry.Acquire(state.node, state.token)
		if err != nil {
			return nil, err
		}
		g.node = node
		g.token = state.token
		g.expiry = expiry.UnixMilli()
	} else {
		// First run, or a state file with no token (nothing to reclaim).
		token, err := newInstanceToken()
		if err != nil {
			return nil, err
		}
		node, expiry, err := opts.Registry.Acquire(-1, token)
		if err != nil {
			return nil, err
		}
		g.node = node
		g.token = token
		g.expiry = expiry.UnixMilli()
	}

	if found {
		g.watermark = state.watermark
		// The watermark is the last position the previous instance could
		// have reached; start behind it so the first issue moves past it.
		g.lastTs = state.watermark - 1

		current := g.currentOffset()
		lag := g.watermark - current
		if lag > StartupMaxLag {
			return fail(errors.Join(
				ErrStartupBehind,
				invalidArgument("clock offset %d trails persisted watermark %d by %d ms",
					current, g.watermark, lag),
			))
		}
		for current <= g.watermark {
			g.sleep(time.Millisecond)
			current = g.currentOffset()
		}
	}

	go g.renewLoop()
	return g, nil
}

// Node returns the leased node number.
func (g *Generator) Node() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.node
}

// Next issues one ID. It is equivalent to NextBatch(1) and shares its
// all-or-nothing semantics.
func (g *Generator) Next() (ID, error) {
	ids, err := g.NextBatch(1)
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

// NextBatch issues n IDs in one atomic step: either all n are returned or an
// error is returned with no sequence consumed and no watermark advancement
// persisted.
func (g *Generator) NextBatch(n int) ([]ID, error) {
	if n <= 0 {
		return nil, invalidArgument("batch size must be positive, got %d", n)
	}

	g.closeMu.Lock()
	closed := g.closed
	g.closeMu.Unlock()
	if closed {
		return nil, ErrGeneratorClosed
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.leaseExpiringLocked() {
		return nil, ErrLeaseExpiring
	}

	// Snapshot state so any failure restores the generator exactly.
	snap := struct{ lastTs, seq, watermark int64 }{g.lastTs, g.seq, g.watermark}

	ids, newWatermark, err := g.generateLocked(n)
	if err != nil {
		g.lastTs = snap.lastTs
		g.seq = snap.seq
		g.watermark = snap.watermark
		return nil, err
	}

	if newWatermark != 0 {
		if err := saveState(g.stateFn, persistedState{
			watermark: newWatermark,
			node:      g.node,
			token:     g.token,
		}); err != nil {
			// Persistence failure: nothing was handed out, roll back.
			g.lastTs = snap.lastTs
			g.seq = snap.seq
			g.watermark = snap.watermark
			return nil, err
		}
		g.watermark = newWatermark
	}
	return ids, nil
}

// generateLocked runs the full issuing simulation under g.mu. It returns the
// IDs and, when the reserved upper bound moved, the new watermark to persist.
// A zero watermark means "unchanged". The caller restores state on error.
func (g *Generator) generateLocked(n int) (ids []ID, newWatermark int64, err error) {
	ids = make([]ID, 0, n)
	lastOffset := g.lastTs
	seq := g.seq

	for i := 0; i < n; i++ {
		offset := g.currentOffset()

		// A wait inside this batch may have straddled the lease guard; never
		// keep issuing on a node whose lease is about to be lost.
		if g.leaseExpiringLocked() {
			return nil, 0, ErrLeaseExpiring
		}

		if offset < lastOffset {
			backwards := lastOffset - offset
			if backwards <= MaxRollbackTolerance {
				// Small jump: sleep in fixed one-millisecond steps until the
				// clock reaches the last issued time, then keep issuing on
				// that same millisecond with the sequence continuing.
				g.logger.Printf("node %d: clock behind offset %d by %d ms, sleeping to catch up",
					g.node, lastOffset, backwards)
				for offset < lastOffset {
					g.sleep(time.Millisecond)
					offset = g.currentOffset()
					if g.leaseExpiringLocked() {
						return nil, 0, ErrLeaseExpiring
					}
				}
			} else {
				return nil, 0, &ClockRollbackError{
					Node:       g.node,
					LastOffset: lastOffset,
					NowOffset:  offset,
					RollbackMs: backwards,
				}
			}
		}

		if offset == lastOffset {
			seq++
			if seq > MaxSequence {
				// All 4096 slots of this millisecond are spent: wait, one
				// millisecond at a time, for the next one.
				for offset <= lastOffset {
					g.sleep(time.Millisecond)
					offset = g.currentOffset()
					if g.leaseExpiringLocked() {
						return nil, 0, ErrLeaseExpiring
					}
				}
				seq = 0
			}
		} else {
			// offset > lastOffset: a new millisecond, sequence restarts.
			seq = 0
		}

		if offset > MaxOffset {
			return nil, 0, errors.Join(
				ErrTimestampOverflow,
				invalidArgument("offset %d exceeds 41-bit maximum %d at %s",
					offset, MaxOffset, OffsetToTime(offset).Format(time.RFC3339Nano)),
			)
		}

		id, err := Encode(offset, g.node, seq)
		if err != nil {
			return nil, 0, err
		}
		ids = append(ids, id)
		lastOffset = offset

		// Move the reserved upper bound before crossing it. The write itself
		// happens once, after the whole batch succeeds.
		if offset >= g.watermark {
			g.watermark = offset + WatermarkAheadMs
			newWatermark = g.watermark
		}
	}

	g.lastTs = lastOffset
	g.seq = seq
	return ids, newWatermark, nil
}

// Close stops the renewal goroutine, releases the node lease once and marks
// the generator closed. Repeated calls are harmless and return nil.
func (g *Generator) Close() error {
	g.closeMu.Lock()
	if g.closed {
		g.closeMu.Unlock()
		return nil
	}
	g.closed = true
	g.closeMu.Unlock()

	close(g.stop)
	<-g.done

	g.mu.Lock()
	err := g.reg.Release(g.node, g.token)
	g.mu.Unlock()
	return err
}

// renewLoop keeps the lease alive every RenewInterval until Close.
func (g *Generator) renewLoop() {
	defer close(g.done)
	ticker := time.NewTicker(RenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-ticker.C:
			g.renewOnce()
		}
	}
}

// renewOnce performs a single renewal; exposed without export for tests that
// drive lease timing through the fake clock.
func (g *Generator) renewOnce() {
	g.mu.Lock()
	node, token := g.node, g.token
	g.mu.Unlock()
	expiry, err := g.reg.Renew(node, token)
	if err != nil {
		g.logger.Printf("node %d: lease renewal failed: %v", node, err)
		return
	}
	g.mu.Lock()
	g.expiry = expiry.UnixMilli()
	g.mu.Unlock()
}

func (g *Generator) currentOffset() int64 {
	return g.clock.Now().UnixMilli() - Epoch
}

// leaseExpiringLocked reports whether issuing must be refused: the remaining
// lease time is under LeaseExpiryGuard.
func (g *Generator) leaseExpiringLocked() bool {
	remaining := g.expiry - g.clock.Now().UnixMilli()
	return remaining < LeaseExpiryGuard.Milliseconds()
}

// newInstanceToken returns 16 random bytes rendered as 32 hex characters.
func newInstanceToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}
