package idgen

import (
	"sync"
	"time"
)

// Clock is the time source consumed by the generator and the registries.
// Production code wraps the standard library; tests use FakeClock so no test
// ever waits on real wall-clock time.
type Clock interface {
	// Now returns the current instant.
	Now() time.Time
	// Sleep blocks for at least d. It must honour context cancellation only
	// through the surrounding API; the generator always sleeps in fixed
	// one-millisecond steps.
	Sleep(d time.Duration)
}

// systemClock implements Clock with the real wall clock.
type systemClock struct{}

func (systemClock) Now() time.Time        { return time.Now() }
func (systemClock) Sleep(d time.Duration) { time.Sleep(d) }

// SystemClock returns the default wall-clock implementation.
func SystemClock() Clock { return systemClock{} }

// FakeClock is a manually controlled Clock for tests. Time only moves when
// Advance/Sleep move it; there is no background progression. All methods are
// safe for concurrent use, which matters because the generator sleeps while
// holding its internal mutex and many goroutines may wait on it at once.
type FakeClock struct {
	mu  sync.Mutex
	now time.Time
	// sleepCount counts Sleep calls of any duration.
	sleepCount int
	// waiters are unblocked whenever the time advances.
	waiters []chan struct{}
}

// NewFakeClock creates a fake clock positioned at the given instant.
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start}
}

// NewFakeClockAtOffset creates a fake clock at Epoch + offset milliseconds.
func NewFakeClockAtOffset(offset int64) *FakeClock {
	return NewFakeClock(OffsetToTime(offset))
}

// Now returns the fake current instant.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Offset returns the current custom-epoch-relative millisecond offset.
func (c *FakeClock) Offset() int64 {
	return TimeToOffset(c.Now())
}

// Sleep advances the fake clock by d and wakes every goroutine blocked in
// another Sleep call, so a generator spinning until the next millisecond
// terminates deterministically.
func (c *FakeClock) Sleep(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.sleepCount++
	waiters := c.waiters
	c.waiters = nil
	c.mu.Unlock()
	for _, w := range waiters {
		close(w)
	}
}

// Advance moves the clock forward by d without counting as a Sleep call.
// Waiting goroutines are woken so they can re-observe the new time.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	waiters := c.waiters
	c.waiters = nil
	c.mu.Unlock()
	for _, w := range waiters {
		close(w)
	}
}

// Set moves the clock to an absolute instant, backwards or forwards. It models
// events such as a machine reboot landing on an earlier wall-clock reading.
func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	waiters := c.waiters
	c.waiters = nil
	c.mu.Unlock()
	for _, w := range waiters {
		close(w)
	}
}

// SetOffset moves the clock to Epoch + offset milliseconds.
func (c *FakeClock) SetOffset(offset int64) {
	c.Set(OffsetToTime(offset))
}

// SleepCount reports how many Sleep calls have been made.
func (c *FakeClock) SleepCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sleepCount
}
