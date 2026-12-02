package idgen

import (
	"encoding/binary"
	"sync"
	"time"
)

// Lease timing constants. They are variables rather than compiled-in constants
// only so callers can read them; production code must not change them.
const (
	// LeaseDuration is how long an acquired node number stays owned.
	LeaseDuration = 30 * time.Second
	// RenewInterval is how often a live generator renews its lease.
	RenewInterval = 10 * time.Second
	// LeaseExpiryGuard: once the remaining lease time drops below this, the
	// generator refuses to issue rather than risk losing ownership mid-stream.
	LeaseExpiryGuard = 3 * time.Second
	// LeaseQuarantine is the extra delay after a release/expiry before the
	// node may be handed to a different instance, covering clock error.
	LeaseQuarantine = time.Second
)

// Registry hands out the 1024 node numbers and enforces lease ownership.
// All durations are derived from the injected Clock, so fake-clock tests are
// fully deterministic.
type Registry interface {
	// Acquire obtains a node number.
	//
	// If node is negative the registry allocates any currently available
	// number: a number is unavailable while leased, and remains unavailable
	// for LeaseQuarantine after release or expiry. An instance whose saved
	// token is gone therefore cannot get back a number still inside that
	// window (ErrNodeStillLeased is only used for explicit reclaims;
	// allocation simply skips such numbers and fails with
	// ErrNoNodesAvailable when none remain).
	//
	// If node is non-negative the call is a reclaim: it succeeds only when
	// that node's entry still carries token, in which case the lease is
	// extended immediately. This lets the same instance restart and take its
	// old node back without waiting.
	Acquire(node int64, token string) (leasedNode int64, leaseExpiry time.Time, err error)

	// Renew extends the lease of a node the caller already holds. A token or
	// node mismatch fails with ErrLeaseNotHeld.
	Renew(node int64, token string) (leaseExpiry time.Time, err error)

	// Release ends the lease immediately. The node enters quarantine rather
	// than being reassigned at once. Releasing an unknown/foreign lease is a
	// no-op so that repeated Close calls stay error-free.
	Release(node int64, token string) error
}

type leaseEntry struct {
	token       string
	expiresAt   int64 // Unix milliseconds
	availableAt int64 // Unix milliseconds; safe to reassign to someone else
}

// registryCore holds the allocation algorithm and state. The optional changed
// hook is invoked after every mutation so the file-backed implementation can
// persist synchronously.
type registryCore struct {
	clock   Clock
	entries [MaxNode + 1]*leaseEntry
	changed func()
}

func nowMs(c Clock) int64 { return c.Now().UnixMilli() }

func (r *registryCore) Acquire(node int64, token string) (int64, time.Time, error) {
	if token == "" {
		return 0, time.Time{}, invalidArgument("instance token must not be empty")
	}
	now := nowMs(r.clock)

	if node >= 0 {
		if node > MaxNode {
			return 0, time.Time{}, invalidArgument("node %d out of range", node)
		}
		entry := r.entries[node]
		if entry == nil {
			return 0, time.Time{}, ErrLeaseNotHeld
		}
		if entry.token != token {
			return 0, time.Time{}, ErrNodeStillLeased
		}
		entry.expiresAt = now + LeaseDuration.Milliseconds()
		entry.availableAt = entry.expiresAt + LeaseQuarantine.Milliseconds()
		r.fireChanged()
		return node, time.UnixMilli(entry.expiresAt), nil
	}

	for candidate := int64(0); candidate <= MaxNode; candidate++ {
		entry := r.entries[candidate]
		if entry != nil && now < entry.availableAt {
			continue // leased, expired-within-quarantine, or freshly released
		}
		leased := &leaseEntry{
			token:       token,
			expiresAt:   now + LeaseDuration.Milliseconds(),
			availableAt: now + LeaseDuration.Milliseconds() + LeaseQuarantine.Milliseconds(),
		}
		r.entries[candidate] = leased
		r.fireChanged()
		return candidate, time.UnixMilli(leased.expiresAt), nil
	}
	return 0, time.Time{}, ErrNoNodesAvailable
}

func (r *registryCore) Renew(node int64, token string) (time.Time, error) {
	if node < 0 || node > MaxNode {
		return time.Time{}, invalidArgument("node %d out of range", node)
	}
	if token == "" {
		return time.Time{}, invalidArgument("instance token must not be empty")
	}
	entry := r.entries[node]
	now := nowMs(r.clock)
	// A release or expiry ends ownership: the old token can no longer renew.
	// Reclaiming a quarantined entry goes through Acquire instead.
	if entry == nil || entry.token != token || now >= entry.expiresAt {
		return time.Time{}, ErrLeaseNotHeld
	}
	entry.expiresAt = now + LeaseDuration.Milliseconds()
	entry.availableAt = entry.expiresAt + LeaseQuarantine.Milliseconds()
	r.fireChanged()
	return time.UnixMilli(entry.expiresAt), nil
}

func (r *registryCore) Release(node int64, token string) error {
	if node < 0 || node > MaxNode {
		return invalidArgument("node %d out of range", node)
	}
	entry := r.entries[node]
	if entry == nil || entry.token != token {
		return nil // idempotent: nothing we own to release
	}
	now := nowMs(r.clock)
	entry.expiresAt = now
	entry.availableAt = now + LeaseQuarantine.Milliseconds()
	r.fireChanged()
	return nil
}

func (r *registryCore) fireChanged() {
	if r.changed != nil {
		r.changed()
	}
}

// MemoryRegistry is an in-process Registry with no persistence.
type MemoryRegistry struct {
	mu sync.Mutex
	registryCore
}

// NewMemoryRegistry creates a memory-backed registry driven by clock.
func NewMemoryRegistry(clock Clock) *MemoryRegistry {
	m := &MemoryRegistry{}
	m.clock = clock
	return m
}

func (m *MemoryRegistry) Acquire(node int64, token string) (int64, time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registryCore.Acquire(node, token)
}

func (m *MemoryRegistry) Renew(node int64, token string) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registryCore.Renew(node, token)
}

func (m *MemoryRegistry) Release(node int64, token string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registryCore.Release(node, token)
}

// registryFileMagic marks file-backed registry frames.
const registryFileMagic = "IDR1"

// FileRegistry persists every lease change through the same framed,
// checksummed, atomically-replaced format as the generator state, so a crash
// cannot resurrect or lose a lease through a half-written file.
type FileRegistry struct {
	mu         sync.Mutex
	core       registryCore
	path       string
	persistErr error
}

// NewFileRegistry loads (or initialises) a file-backed registry at path.
func NewFileRegistry(path string, clock Clock) (*FileRegistry, error) {
	f := &FileRegistry{path: path}
	f.core.clock = clock
	f.core.changed = f.persistLocked

	payload, _, err := readFrame(path, registryFileMagic)
	if err != nil {
		return nil, err
	}
	if payload != nil {
		if err := f.load(payload); err != nil {
			return nil, err
		}
	}
	return f, nil
}

func (f *FileRegistry) load(payload []byte) error {
	if len(payload) < 4 {
		return ErrCorruptState
	}
	count := int(binary.LittleEndian.Uint32(payload[0:4]))
	pos := 4
	for i := 0; i < count; i++ {
		if pos+18 > len(payload) {
			return ErrCorruptState
		}
		node := int64(binary.LittleEndian.Uint16(payload[pos : pos+2]))
		pos += 2
		expiresAt := int64(binary.LittleEndian.Uint64(payload[pos : pos+8]))
		pos += 8
		availableAt := int64(binary.LittleEndian.Uint64(payload[pos : pos+8]))
		pos += 8
		tokenLen := int(binary.LittleEndian.Uint16(payload[pos : pos+2]))
		pos += 2
		if pos+tokenLen > len(payload) || node > MaxNode {
			return ErrCorruptState
		}
		token := string(payload[pos : pos+tokenLen])
		pos += tokenLen
		f.core.entries[node] = &leaseEntry{token: token, expiresAt: expiresAt, availableAt: availableAt}
	}
	if pos != len(payload) {
		return ErrCorruptState
	}
	return nil
}

func (f *FileRegistry) snapshot() []byte {
	n := 0
	for _, e := range f.core.entries {
		if e != nil {
			n++
		}
	}
	buf := make([]byte, 0, 4+n*20)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(n))
	for node, e := range f.core.entries {
		if e == nil {
			continue
		}
		tokenBytes := []byte(e.token)
		buf = binary.LittleEndian.AppendUint16(buf, uint16(node))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.expiresAt))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.availableAt))
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(tokenBytes)))
		buf = append(buf, tokenBytes...)
	}
	return buf
}

// persistLocked is the change hook; callers already hold f.mu.
func (f *FileRegistry) persistLocked() {
	// A write failure is surfaced through the next public operation: keep the
	// in-memory state authoritative for this process and record the error.
	if err := writeFrame(f.path, registryFileMagic, currentVersion, f.snapshot()); err != nil {
		f.persistErr = err
	}
}

func (f *FileRegistry) Acquire(node int64, token string) (int64, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.persistErr = nil
	leased, expiry, err := f.core.Acquire(node, token)
	if err != nil {
		return 0, time.Time{}, err
	}
	if f.persistErr != nil {
		return 0, time.Time{}, f.persistErr
	}
	return leased, expiry, nil
}

func (f *FileRegistry) Renew(node int64, token string) (time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.persistErr = nil
	expiry, err := f.core.Renew(node, token)
	if err != nil {
		return time.Time{}, err
	}
	if f.persistErr != nil {
		return time.Time{}, f.persistErr
	}
	return expiry, nil
}

func (f *FileRegistry) Release(node int64, token string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.persistErr = nil
	if err := f.core.Release(node, token); err != nil {
		return err
	}
	return f.persistErr
}
