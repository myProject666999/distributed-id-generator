package idgen

import (
	"errors"
	"fmt"
)

// Sentinel errors. Callers can use errors.Is to classify failures without
// parsing message text; the concrete ClockRollbackError additionally exposes
// the rollback magnitude.
var (
	// ErrInvalidArgument is returned for out-of-range arguments (bad node,
	// empty instance token, non-positive batch size, malformed ID text, ...).
	ErrInvalidArgument = errors.New("idgen: invalid argument")

	// ErrClockRollback is returned when the clock moved backwards by more
	// than MaxRollbackTolerance milliseconds. The generator state is left
	// untouched, so a later call after the clock catches up succeeds.
	ErrClockRollback = errors.New("idgen: clock rolled back beyond tolerance")

	// ErrTimestampOverflow is returned once the millisecond offset reaches
	// MaxOffset; the generator refuses to wrap around.
	ErrTimestampOverflow = errors.New("idgen: timestamp offset exceeds the 41-bit maximum")

	// ErrLeaseExpiring is returned within LeaseExpiryGuard of the lease
	// deadline. Issuing resumes after a successful renewal.
	ErrLeaseExpiring = errors.New("idgen: node lease is about to expire")

	// ErrGeneratorClosed is returned by any issuing call after Close.
	ErrGeneratorClosed = errors.New("idgen: generator is closed")

	// ErrStartupBehind is returned at construction when the persisted upper
	// bound is more than StartupMaxLag milliseconds ahead of the clock.
	ErrStartupBehind = errors.New("idgen: clock or storage is untrustworthy at startup")

	// ErrLeaseNotHeld is returned when a registry operation references a
	// lease that does not exist or belongs to a different instance.
	ErrLeaseNotHeld = errors.New("idgen: lease not held by this instance")

	// ErrNoNodesAvailable is returned when every one of the 1024 node
	// numbers is currently leased or in its post-release quarantine.
	ErrNoNodesAvailable = errors.New("idgen: no node numbers available")

	// ErrNodeStillLeased is returned when an instance that lost its token
	// tries to reclaim a node whose lease has not yet fully ended.
	ErrNodeStillLeased = errors.New("idgen: node is still leased to another instance")

	// ErrCorruptState is returned when a persisted file (and its backup)
	// cannot be parsed: bad magic or a checksum mismatch on a half-written
	// frame.
	ErrCorruptState = errors.New("idgen: persisted state is corrupt")

	// ErrUnsupportedVersion is returned when a persisted frame uses a newer
	// on-disk format version than this build understands.
	ErrUnsupportedVersion = errors.New("idgen: persisted state uses an unsupported newer version")
)

// ClockRollbackError wraps ErrClockRollback with diagnostics. Error messages
// must never carry the instance token; node, offsets and rollback amounts are
// safe.
type ClockRollbackError struct {
	Node       int64
	LastOffset int64 // last successfully issued offset
	NowOffset  int64 // offset read from the clock after the jump
	RollbackMs int64 // LastOffset - NowOffset, always positive
}

func (e *ClockRollbackError) Error() string {
	return fmt.Sprintf(
		"idgen: clock rolled back %d ms on node %d (last offset %d, now offset %d), tolerance is %d ms",
		e.RollbackMs, e.Node, e.LastOffset, e.NowOffset, MaxRollbackTolerance,
	)
}

// Is makes errors.Is(err, ErrClockRollback) match the concrete error.
func (e *ClockRollbackError) Is(target error) bool { return target == ErrClockRollback }

func invalidArgument(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidArgument, fmt.Sprintf(format, args...))
}
