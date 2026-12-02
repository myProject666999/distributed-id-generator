// Package idgen implements a distributed 64-bit ID generator that stays
// monotonic on a single node across clock rollback and process crashes, and
// never collides between different nodes.
//
// The 64-bit layout is:
//
//	0 | 41-bit millisecond offset from Epoch | 10-bit node | 12-bit sequence
//
// The sign bit is always zero, so every ID fits in a non-negative int64.
// IDs are handed to the outside world as decimal strings because an offset of
// 2^31 already yields an ID of 2^53, the integer precision limit of JSON and
// many scripting languages.
package idgen

import (
	"errors"
	"strconv"
	"time"
)

// Epoch is the custom epoch in Unix milliseconds:
// 2023-11-14T22:13:20Z. Offsets stored in IDs are milliseconds after it.
const Epoch int64 = 1700000000000

// Bit layout widths and masks.
const (
	sequenceBits = 12
	nodeBits     = 10

	// MaxSequence is the largest sequence number inside one millisecond.
	MaxSequence = (1 << sequenceBits) - 1 // 4095
	// MaxNode is the largest node number.
	MaxNode = (1 << nodeBits) - 1 // 1023
	// MaxOffset is the largest millisecond offset that still fits the layout.
	MaxOffset = (1 << 41) - 1 // 2199023255551

	nodeShift    = sequenceBits            // 12
	offsetShift  = sequenceBits + nodeBits // 22
	nodeMask     = MaxNode << nodeShift
	sequenceMask = MaxSequence
)

// MaxID is the largest encodable ID (all payload bits set).
const MaxID ID = (1<<63 - 1)

// ID is a generated 64-bit identifier.
type ID int64

// Encode builds an ID from an epoch-relative millisecond offset, a node number
// and a per-millisecond sequence number. It returns ErrInvalidArgument when any
// component is outside its bit width or negative.
func Encode(offset, node, sequence int64) (ID, error) {
	if offset < 0 || offset > MaxOffset {
		return 0, errors.New("idgen: offset out of range [0, 2^41-1]")
	}
	if node < 0 || node > MaxNode {
		return 0, errors.New("idgen: node out of range [0, 1023]")
	}
	if sequence < 0 || sequence > MaxSequence {
		return 0, errors.New("idgen: sequence out of range [0, 4095]")
	}
	return ID(offset<<offsetShift | node<<nodeShift | sequence), nil
}

// Decode splits an ID back into its offset, node and sequence components.
func (id ID) Decode() (offset, node, sequence int64) {
	v := int64(id)
	offset = v >> offsetShift
	node = (v & nodeMask) >> nodeShift
	sequence = v & sequenceMask
	return
}

// Offset returns the custom-epoch-relative millisecond timestamp of the ID.
func (id ID) Offset() int64 {
	o, _, _ := id.Decode()
	return o
}

// Node returns the node number embedded in the ID.
func (id ID) Node() int64 {
	_, n, _ := id.Decode()
	return n
}

// Sequence returns the per-millisecond sequence number embedded in the ID.
func (id ID) Sequence() int64 {
	_, _, s := id.Decode()
	return s
}

// Int64 returns the ID as an int64. Prefer String for external interchange.
func (id ID) Int64() int64 { return int64(id) }

// String renders the ID as a decimal string. This is the canonical external
// text form: integer-valued JSON and many scripting languages lose precision
// past 2^53.
func (id ID) String() string {
	return strconv.FormatInt(int64(id), 10)
}

// MarshalJSON emits the ID as a JSON decimal string, never as a JSON number.
func (id ID) MarshalJSON() ([]byte, error) {
	return []byte(`"` + id.String() + `"`), nil
}

// UnmarshalJSON accepts a JSON decimal string (or, leniently, a JSON number
// that still fits int64 exactly) and rejects anything else.
func (id *ID) UnmarshalJSON(data []byte) error {
	if len(data) == 0 {
		return errors.New("idgen: empty ID payload")
	}
	if data[0] == '"' {
		if len(data) < 2 || data[len(data)-1] != '"' {
			return errors.New("idgen: malformed quoted ID")
		}
		parsed, err := ParseID(string(data[1 : len(data)-1]))
		if err != nil {
			return err
		}
		*id = parsed
		return nil
	}
	parsed, err := ParseID(string(data))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// ParseID parses the canonical decimal-string form of an ID back into an ID.
// Empty input, signs, non-digit characters and values outside the non-negative
// int64 range are rejected with an error.
func ParseID(s string) (ID, error) {
	if s == "" {
		return 0, errors.New("idgen: empty ID string")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("idgen: ID string must be unsigned decimal digits: " + strconv.Quote(s))
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, errors.New("idgen: ID value out of int64 range: " + strconv.Quote(s))
	}
	return ID(v), nil
}

// OffsetToTime converts a custom-epoch-relative millisecond offset to the
// absolute wall-clock instant.
func OffsetToTime(offset int64) time.Time {
	return time.UnixMilli(Epoch + offset).UTC()
}

// TimeToOffset converts an absolute instant to its custom-epoch-relative
// millisecond offset. Times before the custom epoch produce negative offsets,
// which Encode rejects.
func TimeToOffset(t time.Time) int64 {
	return t.UnixMilli() - Epoch
}
