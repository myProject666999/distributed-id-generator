package idgen

import (
	"encoding/binary"
)

// generatorStateMagic marks generator state files.
const generatorStateMagic = "IDG1"

// persistedState is what a generator writes to disk.
//
// The watermark is the "reserved upper bound": whenever issuing would use a
// timestamp beyond it, the generator first persists watermark = timestamp +
// WatermarkAheadMs and only then issues. After a crash the watermark becomes
// the starting point, so a rebooted process can never re-issue an ID the old
// process could have produced.
//
// Node and instance token ride in the same frame so a same-instance restart
// can reclaim its leased node number. The token is never logged.
type persistedState struct {
	watermark int64
	node      int64
	token     string
}

func (s persistedState) encode() []byte {
	tokenBytes := []byte(s.token)
	buf := make([]byte, 0, 16+4+len(tokenBytes))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(s.watermark))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(s.node))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(tokenBytes)))
	buf = append(buf, tokenBytes...)
	return buf
}

func decodePersistedState(payload []byte) (persistedState, error) {
	if len(payload) < 20 {
		return persistedState{}, ErrCorruptState
	}
	watermark := int64(binary.LittleEndian.Uint64(payload[0:8]))
	node := int64(binary.LittleEndian.Uint64(payload[8:16]))
	n := int(binary.LittleEndian.Uint32(payload[16:20]))
	if 20+n != len(payload) {
		return persistedState{}, ErrCorruptState
	}
	return persistedState{
		watermark: watermark,
		node:      node,
		token:     string(payload[20 : 20+n]),
	}, nil
}

func loadState(path string) (persistedState, bool, error) {
	payload, _, err := readFrame(path, generatorStateMagic)
	if err != nil {
		return persistedState{}, false, err
	}
	if payload == nil {
		return persistedState{}, false, nil // first run
	}
	state, err := decodePersistedState(payload)
	if err != nil {
		return persistedState{}, false, err
	}
	return state, true, nil
}

func saveState(path string, state persistedState) error {
	return writeFrame(path, generatorStateMagic, currentVersion, state.encode())
}
