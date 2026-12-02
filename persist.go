package idgen

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
)

// On-disk frame layout (little-endian), shared by the generator state file and
// the registry file with distinct magic numbers:
//
//	offset  size  field
//	0       4     magic
//	4       1     format version
//	5       4     payload length N (uint32)
//	9       N     payload
//	9+N     4     IEEE CRC-32 over bytes [0, 9+N)
//
// A half-written frame therefore has either a truncated body or a mismatching
// checksum and is rejected; readers fall back to the previous good frame kept
// in the ".bak" sibling file. Writers publish via temp-file + fsync + rename so
// a crash never leaves the main path torn.
const (
	frameHeaderSize = 9
	crcSize         = 4
	currentVersion  = byte(1)
)

func writeFrame(path, magic string, version byte, payload []byte) (err error) {
	if len(magic) != 4 {
		return invalidArgument("frame magic must be 4 bytes, got %d", len(magic))
	}
	if len(payload) > 0xffffffff {
		return invalidArgument("frame payload too large: %d bytes", len(payload))
	}

	dir := filepath.Dir(path)
	if err = os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	frame := make([]byte, 0, frameHeaderSize+len(payload)+crcSize)
	frame = append(frame, magic...)
	frame = append(frame, version)
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(payload)))
	frame = append(frame, payload...)
	checksum := crc32.ChecksumIEEE(frame)
	frame = binary.LittleEndian.AppendUint32(frame, checksum)

	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		if err != nil {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err = tmp.Write(frame); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}

	// Preserve the last known-good frame before replacing it.
	if info, statErr := os.Stat(path); statErr == nil && !info.IsDir() {
		_ = os.Remove(path + ".bak")
		if linkErr := os.Link(path, path+".bak"); linkErr != nil {
			// Hard links may be unsupported (some network/overlay mounts);
			// fall back to a byte copy so the backup guarantee still holds.
			if copyErr := copyFile(path, path+".bak"); copyErr != nil {
				return copyErr
			}
		}
	}

	if err = os.Rename(tmpName, path); err != nil {
		return err
	}
	// fsync the directory so the rename itself is durable.
	if dh, openErr := os.Open(dir); openErr == nil {
		_ = dh.Sync()
		_ = dh.Close()
	}
	return nil
}

// readFrame reads and validates the frame at path, falling back to path+".bak"
// when the main frame is missing, torn or corrupt. A frame whose version is
// newer than currentVersion yields ErrUnsupportedVersion even if a backup
// exists, because an upgrade/downgrade mismatch must not be silently ignored.
// A nonexistent file pair returns (nil, nil): first-run emptiness.
func readFrame(path, expectMagic string) (payload []byte, version byte, err error) {
	payload, version, err = readOneFrame(path, expectMagic)
	if err == nil {
		return payload, version, nil
	}
	if errors.Is(err, ErrUnsupportedVersion) {
		return nil, 0, err
	}

	// Main frame unusable: try the previous good content.
	backup, backupVersion, backupErr := readOneFrame(path+".bak", expectMagic)
	if backupErr == nil {
		return backup, backupVersion, nil
	}
	if errors.Is(backupErr, ErrUnsupportedVersion) {
		return nil, 0, backupErr
	}
	if errors.Is(err, os.ErrNotExist) && errors.Is(backupErr, os.ErrNotExist) {
		return nil, 0, nil
	}
	// Surface the primary failure, annotated with the backup failure.
	return nil, 0, errors.Join(ErrCorruptState, err, backupErr)
}

func readOneFrame(path, expectMagic string) ([]byte, byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}
	if len(raw) < frameHeaderSize+crcSize {
		return nil, 0, ErrCorruptState
	}
	if string(raw[:4]) != expectMagic {
		return nil, 0, ErrCorruptState
	}
	version := raw[4]
	if version > currentVersion {
		return nil, version, ErrUnsupportedVersion
	}
	n := int(binary.LittleEndian.Uint32(raw[5:9]))
	if frameHeaderSize+n+crcSize != len(raw) {
		return nil, 0, ErrCorruptState
	}
	storedCRC := binary.LittleEndian.Uint32(raw[frameHeaderSize+n:])
	if crc32.ChecksumIEEE(raw[:frameHeaderSize+n]) != storedCRC {
		return nil, 0, ErrCorruptState
	}
	payload := make([]byte, n)
	copy(payload, raw[frameHeaderSize:frameHeaderSize+n])
	return payload, version, nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := out.ReadFrom(in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
