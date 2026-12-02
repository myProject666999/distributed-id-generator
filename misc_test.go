package idgen

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// recordingLogger captures log output for assertions. It never receives an
// instance token by contract; tests additionally assert so explicitly.
type recordingLogger struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *recordingLogger) Printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(&l.buf, format+"\n", args...)
}

func (l *recordingLogger) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func TestRollbackLogMentionsNodeAndNeverToken(t *testing.T) {
	clock := NewFakeClockAtOffset(1000)
	reg := NewMemoryRegistry(clock)
	occupyNodes(t, reg, 5)
	logger := &recordingLogger{}
	g, err := New(Options{
		Clock:     clock,
		Registry:  reg,
		StatePath: filepath.Join(t.TempDir(), "state.bin"),
		Logger:    logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()

	if _, err := g.Next(); err != nil {
		t.Fatal(err)
	}
	clock.SetOffset(998) // 2 ms back, heals via sleep and logs
	if _, err := g.Next(); err != nil {
		t.Fatal(err)
	}
	logged := logger.String()
	if !strings.Contains(logged, "node 5") || !strings.Contains(logged, "2 ms") {
		t.Fatalf("log missing diagnostics: %q", logged)
	}
	if strings.Contains(logged, g.token) {
		t.Fatal("log leaked instance token")
	}
}

func TestSystemClockAndStdLoggerSmoke(t *testing.T) {
	c := SystemClock()
	before := time.Now()
	c.Sleep(time.Millisecond)
	if c.Now().Before(before) {
		t.Fatal("system clock moved backwards")
	}
	l := StdLogger(nil)
	l.Printf("node %d rollback %d ms", 5, 3) // must not panic
	DiscardLogger().Printf("dropped")
}

func TestIDAccessorsAndJSONNumberForm(t *testing.T) {
	id, err := Encode(123456789, 37, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if id.Offset() != 123456789 || id.Node() != 37 || id.Sequence() != 1000 {
		t.Fatalf("accessors = %d/%d/%d", id.Offset(), id.Node(), id.Sequence())
	}
	if id.Int64() != 517815304082408 {
		t.Fatalf("Int64 = %d", id.Int64())
	}

	// Lenient acceptance of a bare JSON number that fits int64 exactly.
	var back ID
	if err := back.UnmarshalJSON([]byte("4214784")); err != nil {
		t.Fatal(err)
	}
	if back != 4214784 {
		t.Fatalf("number form = %d", back)
	}
	for _, bad := range [][]byte{nil, []byte(`"unterminated`), []byte(`""`)} {
		var probe ID
		if err := probe.UnmarshalJSON(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestRegistryValidationAndExpirySemantics(t *testing.T) {
	clock := NewFakeClockAtOffset(0)
	reg := NewMemoryRegistry(clock)

	if _, _, err := reg.Acquire(-1, ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty token = %v", err)
	}
	if _, _, err := reg.Acquire(MaxNode+1, "t"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("bad node acquire = %v", err)
	}
	if _, err := reg.Renew(-1, "t"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("bad node renew = %v", err)
	}
	if err := reg.Release(9999, "t"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("bad node release = %v", err)
	}
	// Unknown lease operations are well-defined.
	if _, err := reg.Renew(7, "nobody"); !errors.Is(err, ErrLeaseNotHeld) {
		t.Fatalf("unknown renew = %v", err)
	}
	if err := reg.Release(7, "nobody"); err != nil {
		t.Fatalf("foreign release must be a no-op, got %v", err)
	}
	if _, _, err := reg.Acquire(7, "nobody"); !errors.Is(err, ErrLeaseNotHeld) {
		t.Fatalf("reclaim of nonexistent entry = %v", err)
	}

	// A lease that has genuinely expired cannot be renewed by its owner.
	token, _ := newInstanceToken()
	node, _, err := reg.Acquire(-1, token)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(LeaseDuration + time.Millisecond)
	if _, err := reg.Renew(node, token); !errors.Is(err, ErrLeaseNotHeld) {
		t.Fatalf("renew after expiry = %v", err)
	}
}

func TestFileRegistryRenewAndReopenQuarantine(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reg.bin")
	clock := NewFakeClockAtOffset(0)

	reg, err := NewFileRegistry(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	token, _ := newInstanceToken()
	node, firstExpiry, err := reg.Acquire(-1, token)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(5 * time.Second)
	newExpiry, err := reg.Renew(node, token)
	if err != nil {
		t.Fatal(err)
	}
	if !newExpiry.After(firstExpiry) {
		t.Fatal("renewal did not extend the expiry")
	}
	if _, err := reg.Renew(node, "wrong-token"); !errors.Is(err, ErrLeaseNotHeld) {
		t.Fatalf("foreign renew = %v", err)
	}

	// Re-open and confirm the renewed lease persisted.
	reg2, err := NewFileRegistry(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	again, err := reg2.Renew(node, token)
	if err != nil {
		t.Fatalf("renew across registry reopen: %v", err)
	}
	_ = again
}

func TestFileRegistryBothFramesGarbage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reg.bin")
	clock := NewFakeClockAtOffset(0)
	reg, err := NewFileRegistry(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	token, _ := newInstanceToken()
	if _, _, err := reg.Acquire(-1, token); err != nil {
		t.Fatal(err)
	}

	// Both frames garbage: typed corruption error.
	writeGarbage(t, path)
	writeGarbage(t, path+".bak")
	if _, err := NewFileRegistry(path, clock); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("corrupt reopen = %v", err)
	}
}

func writeGarbage(t *testing.T, path string) {
	t.Helper()
	if err := writeFile(path, []byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01}); err != nil {
		t.Fatal(err)
	}
}

func TestAllNodesExhausted(t *testing.T) {
	clock := NewFakeClockAtOffset(0)
	reg := NewMemoryRegistry(clock)
	for i := int64(0); i <= MaxNode; i++ {
		token, _ := newInstanceToken()
		if _, _, err := reg.Acquire(-1, token); err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
	}
	token, _ := newInstanceToken()
	if _, _, err := reg.Acquire(-1, token); !errors.Is(err, ErrNoNodesAvailable) {
		t.Fatalf("want ErrNoNodesAvailable, got %v", err)
	}
}

func TestFileRegistryRejectsCorruptSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reg.bin")
	clock := NewFakeClockAtOffset(0)
	reg, err := NewFileRegistry(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	token, _ := newInstanceToken()
	if _, _, err := reg.Acquire(-1, token); err != nil {
		t.Fatal(err)
	}
	// A second mutation so the first frame is preserved as reg.bin.bak.
	token2, _ := newInstanceToken()
	if _, _, err := reg.Acquire(-1, token2); err != nil {
		t.Fatal(err)
	}
	// Flip a payload byte of the main frame; CRC then fails and the backup
	// holds an older but valid snapshot, so reopen still succeeds.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-5] ^= 0xff
	if err := writeFile(path, raw); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileRegistry(path, clock); err != nil {
		t.Fatalf("reopen with CRC-bad primary and good backup: %v", err)
	}

	// Malformed payload inside an otherwise valid frame.
	payload := []byte{0, 0, 0, 2, 0xff} // claims 2 entries, no entry data
	bad := append([]byte(registryFileMagic), currentVersion)
	bad = appendLen32(bad, len(payload))
	bad = append(bad, payload...)
	bad = appendCRC(bad)
	if err := writeFile(path, bad); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(path + ".bak")
	if _, err := NewFileRegistry(path, clock); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("want ErrCorruptState, got %v", err)
	}
}

func TestStateDecodeRejectsMalformedPayloads(t *testing.T) {
	if _, err := decodePersistedState([]byte{1, 2, 3}); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("short payload = %v", err)
	}
	// Header claims 5 token bytes but none follow.
	bad := make([]byte, 20)
	bad[16] = 5
	if _, err := decodePersistedState(bad); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("truncated token = %v", err)
	}
}

func TestUnsupportedVersionBeatsBackupFallback(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.bin")
	good := persistedState{watermark: 10, node: 1, token: "tt"}
	if err := saveState(statePath, good); err != nil {
		t.Fatal(err)
	}
	// A valid older backup exists, but the primary claims a newer version:
	// the reader must refuse rather than silently downgrade.
	frame := append([]byte(generatorStateMagic), currentVersion+10)
	payload := good.encode()
	frame = appendLen32(frame, len(payload))
	frame = append(frame, payload...)
	frame = appendCRC(frame)
	if err := writeFile(statePath, frame); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadState(statePath); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("want ErrUnsupportedVersion, got %v", err)
	}
}

func writeFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o600)
}

func appendLen32(buf []byte, n int) []byte {
	return binary.LittleEndian.AppendUint32(buf, uint32(n))
}

func appendCRC(buf []byte) []byte {
	return binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf))
}
