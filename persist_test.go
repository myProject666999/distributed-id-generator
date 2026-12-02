package idgen

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRestartReclaimsNodeAndWaitsForWatermark(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.bin")
	clock := NewFakeClockAtOffset(10_000)
	reg := NewMemoryRegistry(clock)

	g, err := New(Options{Clock: clock, Registry: reg, StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	node, token := g.Node(), g.token
	ids, err := g.NextBatch(5)
	if err != nil {
		t.Fatal(err)
	}
	lastBefore := ids[len(ids)-1]
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}

	// Reboot with the clock exactly where it was. The persisted watermark is
	// ahead of the clock, so startup sleeps until it passes it.
	sleepsBefore := clock.SleepCount()
	g2, err := New(Options{Clock: clock, Registry: reg, StatePath: statePath})
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer g2.Close()
	if clock.SleepCount()-sleepsBefore == 0 {
		t.Error("restart did not wait for the clock to pass the watermark")
	}
	if g2.Node() != node || g2.token != token {
		t.Fatalf("restart identity = node %d token-match %v, want node %d", g2.Node(), g2.token == token, node)
	}

	// Monotonicity across the crash boundary.
	id, err := g2.Next()
	if err != nil {
		t.Fatal(err)
	}
	if id <= lastBefore {
		t.Fatalf("first post-restart id %d not greater than last pre-crash id %d", id, lastBefore)
	}
}

func TestRestartFailsWhenClockLagsBeyondTwoSeconds(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.bin")
	clock := NewFakeClockAtOffset(50_000)
	reg := NewMemoryRegistry(clock)

	g, err := New(Options{Clock: clock, Registry: reg, StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.Next(); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}

	// Watermark = issued offset + 1000; push the clock more than 2000 ms
	// behind the watermark (issued offset is 50000, watermark 51000).
	clock.SetOffset(50_000 - 1500)
	_, err = New(Options{Clock: clock, Registry: reg, StatePath: statePath})
	if !errors.Is(err, ErrStartupBehind) {
		t.Fatalf("want ErrStartupBehind, got %v", err)
	}

	// Exactly at the tolerance boundary startup must succeed (it then waits
	// for the clock to pass the watermark).
	clock2 := NewFakeClockAtOffset(51_000 - StartupMaxLag)
	reg2 := NewMemoryRegistry(clock2)
	g2, err := New(Options{Clock: clock2, Registry: reg2, StatePath: filepath.Join(t.TempDir(), "s.bin")})
	if err != nil {
		t.Fatalf("boundary lag startup: %v", err)
	}
	_ = g2.Close()
}

func TestLostTokenCannotReclaimLeasedNode(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.bin")
	clock := NewFakeClockAtOffset(1000)
	reg := NewMemoryRegistry(clock)

	g, err := New(Options{Clock: clock, Registry: reg, StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	node := g.Node()
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}

	// Local state file lost: a fresh instance must not get the node while it
	// is leased or inside the post-release quarantine.
	other, err := New(Options{
		Clock:     clock,
		Registry:  reg,
		StatePath: filepath.Join(dir, "fresh.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if other.Node() == node {
		t.Fatal("instance without token received the still-quarantined node")
	}
}

func TestHalfWrittenStateFallsBackToLastGoodFrame(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.bin")
	clock := NewFakeClockAtOffset(2000)
	reg := NewMemoryRegistry(clock)

	g, err := New(Options{Clock: clock, Registry: reg, StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	// Two watermark crossings so that a previous good frame exists in .bak
	// alongside the newest main frame.
	if _, err := g.Next(); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	if _, err := g.Next(); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(statePath + ".bak"); err != nil {
		t.Fatalf("backup missing: %v", err)
	}

	// Tear the main frame: startup reads the last good frame from the backup.
	if err := os.Truncate(statePath, 7); err != nil {
		t.Fatal(err)
	}
	g2, err := New(Options{Clock: clock, Registry: reg, StatePath: statePath})
	if err != nil {
		t.Fatalf("restart on torn file: %v", err)
	}
	_ = g2.Close()

	// Both frames unusable: a typed corruption error.
	if err := os.WriteFile(statePath, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath+".bak", []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Options{Clock: clock, Registry: reg, StatePath: statePath}); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("want ErrCorruptState, got %v", err)
	}
}

func TestHigherVersionFrameIsRejected(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.bin")

	good := persistedState{watermark: 123, node: 7, token: "abcd"}
	if err := saveState(statePath, good); err != nil {
		t.Fatal(err)
	}
	// Hand-craft a frame with version 99 and a valid checksum.
	payload := good.encode()
	frame := append([]byte(generatorStateMagic), 99)
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(payload)))
	frame = append(frame, payload...)
	frame = binary.LittleEndian.AppendUint32(frame, crc32.ChecksumIEEE(frame))
	if err := os.WriteFile(statePath, frame, 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(statePath + ".bak")

	if _, _, err := loadState(statePath); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("want ErrUnsupportedVersion, got %v", err)
	}
}

func TestFileRegistrySurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "registry.bin")
	clock := NewFakeClockAtOffset(0)

	reg, err := NewFileRegistry(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	token, _ := newInstanceToken()
	node, _, err := reg.Acquire(-1, token)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Release(node, token); err != nil {
		t.Fatal(err)
	}

	// Re-open: the persisted quarantine state must still be enforced.
	reg2, err := NewFileRegistry(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	other, _ := newInstanceToken()
	got, _, err := reg2.Acquire(-1, other)
	if err != nil {
		t.Fatal(err)
	}
	if got == node {
		t.Fatal("reopened registry handed out a quarantined node")
	}
	// Same token still reclaims its own entry.
	if got2, _, err := reg2.Acquire(node, token); err != nil || got2 != node {
		t.Fatalf("same-token reclaim after registry restart = %d, %v", got2, err)
	}
}

func TestFileRegistryTornFileUsesBackup(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "registry.bin")
	clock := NewFakeClockAtOffset(0)

	reg, err := NewFileRegistry(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	// Two mutations so a .bak of the previous good frame exists.
	token, _ := newInstanceToken()
	if _, _, err := reg.Acquire(-1, token); err != nil {
		t.Fatal(err)
	}
	token2, _ := newInstanceToken()
	if _, _, err := reg.Acquire(-1, token2); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileRegistry(path, clock); err != nil {
		t.Fatalf("reopen with torn primary and valid backup: %v", err)
	}
}

func TestTimestampOverflowReturnsTypedError(t *testing.T) {
	clock := NewFakeClockAtOffset(MaxOffset)
	g := newTestGenerator(t, clock)
	id, err := g.Next()
	if err != nil {
		t.Fatalf("issue exactly at max offset should succeed, got %v", err)
	}
	if o, _, _ := id.Decode(); o != MaxOffset {
		t.Fatalf("offset = %d, want %d", o, MaxOffset)
	}
	// One millisecond later the layout can no longer hold the offset; the
	// generator must refuse rather than wrap, and must keep its state.
	clock.Advance(time.Millisecond)
	if _, err := g.Next(); !errors.Is(err, ErrTimestampOverflow) {
		t.Fatalf("want ErrTimestampOverflow, got %v", err)
	}
	if g.lastTs != MaxOffset {
		t.Fatalf("lastTs = %d, want unchanged %d", g.lastTs, MaxOffset)
	}
}

func TestWatermarkAdvancesBeforeCrossing(t *testing.T) {
	clock := NewFakeClockAtOffset(42)
	g := newTestGenerator(t, clock)
	if g.watermark != 0 {
		t.Fatalf("fresh watermark = %d, want 0", g.watermark)
	}
	id, err := g.Next()
	if err != nil {
		t.Fatal(err)
	}
	offset := id.Offset()
	if g.watermark != offset+WatermarkAheadMs {
		t.Fatalf("watermark = %d, want %d", g.watermark, offset+WatermarkAheadMs)
	}
	// Issuing under the same watermark does not rewrite it.
	wm := g.watermark
	clock.Advance(5 * time.Millisecond)
	if _, err := g.Next(); err != nil {
		t.Fatal(err)
	}
	if g.watermark != wm {
		t.Fatalf("watermark rewritten early: %d -> %d", wm, g.watermark)
	}
}
