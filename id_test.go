package idgen

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestEncodeSpecVectors(t *testing.T) {
	cases := []struct {
		offset, node, seq int64
		want              ID
	}{
		{1, 5, 0, 4214784},
		{1, 5, 4095, 4218879},
		{2, 5, 0, 8409088},
		{123456789, 37, 1000, 517815304082408},
		{1, 1023, 4095, 8388607},
		{MaxOffset, 1023, 4095, 9223372036854775807},
		{1000, 5, 4, 4194324484},
		{7, 5, 0, 29380608},
		{7, 5, 4095, 29384703},
		{8, 5, 0, 33574912},
		{8, 5, 1, 33574913},
	}
	for _, tc := range cases {
		got, err := Encode(tc.offset, tc.node, tc.seq)
		if err != nil {
			t.Fatalf("Encode(%d,%d,%d): %v", tc.offset, tc.node, tc.seq, err)
		}
		if got != tc.want {
			t.Errorf("Encode(%d,%d,%d) = %d, want %d", tc.offset, tc.node, tc.seq, got, tc.want)
		}
		o, n, s := got.Decode()
		if o != tc.offset || n != tc.node || s != tc.seq {
			t.Errorf("Decode round trip = (%d,%d,%d), want (%d,%d,%d)", o, n, s, tc.offset, tc.node, tc.seq)
		}
	}
}

func TestEncodeRejectsOutOfRange(t *testing.T) {
	bad := []struct{ offset, node, seq int64 }{
		{-1, 0, 0},
		{MaxOffset + 1, 0, 0},
		{0, MaxNode + 1, 0},
		{0, -1, 0},
		{0, 0, MaxSequence + 1},
		{0, 0, -1},
	}
	for _, b := range bad {
		if _, err := Encode(b.offset, b.node, b.seq); err == nil {
			t.Errorf("Encode(%d,%d,%d) expected error", b.offset, b.node, b.seq)
		}
	}
}

func TestEpochAndTimeConversions(t *testing.T) {
	if got := time.UnixMilli(Epoch).UTC(); got.Format(time.RFC3339) != "2023-11-14T22:13:20Z" {
		t.Fatalf("epoch = %s", got)
	}
	got := OffsetToTime(123456789)
	if want := "2023-11-16T08:30:56.789Z"; got.Format(time.RFC3339Nano) != want {
		t.Errorf("OffsetToTime(123456789) = %s, want %s", got.Format(time.RFC3339Nano), want)
	}
	if got := OffsetToTime(MaxOffset).Format(time.RFC3339Nano); got != "2093-07-21T14:00:55.551Z" {
		t.Errorf("max offset time = %s", got)
	}
	if TimeToOffset(OffsetToTime(123456789)) != 123456789 {
		t.Error("offset conversion not reversible")
	}
}

func TestPrecisionBoundaryAndStringForm(t *testing.T) {
	id, err := Encode(1<<31, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if int64(id) != 1<<53 {
		t.Fatalf("offset 2^31 id = %d, want 2^53 = %d", id, int64(1)<<53)
	}
	if id.String() != "9007199254740992" {
		t.Errorf("String() = %q", id.String())
	}
	parsed, err := ParseID(id.String())
	if err != nil || parsed != id {
		t.Fatalf("ParseID round trip = %d, %v", parsed, err)
	}

	// JSON must use a string, never a bare number.
	data, err := json.Marshal(id)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `"9007199254740992"` {
		t.Fatalf("json = %s", data)
	}
	var back ID
	if err := json.Unmarshal(data, &back); err != nil || back != id {
		t.Fatalf("json unmarshal = %d, %v", back, err)
	}

	// Max ID round trips through text as well.
	max := ID(9223372036854775807)
	p2, err := ParseID(max.String())
	if err != nil || p2 != max {
		t.Fatalf("max parse = %d, %v", p2, err)
	}
}

func TestParseIDRejectsIllegalText(t *testing.T) {
	illegal := []string{
		"", "-1", "+1", "0x10", "12.3", " 12", "12 ", "abc", "9223372036854775808", "1e3",
	}
	for _, in := range illegal {
		if _, err := ParseID(in); err == nil {
			t.Errorf("ParseID(%q) expected error", in)
		}
	}
	// Zero and leading zeros are valid unsigned decimals.
	for _, in := range []string{"0", "0004214784"} {
		if _, err := ParseID(in); err != nil {
			t.Errorf("ParseID(%q): %v", in, err)
		}
	}
	// Unmarshal of malformed JSON payloads.
	var id ID
	for _, in := range []string{`"abc"`, `12.5`, `"-7"`, `""`} {
		if err := json.Unmarshal([]byte(in), &id); err == nil {
			t.Errorf("json.Unmarshal(%s) expected error", in)
		}
	}
}

func TestSentinelClassification(t *testing.T) {
	err := &ClockRollbackError{Node: 5, LastOffset: 1000, NowOffset: 994, RollbackMs: 6}
	if !errors.Is(err, ErrClockRollback) {
		t.Error("ClockRollbackError must satisfy errors.Is(ErrClockRollback)")
	}
}
