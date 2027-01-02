package main

import (
	"encoding/hex"
	"testing"
	"time"
)

func TestSessionIDFormatAndLocality(t *testing.T) {
	now := time.UnixMilli(0x0123456789ab)
	first, other := sessionID(now), sessionID(now)
	if len(first) != 64 || len(other) != 64 || first[:12] != "0123456789ab" ||
		first[:12] != other[:12] || first[12:] == other[12:] || first >= sessionID(now.Add(time.Millisecond)) {
		t.Fatal("session identifiers did not retain their prefix and independent suffixes")
	}
	if _, err := hex.DecodeString(first); err != nil {
		t.Fatal(err)
	}
}
