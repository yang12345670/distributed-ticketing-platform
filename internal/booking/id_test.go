package booking

import (
	"encoding/hex"
	"testing"
	"time"
)

func TestOrderIDLocality(t *testing.T) {
	now := time.Now()
	first, second := newOrderID(now), newOrderID(now)
	if first == second || len(first) != 32 || first[:12] != second[:12] || first >= newOrderID(now.Add(time.Millisecond)) {
		t.Fatal("invalid order ID prefix or suffix")
	}
	if _, err := hex.DecodeString(first); err != nil {
		t.Fatal(err)
	}
}
