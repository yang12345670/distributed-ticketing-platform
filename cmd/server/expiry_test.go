package main

import (
	"errors"
	"testing"
	"time"
)

func TestExpiryDelay(t *testing.T) {
	if expiryDelay(0, nil) != 100*time.Millisecond {
		t.Fatal("empty sweeps should back off")
	}
	if expiryDelay(1, nil) != 15*time.Millisecond || expiryDelay(512, nil) != 15*time.Millisecond {
		t.Fatal("keep expiry batches small while holds are expiring")
	}
	if expiryDelay(512, errors.New("database unavailable")) != time.Second {
		t.Fatal("errors must take precedence over recent progress")
	}
}
