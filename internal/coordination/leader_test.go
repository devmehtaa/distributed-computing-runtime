package coordination

import (
	"testing"
	"time"
)

func TestLeaseElectorTransfersAfterExpiry(t *testing.T) {
	var elector LeaseElector
	now := time.Now()
	if !elector.Acquire("coordinator-a", now, time.Second) {
		t.Fatal("first coordinator should become leader")
	}
	if elector.Acquire("coordinator-b", now.Add(100*time.Millisecond), time.Second) {
		t.Fatal("second coordinator must not take a live lease")
	}
	if !elector.Acquire("coordinator-b", now.Add(2*time.Second), time.Second) {
		t.Fatal("second coordinator should take expired lease")
	}
}
