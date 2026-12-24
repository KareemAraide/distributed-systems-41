package cluster

import (
	"testing"
	"time"
)

func TestOmega(t *testing.T) {
	o := NewOmega(3)
	now := time.Now()
	ms := []Member{{Index: 0, Alive: true, Ready: true}, {Index: 1, Alive: true, Ready: true}, {Index: 2, Alive: true, Ready: true}}
	check := func(want int) {
		t.Helper()
		o.Select(ms, now)
		if o.Leader() != want {
			t.Fatalf("leader = %d, want %d", o.Leader(), want)
		}
		select {
		case <-o.Changes():
		default:
			t.Fatal("missing resubmit signal")
		}
	}
	for i := range ms {
		o.Observe(i, 0, i == 0, now)
	}
	check(0)
	now = now.Add(time.Second)
	o.Observe(1, 0, false, now)
	o.Observe(2, 0, false, now)
	check(1)
	ms[1].Alive = false
	check(2)
	ms[1].Alive = true
	o.Observe(0, 1, true, now)
	check(0)
	for range 30 {
		now = now.Add(100 * time.Millisecond)
		for i := range ms {
			o.Observe(i, 1, i == 0, now)
		}
	}
	check(1)
	o.Observe(0, 2, false, now)
	check(0)
}
