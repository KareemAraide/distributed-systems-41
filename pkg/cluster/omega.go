package cluster

import (
	"log"
	"sync"
	"time"
)

// Omega uses fixed replica slots as a tie breaker. It is a liveness hint:
// voting never depends on the accuracy of this output.
type Omega struct {
	mu      sync.RWMutex
	peers   []observation
	leader  int
	changes chan struct{}
}
type observation struct {
	seen, advanced, suspectUntil time.Time
	prefix                       uint64
	busy                         bool
	timeout                      time.Duration
}

func NewOmega(size int) *Omega {
	return &Omega{peers: make([]observation, size), leader: -1, changes: make(chan struct{}, 1)}
}
func (o *Omega) Leader() int              { o.mu.RLock(); defer o.mu.RUnlock(); return o.leader }
func (o *Omega) Changes() <-chan struct{} { return o.changes }

// Observe records direct evidence, even for a node that can still renew etcd.
func (o *Omega) Observe(i int, prefix uint64, busy bool, now time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	p := &o.peers[i]
	if p.timeout == 0 {
		p.timeout = 850 * time.Millisecond
	}
	if !p.seen.IsZero() && now.Sub(p.seen) > p.timeout {
		// Increase tolerance after a false suspicion or a slow round trip.
		p.timeout = max(p.timeout, now.Sub(p.seen)+200*time.Millisecond)
	}
	if !busy || !p.busy || prefix != p.prefix {
		p.advanced = now
		if prefix > p.prefix {
			p.suspectUntil = time.Time{}
		}
	}
	p.prefix, p.busy, p.seen = prefix, busy, now
}

// Select is called after each round of probes and on membership changes.
func (o *Omega) Select(members []Member, now time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	next := -1
	for _, m := range members {
		i := int(m.Index)
		if i < 0 || i >= len(o.peers) || !m.Alive || !m.Ready {
			continue
		}
		p := &o.peers[i]
		if p.seen.IsZero() || now.Sub(p.seen) > p.timeout || now.Before(p.suspectUntil) {
			continue
		}
		if p.busy && now.Sub(p.advanced) > 2*p.timeout {
			p.suspectUntil = now.Add(3 * p.timeout)
			p.advanced = now
			continue
		}
		if next < 0 || i < next {
			next = i
		}
	}
	if next == o.leader {
		return
	}
	log.Printf("leader slot %d -> %d", o.leader, next)
	o.leader = next
	select {
	case o.changes <- struct{}{}:
	default:
	}
}
