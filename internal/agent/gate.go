package agent

import (
	"sync/atomic"
	"time"

	"planarian/internal/slots"
)

// verdict is what becomes of a request for a slot now.
type verdict uint8

const (
	nobody verdict = iota // nobody serves it that this shard knows of
	serve                 // it goes to the server beside the agent
	hold                  // it waits until that is decided
	away                  // another shard has it
)

// table is the verdict on every slot at one time. It never changes: a new one
// takes its place, and whoever waits is woken by that.
type table struct {
	*places
	// still holds back every request, those without a key too.
	still   bool
	changed chan struct{}
}

type places struct {
	verdict [slots.Count]verdict
	to      [slots.Count]uint16
	address []string
}

// gate is what every request passes on its way to the server.
type gate struct {
	now atomic.Pointer[table]
	// open counts, for each slot, the requests that were let through and have
	// no answer yet.
	open [slots.Count]atomic.Int32
	// passed counts all that were let through.
	passed [slots.Count]atomic.Uint64
	// waited is the longest that any request was held, in nanoseconds.
	waited atomic.Int64
}

func newGate() *gate {
	g := &gate{}
	g.now.Store(&table{places: &places{}, changed: make(chan struct{})})
	return g
}

// stand has every request wait, or go on, with the verdicts as they are. It
// touches next to no memory: right after a capture each page that is written
// for the first time costs a fault, and all clients wait for this.
func (g *gate) stand(still bool) { g.set(&table{places: g.now.Load().places, still: still}) }

// set puts a new table in place and wakes who waits at the old one.
func (g *gate) set(next *table) {
	next.changed = make(chan struct{})
	close(g.now.Swap(next).changed)
}

// enter lets a request for a slot through, or says why not. It counts the
// request before it looks at the table. Whoever closes a slot does the two in
// the other order, so one of them always sees the other: once a slot is closed
// and its count is zero, nothing is on its way to the server.
func (g *gate) enter(slot uint16) (verdict, *table) {
	g.open[slot].Add(1)
	t := g.now.Load()
	if v := t.verdict[slot]; v != serve || t.still {
		g.open[slot].Add(-1)
		if t.still {
			return hold, t
		}
		return v, t
	}
	g.passed[slot].Add(1)
	return serve, t
}

// leave says that a request that was let through has its answer.
func (g *gate) leave(slot uint16) { g.open[slot].Add(-1) }

// wait holds a request until its slot's verdict is another one than hold, or
// the time is over.
func (g *gate) wait(slot int, limit time.Duration, stop <-chan struct{}) (*table, bool) {
	from := time.Now()
	defer func() {
		took := int64(time.Since(from))
		for {
			most := g.waited.Load()
			if took <= most || g.waited.CompareAndSwap(most, took) {
				return
			}
		}
	}()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	for {
		t := g.now.Load()
		if !t.still && (slot < 0 || t.verdict[slot] != hold) {
			return t, true
		}
		select {
		case <-t.changed:
		case <-timer.C:
			return t, false
		case <-stop:
			return t, false
		}
	}
}

// openIn counts the requests under way for a set of slots.
func (g *gate) openIn(set slots.Set) (n int) {
	set.Each(func(slot uint16) { n += int(g.open[slot].Load()) })
	return n
}
