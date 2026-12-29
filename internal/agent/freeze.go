package agent

import (
	"context"
	"fmt"
	"time"

	"planarian/internal/handover"
	"planarian/internal/slots"
)

// freeze is what the agent knows of a capture that is about to be made. It is
// in the memory that is captured, so the copy knows it too, and that is how
// the copy can tell that it was made of a shard that stood still.
type freeze struct {
	// count is how often the machine had been carried before the capture.
	count string
	// id and offset say where in its history of writes the server was.
	id     string
	offset int64
	at     time.Time
	// sessions is how many clients the shard had. A copy gets about as many.
	sessions int
	// carried: this machine started from a capture made in this freeze.
	carried bool
}

// Its own end has to be far away, as a copy may start long after the capture:
// a server that wakes up by itself would delete what has expired, and be ahead
// of the original in a way nobody sees.
const pauseMillis = "86400000"

const pauseHolds = 23 * time.Hour

// BeforeCapture brings the shard to a stand before the machine is captured,
// whoever captures it and why. From here until the agent knows which of the
// two machines it is in, nothing is answered and nothing is written.
func (a *Agent) BeforeCapture() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	// Slots that are being handed over are no moment for it: the copy would go
	// on handing them over beside the original. Virtax captures the machine all
	// the same if this takes too long, so it cannot be refused, only put off. It
	// takes a few hundredths of a second. One that has already offered the slots
	// may be captured: whoever goes on with that asks for the same again.
	for until := time.Now().Add(4 * time.Second); time.Now().Before(until); {
		if a.split == nil || a.split.child || a.split.parent.Step == handover.Offering {
			break
		}
		a.mu.Unlock()
		time.Sleep(200 * time.Microsecond)
		a.mu.Lock()
	}
	if a.role != OwnerRole {
		// It serves nothing, and what is made of it serves nothing either.
		return nil
	}
	wait, err := a.moments.Watch()
	if err != nil {
		return fmt.Errorf("the machine's captures are not seen: %w", err)
	}
	// Without its reading of the monotonic clock, which stands still in a copy
	// until that is started.
	f := &freeze{count: a.moments.Count(), at: time.Now().Round(0), sessions: len(a.sessions)}
	a.role = Frozen
	a.gate.stand(true)
	// The agent holds the clients back. This holds the server itself: writes
	// that had already reached it, and what it does of its own accord, which is
	// to delete keys that expire and to make room.
	if _, err := a.ctl.Do("CLIENT", "PAUSE", pauseMillis, "WRITE"); err != nil {
		a.thawLocked("the server could not be paused")
		return err
	}
	at, err := a.ctl.Replication()
	if err != nil {
		a.thawLocked("the server did not say where it is")
		return err
	}
	f.id, f.offset = at.ID, at.Offset
	a.freeze = f
	a.markLocked("frozen for a capture")
	go a.watch(f, wait)
	return nil
}

// watch waits until the machine goes on, and thaws it if it is the original.
func (a *Agent) watch(f *freeze, wait func(context.Context) Moment) {
	ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
	defer cancel()
	moment := wait(ctx)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.freeze != f || a.role != Frozen {
		return
	}
	if moment == Carried || a.moments.Count() != f.count {
		// Copy or woken, init is about to say.
		f.carried = true
		return
	}
	a.thawLocked("thawed: " + moment.String() + " after " + time.Since(f.at).Round(10*time.Microsecond).String())
}

// thawedLocked waits a little while the machine is being captured. The lock is
// given up meanwhile.
func (a *Agent) thawedLocked() {
	for until := time.Now().Add(2 * time.Second); a.role == Frozen && time.Now().Before(until); {
		a.mu.Unlock()
		time.Sleep(200 * time.Microsecond)
		a.mu.Lock()
	}
}

// AfterWake is init's word that the machine woke from its own hibernation: it
// is still the same one.
func (a *Agent) AfterWake() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.role == Frozen {
		a.thawLocked("thawed: the machine woke")
	}
	return nil
}

// thawLocked has the shard go on. The clients need not wait until the server has
// answered: it holds writes back by itself until it is told, and right after a
// capture that one answer can take longer than all the rest.
func (a *Agent) thawLocked(what string) {
	a.freeze = nil
	a.role = OwnerRole
	a.gate.stand(false)
	if _, err := a.ctl.Do("CLIENT", "UNPAUSE"); err != nil {
		a.log.Error("the server stays paused", "error", err)
	}
	a.markLocked(what)
}

// becomeCopyLocked is this agent finding itself in another machine than the
// one it was started in. Nothing the parent was is it: not its clients, not
// its slots.
func (a *Agent) becomeCopyLocked(machine string) {
	parent, f, p := a.self, a.freeze, a.plan
	was := a.role
	a.role, a.why = CopyRole, "it is a copy of "+parent.Machine
	a.freeze, a.plan, a.split = nil, nil, nil
	sessions := a.sessions
	a.sessions = map[*session]struct{}{}
	go func() {
		for s := range sessions {
			s.end()
		}
	}()
	address := a.config.Address
	if address == "" {
		var err error
		if address, err = ownAddress(); err != nil {
			a.why += ", without an address"
		}
	}
	a.self = slots.Node{Machine: machine, Shard: parent.Shard, Address: address, Port: a.config.Port, Peer: a.config.Peer}
	a.record = record{Machine: machine, Cluster: a.config.Cluster, Shard: parent.Shard}
	a.markLocked("became a copy of " + parent.Machine)
	a.rebuildLocked()
	switch {
	case p == nil:
		a.why += ", and nobody is splitting that one"
	case was != Frozen || f == nil:
		a.why += ", which was not standing still when it was captured"
	case time.Since(f.at) > pauseHolds:
		a.why += ", made too long after its capture"
	case p.Rehearsal:
		a.why = "it is a copy of " + parent.Machine + " to try things on"
		a.readyToRehearseLocked()
	default:
		a.joinLocked(parent, f, p)
	}
}
