package agent

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"planarian/internal/handover"
	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// plan is what the machine is going to be captured for. It is in the memory of
// the copy too, which is how the copy knows what it is for.
type plan struct {
	ID string `json:"id"`
	// Moving is what the new half gets, Shard its name, Epoch the epoch its
	// ownership begins with.
	Moving slots.Set `json:"moving"`
	Shard  string    `json:"shard"`
	Epoch  uint64    `json:"epoch"`
	// Rehearsal: the copy is not to join anything. It is there to be tried.
	Rehearsal bool `json:"rehearsal,omitempty"`
}

// split is a split under way, on either side of it.
type split struct {
	plan   plan
	moving slots.Set
	child  bool
	other  slots.Node

	// step is the handover's rules' own state, changed under the agent's lock.
	parent handover.Parent
	half   handover.Child
	// one drives it at a time.
	one sync.Mutex

	offset int64
	// link is the parent's way to the child, opened before the slots close.
	link *link
	// ready: the child follows and is warm.
	ready bool
	// reclaimed: the operator says that the child's machine is no more.
	reclaimed bool
	report    Report
	done      chan struct{}
}

func (s *split) parentServes() bool { return !s.child && s.parent.Serves() }

// Report is how a split went, as the half that was asked saw it.
type Report struct {
	Split string    `json:"split"`
	Child string    `json:"child"`
	Slots slots.Set `json:"slots"`
	// Done: the slots are the child's. Otherwise Why says why not.
	Done bool   `json:"done"`
	Why  string `json:"why,omitempty"`
	// Closed is how long the moving slots were closed, in microseconds. Of it,
	// Drained went by until every answer was out, and with the child Reached
	// until it had the last write, Promoted until its server took writes of its
	// own, and Written until that was on its disk.
	Closed   int64 `json:"closedMicros"`
	Drained  int64 `json:"drainedMicros"`
	Reached  int64 `json:"reachedMicros"`
	Promoted int64 `json:"promotedMicros"`
	Written  int64 `json:"writtenMicros"`
	Offers   int   `json:"offers"`
}

// Prepare tells the shard what it is about to be captured for.
func (a *Agent) Prepare(p plan) (plan, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.thawedLocked()
	if a.role != OwnerRole {
		return plan{}, fmt.Errorf("the machine is no shard now: it is %s", a.role)
	}
	if a.split != nil {
		return plan{}, errors.New("a split of this shard is under way")
	}
	own := a.record.owned()
	if p.Moving.Empty() {
		p.Moving = slots.Halve(own, func(slot uint16) uint64 { return a.gate.passed[slot].Load() })
	}
	if p.Moving.Minus(own) != (slots.Set{}) {
		return plan{}, errors.New("the shard does not own all of these slots")
	}
	if p.Moving.Empty() || own.Minus(p.Moving).Empty() {
		return plan{}, errors.New("a split has to leave slots on both sides")
	}
	p.Epoch = 0
	for _, claim := range a.record.Owns {
		if !claim.Slots.And(p.Moving).Empty() {
			p.Epoch = max(p.Epoch, claim.Epoch+1)
		}
	}
	a.plan = &p
	a.markLocked("asked to split off " + fmt.Sprint(p.Moving.Len()) + " slots")
	return p, nil
}

// Forget drops a plan that comes to nothing. That it does without an error is
// the proof that the split was not cut and never will be, so that the machine
// made for it, whatever state it is in, owns nothing and can go.
func (a *Agent) Forget(id, machine string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.thawedLocked()
	switch kept := a.record.Split; {
	case a.role != OwnerRole:
		return fmt.Errorf("the machine is no shard now: it is %s", a.role)
	case a.split != nil && a.split.plan.ID == id:
		return errors.New("the split " + id + " is being handed over")
	case kept != nil && kept.ID == id:
		return errors.New("the split " + id + " was handed over")
	case machine != "" && !a.who.Owned(machine).Empty():
		return errors.New("the machine " + machine + " owns slots")
	}
	if a.plan != nil && a.plan.ID == id {
		a.plan = nil
		a.markLocked("forgot " + id)
	}
	a.unlinkLocked(id)
	return nil
}

// unlinkLocked ends the links of whoever follows this shard for a split. One
// that has a use for it no longer comes again and is told no.
func (a *Agent) unlinkLocked(id string) {
	for conn, split := range a.links {
		if split == id {
			_ = conn.Close()
		}
	}
}

// Cut hands the moving slots over to the child, which has to be following by
// now. It answers once it is decided whose they are.
func (a *Agent) Cut(ctx context.Context, id string, child slots.Node) (Report, error) {
	a.mu.Lock()
	a.thawedLocked()
	switch {
	case a.split != nil && a.split.plan.ID == id && !a.split.child:
		// Asked again: the first one goes on, and its outcome is this one's.
	case a.role != OwnerRole:
		defer a.mu.Unlock()
		return Report{}, fmt.Errorf("the machine is no shard now: it is %s", a.role)
	case a.split != nil:
		defer a.mu.Unlock()
		return Report{}, errors.New("another split of this shard is under way")
	case a.plan == nil || a.plan.ID != id:
		defer a.mu.Unlock()
		return Report{}, errors.New("this split was not prepared here")
	default:
		a.split = &split{
			plan: *a.plan, moving: a.plan.Moving, other: child, done: make(chan struct{}),
			report: Report{Split: id, Child: child.Machine, Slots: a.plan.Moving},
		}
		a.plan = nil
		a.who.Know(child)
		go a.runParent(a.split, handover.Cut)
	}
	s := a.split
	a.mu.Unlock()
	select {
	case <-s.done:
		a.mu.Lock()
		defer a.mu.Unlock()
		return s.report, nil
	case <-ctx.Done():
		return Report{}, errors.New("it is not decided yet")
	}
}

// Reclaim ends a split whose child is gone for good: its machine was removed, so
// it never serves again. If it had taken the slots and was written to, those
// writes are lost, which is why only the operator can say this.
func (a *Agent) Reclaim(id string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.split == nil || a.split.child || a.split.plan.ID != id {
		return errors.New("no such split is under way here")
	}
	a.split.reclaimed = true
	return nil
}

// resumeSplitLocked goes on with a split that the agent's end interrupted.
func (a *Agent) resumeSplitLocked() {
	kept := a.record.Split
	if kept == nil || a.role != OwnerRole || (kept.Mark != handover.Given) {
		return
	}
	parent, do := handover.RestartParent(kept.Mark)
	a.split = &split{
		plan:   plan{ID: kept.ID, Moving: kept.Moving, Epoch: kept.Epoch, Shard: kept.Child.Shard},
		moving: kept.Moving, other: kept.Child, parent: parent, offset: kept.Offset, done: make(chan struct{}),
		report: Report{Split: kept.ID, Child: kept.Child.Machine, Slots: kept.Moving},
	}
	a.who.Know(kept.Child)
	a.markLocked("goes on with split " + kept.ID)
	go a.driveParent(a.split, do)
}

func (a *Agent) runParent(s *split, event handover.Event) {
	a.driveParent(s, a.tellParent(s, event))
}

// tellParent gives the rules an event, and puts what changes in force before
// anything else is done.
func (a *Agent) tellParent(s *split, event handover.Event) handover.Do {
	a.mu.Lock()
	defer a.mu.Unlock()
	next, do := s.parent.On(event)
	s.parent = next
	if do == handover.Redirect {
		a.who.Take(slots.Claim{Slots: s.moving, Machine: s.other.Machine, Epoch: s.plan.Epoch})
		a.foreign.Store(true)
	}
	a.rebuildLocked()
	if do == handover.Redirect {
		a.sendListenersLocked(s.moving)
	}
	return do
}

// goesOn waits while the machine is being captured, and then says whether the
// split is still this machine's. In a copy that somebody else made of it in the
// middle of a hand-over, it is not.
func (a *Agent) goesOn(s *split) bool {
	for {
		a.mu.Lock()
		frozen, mine := a.role == Frozen, a.split == s
		a.mu.Unlock()
		if !frozen {
			return mine
		}
		select {
		case <-a.ctx.Done():
			return false
		case <-time.After(100 * time.Microsecond):
		}
	}
}

// driveParent does what the rules say until they say no more.
func (a *Agent) driveParent(s *split, do handover.Do) {
	from := time.Now()
	since := func() int64 { return time.Since(from).Microseconds() }
	for {
		if !a.goesOn(s) {
			return
		}
		var event handover.Event
		written := true
		switch do {
		case handover.WriteGiven:
			if l, err := a.open(s.other); err == nil {
				s.link = l
			}
			a.step("parent marks")
			written = a.mustWrite(s, func(r *record) {
				r.Split = &splitRecord{
					ID: s.plan.ID, Moving: s.moving, Epoch: s.plan.Epoch, Mark: handover.Given, Child: s.other,
				}
			})
			event = handover.Written
		case handover.Drain:
			a.step("parent drains")
			from = time.Now()
			event = handover.NotDrained
			if a.drain(s.moving, time.Second) {
				at, err := a.ctl.Replication()
				if err == nil {
					event, s.offset = handover.Drained, at.Offset
				}
			}
			s.report.Drained = since()
		case handover.Offer:
			a.step("parent offers")
			s.report.Offers++
			answer, err := a.offer(s)
			a.mu.Lock()
			reclaimed := s.reclaimed
			a.mu.Unlock()
			if err != nil && reclaimed {
				answer, err = offerAnswer{Why: "its machine is no more, says the operator"}, nil
			}
			switch {
			case err != nil:
				a.log.Warn("the new half does not answer", "split", s.plan.ID, "error", err)
				event = handover.NoAnswer
				select {
				case <-time.After(min(time.Duration(s.report.Offers)*20*time.Millisecond, 500*time.Millisecond)):
				case <-a.ctx.Done():
					return
				}
			case answer.Taken:
				event = handover.SaidTaken
				s.report.Reached, s.report.Promoted, s.report.Written = answer.Reached, answer.Promoted, answer.Written
			default:
				event = handover.SaidRefused
				s.report.Why = answer.Why
			}
		case handover.Redirect:
			a.step("parent redirects")
			// The gate was opened towards the child as the rules said so.
			s.report.Closed, s.report.Done = since(), true
			event = handover.Released
			a.push()
		case handover.Resume:
			s.report.Closed = since()
			if s.report.Why == "" {
				s.report.Why = "requests for the slots were not all answered in time"
			}
			event = handover.Released
		case handover.WriteGone:
			a.step("parent closes")
			written = a.mustWrite(s, func(r *record) {
				r.Owns = without(r.Owns, s.moving)
				r.Split.Mark = handover.Gone
			})
			event = handover.Written
		case handover.WriteWhole:
			a.step("parent lifts its mark")
			written = a.mustWrite(s, func(r *record) {
				r.Split = nil
				if s.reclaimed {
					// The child may have told others that the slots are its own. A
					// newer claim ends that.
					r.Owns = append(without(r.Owns, s.moving), slots.Claim{Slots: s.moving, Machine: a.self.Machine, Epoch: s.plan.Epoch + 1})
					a.who.Take(r.Owns[len(r.Owns)-1])
				}
			})
			event = handover.Written
		default:
			a.mu.Lock()
			a.split = nil
			if s.link != nil {
				_ = s.link.Close()
			}
			a.unlinkLocked(s.plan.ID)
			a.markLocked(fmt.Sprintf("split %s: done=%v, closed for %d µs", s.plan.ID, s.report.Done, s.report.Closed))
			a.rebuildLocked()
			a.mu.Unlock()
			if s.report.Done {
				go a.purge()
			}
			close(s.done)
			return
		}
		if !written {
			return
		}
		do = a.tellParent(s, event)
	}
}

// mustWrite changes the record on the disk, if the split is still this
// machine's. An agent that cannot know what is on its disk ends: when it starts
// again it reads what is there.
func (a *Agent) mustWrite(s *split, change func(*record)) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.split != s {
		return false
	}
	next := a.record
	next.Owns = append([]slots.Claim(nil), a.record.Owns...)
	if a.record.Split != nil {
		kept := *a.record.Split
		next.Split = &kept
	}
	change(&next)
	next.Map = a.who.Share()
	var err error
	for range 3 {
		if err = a.store.write(next); err == nil {
			a.record = next
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	a.log.Error("the record cannot be written, so the agent ends", "error", err)
	os.Exit(3)
	return false
}

func without(claims []slots.Claim, set slots.Set) (out []slots.Claim) {
	for _, claim := range claims {
		if claim.Slots = claim.Slots.Minus(set); !claim.Slots.Empty() {
			out = append(out, claim)
		}
	}
	return out
}

// drain waits until every request for the slots that was let through has its
// answer. The gate is closed for them already.
func (a *Agent) drain(set slots.Set, limit time.Duration) bool {
	from := time.Now()
	for round := 0; ; round++ {
		if a.gate.openIn(set) == 0 {
			return true
		}
		took := time.Since(from)
		if took > limit {
			return false
		}
		if round%20 == 10 {
			a.mu.Lock()
			var waiting []*session
			for s := range a.sessions {
				if slot := s.blocked.Load() - 2; slot >= 0 && set.Has(uint16(slot)) {
					waiting = append(waiting, s)
				}
			}
			a.mu.Unlock()
			for _, s := range waiting {
				a.unblock(s)
			}
		}
		time.Sleep(50 * time.Microsecond)
	}
}

// joinLocked makes this copy of the parent's machine the parent's follower. It
// has every write up to the capture in its memory; the rest it gets from the
// parent's backlog. That works only while neither has done anything of its own
// since, which is checked in the same step in which the server begins to
// follow.
func (a *Agent) joinLocked(parent slots.Node, f *freeze, p *plan) {
	s := &split{plan: *p, moving: p.Moving, child: true, other: parent, done: make(chan struct{})}
	a.split = s
	a.self.Shard, a.record.Shard = p.Shard, p.Shard
	a.role, a.why = FollowingRole, ""
	a.rebuildLocked()
	go func() {
		if err := a.follow(s, f); err != nil {
			a.giveUp(s, err.Error())
		}
	}()
}

// giveUp is the child's way out of a split that can come to nothing. It never
// takes slots after it, whatever it is offered. One that has taken them already
// keeps them.
func (a *Agent) giveUp(s *split, why string) {
	s.one.Lock()
	defer s.one.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.split != s || s.half.Mark == handover.Taken {
		return
	}
	a.log.Error("the copy does not join", "why", why)
	s.half = handover.Join(false, false)
	a.role, a.why = CopyRole, "it did not join: "+why
	a.markLocked(a.why)
	a.rebuildLocked()
}

func (a *Agent) follow(s *split, f *freeze) error {
	// The parent's clients are in this memory too, some with a command that the
	// server holds back. They go before anything is let loose.
	if _, err := a.ctl.Do("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes"); err != nil {
		return err
	}
	bridge, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	full := make(chan struct{}, 1)
	go a.bridge(bridge, s, full)
	_, port, _ := net.SplitHostPort(bridge.Addr().String())
	values, err := a.ctl.Pipe([][]string{
		{"MULTI"}, {"INFO", "replication"}, {"REPLICAOF", "127.0.0.1", port}, {"EXEC"},
	})
	if err != nil {
		return err
	}
	done := values[3]
	if err := done.Err(); err != nil || len(done.Items) != 2 {
		return fmt.Errorf("the server does not follow: %v", err)
	}
	at, err := valkey.ReadReplication(valkey.ParseInfo(done.Items[0].Text))
	if err != nil {
		return err
	}
	untouched := at.ID == f.id && at.Offset == f.offset
	a.mu.Lock()
	s.half = handover.Join(true, untouched)
	a.mu.Unlock()
	if !untouched {
		return fmt.Errorf("the server went from %d to %d since the capture", f.offset, at.Offset)
	}
	if _, err := a.ctl.Do("CLIENT", "UNPAUSE"); err != nil {
		return err
	}
	for until := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		select {
		case <-full:
			return errors.New("the parent no longer has the writes since the capture")
		default:
		}
		at, err := a.ctl.Replication()
		if err != nil {
			return err
		}
		if at.LinkUp {
			break
		}
		if time.Now().After(until) {
			return errors.New("the parent does not answer")
		}
	}
	aux, err := a.dialServer()
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.aux = aux
	a.markLocked("follows " + s.other.Machine)
	a.mu.Unlock()
	took := a.warmUp(f.sessions, s.moving)
	a.mu.Lock()
	s.ready = true
	a.markLocked("warm after " + took.Round(100*time.Microsecond).String())
	a.mu.Unlock()
	return nil
}

// bridge carries the server's link to its parent over the agents' own, so that
// no server listens on the network.
func (a *Agent) bridge(listener net.Listener, s *split, full chan<- struct{}) {
	context.AfterFunc(a.ctx, func() { _ = listener.Close() })
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		go func() {
			defer conn.Close()
			far, err := a.ask(s.other, peerQuestion{Op: opFollow, Split: s.plan.ID}, &peerAnswer{})
			var said refusal
			if errors.As(err, &said) {
				// The split is over, or the parent's agent has started again and
				// had not written it down yet. It will never offer anything.
				a.giveUp(s, "the parent knows of no such split any more")
				_ = listener.Close()
				return
			}
			if err != nil {
				a.log.Warn("no way to the parent", "error", err)
				time.Sleep(20 * time.Millisecond)
				return
			}
			defer far.Close()
			go func() { _, _ = io.Copy(far, conn); _ = far.Close() }()
			// The parent's server answers in lines until it says how it goes on.
			r := bufio.NewReader(far)
			for {
				line, err := r.ReadString('\n')
				if err != nil {
					return
				}
				if strings.HasPrefix(line, "+FULLRESYNC") {
					select {
					case full <- struct{}{}:
					default:
					}
					return
				}
				if _, err := io.WriteString(conn, line); err != nil {
					return
				}
				if strings.HasPrefix(line, "+CONTINUE") {
					break
				}
			}
			_, _ = io.Copy(conn, r)
		}()
	}
}

// offered is the parent's offer of the slots, on the child's side.
func (a *Agent) offered(q peerQuestion) offerAnswer {
	a.mu.Lock()
	s, born, role := a.split, a.record.Born, a.role
	a.mu.Unlock()
	if s == nil || !s.child || s.plan.ID != q.Split {
		if role != Starting && born == q.Split {
			// It has them, or has given them on since. The parent never got the
			// answer.
			return offerAnswer{Taken: true}
		}
		return offerAnswer{Why: "the machine has no part in this split: it is " + string(role)}
	}
	return a.takeOver(s, q.Offset)
}

// takeOver does what the rules say of an offer, until it is decided.
func (a *Agent) takeOver(s *split, offset int64) offerAnswer {
	s.one.Lock()
	defer s.one.Unlock()
	event, why := handover.Offered, ""
	answer := offerAnswer{Taken: true}
	last := time.Now()
	lap := func() int64 {
		took := time.Since(last)
		last = last.Add(took)
		return took.Microseconds()
	}
	for {
		a.mu.Lock()
		next, do := s.half.On(event)
		s.half = next
		a.mu.Unlock()
		switch do {
		case handover.Reach:
			event = handover.Reached
			for until := time.Now().Add(2 * time.Second); ; time.Sleep(50 * time.Microsecond) {
				at, err := a.ctl.Replication()
				if err == nil && at.Offset >= offset {
					break
				}
				if time.Now().After(until) {
					event, why = handover.NotReached, fmt.Sprintf("it is at %d and not at %d", at.Offset, offset)
					break
				}
			}
			answer.Reached = lap()
		case handover.Promote:
			a.step("child is promoted")
			if _, err := a.ctl.Do("REPLICAOF", "NO", "ONE"); err != nil {
				// Whether the server heard it is not known. An agent that starts
				// again refuses, and the parent goes on with the slots.
				a.log.Error("the server is not promoted, so the agent ends", "error", err)
				os.Exit(3)
			}
			event = handover.Promoted
			answer.Promoted = lap()
		case handover.WriteTaken:
			a.step("child writes taken")
			if !a.mustWrite(s, func(r *record) {
				r.Owns = []slots.Claim{{Slots: s.moving, Machine: a.self.Machine, Epoch: s.plan.Epoch}}
				r.Split = &splitRecord{ID: s.plan.ID, Moving: s.moving, Epoch: s.plan.Epoch, Mark: handover.Taken, Child: a.self}
				r.Born = s.plan.ID
			}) {
				return offerAnswer{Why: "the machine is another one now"}
			}
			event = handover.Written
			answer.Written = lap()
			a.step("child has written taken")
		case handover.Serve:
			a.mu.Lock()
			if a.split == s {
				a.role = OwnerRole
				a.who.Know(a.self)
				a.who.Take(slots.Claim{Slots: s.moving, Machine: a.self.Machine, Epoch: s.plan.Epoch})
				a.foreign.Store(true)
				a.split = nil
				a.markLocked("took over " + fmt.Sprint(s.moving.Len()) + " slots")
				a.rebuildLocked()
				go a.settle()
			}
			a.mu.Unlock()
			return answer
		default:
			a.mu.Lock()
			if a.split == s {
				a.role, a.why = CopyRole, "it refused the slots: "+why
				a.rebuildLocked()
			}
			a.mu.Unlock()
			return offerAnswer{Why: why}
		}
	}
}

// settle is what a new shard does once it serves: it keeps a backlog, so that
// it can be split itself, tells the others, and drops what is not its own.
func (a *Agent) settle() {
	a.push()
	if at, err := a.ctl.Replication(); err == nil && !at.Backlog {
		if err := valkey.Prime(a.server); err != nil {
			a.log.Warn("the server keeps no backlog", "error", err)
		}
	}
	a.purge()
}

// purge deletes the keys of slots that are not this shard's. Nobody can see
// them any more; they only take room. It waits until the split's own stir is
// over. There is one at a time: when slots go meanwhile, or when it finds itself
// in a copy of the machine, it begins again with what is the shard's then.
func (a *Agent) purge() {
	if !a.purging.CompareAndSwap(false, true) {
		return
	}
	for wait := a.purgeAfter; ; wait = 50 * time.Millisecond {
		select {
		case <-time.After(wait):
		case <-a.ctx.Done():
			return
		}
		a.mu.Lock()
		own, role := a.who.Owned(a.self.Machine), a.role
		if role == CopyRole {
			a.purging.Store(false)
		}
		a.mu.Unlock()
		if role == CopyRole {
			return
		}
		if role != OwnerRole || own.Empty() {
			continue
		}
		from := time.Now()
		a.step("a purge begins")
		gone, err := a.sweep(own)
		if err != nil {
			a.log.Warn("the purge begins again", "error", err)
			continue
		}
		a.mu.Lock()
		over := a.role == OwnerRole && a.who.Owned(a.self.Machine) == own
		if over {
			a.foreign.Store(false)
			a.purging.Store(false)
			a.markLocked(fmt.Sprintf("dropped %d keys of other shards in %s", gone, time.Since(from).Round(time.Millisecond)))
		}
		a.mu.Unlock()
		if over {
			return
		}
	}
}

// sweep goes through all keys once and deletes those outside a set of slots. It
// takes a tenth of the server's time.
func (a *Agent) sweep(own slots.Set) (total int64, err error) {
	conn, err := valkey.Dial(a.server, time.Second)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	for cursor := "0"; ; {
		if err := a.ctx.Err(); err != nil {
			return total, err
		}
		began := time.Now()
		value, err := conn.Do("SCAN", cursor, "COUNT", "250")
		if err != nil {
			return total, err
		}
		if len(value.Items) != 2 {
			return total, errors.New("the server's answer to SCAN is none")
		}
		gone := []string{"UNLINK"}
		for _, key := range value.Items[1].Items {
			if !own.Has(slots.Of([]byte(key.Text))) {
				gone = append(gone, key.Text)
			}
		}
		if len(gone) > 1 {
			if _, err := conn.Do(gone...); err != nil {
				return total, err
			}
			total += int64(len(gone) - 1)
			a.purged.Add(int64(len(gone) - 1))
		}
		if cursor = value.Items[0].Text; cursor == "0" {
			return total, nil
		}
		time.Sleep(9 * time.Since(began))
	}
}
