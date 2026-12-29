package agent

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"planarian/internal/handover"
	"planarian/internal/judge"
	"planarian/internal/resp"
	"planarian/internal/slots"
)

// The parent's agent ends before it has written down that its offer was taken,
// and before it asks again the new shard is split itself. It must still be told:
// if it took the slots back, two shards would have them.
func TestAShardRemembersHowItWasBorn(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	child := parent.copyMachine(t, "mch_b")
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	ended := parent.endAt("parent redirects")
	go func() { _, _ = parent.Cut(context.Background(), "s1", child.self) }()
	child.waitFor(t, "the new shard serves", func(status Status) bool { return status.Role == OwnerRole })
	<-ended
	third, report := child.splitOff(t, "s2")
	if !report.Done {
		t.Fatalf("%+v", report)
	}
	parent.restart(t)
	parent.waitFor(t, "the split is decided", func(status Status) bool { return status.Handing == "" })
	seen := slots.Set{}
	for _, s := range []*shard{parent, child, third} {
		owned := s.Status(false).Owns
		if !seen.And(owned).Empty() {
			t.Fatalf("%s has slots of another shard: %s", s.self.Machine, owned)
		}
		seen = seen.Or(owned)
	}
	if seen != slots.All() {
		t.Fatalf("only %s are left", seen)
	}
}

// Somebody captures the machine, for a backup perhaps, just as it hands slots
// over. Virtax cannot be refused that, so the capture is put off until the slots
// are offered or the split is over.
func TestACaptureWaitsForAHandOver(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	child := parent.copyMachine(t, "mch_b")
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	asked, hooked := make(chan struct{}), make(chan handover.ParentStep, 1)
	parent.at = func(step string) {
		if step != "parent drains" {
			return
		}
		go func() {
			close(asked)
			if err := parent.BeforeCapture(); err != nil {
				t.Error(err)
			}
			parent.mu.Lock()
			at := handover.Over
			if parent.split != nil {
				at = parent.split.parent.Step
			}
			parent.mu.Unlock()
			hooked <- at
			parent.hand.next <- Resumed
		}()
		<-asked
		time.Sleep(30 * time.Millisecond)
	}
	report, err := parent.Cut(context.Background(), "s1", child.self)
	if err != nil || !report.Done {
		t.Fatal(report, err)
	}
	if at := <-hooked; at != handover.Offering && at != handover.Over {
		t.Fatalf("it was captured in step %d", at)
	}
	parent.waitFor(t, "it goes on", func(status Status) bool { return status.Role == OwnerRole })
	if got := ask(t, parent.address(), "PING"); got != "PONG" {
		t.Fatal(got)
	}
}

// What was under way in a machine is under way in its copy too. Neither side of
// a hand-over may be carried on there.
func TestNoHandOverGoesOnInACopy(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	child := parent.copyMachine(t, "mch_b")
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	half := child.split

	stray := child.copyMachine(t, "mch_c")
	if answer := stray.takeOver(&split{plan: half.plan, moving: half.moving, child: true, other: half.other, half: half.half}, 0); answer.Taken {
		t.Errorf("a copy of the new half took the slots")
	}
	if status := stray.Status(false); status.Role != CopyRole || !status.Owns.Empty() {
		t.Errorf("it is %s and has %s", status.Role, status.Owns)
	}

	report, err := parent.Cut(context.Background(), "s1", child.self)
	if err != nil || !report.Done {
		t.Fatal(report, err)
	}
	again := &split{plan: half.plan, moving: half.moving, other: child.self, done: make(chan struct{}),
		parent: handover.Parent{Step: handover.Marking}}
	other := parent.copyMachine(t, "mch_d")
	other.driveParent(again, handover.WriteGiven)
	if status := other.Status(false); status.Role != CopyRole || other.record.Split != nil || again.report.Offers > 0 {
		t.Errorf("a copy of the parent went on: %+v", again.report)
	}
}

// Two machines may have been started from the one capture. The slots go to the
// one that the operator names, and the other gives up.
func TestTheOtherCopyGivesUp(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	one, two := parent.copyMachine(t, "mch_b"), parent.copyMachine(t, "mch_c")
	for _, copied := range []*shard{one, two} {
		copied.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	}
	if report, err := parent.Cut(context.Background(), "s1", two.self); err != nil || !report.Done {
		t.Fatal(report, err)
	}
	one.waitFor(t, "the other gives up", func(status Status) bool { return status.Role == CopyRole })
	if one.Status(false).Owns != (slots.Set{}) || two.Status(false).Owns.Empty() {
		t.Fatal("the wrong one has the slots")
	}
}

// A shard is split again while it still deletes the keys of the last split, and
// the copy finds the same purge running in its own memory. In the end each has
// its own keys and no others.
func TestASplitDuringAPurge(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	const keys = 3000
	if err := judge.Fill(context.Background(), parent.address(), "k", keys, 20); err != nil {
		t.Fatal(err)
	}
	begun, on := make(chan struct{}), make(chan struct{})
	var once sync.Once
	parent.at = func(step string) {
		if step == "a purge begins" {
			once.Do(func() { close(begun); <-on })
		}
	}
	first, report := parent.splitOff(t, "s1")
	if !report.Done {
		t.Fatalf("%+v", report)
	}
	<-begun
	second, report := parent.splitOff(t, "s2")
	close(on)
	if !report.Done {
		t.Fatalf("%+v", report)
	}
	total := int64(0)
	for _, s := range []*shard{parent, first, second} {
		status := s.waitFor(t, "the purge is over", func(status Status) bool { return !status.Purging && status.Purged > 0 })
		own := int64(0)
		for i := range keys {
			if status.Owns.Has(slots.Of(fmt.Appendf(nil, "k:%d", i))) {
				own++
			}
		}
		if status.Keys != own {
			t.Errorf("%s has %d keys, and %d are its own", s.self.Machine, status.Keys, own)
		}
		total += status.Keys
	}
	if total != keys {
		t.Errorf("%d keys of %d", total, keys)
	}
}

// Init starts a server that has ended again, but it is another one: it knows
// nothing of what the agent had set in the first.
func TestTheAgentSeesThatItsServerEnded(t *testing.T) {
	s := newShard(t, "mch_a", slots.All())
	ended := make(chan error, 1)
	go func() { ended <- s.ServerEnded() }()
	select {
	case err := <-ended:
		t.Fatalf("it is still there: %v", err)
	case <-time.After(1200 * time.Millisecond):
	}
	_ = s.server.Process.Kill()
	select {
	case <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("the agent did not notice")
	}
}

// One copy plays the shard and another its clients, with the requests that they
// find in their memory. The shard is none the wiser.
func TestCopiesToTryThingsOn(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	conn := dialRaw(t, parent.address())
	send := func(words ...string) resp.Value {
		args := make([][]byte, len(words))
		for i, word := range words {
			args[i] = []byte(word)
		}
		if _, err := conn.Write(resp.Encode(nil, args...)); err != nil {
			t.Fatal(err)
		}
		return conn.next(t)
	}
	send("RPUSH", "list", "3", "1", "2")
	send("XADD", "stream", "1-1", "f", "v")
	for i := range 200 {
		send("SET", fmt.Sprint("k", i), "v")
		send("GET", fmt.Sprint("k", i))
		// The server alone knows which words of these are keys.
		if v := send("SORT", "list"); len(v.Items) != 3 {
			t.Fatalf("%+v", v)
		}
		if v := send("XREAD", "COUNT", "1", "STREAMS", "stream", "0"); v.Kind == '-' {
			t.Fatalf("%+v", v)
		}
	}
	if _, err := parent.Prepare(plan{ID: "t1", Shard: "trial", Rehearsal: true}); err != nil {
		t.Fatal(err)
	}
	plays, clients := parent.copyMachine(t, "mch_b"), parent.copyMachine(t, "mch_c")
	// Only here does a copy's server begin as a replica: see copyMachineWith.
	if got := ask(t, plays.socket, "REPLICAOF", "NO", "ONE"); got != "OK" {
		t.Fatal(got)
	}
	if err := plays.Perform(); err != nil {
		t.Fatal(err)
	}
	out, err := clients.Rehearse(Trial{At: plays.address(), Millis: 200, Pace: 2})
	if err != nil {
		t.Fatal(err)
	}
	if out.Errors > 0 || out.Most <= 0 || out.Recorded < 800 || out.Paced.Count == 0 {
		t.Fatalf("%+v", out)
	}
	if status := parent.Status(false); status.Role != OwnerRole || status.Owns != slots.All() {
		t.Fatalf("the shard is %s", status.Role)
	}
	if status := plays.Status(false); status.Role != CopyRole || !strings.Contains(status.Why, "to try things on") {
		t.Fatalf("the copy is %s: %s", status.Role, status.Why)
	}
}
