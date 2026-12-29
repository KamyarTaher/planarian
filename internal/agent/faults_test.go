package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"planarian/internal/judge"
	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// restart is what init does when the agent has ended: it starts another one in
// the same machine, beside the same server. The new one knows what the old one
// had written down, and nothing else.
func (s *shard) restart(t testing.TB) {
	t.Helper()
	config, machine := s.config, s.self.Machine
	s.Close()
	s.hand = newByHand()
	s.Agent = New(logger(t), s.hand)
	text, _ := json.Marshal(config)
	for until := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		err := s.Configure(text, machine)
		if err == nil {
			break
		}
		if time.Now().After(until) {
			t.Fatal(err)
		}
	}
	t.Cleanup(s.Close)
}

// endAt ends the agent, as a kill would, when it comes to a step, and tells
// that it has.
func (s *shard) endAt(step string) <-chan struct{} {
	ended := make(chan struct{})
	var once sync.Once
	agent := s.Agent
	agent.at = func(at string) {
		if at != step {
			return
		}
		once.Do(func() { close(ended) })
		agent.Close()
		runtime.Goexit()
	}
	return ended
}

// Whichever agent ends, at whichever step, one half has the slots afterwards,
// the clients find it, and no answer turns out to have been wrong.
func TestAnAgentMayEndAtAnyStep(t *testing.T) {
	for _, c := range []struct {
		step  string
		child bool
	}{
		{"parent marks", false}, {"parent drains", false}, {"parent offers", false}, {"parent redirects", false},
		{"parent closes", false}, {"child is promoted", true}, {"child writes taken", true}, {"child has written taken", true},
	} {
		t.Run(strings.ReplaceAll(c.step, " ", "-"), func(t *testing.T) {
			t.Parallel()
			parent := newShard(t, "mch_a", slots.All())
			clients := judge.Dial(8, parent.address())
			verdict := make(chan judge.Verdict, 1)
			ctx, stop := context.WithCancel(context.Background())
			go func() {
				verdict <- judge.Run(ctx, clients, judge.Work{Keys: 60, Time: 60 * time.Second, Value: 40, Rate: 300, Name: "j"})
			}()
			time.Sleep(200 * time.Millisecond)
			if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
				t.Fatal(err)
			}
			child := parent.copyMachine(t, "mch_b")
			child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
			ends := parent
			if c.child {
				ends = child
			}
			ended := ends.endAt(c.step)
			go func() { _, _ = parent.Cut(context.Background(), "s1", child.self) }()
			select {
			case <-ended:
			case <-time.After(10 * time.Second):
				t.Fatal("it never came to this step")
			}
			time.Sleep(50 * time.Millisecond)
			ends.restart(t)
			// It comes to rest: the split is over or taken back.
			parent.waitFor(t, "the split is decided", func(status Status) bool { return status.Role == OwnerRole && status.Handing == "" })
			time.Sleep(200 * time.Millisecond)
			stop()
			v := <-verdict
			left, right := parent.record.owned(), child.record.owned()
			if child.role != OwnerRole {
				right = slots.Set{}
			}
			t.Logf("%d and %d slots; %s", left.Len(), right.Len(), v)
			if left.Or(right) != slots.All() || !left.And(right).Empty() {
				t.Fatalf("the parent has %q, the child %q", left, right)
			}
			if !v.OK() {
				t.Fatalf("%+v", v)
			}
		})
	}
}

// The parent's agent ends while its copy already follows, but before the parent
// has written anything down. The parent goes on whole, and the copy finds that
// it is good for nothing, so that it can be cleared away.
func TestACopyWhoseParentForgotItGivesUp(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	child := parent.copyMachine(t, "mch_b")
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	parent.restart(t)
	status := child.waitFor(t, "the copy gives up", func(status Status) bool { return status.Role == CopyRole })
	if !strings.Contains(status.Why, "knows of no such split") {
		t.Errorf("it gave up because %q", status.Why)
	}
	if answer := child.offered(peerQuestion{Op: opOffer, Split: "s1"}); answer.Taken {
		t.Error("it took slots after it had given up")
	}
	if got := ask(t, parent.address(), "SET", "k", "v"); got != "OK" {
		t.Errorf("the parent answers %q", got)
	}
}

// The operator's program ends between the copy and the cut. Whoever tidies up has
// the parent forget the split first. After that nothing can cut it any more,
// which is what makes it safe to remove the copy.
func TestAForgottenSplitCannotBeCut(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	child := parent.copyMachine(t, "mch_b")
	status := child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	if status.Joining != "s1" || status.Parent != "mch_a" {
		t.Fatalf("it joins %q of %q", status.Joining, status.Parent)
	}
	if err := parent.Forget("s1", ""); err != nil {
		t.Fatal(err)
	}
	if report, err := parent.Cut(context.Background(), "s1", child.self); err == nil {
		t.Fatalf("a forgotten split was cut: %+v", report)
	}
	if parent.record.owned() != slots.All() {
		t.Fatal("the parent gave slots away")
	}
	// The next one goes as if nothing had been.
	if _, report := parent.splitOff(t, "s2"); !report.Done {
		t.Fatalf("%+v", report)
	}
}

// Forgetting is the proof on which a machine is removed, so it must not be had
// for a split that was cut, however long ago: the machine holds half the data.
func TestASplitThatWasCutIsNotForgotten(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	refused := func(when, id, machine string) {
		t.Helper()
		if err := parent.Forget(id, machine); err == nil {
			t.Fatalf("%s: it forgot %s of %q", when, id, machine)
		}
	}
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	child := parent.copyMachine(t, "mch_s1")
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	marked, on := make(chan struct{}), make(chan struct{})
	var once sync.Once
	parent.at = func(at string) {
		if at == "parent drains" {
			once.Do(func() { close(marked) })
			<-on
		}
	}
	done := make(chan Report, 1)
	go func() {
		report, _ := parent.Cut(context.Background(), "s1", child.self)
		done <- report
	}()
	<-marked
	refused("while it is handed over", "s1", "mch_s1")
	close(on)
	if report := <-done; !report.Done {
		t.Fatalf("%+v", report)
	}
	refused("once it is over", "s1", "")
	if _, report := parent.splitOff(t, "s2"); !report.Done {
		t.Fatalf("%+v", report)
	}
	refused("after another one", "s1", "mch_s1")
	parent.restart(t)
	refused("after the agent has started again", "s1", "mch_s1")
	refused("after the agent has started again", "s2", "")
	// One that never was is no matter.
	if err := parent.Forget("s3", "mch_s3"); err != nil {
		t.Error(err)
	}
}

// A copy of a shard that nobody asked for (a backup, a clone for tests) holds
// the same memory, the same file and the same name in it. It must not answer.
func TestACopyThatNobodyAskedForServesNothing(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if got := ask(t, parent.address(), "SET", "k", "v"); got != "OK" {
		t.Fatal(got)
	}
	stray := parent.copyMachine(t, "mch_c")
	if status := stray.Status(false); status.Role != CopyRole || !status.Owns.Empty() {
		t.Fatalf("%+v", status)
	}
	if conn, err := valkey.Dial(stray.address(), time.Second); err == nil {
		if value, err := conn.Do("GET", "k"); err == nil {
			t.Fatalf("a stray copy answered %q", value.Text)
		}
	}
	// Nor after its agent has ended and read the parent's record on its disk.
	stray.restart(t)
	if status := stray.Status(false); status.Role != CopyRole || !strings.Contains(status.Why, "mch_a") {
		t.Fatalf("%+v", status)
	}
	if got := ask(t, parent.address(), "GET", "k"); got != "v" {
		t.Fatalf("the original answers %q", got)
	}
}

func mkdir(t testing.TB, dir string) string {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// A machine captured without the hook, or one whose server went on by itself
// after it, does not have the parent's history. It is not let in.
func TestACopyThatWentOnByItselfDoesNotJoin(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	f := func(change func(*Agent)) *shard {
		child := parent.copyMachineWith(t, "mch_"+fmt.Sprint(time.Now().UnixNano()), change)
		child.waitFor(t, "it is turned away", func(status Status) bool { return status.Role == CopyRole })
		return child
	}
	unfrozen := f(func(a *Agent) { a.role, a.freeze = OwnerRole, nil })
	if why := unfrozen.Status(false).Why; !strings.Contains(why, "not standing still") {
		t.Errorf("turned away because %q", why)
	}
	ahead := f(func(a *Agent) { a.freeze.offset -= 14 })
	if why := ahead.Status(false).Why; !strings.Contains(why, "since the capture") {
		t.Errorf("turned away because %q", why)
	}
	late := f(func(a *Agent) { a.freeze.at = time.Now().Add(-pauseHolds - time.Minute) })
	if why := late.Status(false).Why; !strings.Contains(why, "too long after") {
		t.Errorf("turned away because %q", why)
	}
	// The parent, told to cut all the same, keeps its slots.
	report, err := parent.Cut(context.Background(), "s1", ahead.self)
	if err != nil || report.Done {
		t.Fatalf("%+v, %v", report, err)
	}
	if got := ask(t, parent.address(), "SET", "k", "v"); got != "OK" || parent.record.owned() != slots.All() {
		t.Fatalf("the parent answers %q and owns %s", got, parent.record.owned())
	}
}

// A server that no longer has the writes since the capture would send all it
// holds. That is not what a split is for, and it is refused.
func TestAFullCopyIsRefused(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if err := judge.Fill(context.Background(), parent.address(), "k", 200, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.Prepare(plan{ID: "s1", Shard: "b"}); err != nil {
		t.Fatal(err)
	}
	server, err := valkey.Dial(parent.socket, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	before := parent.Status(false).Full
	child := parent.copyMachineWith(t, "mch_b", func(*Agent) {
		// While the copy sleeps, the parent goes on and forgets its history.
		if _, err := server.Do("CONFIG", "SET", "repl-backlog-size", "16384"); err != nil {
			t.Fatal(err)
		}
		if err := judge.Fill(context.Background(), parent.address(), "more", 2000, 200); err != nil {
			t.Fatal(err)
		}
	})
	status := child.waitFor(t, "the copy gives up", func(status Status) bool { return status.Role == CopyRole })
	if !strings.Contains(status.Why, "no longer has the writes") {
		t.Errorf("it gave up because %q", status.Why)
	}
	if status.Keys > 200 {
		t.Errorf("the copy got %d keys", status.Keys)
	}
	if after := parent.Status(false).Full; after > before+1 {
		t.Errorf("the parent began %d full copies", after-before)
	}
}

// Until the other half's keys are deleted, nobody sees that they are there.
func TestKeysOfTheOtherHalfAreNotSeen(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	parent.purgeAfter = time.Hour
	const keys = 300
	if err := judge.Fill(context.Background(), parent.address(), "k", keys, 10); err != nil {
		t.Fatal(err)
	}
	child, _ := parent.splitOff(t, "s1")
	seen := map[string]int{}
	for _, half := range []*shard{parent, child} {
		conn, err := valkey.Dial(half.address(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		half.waitFor(t, "the purge waits", func(s Status) bool { return s.Purging })
		value, err := conn.Do("KEYS", "k:*")
		if err != nil {
			t.Fatal(err)
		}
		listed := len(value.Items)
		for _, item := range value.Items {
			seen[item.Text]++
		}
		scanned := 0
		for cursor := "0"; ; {
			value, err := conn.Do("SCAN", cursor, "COUNT", "50")
			if err != nil {
				t.Fatal(err)
			}
			scanned += len(value.Items[1].Items)
			if cursor = value.Items[0].Text; cursor == "0" {
				break
			}
		}
		if scanned != listed || listed == keys {
			t.Errorf("KEYS lists %d keys and SCAN %d", listed, scanned)
		}
	}
	if len(seen) != keys {
		t.Errorf("%d keys are seen of %d", len(seen), keys)
	}
	for key, times := range seen {
		if times != 1 {
			t.Errorf("%s is seen %d times", key, times)
		}
	}
}

// What a client has open when the slots go: a command that waits for a key, and
// a transaction.
func TestOpenCommandsFindTheirWay(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	const key = "queue" // slot 14586, in the upper half
	waiting := make(chan string, 1)
	go func() {
		client := judge.Dial(1, parent.address())[0]
		defer client.Close()
		value, err := client.Do(key, "BLPOP", key, "0")
		if err != nil || len(value.Items) != 2 {
			waiting <- fmt.Sprint(err, value)
			return
		}
		waiting <- value.Items[1].Text
	}()
	inside, err := valkey.Dial(parent.address(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, words := range [][]string{{"MULTI"}, {"SET", "{" + key + "}2", "never"}} {
		if _, err := inside.Do(words...); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	child, report := parent.splitOff(t, "s1")
	if !report.Done || !child.record.owned().Has(slots.Of([]byte(key))) {
		t.Fatalf("%+v", report)
	}
	if value, err := inside.Do("EXEC"); err == nil || !strings.HasPrefix(err.Error(), "MOVED ") {
		t.Errorf("EXEC of slots that went is answered %+v, %v", value, err)
	}
	if got := ask(t, child.address(), "EXISTS", "{"+key+"}2"); got != "0" {
		t.Errorf("the transaction was done all the same: %q", got)
	}
	if got := ask(t, child.address(), "RPUSH", key, "here"); got != "1" {
		t.Fatal(got)
	}
	select {
	case got := <-waiting:
		if got != "here" {
			t.Errorf("who waited got %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Error("who waited for the key still does")
	}
}

// Keys that expire while a split goes on do so once, at the same place in the
// history of both halves.
func TestKeysThatExpireMeanwhile(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	stop := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(1)
	go func() {
		defer wait.Done()
		client := judge.Dial(1, parent.address())[0]
		defer client.Close()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				key := fmt.Sprint("e:", i)
				_, _ = client.Do(key, "SET", key, "x", "PX", fmt.Sprint(20+i%200))
			}
		}
	}()
	time.Sleep(200 * time.Millisecond)
	child, report := parent.splitOff(t, "s1")
	close(stop)
	wait.Wait()
	if !report.Done {
		t.Fatalf("%+v", report)
	}
	for _, half := range []*shard{parent, child} {
		half.waitFor(t, "everything has expired", func(s Status) bool { return s.Keys == 0 && !s.Purging })
	}
	if status := parent.Status(false); status.Partial != 1 || status.Full != 1 {
		// The one full copy is the empty one that began the backlog.
		t.Errorf("%d partial and %d full copies", status.Partial, status.Full)
	}
}
