package agent

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"planarian/internal/resp"
	"planarian/internal/slots"
)

// Client libraries send a whole pipeline before they read its first answer. The
// server keeps the answers meanwhile, and so must the agent: if it stopped
// reading, both would wait for ever.
func TestAPipelineMayBeSentWholeBeforeItIsRead(t *testing.T) {
	s := newShard(t, "mch_a", slots.All())
	value := strings.Repeat("v", 8<<10)
	if got := ask(t, s.address(), "SET", "k", value); got != "OK" {
		t.Fatal(got)
	}
	const count = 10_000
	get := resp.Encode(nil, []byte("GET"), []byte("k"))
	conn := dialRaw(t, s.address())
	_ = conn.SetWriteDeadline(time.Now().Add(20 * time.Second))
	if n, err := conn.Write(bytes.Repeat(get, count)); err != nil {
		t.Fatalf("after %d of %d requests: %v", n/len(get), count, err)
	}
	for i := range count {
		if v := conn.next(t); v.Text != value {
			t.Fatalf("answer %d has %d bytes", i, len(v.Text))
		}
	}
	// One that sends no more still gets the rest of its answers.
	last := dialRaw(t, s.address())
	if _, err := last.Write(bytes.Repeat(get, count)); err != nil {
		t.Fatal(err)
	}
	if err := last.Conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	for i := range count {
		if v := last.next(t); v.Text != value {
			t.Fatalf("answer %d has %d bytes", i, len(v.Text))
		}
	}
}

// A client that has stopped reading holds nobody up.
func TestAHandOverDoesNotWaitForASleeper(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	if got := ask(t, parent.address(), "SET", "k", strings.Repeat("v", 64<<10)); got != "OK" {
		t.Fatal(got)
	}
	// Its slot is among those that go.
	if p, err := parent.Prepare(plan{ID: "s1", Shard: "b", Moving: slots.Range(0, 8191)}); err != nil || !p.Moving.Has(slots.Of([]byte("k"))) {
		t.Fatal(p, err)
	}
	sleeper := dialRaw(t, parent.address())
	if _, err := sleeper.Write(bytes.Repeat(resp.Encode(nil, []byte("GET"), []byte("k")), 500)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	child := parent.copyMachine(t, "mch_b")
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	report, err := parent.Cut(t.Context(), "s1", child.self)
	if err != nil || !report.Done {
		t.Fatalf("it waited: %+v, %v", report, err)
	}
	// Each request has one answer: the value, or for those that had not begun
	// when the slots closed, where to ask now.
	for i := range 500 {
		if v := sleeper.next(t); len(v.Text) != 64<<10 && !strings.HasPrefix(v.Text, "MOVED ") {
			t.Fatalf("%d: %.60q", i, v.Text)
		}
	}
	if got := ask(t, parent.address(), "PING"); got != "PONG" {
		t.Fatal(got)
	}
}

func TestARefusalSpoilsATransaction(t *testing.T) {
	s := newShard(t, "mch_a", slots.All())
	conn := dialRaw(t, s.address())
	for _, c := range [][2]string{
		{"MULTI", "OK"}, {"SET k v", "QUEUED"}, {"CLIENT TRACKING on", "ERR"}, {"EXEC", "EXECABORT"}, {"GET k", ""},
		{"MULTI", "OK"}, {"SET k w", "QUEUED"}, {"SET other x", "CROSSSLOT"}, {"EXEC", "EXECABORT"}, {"GET k", ""},
		{"MULTI", "OK"}, {"SET k v", "QUEUED"}, {"EXEC", ""}, {"GET k", "v"},
	} {
		var words [][]byte
		for _, word := range strings.Fields(c[0]) {
			words = append(words, []byte(word))
		}
		if _, err := conn.Write(resp.Encode(nil, words...)); err != nil {
			t.Fatal(err)
		}
		if v := conn.next(t); !strings.HasPrefix(v.Text, c[1]) || c[1] == "" && v.Text != "" {
			t.Fatalf("%s is answered %q", c[0], v.Text)
		}
	}
}

// Messages for a sharded channel go where its slot is. Whoever listened at the
// old place would hear nothing and not know it.
func TestListenersOfAChannelThatWentAreSentAfterIt(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	plan, err := parent.Prepare(plan{ID: "s0", Shard: "b", Moving: slots.Range(8192, 16383)})
	if err != nil {
		t.Fatal(err)
	}
	stays, goes := "", ""
	for i := 0; stays == "" || goes == ""; i++ {
		if name := fmt.Sprint("channel", i); plan.Moving.Has(slots.Of([]byte(name))) {
			goes = name
		} else {
			stays = name
		}
	}
	listen := func(channel string) *raw {
		conn := dialRaw(t, parent.address())
		if _, err := conn.Write(resp.Encode(nil, []byte("SSUBSCRIBE"), []byte(channel))); err != nil {
			t.Fatal(err)
		}
		if v := conn.next(t); len(v.Items) != 3 || v.Items[0].Text != "ssubscribe" {
			t.Fatalf("%+v", v)
		}
		return conn
	}
	kept, sent := listen(stays), listen(goes)
	child := parent.copyMachine(t, "mch_b")
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	if report, err := parent.Cut(t.Context(), "s0", child.self); err != nil || !report.Done {
		t.Fatal(report, err)
	}
	_ = sent.SetReadDeadline(time.Now().Add(2 * time.Second))
	if b, err := sent.r.ReadByte(); err == nil || strings.Contains(err.Error(), "timeout") {
		t.Fatalf("a listener of a slot that went still waits here: %q, %v", b, err)
	}
	if got := ask(t, parent.address(), "SSUBSCRIBE", goes); !strings.HasPrefix(got, "-MOVED ") {
		t.Fatalf("it is not sent on: %q", got)
	}
	if got := ask(t, parent.address(), "SPUBLISH", stays, "hello"); got != "1" {
		t.Fatalf("%s listeners", got)
	}
	if v := kept.next(t); len(v.Items) != 3 || v.Items[2].Text != "hello" {
		t.Fatalf("%+v", v)
	}
}
