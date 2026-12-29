package judge

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"

	"planarian/internal/resp"
)

// node is a server that answers as it is told, and remembers what it was asked.
// Where it is told nothing, it ends the connection without an answer.
type node struct {
	at    string
	mu    sync.Mutex
	asked []string
}

func newNode(t *testing.T, answer func(line string) string) *node {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	n := &node{at: listener.Addr().String()}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				var c resp.Command
				for r := bufio.NewReader(conn); resp.ReadCommand(r, &c) == nil; {
					var words []string
					for _, arg := range c.Args {
						words = append(words, string(arg))
					}
					line := strings.Join(words, " ")
					n.mu.Lock()
					n.asked = append(n.asked, line)
					n.mu.Unlock()
					said := answer(line)
					if said == "" {
						return
					}
					if _, err := conn.Write([]byte(said + "\r\n")); err != nil {
						return
					}
				}
			}()
		}
	}()
	return n
}

func (n *node) heard() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return strings.Join(n.asked, ", ")
}

// The two ways of being sent on are not the same. After MOVED a client asks at the
// new place from then on. After ASK it asks there once, and says ASKING first.
func TestAClientGoesWhereItIsSent(t *testing.T) {
	asking := false
	to := newNode(t, func(line string) string {
		if line == "ASKING" {
			asking = true
			return "+OK"
		}
		if was := asking; was {
			asking = false
			return "+there"
		}
		return "-MOVED 0 127.0.0.1:1"
	})
	from := newNode(t, func(line string) string {
		if line == "GET gone" {
			return "-ASK 6166 " + to.at
		}
		return "+here"
	})
	client := Dial(1, from.at)[0]
	defer client.Close()
	for range 2 {
		value, err := client.Do("gone", "GET", "gone")
		if err != nil || value.Text != "there" {
			t.Fatalf("%q, %v", value.Text, err)
		}
	}
	if got, want := from.heard(), "GET gone, GET gone"; got != want {
		t.Errorf("the slot's owner was asked %q, want %q", got, want)
	}
	if got, want := to.heard(), "ASKING, GET gone, ASKING, GET gone"; got != want {
		t.Errorf("the other was asked %q, want %q", got, want)
	}

	new := newNode(t, func(string) string { return "+new" })
	old := newNode(t, func(string) string { return "-MOVED 6166 " + new.at })
	client = Dial(1, old.at)[0]
	defer client.Close()
	for range 3 {
		if value, err := client.Do("gone", "GET", "gone"); err != nil || value.Text != "new" {
			t.Fatalf("%q, %v", value.Text, err)
		}
	}
	if old.heard() != "GET gone" || client.Moved != 1 {
		t.Errorf("the old place was asked %q", old.heard())
	}
}

// An agent can end while the judge looks at every key for the last time. That
// cuts the open connection, and the next one too if it came before the kernel
// had closed the dying agent's listener. Neither is an error of a request, and
// the rest is still to be looked at.
func TestTheLastLookGoesOnWhenAnAgentEnds(t *testing.T) {
	const keys = 5
	cut := map[string]bool{"GET end:r:3": true, "INCR end:n:0": true}
	sums := map[string]int{}
	var mu sync.Mutex
	shard := newNode(t, func(line string) string {
		mu.Lock()
		defer mu.Unlock()
		word, key, _ := strings.Cut(line, " ")
		if word == "INCR" {
			// It is done, though its answer may be lost.
			sums[key]++
		}
		switch {
		case cut[line]:
			delete(cut, line)
			return ""
		case word == "INCR":
			return fmt.Sprintf(":%d", sums[key])
		}
		return "$-1"
	})
	// With no time for a load, the last look is all there is.
	v := Run(context.Background(), Dial(1, shard.at), Work{Keys: keys, Name: "end"})
	if !v.OK() || v.Unknown != 1 || v.Reads != keys || v.Adds != keys+1 {
		t.Fatalf("%d errors (%s), %d faults, %d unknown; %d reads and %d additions of %d keys",
			v.Errors, v.Error, len(v.Faults), v.Unknown, v.Reads, v.Adds, keys)
	}
}
