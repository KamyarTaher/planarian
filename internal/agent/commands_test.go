package agent

import (
	"fmt"
	"strings"
	"testing"

	"planarian/internal/resp"
	"planarian/internal/slots"
)

// The agent has to know every key of a request, or a request could pass for a
// slot that is closed. The server knows them best, so it is asked about one
// request of every kind, and the two must agree.
func TestTheAgentSeesTheKeysTheServerSees(t *testing.T) {
	s := newShard(t, "mch_a", slots.All())
	table := *s.commands.Load()
	asked := 0
	ask := func(c *resp.Command) ([][]byte, error) { asked++; return s.askKeys(c) }
	for _, line := range strings.Split(strings.TrimSpace(`
get k|set k v|getset k v|mget {a}1 {a}2|mset {a}1 v {a}2 v|msetnx {a}1 v {a}2 v|del {a}1 {a}2|unlink {a}1|exists {a}1 {a}2|touch {a}1
incr k|append k v|setrange k 1 v|expire k 10|pexpireat k 99999999999999|persist k|rename {a}1 {a}2|copy {a}1 {a}2|type k|dump k|restore k 0 x
object encoding k|object freq k|memory usage k|debug object k
lpush k a b|lpop k|lrange k 0 1|linsert k before a b|lmove {a}1 {a}2 left right|rpoplpush {a}1 {a}2|blpop {a}1 {a}2 1|brpop k 1|blmove {a}1 {a}2 left right 1|lmpop 2 {a}1 {a}2 left|blmpop 1 2 {a}1 {a}2 left
sadd k a b|smove {a}1 {a}2 m|sinter {a}1 {a}2|sinterstore {a}0 {a}1 {a}2|sintercard 2 {a}1 {a}2 limit 1|sunionstore {a}0 {a}1|sort k store {k}2|sort k by w_* get d_*
hset k f v|hmget k f g|hexpire k 10 fields 1 f|hscan k 0
zadd k 1 a|zrangestore {a}1 {a}2 0 1|zunion 2 {a}1 {a}2|zunionstore {a}0 2 {a}1 {a}2 weights 1 2|zdiff 2 {a}1 {a}2|zintercard 2 {a}1 {a}2|bzpopmin {a}1 {a}2 1|zmpop 1 k min|bzmpop 1 1 k min
bitop and {a}0 {a}1 {a}2|bitcount k|bitfield k get u8 0|pfcount {a}1 {a}2|pfmerge {a}0 {a}1
geoadd k 1 1 m|geosearchstore {a}1 {a}2 frommember m byradius 1 km|georadius k 1 1 1 km store {k}2
xadd k * f v|xread count 1 streams {a}1 {a}2 0 0|xreadgroup group g c streams k >|xgroup create k g 0|xinfo stream k|xack k g 1-1
eval return 2 {a}1 {a}2 x|evalsha abc 1 k x|eval_ro return 1 k|fcall f 1 k x
`), "\n") {
		for _, one := range strings.Split(line, "|") {
			words := strings.Fields(one)
			args := make([][]byte, len(words))
			for i, word := range words {
				args[i] = []byte(word)
			}
			if words[0] == "debug" {
				continue
			}
			c := &resp.Command{Raw: resp.Encode(nil, args...), Args: args}
			known := table[words[0]]
			if known == nil {
				t.Errorf("%s: not in the server's list", one)
				continue
			}
			got, err := slotOf([]byte(words[0]), known, c, ask)
			if err != nil {
				t.Errorf("%s: %v", one, err)
				continue
			}
			value, err := s.ctl.Do(append([]string{"COMMAND", "GETKEYS"}, words...)...)
			if err != nil {
				t.Errorf("%s: the server says %v", one, err)
				continue
			}
			want := -1
			for _, item := range value.Items {
				want = int(slots.Of([]byte(item.Text)))
			}
			if got != want {
				t.Errorf("%s: slot %d, and by the server's keys %d", one, got, want)
			}
		}
	}
	t.Logf("%d of them needed the server", asked)
	// Keys of two slots are turned away, whatever the kind of request.
	for _, one := range []string{"mget a b", "eval x 2 a b", "xread streams a b 0 0", "bitop and x y z", "object encoding"} {
		words := strings.Fields(one)
		args := make([][]byte, len(words))
		for i, word := range words {
			args[i] = []byte(word)
		}
		slot, err := slotOf([]byte(words[0]), table[words[0]], &resp.Command{Args: args}, ask)
		if words[0] == "object" {
			if err != nil || slot != -1 {
				t.Errorf("%s: %d, %v", one, slot, err)
			}
			continue
		}
		if err == nil || !strings.HasPrefix(err.Error(), "CROSSSLOT") {
			t.Errorf("%s: slot %d, %v", one, slot, err)
		}
	}
}

// Requests that would pull the ground from under the agent are not passed on.
func TestWhatIsNotForClients(t *testing.T) {
	s := newShard(t, "mch_a", slots.All())
	for _, line := range []string{
		"REPLICAOF NO ONE", "CLIENT UNPAUSE", "CLIENT PAUSE 1000", "CLIENT KILL TYPE normal", "CONFIG SET appendonly no",
		"SHUTDOWN NOSAVE", "PSYNC ? -1", "DEBUG SLEEP 0", "FAILOVER", "MODULE LIST", "MIGRATE 127.0.0.1 1 k 0 1", "MONITOR",
		"CLIENT TRACKING on", "ACL SETUSER default on >secret", "CONFIG RESETSTAT", "client no\r\n+such",
	} {
		if got := ask(t, s.address(), strings.Fields(line)...); !strings.HasPrefix(got, "-ERR") {
			t.Errorf("%s is answered %q", line, got)
		}
	}
	for _, c := range [][2]string{
		{"PING", "PONG"}, {"SET k v", "OK"}, {"GET k", "v"}, {"SELECT 0", "OK"}, {"CLIENT SETNAME me", "OK"}, {"NOSUCH x", "-ERR"},
		{"CLUSTER KEYSLOT foo", "12182"}, {"READONLY", "OK"}, {"SELECT 1", "-ERR"},
	} {
		if got := ask(t, s.address(), strings.Fields(c[0])...); !strings.HasPrefix(got, c[1]) {
			t.Errorf("%s is answered %q, want %q", c[0], got, c[1])
		}
	}
	if got := ask(t, s.address(), "CLUSTER", "SLOTS"); got != "" {
		t.Errorf("%q", got)
	}
	if got := ask(t, s.address(), "CLUSTER", "NODES"); !strings.Contains(got, "myself,master - 0 0 1 connected 0-16383") {
		t.Errorf("CLUSTER NODES: %q", got)
	}
	if got := ask(t, s.address(), "CLUSTER", "INFO"); !strings.Contains(got, "cluster_state:ok") {
		t.Errorf("CLUSTER INFO: %q", got)
	}
}

// A long pipeline, answers larger than any buffer, and a client that sends half
// of a request and waits.
func TestPipelinesKeepTheirOrder(t *testing.T) {
	s := newShard(t, "mch_a", slots.All())
	conn := dialRaw(t, s.address())
	big := strings.Repeat("x", 300_000)
	var wire []byte
	const count = 1000
	for i := range count {
		wire = resp.Encode(wire, []byte("SET"), fmt.Appendf(nil, "k%d", i), fmt.Appendf(nil, "%d", i))
		wire = resp.Encode(wire, []byte("GET"), fmt.Appendf(nil, "k%d", i))
		if i%200 == 0 {
			wire = resp.Encode(wire, []byte("SET"), []byte("big"), []byte(big))
			wire = resp.Encode(wire, []byte("GET"), []byte("big"))
			wire = resp.Encode(wire, []byte("CLUSTER"), []byte("KEYSLOT"), []byte("foo"))
		}
	}
	go func() { _, _ = conn.Write(wire) }()
	next := conn.next
	for i := range count {
		if v := next(t); v.Text != "OK" {
			t.Fatalf("SET %d: %+v", i, v)
		}
		if v := next(t); v.Text != fmt.Sprint(i) {
			t.Fatalf("GET %d: %.40q", i, v.Text)
		}
		if i%200 == 0 {
			if v := next(t); v.Text != "OK" {
				t.Fatal(v)
			}
			if v := next(t); v.Text != big {
				t.Fatalf("%d bytes came back of %d", len(v.Text), len(big))
			}
			if v := next(t); v.Int != 12182 {
				t.Fatal(v)
			}
		}
	}
	// One request and a half: the whole one is answered before the rest comes.
	ping := resp.Encode(nil, []byte("PING"))
	if _, err := conn.Write(append(append([]byte(nil), ping...), ping[:5]...)); err != nil {
		t.Fatal(err)
	}
	if v := next(t); v.Text != "PONG" {
		t.Fatal(v)
	}
	if _, err := conn.Write(ping[5:]); err != nil {
		t.Fatal(err)
	}
	if v := next(t); v.Text != "PONG" {
		t.Fatal(v)
	}
}
