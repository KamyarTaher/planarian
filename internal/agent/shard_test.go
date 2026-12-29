package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"planarian/internal/judge"
	"planarian/internal/resp"
	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// These tests run the agent with real Valkey servers, without Virtax. A copy of
// a machine is made by hand: the server's from a dump of it, the agent's from
// what it has in memory. All else is as it is in a machine. They are passed
// over where there is no valkey-server.

func serverProgram(t testing.TB) string {
	if path := os.Getenv("VALKEY_SERVER"); path != "" {
		return path
	}
	path, err := exec.LookPath("valkey-server")
	if err != nil {
		t.Skip("no valkey-server on PATH, nor in VALKEY_SERVER")
	}
	return path
}

// byHand is Moments for tests: the test says what the machine hears.
type byHand struct {
	mu    sync.Mutex
	count int
	next  chan Moment
}

func newByHand() *byHand { return &byHand{next: make(chan Moment, 1)} }

func (b *byHand) Count() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return fmt.Sprint(b.count)
}

func (b *byHand) Watch() (func(context.Context) Moment, error) {
	return func(ctx context.Context) Moment {
		select {
		case moment := <-b.next:
			return moment
		case <-ctx.Done():
			return Silent
		}
	}, nil
}

type shard struct {
	*Agent
	hand   *byHand
	dir    string
	server *exec.Cmd
	socket string
}

func freePort(t testing.TB) int {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func (s *shard) address() string { return net.JoinHostPort("127.0.0.1", fmt.Sprint(s.config.Port)) }

func startServer(t testing.TB, dir string, more ...string) (*exec.Cmd, string) {
	// The path of a socket has to be short.
	short, err := os.MkdirTemp("/tmp", "pl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(short) })
	socket := filepath.Join(short, "s")
	args := append([]string{
		"--port", "0", "--unixsocket", socket, "--dir", dir, "--save", "", "--databases", "1",
		"--repl-backlog-size", "32mb", "--repl-backlog-ttl", "0", "--logfile", filepath.Join(dir, "server.log"),
	}, more...)
	cmd := exec.Command(serverProgram(t), args...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	return cmd, socket
}

func logger(t testing.TB) *slog.Logger {
	to := io.Discard
	if testing.Verbose() && os.Getenv("AGENT_LOG") != "" {
		to = os.Stderr
	}
	return slog.New(slog.NewTextHandler(to, nil))
}

func newShard(t testing.TB, machine string, owns slots.Set) *shard {
	dir := t.TempDir()
	cmd, socket := startServer(t, dir)
	s := &shard{hand: newByHand(), dir: dir, server: cmd, socket: socket}
	s.Agent = New(logger(t), s.hand)
	s.purgeAfter = 50 * time.Millisecond
	config := Config{
		Cluster: "test", Shard: machine, Secret: "secret", Owns: owns, Address: "127.0.0.1",
		Port: freePort(t), Peer: freePort(t), Server: socket, Dir: filepath.Join(dir, "agent"),
	}
	text, _ := json.Marshal(config)
	if err := s.Configure(text, machine); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

// copyMachine is a capture of the shard and a start of another machine from
// it, as Virtax does them: the hook, an instant that is kept, and then the
// original that goes on and the copy that finds out what it is.
func (s *shard) copyMachine(t testing.TB, machine string) *shard {
	return s.copyMachineWith(t, machine, func(*Agent) {})
}

// copyMachineWith changes what the copy has in memory before it wakes.
func (s *shard) copyMachineWith(t testing.TB, machine string, change func(*Agent)) *shard {
	if err := s.BeforeCapture(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	dump, err := valkey.Dial(s.socket, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for until := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		// The dump that began the backlog may still be under way.
		if _, err = dump.Do("SAVE"); err == nil {
			break
		}
		if time.Now().After(until) {
			t.Fatal(err)
		}
	}
	_ = dump.Close()
	copyFile(t, filepath.Join(s.dir, "dump.rdb"), filepath.Join(dir, "dump.rdb"))
	// The copy of the disk has the parent's record on it.
	copyFile(t, filepath.Join(s.dir, "agent", "record"), filepath.Join(mkdir(t, filepath.Join(dir, "agent")), "record"))

	c := &shard{hand: newByHand(), dir: dir}
	c.Agent = New(logger(t), c.hand)
	c.purgeAfter = s.purgeAfter
	s.mu.Lock()
	c.config, c.role, c.self, c.record, c.who = s.config, s.role, s.self, s.record, s.who.Clone()
	c.commands.Store(s.commands.Load())
	if s.freeze != nil {
		f := *s.freeze
		c.freeze = &f
	}
	if s.plan != nil {
		p := *s.plan
		c.plan = &p
	}
	s.recorder.mu.Lock()
	for i, half := range s.recorder.halves {
		c.recorder.halves[i] = append([]byte(nil), half...)
	}
	c.recorder.current = s.recorder.current
	s.recorder.mu.Unlock()
	s.mu.Unlock()
	s.hand.next <- Resumed

	// The server takes up the parent's place in its history only if it starts
	// as somebody's replica.
	c.server, c.socket = startServer(t, dir, "--replicaof", "127.0.0.1 1")
	c.Agent.server = c.socket
	c.config.Server, c.config.Dir = c.socket, filepath.Join(dir, "agent")
	c.config.Port, c.config.Peer = freePort(t), freePort(t)
	c.store = store{filepath.Join(c.config.Dir, "record")}
	if c.ctl, err = c.dialServer(); err != nil {
		t.Fatal(err)
	}
	if c.aux, err = c.dialServer(); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	if err := c.listenLocked(); err != nil {
		t.Fatal(err)
	}
	change(c.Agent)
	if s.purging.Load() {
		// A purge that was under way finds itself in the copy too.
		go c.purge()
	}
	c.becomeCopyLocked(machine)
	c.mu.Unlock()
	t.Cleanup(c.Close)
	return c
}

func copyFile(t testing.TB, from, to string) {
	data, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (s *shard) waitFor(t testing.TB, what string, ok func(Status) bool) Status {
	t.Helper()
	until := time.Now().Add(20 * time.Second)
	for {
		status := s.Status(false)
		if ok(status) {
			return status
		}
		if time.Now().After(until) {
			t.Fatalf("%s: not in time; it is %s, %s; %+v", what, status.Role, status.Why, status.Timeline)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// splitOff splits the shard, all of it as the operator's planarian does.
func (s *shard) splitOff(t testing.TB, id string) (*shard, Report) {
	t.Helper()
	if _, err := s.Prepare(plan{ID: id, Shard: id}); err != nil {
		t.Fatal(err)
	}
	child := s.copyMachine(t, "mch_"+id)
	child.waitFor(t, "the copy follows", func(status Status) bool { return status.Following })
	report, err := s.Cut(context.Background(), id, child.self)
	if err != nil {
		t.Fatal(err)
	}
	return child, report
}

func ask(t testing.TB, at string, words ...string) string {
	t.Helper()
	conn, err := valkey.Dial(at, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	value, err := conn.Do(words...)
	if err != nil {
		return "-" + err.Error()
	}
	if value.Kind == ':' {
		return fmt.Sprint(value.Int)
	}
	return value.Text
}

// raw is a connection on which a test sends what it likes.
type raw struct {
	net.Conn
	r *bufio.Reader
}

func dialRaw(t testing.TB, at string) *raw {
	conn, err := net.Dial("tcp4", at)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &raw{conn, bufio.NewReader(conn)}
}

func (c *raw) next(t testing.TB) resp.Value {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	value, err := resp.Parse(c.r)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestSplitMovesHalfTheSlotsWithTheirKeys(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	const keys = 400
	if err := judge.Fill(context.Background(), parent.address(), "k", keys, 50); err != nil {
		t.Fatal(err)
	}
	child, report := parent.splitOff(t, "s1")
	if !report.Done {
		t.Fatalf("not split: %+v", report)
	}
	t.Logf("closed for %d µs: %d to drain, %d to reach, %d to promote, %d to write", report.Closed, report.Drained, report.Reached, report.Promoted, report.Written)
	mine, theirs := parent.record.owned(), child.record.owned()
	if !mine.And(theirs).Empty() || mine.Or(theirs) != slots.All() {
		t.Fatalf("the parent has %s, the child %s", mine, theirs)
	}
	// Every key is where the map says, and only there.
	client := judge.Dial(1, parent.address())[0]
	defer client.Close()
	for i := range keys {
		key := fmt.Sprint("k:", i)
		value, err := client.Do(key, "STRLEN", key)
		if err != nil || value.Int != 50 {
			t.Fatalf("%s is %v, %v", key, value.Int, err)
		}
		at, other := parent, child
		if theirs.Has(slots.Of([]byte(key))) {
			at, other = child, parent
		}
		if got := ask(t, at.address(), "STRLEN", key); i < 50 && got != "50" {
			t.Fatalf("%s at its owner is %q", key, got)
		}
		if got := ask(t, other.address(), "GET", key); i < 50 && !strings.HasPrefix(got, "-MOVED ") {
			t.Fatalf("%s at the other shard is %q", key, got)
		}
	}
	// What is not theirs goes.
	left := parent.waitFor(t, "the parent's purge", func(s Status) bool { return s.Purged > 0 && !s.Purging })
	right := child.waitFor(t, "the child's purge", func(s Status) bool { return s.Purged > 0 && !s.Purging })
	if left.Keys+right.Keys != keys {
		t.Fatalf("%d and %d keys are left of %d", left.Keys, right.Keys, keys)
	}
	if left.Partial != 1 {
		t.Fatalf("the copy caught up by %d partial and %d full copies", left.Partial, left.Full)
	}
}

func TestNothingIsLostWhileAShardIsSplitAgainAndAgain(t *testing.T) {
	parent := newShard(t, "mch_a", slots.All())
	clients := judge.Dial(24, parent.address())
	verdict := make(chan judge.Verdict, 1)
	go func() {
		verdict <- judge.Run(context.Background(), clients, judge.Work{Keys: 400, Time: 3500 * time.Millisecond, Value: 64, Name: "j"})
	}()
	time.Sleep(300 * time.Millisecond)
	shards := []*shard{parent}
	for i := range 3 {
		from := shards[i/2]
		child, report := from.splitOff(t, fmt.Sprintf("s%d", i+1))
		if !report.Done {
			t.Fatalf("split %d: %+v", i+1, report)
		}
		t.Logf("split %d closed %d slots for %d µs", i+1, report.Slots.Len(), report.Closed)
		shards = append(shards, child)
		time.Sleep(200 * time.Millisecond)
	}
	v := <-verdict
	t.Log(v)
	if !v.OK() || v.Unknown > 0 || v.Moved == 0 {
		t.Fatalf("%+v", v)
	}
}
