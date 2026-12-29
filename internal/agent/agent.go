// Package agent is what planarian runs in every machine beside its Valkey
// server: it answers the clients, knows which slots are this shard's, and
// takes the shard apart when it is split.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"planarian/internal/resp"
	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// Config is what an agent is told of its shard. A copy of the machine is given
// the same, so nothing in it says which machine this is.
type Config struct {
	Cluster string `json:"cluster"`
	Shard   string `json:"shard"`
	// Secret proves to one shard that the other is of the same cluster.
	Secret string `json:"secret"`
	// Owns is what the first shard of a new cluster owns.
	Owns slots.Set `json:"owns"`
	// Port is where clients come, Peer where other shards do.
	Port int `json:"port"`
	Peer int `json:"peer"`
	// Server is the path of the Valkey server's socket.
	Server string `json:"server"`
	// Dir is where the agent writes its record, on the machine's own disk.
	Dir string `json:"dir"`
	// Record is how many bytes of the newest requests are kept in memory: 1 MiB
	// unless given, none when it is negative. A copy warms up with them.
	Record int `json:"record"`
	// Address is this machine's own; it is looked up when empty.
	Address string `json:"address,omitempty"`
	// Tests lets an operator end the agent as a kill would, which cannot be
	// done from outside: init keeps guest services where exec does not reach.
	Tests bool `json:"tests,omitempty"`
}

func (c *Config) fill() {
	if c.Port == 0 {
		c.Port = 6379
	}
	if c.Peer == 0 {
		c.Peer = 6390
	}
	if c.Server == "" {
		c.Server = "/run/valkey.sock"
	}
	if c.Dir == "" {
		c.Dir = "/data/planarian"
	}
	if c.Record == 0 {
		c.Record = 1 << 20
	}
}

// Role is what this machine is to its cluster now.
type Role string

const (
	// Starting: it does not know yet which machine it is.
	Starting Role = "starting"
	// OwnerRole: it is a shard and serves what it owns.
	OwnerRole Role = "shard"
	// Frozen: it is being captured, or has just come out of a capture and does
	// not know yet whether it is the original.
	Frozen Role = "frozen"
	// FollowingRole: it is the new half of a split and gets the parent's writes.
	FollowingRole Role = "following"
	// CopyRole: it is a copy of a shard that nobody has a use for. It serves
	// nothing.
	CopyRole Role = "copy"
)

// Agent is one machine's agent.
type Agent struct {
	log     *slog.Logger
	moments Moments

	server string
	// patience is how long a request is held back at most, purgeAfter how long
	// the keys of another half stay after a split.
	patience   time.Duration
	purgeAfter time.Duration
	gate       *gate
	commands   atomic.Pointer[commands]
	recorder   *recorder

	clients  atomic.Uint32
	requests atomic.Uint64
	// foreign: the server still has keys of slots that went to another shard.
	// purging: they are being deleted.
	foreign atomic.Bool
	purging atomic.Bool
	purged  atomic.Int64

	// mu guards everything below. It is never held while a client is served.
	mu       sync.Mutex
	config   Config
	role     Role
	why      string
	self     slots.Node
	record   record
	who      *slots.Map
	store    store
	ctl      *valkey.Conn
	aux      *valkey.Conn
	freeze   *freeze
	plan     *plan
	split    *split
	sessions map[*session]struct{}
	// links are the connections of those who follow this shard, each with the
	// split it is for.
	links  map[net.Conn]string
	lanes  chan *lane
	closed bool
	// rehearsing: the machine is a copy to try things on. performing: it plays
	// the shard in a trial.
	rehearsing, performing bool
	started                time.Time
	timeline               []Mark

	listeners []net.Listener
	ctx       context.Context
	cancel    context.CancelFunc

	// at is told of the steps of a split, for tests that end the agent there.
	at func(step string)
}

func (a *Agent) step(name string) {
	if a.at != nil {
		a.at(name)
	}
}

// Mark is something that happened, for the operator's timeline.
type Mark struct {
	At   time.Time `json:"at"`
	What string    `json:"what"`
}

// New makes an agent that knows nothing yet: Configure tells it.
func New(log *slog.Logger, moments Moments) *Agent {
	ctx, cancel := context.WithCancel(context.Background())
	a := &Agent{
		log: log, moments: moments, patience: 5 * time.Second, purgeAfter: 3 * time.Second,
		gate: newGate(), recorder: &recorder{}, role: Starting,
		who: slots.NewMap(), sessions: map[*session]struct{}{}, links: map[net.Conn]string{}, lanes: make(chan *lane, 256), started: time.Now(),
		ctx: ctx, cancel: cancel,
	}
	a.commands.Store(&commands{})
	return a
}

// Close ends the agent.
func (a *Agent) Close() {
	a.cancel()
	a.mu.Lock()
	a.closed = true
	for _, listener := range a.listeners {
		_ = listener.Close()
	}
	sessions := a.sessions
	a.sessions = map[*session]struct{}{}
	for _, conn := range []*valkey.Conn{a.ctl, a.aux} {
		if conn != nil {
			_ = conn.Close()
		}
	}
	a.mu.Unlock()
	for s := range sessions {
		s.end()
	}
}

// Configure tells the agent its config and which machine it is in. Init calls
// it as the agent starts, and again when the machine is another one: a copy.
func (a *Agent) Configure(text []byte, machine string) error {
	var config Config
	if err := json.Unmarshal(text, &config); err != nil {
		return fmt.Errorf("the config is not read: %w", err)
	}
	config.fill()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.role != Starting {
		if machine != a.self.Machine {
			a.log.Info("the machine is another one now", "machine", machine, "was", a.self.Machine)
			a.becomeCopyLocked(machine)
			return nil
		}
		a.config.Record = config.Record
		return nil
	}
	return a.startLocked(config, machine)
}

// startLocked is the agent's first start in this machine, or a start after it
// ended.
func (a *Agent) startLocked(config Config, machine string) error {
	a.config, a.server = config, config.Server
	a.store = store{filepath.Join(config.Dir, "record")}
	ctl, err := a.dialServer()
	if err != nil {
		return err
	}
	a.ctl = ctl
	all, err := readCommands(a.ctl)
	if err != nil {
		return fmt.Errorf("the server's commands are not read: %w", err)
	}
	a.commands.Store(&all)
	address := config.Address
	if address == "" {
		if address, err = ownAddress(); err != nil {
			return err
		}
	}
	a.self = slots.Node{Machine: machine, Shard: config.Shard, Address: address, Port: config.Port, Peer: config.Peer}
	a.recorder.limit(config.Record)

	kept, found, err := a.store.read()
	if err != nil {
		return err
	}
	switch {
	case !found:
		// A new shard. What it owns at first has the first epoch.
		a.record = record{Machine: machine, Cluster: config.Cluster, Shard: config.Shard}
		if !config.Owns.Empty() {
			a.record.Owns = []slots.Claim{{Slots: config.Owns, Machine: machine, Epoch: 1}}
		}
		if err := a.store.write(a.record); err != nil {
			return err
		}
		a.role = OwnerRole
	case kept.Machine != machine:
		// The disk is a copy of another shard's, and this agent did not come
		// out of a capture with it. What the server beside it did meanwhile is
		// not known, so it has no part in anything.
		a.record, a.role, a.why = kept, CopyRole, "it started from a copy of "+kept.Machine+"'s disk"
	default:
		a.record, a.role = kept, OwnerRole
	}
	if a.role == OwnerRole {
		if err := a.wakeServerLocked(); err != nil {
			return err
		}
	}
	if a.aux, err = a.dialServer(); err != nil {
		return err
	}
	a.who.Merge(a.record.Map, machine)
	a.who.Know(a.self)
	for _, claim := range a.record.Owns {
		a.who.Take(claim)
	}
	a.resumeSplitLocked()
	a.rebuildLocked()
	if a.role == OwnerRole && a.record.Split != nil && a.split == nil {
		// Whether it had dropped the other half's keys is not written down.
		a.foreign.Store(true)
		go a.purge()
	}
	if err := a.listenLocked(); err != nil {
		return err
	}
	a.markLocked("started as " + string(a.role))
	a.log.Info("started", "machine", machine, "role", a.role, "owns", a.record.owned().String())
	go a.gossip()
	return nil
}

// wakeServerLocked has the server serve as an owner's does: nothing held back,
// nobody followed, and a backlog kept from which a copy can catch up.
func (a *Agent) wakeServerLocked() error {
	// An agent before this one may have ended with requests under way. What the
	// server has not begun of them goes with their connections. It has to: a
	// split that was cut short goes on from what the server has done by now.
	for _, words := range [][]string{{"CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes"}, {"CLIENT", "UNPAUSE"}} {
		if _, err := a.ctl.Do(words...); err != nil {
			return err
		}
	}
	at, err := a.ctl.Replication()
	if err != nil {
		return err
	}
	if !at.Primary {
		if _, err := a.ctl.Do("REPLICAOF", "NO", "ONE"); err != nil {
			return err
		}
	}
	for _, setting := range [][]string{{"repl-backlog-ttl", "0"}, {"repl-diskless-sync-delay", "0"}} {
		if _, err := a.ctl.Do("CONFIG", "SET", setting[0], setting[1]); err != nil {
			return err
		}
	}
	if !at.Backlog {
		if err := valkey.Prime(a.server); err != nil {
			return fmt.Errorf("the server keeps no backlog: %w", err)
		}
	}
	return nil
}

// ServerEnded comes back when the server that the agent has been speaking to is
// no more. Init starts another one then, which has its data from the disk and
// nothing else of what the agent has set and knows. Rather than mend that, the
// agent ends as well, and begins as it does in every start.
func (a *Agent) ServerEnded() error {
	for {
		select {
		case <-a.ctx.Done():
			return a.ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
		a.mu.Lock()
		ctl := a.ctl
		a.mu.Unlock()
		if ctl == nil {
			continue
		}
		// A server that is busy says so, and that is an answer.
		if value, err := ctl.Do("PING"); err != nil && value.Kind == 0 {
			return err
		}
	}
}

func (a *Agent) dialServer() (*valkey.Conn, error) {
	var last error
	for until := time.Now().Add(20 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		conn, err := valkey.Dial(a.server, time.Second)
		if err != nil {
			last = err
			continue
		}
		if _, err = conn.Do("PING"); err == nil {
			return conn, nil
		}
		last = err
		_ = conn.Close()
	}
	return nil, fmt.Errorf("the server at %s does not answer: %w", a.server, last)
}

func ownAddress() (string, error) {
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		return "", err
	}
	for _, address := range addresses {
		if block, ok := address.(*net.IPNet); ok && block.IP.To4() != nil && !block.IP.IsLoopback() {
			return block.IP.String(), nil
		}
	}
	return "", errors.New("the machine has no address")
}

func (a *Agent) listenLocked() error {
	host := a.config.Address
	for _, at := range []struct {
		port  int
		serve func(net.Conn)
	}{{a.config.Port, a.serveClient}, {a.config.Peer, a.servePeer}} {
		listener, err := net.Listen("tcp4", net.JoinHostPort(host, fmt.Sprint(at.port)))
		if err != nil {
			return err
		}
		a.listeners = append(a.listeners, listener)
		go func() {
			for {
				conn, err := listener.Accept()
				if errors.Is(err, net.ErrClosed) {
					return
				}
				if err != nil {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				go at.serve(conn)
			}
		}()
	}
	return nil
}

func (a *Agent) keep(s *session) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.role == Starting {
		return false
	}
	if a.role == CopyRole && !a.performing {
		return false
	}
	a.sessions[s] = struct{}{}
	return true
}

func (a *Agent) forget(s *session) {
	a.mu.Lock()
	delete(a.sessions, s)
	a.mu.Unlock()
}

// listens notes that a session listens to a sharded channel, before the session
// looks whose the slot is. Whoever gives a slot away does the two in the other
// order, so one of them always sees the other.
func (a *Agent) listens(s *session, slot int) {
	a.mu.Lock()
	s.shards.Add(uint16(slot))
	a.mu.Unlock()
}

// sendListenersLocked cuts off who listens to sharded channels of slots that
// went. They would hear nothing here any more. When they come again, they are
// told where the slot is.
func (a *Agent) sendListenersLocked(went slots.Set) {
	for s := range a.sessions {
		if !s.shards.And(went).Empty() {
			go s.end()
		}
	}
}

// unblock ends the wait of a session's blocking command.
func (a *Agent) unblock(s *session) {
	if s.blocked.Load() == 0 || s.id.Load() == 0 {
		return
	}
	a.mu.Lock()
	ctl := a.aux
	a.mu.Unlock()
	if ctl != nil {
		_, _ = ctl.Do("CLIENT", "UNBLOCK", fmt.Sprint(s.id.Load()), "ERROR")
	}
}

func (a *Agent) askKeys(c *resp.Command) ([][]byte, error) {
	words := make([]string, 0, len(c.Args)+2)
	words = append(words, "COMMAND", "GETKEYS")
	for _, arg := range c.Args {
		words = append(words, string(arg))
	}
	a.mu.Lock()
	aux := a.aux
	a.mu.Unlock()
	value, err := aux.Do(words...)
	if err != nil {
		if value.Kind == '-' {
			// The command has no keys, or is wrong: the server will say so.
			return nil, nil
		}
		return nil, fmt.Errorf("ERR the server does not say this command's keys: %v", err)
	}
	keys := make([][]byte, len(value.Items))
	for i, item := range value.Items {
		keys[i] = []byte(item.Text)
	}
	return keys, nil
}

// rebuildLocked makes the gate's table from what the agent knows.
func (a *Agent) rebuildLocked() {
	t := &table{places: &places{}, still: a.role == Frozen}
	index := map[string]uint16{}
	for _, node := range a.who.Nodes() {
		index[node.Machine] = uint16(len(t.address))
		t.address = append(t.address, net.JoinHostPort(node.Address, fmt.Sprint(node.Port)))
	}
	serves := a.role == OwnerRole || a.role == Frozen
	for slot := range uint16(slots.Count) {
		node, _, known := a.who.Owner(slot)
		if !known || node.Address == "" {
			continue
		}
		t.to[slot] = index[node.Machine]
		switch {
		case node.Machine != a.self.Machine:
			t.verdict[slot] = away
		case !serves:
			t.verdict[slot] = nobody
		case a.split != nil && a.split.moving.Has(slot) && !a.split.parentServes():
			t.verdict[slot] = hold
		default:
			t.verdict[slot] = serve
		}
	}
	a.gate.set(t)
}

func (a *Agent) markLocked(what string) {
	a.timeline = append(a.timeline, Mark{time.Now(), what})
	if len(a.timeline) > 200 {
		a.timeline = a.timeline[len(a.timeline)-200:]
	}
}

// writeLocked puts the record on the disk with the map as it is now.
func (a *Agent) writeLocked() error {
	a.record.Map = a.who.Share()
	return a.store.write(a.record)
}
