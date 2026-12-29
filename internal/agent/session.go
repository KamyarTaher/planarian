package agent

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"planarian/internal/resp"
	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// session is one client. It has a connection of its own to the server, so that
// transactions, blocking commands and a client's name are the server's own.
//
// One goroutine does all of it, a batch at a time: it lets what the client has
// sent through the gate and on to the server, then passes the answers back in
// order, and closes the gate's books on each. A client that waits for each
// answer has batches of one.
type session struct {
	a      *Agent
	client net.Conn
	server net.Conn

	*lane
	toClient *sink
	batch    []entry
	reply    []byte
	stop     chan struct{}
	once     sync.Once

	// id is the server's own number for this session; blocked is the slot of
	// a command that may block, plus two, while it is with the server, and one
	// for a command without a key.
	id      atomic.Int64
	blocked atomic.Int32
	// number is the session's in the agent's record of requests. shards has the
	// slots of the sharded channels it listens to; the agent's mu guards it.
	number uint32
	shards slots.Set

	// watching: a command waits for a key, and the client is looked at only to
	// see whether it is still there.
	watching   bool
	subscribed bool
	multi      bool
	multiSlot  int
	dirty      bool
}

type entryKind uint8

const (
	pass    entryKind = iota // pass on one reply of the server
	say                      // say this
	swallow                  // read one reply and keep it
)

type entry struct {
	kind     entryKind
	slot     int32 // to leave once the reply is here, or -1
	blocking bool
	filter   filter
	text     []byte
}

type filter uint8

const (
	asIs filter = iota
	scanReply
	keysReply
)

// A batch ends here, so that nobody waits long for the first answer of many.
const longestBatch = 128

// lane is the buffers of one session. They are used again by later ones: in a
// machine that has just been copied, every page that is written for the first
// time is copied then, and a lane that was used before is not.
type lane struct {
	fromClient *bufio.Reader
	outClient  *bufio.Writer
	fromServer *bufio.Reader
	toServer   *bufio.Writer
}

const laneBuffer = 16 << 10

func (a *Agent) lane(client io.Reader, out io.Writer, server net.Conn) *lane {
	select {
	case l := <-a.lanes:
		l.fromClient.Reset(client)
		l.outClient.Reset(out)
		l.fromServer.Reset(server)
		l.toServer.Reset(server)
		return l
	default:
		return &lane{
			fromClient: bufio.NewReaderSize(client, laneBuffer), outClient: bufio.NewWriterSize(out, laneBuffer),
			fromServer: bufio.NewReaderSize(server, laneBuffer), toServer: bufio.NewWriterSize(server, laneBuffer),
		}
	}
}

// source is the client's connection as a session reads it. More is read only when
// all that came is used up, and that may take for ever. So whatever is under way
// is finished before.
type source struct{ s *session }

func (from source) Read(p []byte) (int, error) {
	// watching is looked at first: while it is set, the batch is another
	// goroutine's.
	if s := from.s; !s.watching && len(s.batch) > 0 {
		if err := s.finish(); err != nil {
			return 0, err
		}
	}
	return from.s.client.Read(p)
}

func (a *Agent) serveClient(client net.Conn) {
	server, err := valkey.DialRaw(a.server, 2*time.Second)
	if err != nil {
		_, _ = client.Write([]byte("-LOADING the server is not up yet\r\n"))
		_ = client.Close()
		return
	}
	s := &session{a: a, client: client, server: server, multiSlot: -1, toClient: &sink{to: client}, stop: make(chan struct{}), number: a.clients.Add(1)}
	s.lane = a.lane(source{s}, s.toClient, server)
	if !a.keep(s) {
		_ = client.Close()
		_ = server.Close()
		return
	}
	defer a.forget(s)
	defer s.end()
	s.serve()
	s.toClient.rest(time.Minute, s.stop)
	if !s.subscribed {
		select {
		case a.lanes <- s.lane:
		default:
		}
	}
}

// end cuts both connections. In a copy of the machine it is how the parent's
// clients leave: what they had sent and the server had not read goes with the
// connection.
func (s *session) end() {
	s.once.Do(func() {
		close(s.stop)
		_ = s.client.Close()
		_ = s.server.Close()
	})
}

func (s *session) serve() {
	var c resp.Command
	var buf [32]byte
	for {
		err := resp.ReadCommand(s.fromClient, &c)
		if err != nil {
			// What it sent before is still answered, or at least seen to end.
			if errors.Is(err, resp.ErrProtocol) {
				s.say("-ERR " + err.Error())
			}
			_ = s.finish()
			return
		}
		if !s.request(&c, c.Name(buf[:0])) {
			_ = s.finish()
			return
		}
		if s.subscribed {
			if s.finish() == nil {
				s.stream()
			}
			return
		}
		if len(s.batch) >= longestBatch && s.finish() != nil {
			return
		}
	}
}

// request takes one command and says whether to go on.
func (s *session) request(c *resp.Command, name []byte) bool {
	s.a.requests.Add(1)
	switch string(name) {
	case "cluster":
		s.batch = append(s.batch, entry{kind: say, slot: -1, text: s.a.answerCluster(c)})
		return true
	case "readonly", "readwrite", "asking":
		s.say("+OK")
		return true
	case "quit":
		s.say("+OK")
		return false
	}
	if may := words[string(name)]; may != nil && len(c.Args) > 1 {
		var buf [32]byte
		if word := (&resp.Command{Args: c.Args[1:]}).Name(buf[:0]); !may[string(word)] {
			return s.no("-ERR " + string(name) + " " + printable(word) + " is not for clients of a shard")
		}
	}
	if refused[string(name)] {
		return s.no("-ERR " + string(name) + " is not for clients of a shard")
	}
	known := (*s.a.commands.Load())[string(name)]
	if known == nil {
		// The server says what it says to a command it does not know.
		return s.forward(c, entry{kind: pass, slot: -1})
	}
	slot, err := slotOf(name, known, c, s.a.askKeys)
	if err != nil {
		return s.no("-" + err.Error())
	}

	switch string(name) {
	case "multi":
		if !s.multi {
			s.multi, s.multiSlot, s.dirty = true, -1, false
		}
		return s.forward(c, entry{kind: pass, slot: -1})
	case "discard":
		s.multi = false
		return s.forward(c, entry{kind: pass, slot: -1})
	case "exec":
		return s.exec(c)
	case "subscribe", "psubscribe", "ssubscribe":
		if slot >= 0 {
			s.a.listens(s, slot)
			if t, ok := s.hold(slot); !ok || t.verdict[slot] != serve {
				return s.no(verdictLine(slot, t))
			}
		}
		// The server's answer to it is the first of the stream's.
		s.subscribed = true
		_, err := s.toServer.Write(c.Raw)
		return err == nil
	}

	if s.multi {
		// It is only queued now. EXEC passes the gate for all of them.
		if slot >= 0 && s.multiSlot >= 0 && slot != s.multiSlot {
			return s.no("-" + errCrossSlot.Error())
		}
		if slot >= 0 {
			t := s.a.gate.now.Load()
			if v := t.verdict[slot]; v != serve && v != hold {
				return s.no(verdictLine(slot, t))
			}
			s.multiSlot = slot
		}
		return s.forward(c, entry{kind: pass, slot: -1})
	}

	e := entry{kind: pass, slot: -1, blocking: known.blocking}
	switch string(name) {
	case "scan":
		e.filter = scanReply
	case "keys":
		e.filter = keysReply
	}
	return s.pass(c, slot, e)
}

// hold keeps a request back until its slot's place is decided. What went before
// it is finished first: whoever closed the slot waits for that.
func (s *session) hold(slot int) (*table, bool) {
	if s.finish() != nil {
		return s.a.gate.now.Load(), false
	}
	return s.a.gate.wait(slot, s.a.patience, s.stop)
}

// pass takes a command through the gate and to the server.
func (s *session) pass(c *resp.Command, slot int, e entry) bool {
	if slot < 0 {
		if s.a.gate.now.Load().still {
			if _, ok := s.hold(-1); !ok {
				return s.no("-TRYAGAIN the shard stands still")
			}
		}
		if e.blocking {
			return s.block(c, e)
		}
		return s.forward(c, e)
	}
	for {
		v, t := s.a.gate.enter(uint16(slot))
		switch v {
		case serve:
			e.slot = int32(slot)
			s.a.recorder.add(s.number, c, slot)
			if e.blocking {
				return s.block(c, e)
			}
			return s.forward(c, e)
		case hold:
			if _, ok := s.hold(slot); !ok {
				return s.no("-TRYAGAIN the slot is being handed over")
			}
		default:
			return s.no(verdictLine(slot, t))
		}
	}
}

func (s *session) exec(c *resp.Command) bool {
	slot, dirty := s.multiSlot, s.dirty
	if !s.multi {
		return s.forward(c, entry{kind: pass, slot: -1})
	}
	s.multi = false
	drop := func() bool {
		if _, err := s.toServer.Write([]byte("*1\r\n$7\r\nDISCARD\r\n")); err != nil {
			return false
		}
		s.batch = append(s.batch, entry{kind: swallow, slot: -1})
		return true
	}
	if dirty {
		return drop() && s.no("-EXECABORT Transaction discarded because of previous errors.")
	}
	if slot < 0 {
		return s.pass(c, -1, entry{kind: pass, slot: -1})
	}
	for {
		v, t := s.a.gate.enter(uint16(slot))
		switch v {
		case serve:
			return s.forward(c, entry{kind: pass, slot: int32(slot)})
		case hold:
			if _, ok := s.hold(slot); !ok {
				return drop() && s.no("-TRYAGAIN the slot is being handed over")
			}
		default:
			return drop() && s.no(verdictLine(slot, t))
		}
	}
}

// block sends a command that may wait for a key, alone, and watches the client
// meanwhile: when it goes, so does the wait.
func (s *session) block(c *resp.Command, e entry) bool {
	if s.finish() != nil {
		s.close(e)
		return false
	}
	if s.id.Load() == 0 {
		if _, err := s.toServer.Write([]byte("*2\r\n$6\r\nCLIENT\r\n$2\r\nID\r\n")); err != nil {
			s.close(e)
			return false
		}
		s.batch = append(s.batch, entry{kind: swallow, slot: -1})
		if s.finish() != nil {
			s.close(e)
			return false
		}
		if len(s.reply) > 3 && s.reply[0] == ':' {
			id, _ := strconv.ParseInt(string(s.reply[1:len(s.reply)-2]), 10, 64)
			s.id.Store(id)
		}
	}
	s.blocked.Store(max(e.slot, -1) + 2)
	defer s.blocked.Store(0)
	s.watching = true
	defer func() { s.watching = false }()
	answered, watched := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watched)
		_, err := s.fromClient.Peek(1)
		for err != nil {
			select {
			case <-answered:
				return
			case <-time.After(5 * time.Millisecond):
				s.a.unblock(s)
			}
		}
	}()
	s.forward(c, e)
	err := s.finish()
	close(answered)
	// The look at the client ends too, whether it has said something or not.
	_ = s.client.SetReadDeadline(time.Unix(1, 0))
	<-watched
	_ = s.client.SetReadDeadline(time.Time{})
	return err == nil
}

// forward writes a command for the server and notes that its reply is to come.
func (s *session) forward(c *resp.Command, e entry) bool {
	_, err := s.toServer.Write(c.Raw)
	s.batch = append(s.batch, e)
	return err == nil
}

func (s *session) say(line string) {
	s.batch = append(s.batch, entry{kind: say, slot: -1, text: append([]byte(line), '\r', '\n')})
}

// no refuses a command. One that was to be part of a transaction spoils it, as
// it does with the server.
func (s *session) no(line string) bool {
	s.dirty = s.dirty || s.multi
	s.say(line)
	return true
}

// printable is a client's word as it may stand in one line of an answer.
func printable(word []byte) string {
	if text := strconv.QuoteToASCII(string(word[:min(len(word), 40)])); len(text) != len(word)+2 {
		return text
	}
	return string(word)
}

func verdictLine(slot int, t *table) string {
	switch t.verdict[slot] {
	case away, serve:
		return "-MOVED " + strconv.Itoa(slot) + " " + t.address[t.to[slot]]
	case hold:
		return "-TRYAGAIN the slot is being handed over"
	}
	return "-CLUSTERDOWN Hash slot not served"
}

func (s *session) close(e entry) {
	if e.slot >= 0 {
		s.a.gate.leave(uint16(e.slot))
	}
}

// finish sends the batch and passes its answers back. A client that has gone
// does not stop it: a request without an answer counts as under way, so every
// answer is read. It fails only when the server ends the connection, and then
// what was sent and not read yet went with it.
func (s *session) finish() error {
	err := s.toServer.Flush()
	r := resp.Reader{R: s.fromServer}
	for _, e := range s.batch {
		if err != nil {
			s.close(e)
			continue
		}
		switch e.kind {
		case say:
			_, _ = s.outClient.Write(e.text)
		case swallow:
			s.reply, err = r.Next(s.reply[:0])
		case pass:
			if e.blocking || e.filter != asIs {
				s.reply, err = r.Next(s.reply[:0])
			} else {
				_, err = r.Copy(s.outClient)
			}
			s.close(e)
			if err == nil && (e.blocking || e.filter != asIs) {
				_, _ = s.outClient.Write(s.turned(e, s.reply))
			}
		}
	}
	s.batch = s.batch[:0]
	_ = s.outClient.Flush()
	return err
}

var subscriberMay = map[string]bool{
	"subscribe": true, "psubscribe": true, "ssubscribe": true, "unsubscribe": true, "punsubscribe": true,
	"sunsubscribe": true, "ping": true,
}

// stream is what a session does once its client has subscribed: whatever the
// server says is passed on as it comes, and the client may only change what it
// listens to.
func (s *session) stream() {
	if s.toServer.Flush() != nil {
		return
	}
	var writing sync.Mutex
	go func() {
		buf := make([]byte, laneBuffer)
		for {
			n, err := s.fromServer.Read(buf)
			writing.Lock()
			_, _ = s.toClient.Write(buf[:n])
			writing.Unlock()
			if err != nil || s.toClient.isGone() {
				s.end()
				return
			}
		}
	}()
	var c resp.Command
	var buf [32]byte
	for resp.ReadCommand(s.fromClient, &c) == nil {
		name := string(c.Name(buf[:0]))
		if !subscriberMay[name] {
			writing.Lock()
			_, _ = s.toClient.Write([]byte("-ERR Can't execute '" + name + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING are allowed in this context\r\n"))
			writing.Unlock()
			continue
		}
		if name == "ssubscribe" && len(c.Args) > 1 {
			slot := slots.Of(c.Args[1])
			s.a.listens(s, int(slot))
			if t := s.a.gate.now.Load(); t.verdict[slot] != serve {
				writing.Lock()
				_, _ = s.toClient.Write([]byte(verdictLine(int(slot), t) + "\r\n"))
				writing.Unlock()
				continue
			}
		}
		if _, err := s.toServer.Write(c.Raw); err != nil || s.toServer.Flush() != nil {
			return
		}
	}
}

// turned is a reply as the client is to see it.
func (s *session) turned(e entry, reply []byte) []byte {
	switch {
	case e.blocking && bytes.HasPrefix(reply, []byte("-UNBLOCKED ")) && e.slot >= 0:
		// The agent ended the wait, as the slot is about to go. Once it is
		// decided where the slot is, the client is told to ask there again.
		t, _ := s.a.gate.wait(int(e.slot), s.a.patience, s.stop)
		return append([]byte(verdictLine(int(e.slot), t)), '\r', '\n')
	case e.filter != asIs && s.a.foreign.Load():
		return s.a.withoutForeign(e.filter, reply)
	}
	return reply
}

// withoutForeign takes out of a list of keys those of slots that are another
// shard's now and wait here to be deleted.
func (a *Agent) withoutForeign(f filter, reply []byte) []byte {
	value, err := resp.Parse(bufio.NewReader(bytes.NewReader(reply)))
	if err != nil || value.Kind != '*' {
		return reply
	}
	t := a.gate.now.Load()
	own := func(items []resp.Value) (out []byte) {
		n := 0
		for _, item := range items {
			if v := t.verdict[slots.Of([]byte(item.Text))]; v == serve || v == hold {
				out = resp.AppendBulk(out, []byte(item.Text))
				n++
			}
		}
		return append([]byte(fmt.Sprintf("*%d\r\n", n)), out...)
	}
	if f == keysReply {
		return own(value.Items)
	}
	if len(value.Items) != 2 {
		return reply
	}
	return append(resp.AppendBulk([]byte("*2\r\n"), []byte(value.Items[0].Text)), own(value.Items[1].Items)...)
}
