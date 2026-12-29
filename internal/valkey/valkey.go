// Package valkey is a small client of one Valkey server, for the agent's own
// questions and orders. Clients' commands do not go through it.
package valkey

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"planarian/internal/resp"
)

// Conn is one connection, asked one thing at a time.
type Conn struct {
	mu   sync.Mutex
	conn net.Conn
	r    *bufio.Reader
	buf  []byte
}

// Dial connects to the server at a socket's path or a host:port.
func Dial(at string, timeout time.Duration) (*Conn, error) {
	conn, err := DialRaw(at, timeout)
	if err != nil {
		return nil, err
	}
	return &Conn{conn: conn, r: bufio.NewReaderSize(conn, 32<<10)}, nil
}

// DialRaw connects without saying anything.
func DialRaw(at string, timeout time.Duration) (net.Conn, error) {
	network := "tcp"
	if strings.HasPrefix(at, "/") {
		network = "unix"
	}
	return net.DialTimeout(network, at, timeout)
}

// Close ends the connection.
func (c *Conn) Close() error { return c.conn.Close() }

// Do sends one command and reads its reply. An error reply is an error.
func (c *Conn) Do(words ...string) (resp.Value, error) {
	values, err := c.Pipe([][]string{words})
	if err != nil {
		return resp.Value{}, err
	}
	return values[0], values[0].Err()
}

// Pipe sends commands together and reads their replies.
func (c *Conn) Pipe(commands [][]string) ([]resp.Value, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf = c.buf[:0]
	for _, words := range commands {
		args := make([][]byte, len(words))
		for i, word := range words {
			args[i] = []byte(word)
		}
		c.buf = resp.Encode(c.buf, args...)
	}
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := c.conn.Write(c.buf); err != nil {
		return nil, err
	}
	values := make([]resp.Value, 0, len(commands))
	for range commands {
		value, err := resp.Parse(c.r)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

// Info is a section of INFO as its fields.
func (c *Conn) Info(section string) (map[string]string, error) {
	value, err := c.Do("INFO", section)
	if err != nil {
		return nil, err
	}
	return ParseInfo(value.Text), nil
}

// ParseInfo reads the text of INFO.
func ParseInfo(text string) map[string]string {
	fields := map[string]string{}
	for line := range strings.Lines(text) {
		if name, value, ok := strings.Cut(strings.TrimSpace(line), ":"); ok {
			fields[name] = value
		}
	}
	return fields
}

// Replication is where a server is in its history of writes.
type Replication struct {
	Primary bool
	ID      string
	Offset  int64
	Backlog bool
	LinkUp  bool
}

// ReadReplication takes it from INFO's fields.
func ReadReplication(info map[string]string) (Replication, error) {
	offset, err := strconv.ParseInt(info["master_repl_offset"], 10, 64)
	if err != nil {
		return Replication{}, fmt.Errorf("INFO has no replication offset: %w", err)
	}
	return Replication{
		Primary: info["role"] == "master",
		ID:      info["master_replid"],
		Offset:  offset,
		Backlog: info["repl_backlog_active"] == "1",
		LinkUp:  info["master_link_status"] == "up",
	}, nil
}

// Replication asks the server where it is.
func (c *Conn) Replication() (Replication, error) {
	info, err := c.Info("replication")
	if err != nil {
		return Replication{}, err
	}
	return ReadReplication(info)
}

// Prime has the server keep a backlog of its writes from now on. A server
// makes one only when a first replica comes; this is one for a moment. It
// costs a copy of the data set, so it is done while there is none.
func Prime(at string) error {
	conn, err := DialRaw(at, time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	r := bufio.NewReader(conn)
	for _, words := range [][]string{
		{"REPLCONF", "listening-port", "1"}, {"REPLCONF", "capa", "eof", "capa", "psync2"}, {"PSYNC", "?", "-1"},
	} {
		args := make([][]byte, len(words))
		for i, word := range words {
			args[i] = []byte(word)
		}
		if _, err := conn.Write(resp.Encode(nil, args...)); err != nil {
			return err
		}
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		if !strings.HasPrefix(line, "+") {
			return fmt.Errorf("the server answered %s with %q", words[0], strings.TrimSpace(line))
		}
	}
	return nil
}
