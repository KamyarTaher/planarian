package judge

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"planarian/internal/resp"
	"planarian/internal/slots"
)

// Client is one client of a cluster. It keeps a connection to each shard it
// needs and goes where it is sent, as client libraries do.
type Client struct {
	seeds []string
	where *places
	conns map[string]*link
	buf   []byte

	// Moved, Again and Broken count what the client met.
	Moved, Again, Broken int
}

type link struct {
	conn net.Conn
	r    *bufio.Reader
}

// places is where each slot was last seen, shared by all clients of a run.
type places struct {
	mu sync.RWMutex
	at [slots.Count]string
}

func (p *places) of(slot uint16) string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.at[slot]
}

func (p *places) set(slot uint16, at string) {
	p.mu.Lock()
	p.at[slot] = at
	p.mu.Unlock()
}

// Dial makes clients that know of the given shards.
func Dial(count int, seeds ...string) []*Client {
	where := &places{}
	clients := make([]*Client, count)
	for i := range clients {
		clients[i] = &Client{seeds: seeds, where: where, conns: map[string]*link{}}
	}
	return clients
}

// Close ends its connections.
func (c *Client) Close() {
	for _, l := range c.conns {
		_ = l.conn.Close()
	}
	c.conns = map[string]*link{}
}

// ErrUnknown says that a request may have been done or not.
var ErrUnknown = errors.New("no answer came")

const answerLimit = 20 * time.Second

func (c *Client) to(at string) (*link, error) {
	if l := c.conns[at]; l != nil {
		return l, nil
	}
	conn, err := net.DialTimeout("tcp4", at, time.Second)
	if err != nil {
		return nil, err
	}
	l := &link{conn, bufio.NewReader(conn)}
	c.conns[at] = l
	return l, nil
}

func (c *Client) drop(at string) {
	if l := c.conns[at]; l != nil {
		_ = l.conn.Close()
		delete(c.conns, at)
	}
	c.Broken++
}

// Do asks for one thing about one key and follows wherever it is sent.
func (c *Client) Do(key string, words ...string) (resp.Value, error) {
	args := make([][]byte, len(words))
	for i, word := range words {
		args[i] = []byte(word)
	}
	c.buf = resp.Encode(c.buf[:0], args...)
	slot := slots.Of([]byte(key))
	until := time.Now().Add(answerLimit)
	ask := ""
	for try := 0; ; try++ {
		if time.Now().After(until) {
			return resp.Value{}, fmt.Errorf("nobody served slot %d for %s", slot, answerLimit)
		}
		at, asking := ask, ask != ""
		if ask = ""; !asking {
			at = c.where.of(slot)
		}
		if at == "" {
			at = c.seeds[try%len(c.seeds)]
		}
		l, err := c.to(at)
		if err != nil {
			// It was not asked, so it is safe to ask somebody else.
			c.Broken++
			c.where.set(slot, "")
			time.Sleep(2 * time.Millisecond)
			continue
		}
		_ = l.conn.SetDeadline(time.Now().Add(answerLimit))
		send := c.buf
		if asking {
			send = append(resp.Encode(nil, []byte("ASKING")), c.buf...)
		}
		if _, err := l.conn.Write(send); err != nil {
			c.drop(at)
			c.where.set(slot, "")
			return resp.Value{}, ErrUnknown
		}
		value, err := resp.Parse(l.r)
		if err == nil && asking {
			value, err = resp.Parse(l.r)
		}
		if err != nil {
			c.drop(at)
			c.where.set(slot, "")
			return resp.Value{}, ErrUnknown
		}
		if value.Kind != '-' {
			if try > 0 && !asking {
				c.where.set(slot, at)
			}
			return value, nil
		}
		word, rest, _ := strings.Cut(value.Text, " ")
		switch word {
		case "MOVED":
			c.Moved++
			if _, to, ok := strings.Cut(rest, " "); ok {
				c.where.set(slot, to)
			}
		case "ASK":
			// This key has gone and the slot has not: it is asked for there once.
			c.Moved++
			_, ask, _ = strings.Cut(rest, " ")
		case "TRYAGAIN", "CLUSTERDOWN", "LOADING":
			c.Again++
			time.Sleep(time.Millisecond)
		default:
			return value, value.Err()
		}
	}
}

func atoi(text string) int64 {
	n, _ := strconv.ParseInt(text, 10, 64)
	return n
}
