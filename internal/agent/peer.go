package agent

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// Shards speak to one another on a port of their own. Whoever is asked first
// sends a random challenge, and every message after it carries a MAC over that
// challenge made with the cluster's secret, so that nobody else is heard and
// nothing heard before counts again.

const (
	opOffer  = "offer"
	opFollow = "follow"
	opMap    = "map"
)

type peerQuestion struct {
	Op      string `json:"op"`
	Cluster string `json:"cluster"`
	From    string `json:"from"`
	To      string `json:"to"`

	Split  string        `json:"split,omitempty"`
	Offset int64         `json:"offset,omitempty"`
	Map    *slots.Shared `json:"map,omitempty"`
}

type peerAnswer struct {
	Error string        `json:"error,omitempty"`
	Offer *offerAnswer  `json:"offer,omitempty"`
	Map   *slots.Shared `json:"map,omitempty"`
}

type offerAnswer struct {
	Taken bool   `json:"taken"`
	Why   string `json:"why,omitempty"`
	// Where the child's time went, in microseconds.
	Reached  int64 `json:"reached,omitempty"`
	Promoted int64 `json:"promoted,omitempty"`
	Written  int64 `json:"written,omitempty"`
}

const maxFrame = 4 << 20

func mac(secret, side string, challenge, data []byte) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	_, _ = io.WriteString(h, side)
	_, _ = h.Write(challenge)
	_, _ = h.Write(data)
	return h.Sum(nil)
}

func writeFrame(w io.Writer, secret, side string, challenge []byte, message any) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(data)))
	frame = append(append(frame, data...), mac(secret, side, challenge, data)...)
	_, err = w.Write(frame)
	return err
}

func readFrame(r io.Reader, secret, side string, challenge []byte, message any) error {
	var size [4]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n > maxFrame {
		return errors.New("a message is too long")
	}
	data := make([]byte, int(n)+sha256.Size)
	if _, err := io.ReadFull(r, data); err != nil {
		return err
	}
	data, sum := data[:n], data[n:]
	if !hmac.Equal(sum, mac(secret, side, challenge, data)) {
		return errors.New("a message is not from this cluster")
	}
	return json.Unmarshal(data, message)
}

// refusal is what another shard says when it does not do what it is asked.
type refusal string

func (r refusal) Error() string { return string(r) }

// link is a connection to another shard on which one question can be asked.
type link struct {
	net.Conn
	to        slots.Node
	challenge []byte
}

// open connects to another shard.
func (a *Agent) open(to slots.Node) (*link, error) {
	conn, err := net.DialTimeout("tcp4", net.JoinHostPort(to.Address, fmt.Sprint(to.Peer)), 2*time.Second)
	if err != nil {
		return nil, err
	}
	l := &link{conn, to, make([]byte, 16)}
	_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
	if _, err := io.ReadFull(conn, l.challenge); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("%s at %s: %w", to.Machine, to.Address, err)
	}
	return l, nil
}

// put puts the question. The connection stays open: after a question to follow
// it carries the server's stream.
func (a *Agent) put(l *link, q peerQuestion, answer *peerAnswer) error {
	a.mu.Lock()
	secret := a.config.Secret
	q.Cluster, q.From, q.To = a.config.Cluster, a.self.Machine, l.to.Machine
	a.mu.Unlock()
	_ = l.SetDeadline(time.Now().Add(4 * time.Second))
	err := writeFrame(l, secret, "ask", l.challenge, q)
	if err == nil {
		err = readFrame(l, secret, "answer", l.challenge, answer)
	}
	if err == nil && answer.Error != "" {
		err = refusal(answer.Error)
	}
	if err != nil {
		_ = l.Close()
		return fmt.Errorf("%s at %s: %w", l.to.Machine, l.to.Address, err)
	}
	_ = l.SetDeadline(time.Time{})
	return nil
}

// ask opens a connection to another shard and puts one question.
func (a *Agent) ask(to slots.Node, q peerQuestion, answer *peerAnswer) (net.Conn, error) {
	l, err := a.open(to)
	if err != nil {
		return nil, err
	}
	return l.Conn, a.put(l, q, answer)
}

// offer asks the child to take the slots, the first time on the connection that
// was opened while they were still served.
func (a *Agent) offer(s *split) (offerAnswer, error) {
	l, err := s.link, error(nil)
	if s.link = nil; l == nil {
		l, err = a.open(s.other)
	}
	if err != nil {
		return offerAnswer{}, err
	}
	var answer peerAnswer
	if err := a.put(l, peerQuestion{Op: opOffer, Split: s.plan.ID, Offset: s.offset}, &answer); err != nil {
		return offerAnswer{}, err
	}
	_ = l.Close()
	if answer.Offer == nil {
		return offerAnswer{}, errors.New("an answer without an answer")
	}
	return *answer.Offer, nil
}

func (a *Agent) servePeer(conn net.Conn) {
	defer conn.Close()
	defer context.AfterFunc(a.ctx, func() { _ = conn.Close() })()
	a.mu.Lock()
	secret, cluster, machine := a.config.Secret, a.config.Cluster, a.self.Machine
	a.mu.Unlock()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	challenge := make([]byte, 16)
	if _, err := rand.Read(challenge); err != nil {
		return
	}
	if _, err := conn.Write(challenge); err != nil {
		return
	}
	var q peerQuestion
	if err := readFrame(conn, secret, "ask", challenge, &q); err != nil {
		return
	}
	say := func(answer peerAnswer) error { return writeFrame(conn, secret, "answer", challenge, answer) }
	if q.Cluster != cluster || q.To != machine {
		_ = say(peerAnswer{Error: "this is " + machine + " of cluster " + cluster})
		return
	}
	switch q.Op {
	case opOffer:
		_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
		answer := a.offered(q)
		_ = say(peerAnswer{Offer: &answer})
	case opMap:
		if q.Map != nil {
			a.merge(*q.Map)
		}
		a.mu.Lock()
		shared := a.who.Share()
		a.mu.Unlock()
		_ = say(peerAnswer{Map: &shared})
	case opFollow:
		a.mu.Lock()
		known := a.plan != nil && a.plan.ID == q.Split || a.split != nil && !a.split.child && a.split.plan.ID == q.Split
		if known {
			a.links[conn] = q.Split
		}
		a.mu.Unlock()
		defer func() {
			a.mu.Lock()
			delete(a.links, conn)
			a.mu.Unlock()
		}()
		if !known {
			_ = say(peerAnswer{Error: "no split " + q.Split + " here"})
			return
		}
		server, err := valkey.DialRaw(a.server, time.Second)
		if err != nil {
			_ = say(peerAnswer{Error: err.Error()})
			return
		}
		defer server.Close()
		if say(peerAnswer{}) != nil {
			return
		}
		_ = conn.SetDeadline(time.Time{})
		go func() { _, _ = io.Copy(server, conn); _ = server.Close() }()
		_, _ = io.Copy(conn, server)
	default:
		_ = say(peerAnswer{Error: "no such question"})
	}
}

// merge takes in another shard's map.
func (a *Agent) merge(told slots.Shared) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.role == Starting || a.role == CopyRole {
		return
	}
	if a.who.Merge(told, a.self.Machine) {
		a.rebuildLocked()
	}
}

// push tells every other shard the map now, each on its own time.
func (a *Agent) push() {
	a.mu.Lock()
	if a.role != OwnerRole {
		a.mu.Unlock()
		return
	}
	shared, self := a.who.Share(), a.self.Machine
	a.mu.Unlock()
	for _, node := range shared.Nodes {
		if node.Machine == self || node.Address == "" {
			continue
		}
		go func() {
			var answer peerAnswer
			conn, err := a.ask(node, peerQuestion{Op: opMap, Map: &shared}, &answer)
			if err != nil {
				return
			}
			_ = conn.Close()
			if answer.Map != nil {
				a.merge(*answer.Map)
			}
		}()
	}
}

// gossip has the shards agree on the map in the end, whatever was lost.
func (a *Agent) gossip() {
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-time.After(2 * time.Second):
			a.push()
		}
	}
}
