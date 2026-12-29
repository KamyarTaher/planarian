package agent

import (
	"errors"
	"net"
	"os"
	"sync"
	"time"
)

// sink writes to a client. What the client does not take at once is kept in
// memory and written by a goroutine, so that the session goes on: a client may
// send a long pipeline and read nothing before all of it is out, and a hand-over
// must not wait for one that has fallen asleep.
//
// Once the client is gone its answers are thrown away, but still read from the
// server, so that every request is seen to end.
type sink struct {
	to net.Conn

	mu sync.Mutex
	// late is what the client has not taken yet, size how much that is. There is
	// something as long as helped is not nil; it is closed when all is written.
	late   [][]byte
	size   int
	helped chan struct{}
	gone   bool
}

const (
	takesAtOnce = 5 * time.Millisecond
	lateChunk   = 64 << 10
	// A client that lets this much pile up is cut off.
	mostLate = 256 << 20
)

func (k *sink) Write(data []byte) (int, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.gone {
		return len(data), nil
	}
	if k.helped != nil {
		k.keepLocked(data)
		return len(data), nil
	}
	_ = k.to.SetWriteDeadline(time.Now().Add(takesAtOnce))
	n, err := k.to.Write(data)
	switch {
	case err == nil:
	case errors.Is(err, os.ErrDeadlineExceeded):
		k.helped = make(chan struct{})
		k.keepLocked(data[n:])
		go k.help()
	default:
		k.gone = true
	}
	return len(data), nil
}

func (k *sink) keepLocked(data []byte) {
	if k.size+len(data) > mostLate {
		k.gone = true
		_ = k.to.Close()
		return
	}
	k.size += len(data)
	if last := len(k.late) - 1; last >= 0 && len(k.late[last])+len(data) <= cap(k.late[last]) {
		k.late[last] = append(k.late[last], data...)
		return
	}
	k.late = append(k.late, append(make([]byte, 0, max(lateChunk, len(data))), data...))
}

// help writes what is late until nothing is.
func (k *sink) help() {
	_ = k.to.SetWriteDeadline(time.Time{})
	for {
		k.mu.Lock()
		if k.gone || len(k.late) == 0 {
			k.late, k.size = nil, 0
			close(k.helped)
			k.helped = nil
			k.mu.Unlock()
			return
		}
		next := k.late[0]
		k.late[0], k.late = nil, k.late[1:]
		k.mu.Unlock()
		_, err := k.to.Write(next)
		k.mu.Lock()
		k.size -= len(next)
		k.gone = k.gone || err != nil
		k.mu.Unlock()
	}
}

func (k *sink) isGone() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.gone
}

// rest waits until the client has taken everything, it is gone, or stop says
// that it no longer matters.
func (k *sink) rest(limit time.Duration, stop <-chan struct{}) {
	k.mu.Lock()
	helped := k.helped
	k.mu.Unlock()
	if helped == nil {
		return
	}
	select {
	case <-helped:
	case <-stop:
	case <-time.After(limit):
	}
}
