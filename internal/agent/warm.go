package agent

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"sync"
	"time"

	"planarian/internal/resp"
	"planarian/internal/slots"
	"planarian/internal/valkey"
)

// warmUp gets a copy ready for its first clients. Its memory is the parent's
// until it is written to, and each page costs a fault and a copy the first
// time. With all clients coming in the same millisecond that would be the
// longest wait of the whole split, so the copy goes through it beforehand,
// while the parent still serves: as many clients as the parent had come and go,
// and the newest reads of the slots that are to move are done once more.
func (a *Agent) warmUp(sessions int, moving slots.Set) time.Duration {
	from := time.Now()
	a.mu.Lock()
	at := net.JoinHostPort("127.0.0.1", fmt.Sprint(a.self.Port))
	if a.config.Address != "" {
		at = net.JoinHostPort(a.config.Address, fmt.Sprint(a.self.Port))
	}
	a.mu.Unlock()

	// Every client says enough to fill its buffers on the way there and back,
	// and none leaves before the last has come.
	ping := resp.Encode(nil, []byte("PING"), bytes.Repeat([]byte("w"), laneBuffer))
	var come, gone sync.WaitGroup
	for range min(max(sessions, 4), 128) {
		come.Add(1)
		gone.Add(1)
		go func() {
			defer gone.Done()
			conn, err := net.DialTimeout("tcp4", at, time.Second)
			if err == nil {
				_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
				if _, err = conn.Write(ping); err == nil {
					_, _ = resp.Parse(bufio.NewReader(conn))
				}
			}
			come.Done()
			come.Wait()
			if err == nil {
				_ = conn.Close()
			}
		}()
	}

	// The newest reads, from what the parent had recorded.
	if conn, err := valkey.Dial(a.server, time.Second); err == nil {
		all, known := a.recorder.requests(), *a.commands.Load()
		var batch [][]string
		var c resp.Command
		var name [32]byte
		done := 0
		for i := len(all) - 1; i >= 0 && done < 5000 && time.Since(from) < 300*time.Millisecond; i-- {
			if !moving.Has(all[i].Slot) || resp.ReadCommand(bufio.NewReader(bytes.NewReader(all[i].Raw)), &c) != nil {
				continue
			}
			if s := known[string(c.Name(name[:0]))]; s == nil || !s.readonly || s.blocking {
				continue
			}
			words := make([]string, len(c.Args))
			for j, arg := range c.Args {
				words[j] = string(arg)
			}
			batch = append(batch, words)
			done++
			if len(batch) == 200 {
				if _, err := conn.Pipe(batch); err != nil {
					break
				}
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			_, _ = conn.Pipe(batch)
		}
		_ = conn.Close()
	}
	gone.Wait()
	return time.Since(from)
}
