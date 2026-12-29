package judge

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"planarian/internal/resp"
	"planarian/internal/slots"
)

func sortDurations(took []time.Duration) { slices.Sort(took) }

// Fill writes keys until there are so many, over a few pipelined connections.
// Key i is name:i and its value is made of `value` bytes.
func Fill(ctx context.Context, seed, name string, keys, value int) error {
	const pipes, batch = 8, 200
	var wait sync.WaitGroup
	errs := make(chan error, pipes)
	for pipe := range pipes {
		wait.Add(1)
		go func() {
			defer wait.Done()
			client := Dial(1, seed)[0]
			defer client.Close()
			data := make([]byte, value)
			random := rand.New(rand.NewPCG(uint64(pipe), 1))
			for i := pipe; i < keys && ctx.Err() == nil; {
				// One batch of one shard's keys, as they come.
				l, err := client.to(seed)
				if err != nil {
					errs <- err
					return
				}
				buf := client.buf[:0]
				n := 0
				for ; n < batch && i < keys; i, n = i+pipes, n+1 {
					// Half of it is random, so that it is not all one page.
					for j := range data {
						if j%2 == 0 {
							data[j] = byte('a' + random.IntN(26))
						} else {
							data[j] = 'x'
						}
					}
					buf = resp.Encode(buf, []byte("SET"), fmt.Appendf(nil, "%s:%d", name, i), data)
				}
				client.buf = buf
				_ = l.conn.SetDeadline(time.Now().Add(20 * time.Second))
				if _, err := l.conn.Write(buf); err != nil {
					errs <- err
					return
				}
				for range n {
					value, err := resp.Parse(l.r)
					if err == nil {
						err = value.Err()
					}
					if err != nil {
						errs <- err
						return
					}
				}
			}
		}()
	}
	wait.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return ctx.Err()
	}
}

// Pressure is a load of clients that send as fast as answers come, to see how
// much a cluster can do. It judges nothing.
type Pressure struct {
	Done   atomic.Int64
	Errors atomic.Int64
	Moved  atomic.Int64
	wait   sync.WaitGroup
	cancel context.CancelFunc
}

// Press starts it: so many connections, each with so many requests under way.
func Press(seed, name string, keys, value, connections, depth int, reads float64) *Pressure {
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pressure{cancel: cancel}
	where := &places{}
	for i := range connections {
		p.wait.Add(1)
		go func() {
			defer p.wait.Done()
			p.run(ctx, uint64(i), where, seed, name, keys, value, depth, reads)
		}()
	}
	return p
}

// Stop ends it.
func (p *Pressure) Stop() { p.cancel(); p.wait.Wait() }

func (p *Pressure) run(ctx context.Context, id uint64, where *places, seed, name string, keys, value, depth int, reads float64) {
	random := rand.New(rand.NewPCG(id, 7))
	conns := map[string]*link{}
	defer func() {
		for _, l := range conns {
			_ = l.conn.Close()
		}
	}()
	data := []byte(strings.Repeat("v", value))
	type batch struct {
		buf   []byte
		slots []uint16
	}
	batches := map[string]*batch{}
	for ctx.Err() == nil {
		for _, b := range batches {
			b.buf, b.slots = b.buf[:0], b.slots[:0]
		}
		for range depth {
			key := fmt.Appendf(nil, "%s:%d", name, random.IntN(keys))
			slot := slots.Of(key)
			at := where.of(slot)
			if at == "" {
				at = seed
			}
			b := batches[at]
			if b == nil {
				b = &batch{}
				batches[at] = b
			}
			if random.Float64() < reads {
				b.buf = resp.Encode(b.buf, []byte("GET"), key)
			} else {
				b.buf = resp.Encode(b.buf, []byte("SET"), key, data)
			}
			b.slots = append(b.slots, slot)
		}
		for at, b := range batches {
			if len(b.slots) == 0 {
				continue
			}
			l := conns[at]
			if l == nil {
				conn, err := net.DialTimeout("tcp4", at, time.Second)
				if err != nil {
					p.Errors.Add(1)
					time.Sleep(5 * time.Millisecond)
					continue
				}
				l = &link{conn, bufio.NewReaderSize(conn, 64<<10)}
				conns[at] = l
			}
			_ = l.conn.SetDeadline(time.Now().Add(20 * time.Second))
			if _, err := l.conn.Write(b.buf); err != nil {
				p.Errors.Add(1)
				_ = l.conn.Close()
				delete(conns, at)
			}
		}
		for at, b := range batches {
			l := conns[at]
			if len(b.slots) == 0 || l == nil {
				continue
			}
			for _, slot := range b.slots {
				value, err := resp.Parse(l.r)
				if err != nil {
					p.Errors.Add(1)
					_ = l.conn.Close()
					delete(conns, at)
					break
				}
				if value.Kind != '-' {
					p.Done.Add(1)
					continue
				}
				word, rest, _ := strings.Cut(value.Text, " ")
				if _, to, ok := strings.Cut(rest, " "); ok && word == "MOVED" {
					p.Moved.Add(1)
					where.set(slot, to)
				} else if word != "TRYAGAIN" && word != "CLUSTERDOWN" {
					p.Errors.Add(1)
				}
			}
		}
	}
}
