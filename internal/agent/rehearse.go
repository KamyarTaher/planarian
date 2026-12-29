package agent

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"sort"
	"sync"
	"time"

	"planarian/internal/resp"
	"planarian/internal/slots"
)

// A rehearsal takes two copies of the shard, on a network of their own that
// nobody else is on. One plays the shard, with its data as it was. The other
// plays the clients: it has the newest requests in its memory, as the shard
// recorded them, and sends them to the first: in one go to see how much it can
// take, and at the pace at which they came to see how long each waits.

// Trial is what the copy that plays the clients is asked.
type Trial struct {
	// At is where the copy that plays the shard is.
	At string `json:"at"`
	// Slots limits it to the requests a half of the shard would get; all when
	// it is empty.
	Slots slots.Set `json:"slots"`
	// Millis is how long each part goes on: once to warm up, once as fast as
	// it can, once at the pace.
	Millis int `json:"millis"`
	// Pace is how many times faster than recorded the second part goes.
	Pace float64 `json:"pace"`
}

// Outcome is what came of it.
type Outcome struct {
	Clients  int `json:"clients"`
	Recorded int `json:"recorded"`
	// Seconds is how long the recording is, PerSecond how many requests a
	// second it had.
	Seconds   float64 `json:"seconds"`
	PerSecond float64 `json:"perSecond"`
	// Most is how many a second the copy did when nothing held it back.
	Most float64 `json:"most"`
	// Paced says how it went at the asked pace; Late counts the requests that
	// began more than a millisecond after their time, Errors those that the
	// copy did not serve.
	Paced  Latency `json:"paced"`
	Late   int     `json:"late"`
	Errors int     `json:"errors"`
}

// Latency is how long requests took, in microseconds.
type Latency struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50"`
	P90   float64 `json:"p90"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
}

func latencyOf(took []time.Duration) Latency {
	if len(took) == 0 {
		return Latency{}
	}
	slices.Sort(took)
	at := func(share float64) float64 {
		return float64(took[min(int(share*float64(len(took))), len(took)-1)].Nanoseconds()) / 1000
	}
	return Latency{Count: len(took), P50: at(0.50), P90: at(0.90), P99: at(0.99), Max: at(1)}
}

// readyToRehearseLocked lets the copy's server go on as nobody's.
func (a *Agent) readyToRehearseLocked() {
	for _, words := range [][]string{{"CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes"}, {"CLIENT", "UNPAUSE"}} {
		if _, err := a.ctl.Do(words...); err != nil {
			a.why = "it cannot be tried: " + err.Error()
			return
		}
	}
	aux, err := a.dialServer()
	if err != nil {
		a.why = "it cannot be tried: " + err.Error()
		return
	}
	a.aux = aux
	a.recorder.on.Store(false)
	a.rehearsing = true
}

// Perform has this copy play the shard: it serves whoever comes.
func (a *Agent) Perform() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.rehearsing {
		return errors.New("this machine is not there to be tried: " + a.why)
	}
	// It may have been given processors since it was captured.
	runtime.SetDefaultGOMAXPROCS()
	t := &table{places: &places{address: []string{net.JoinHostPort(a.self.Address, fmt.Sprint(a.self.Port))}}}
	for slot := range t.verdict {
		t.verdict[slot] = serve
	}
	a.gate.set(t)
	a.performing = true
	return nil
}

// Rehearse has this copy play the clients.
func (a *Agent) Rehearse(trial Trial) (Outcome, error) {
	a.mu.Lock()
	ready, why := a.rehearsing, a.why
	a.mu.Unlock()
	if !ready {
		return Outcome{}, errors.New("this machine is not there to be tried: " + why)
	}
	runtime.SetDefaultGOMAXPROCS()
	if trial.Millis <= 0 {
		trial.Millis = 1500
	}
	if trial.Pace <= 0 {
		trial.Pace = 1
	}
	all := a.recorder.requests()
	byClient := map[uint32][]request{}
	count := 0
	for _, one := range all {
		if trial.Slots.Empty() || trial.Slots.Has(one.Slot) {
			byClient[one.Session] = append(byClient[one.Session], one)
			count++
		}
	}
	if count < 100 {
		return Outcome{}, fmt.Errorf("only %d requests were recorded, which says nothing", count)
	}
	var clients [][]request
	for _, list := range byClient {
		clients = append(clients, list)
	}
	sort.Slice(clients, func(i, j int) bool { return clients[i][0].At < clients[j][0].At })
	long := all[len(all)-1].At - all[0].At
	out := Outcome{
		Clients: len(clients), Recorded: count, Seconds: long.Seconds(), PerSecond: float64(count) / long.Seconds(),
	}
	at := trial.At
	limit := time.Duration(trial.Millis) * time.Millisecond

	// The first time is not counted: a copy that has just begun has to fetch
	// its memory page by page, which says nothing of the shard.
	if _, _, _, err := replay(at, clients, limit, 0, 0); err != nil {
		return out, err
	}
	// Then as fast as it can.
	_, done, failed, err := replay(at, clients, limit, 0, 0)
	if err != nil {
		return out, err
	}
	out.Most = float64(done) / limit.Seconds()
	out.Errors += failed
	// And at the pace they came.
	took, _, failed, err := replay(at, clients, limit, trial.Pace, all[0].At)
	if err != nil {
		return out, err
	}
	out.Errors += failed
	out.Paced = latencyOf(took.all)
	out.Late = took.late
	return out, nil
}

// notServed says whether an answer is about the copy. Other errors are the
// application's own business: the request may well have got the same one the
// first time.
func notServed(answer []byte) bool {
	for _, word := range []string{"-MOVED ", "-CLUSTERDOWN ", "-TRYAGAIN ", "-LOADING ", "-READONLY ", "-ERR the server does not say"} {
		if bytes.HasPrefix(answer, []byte(word)) {
			return true
		}
	}
	return false
}

type taken struct {
	all  []time.Duration
	late int
}

// replay sends each client's requests over a connection of its own, in their
// order, again and again until the time is over: as fast as the answers come,
// or each at its time.
func replay(at string, clients [][]request, limit time.Duration, pace float64, origin time.Duration) (taken, int, int, error) {
	var (
		mu     sync.Mutex
		out    taken
		total  int
		failed int
		wait   sync.WaitGroup
		first  error
	)
	start := time.Now().Add(20 * time.Millisecond)
	for _, list := range clients {
		wait.Add(1)
		go func() {
			defer wait.Done()
			took, late, done, wrong, err := replayOne(at, list, start, limit, pace, origin)
			mu.Lock()
			defer mu.Unlock()
			out.all = append(out.all, took...)
			out.late += late
			total += done
			failed += wrong
			if first == nil {
				first = err
			}
		}()
	}
	wait.Wait()
	return out, total, failed, first
}

func replayOne(at string, list []request, start time.Time, limit time.Duration, pace float64, origin time.Duration) (took []time.Duration, late, done, failed int, err error) {
	conn, err := net.DialTimeout("tcp4", at, time.Second)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	defer conn.Close()
	r := resp.Reader{R: bufio.NewReader(conn)}
	var buf []byte
	time.Sleep(time.Until(start))
	for i := 0; ; i++ {
		one := list[i%len(list)]
		began := time.Now()
		if pace > 0 {
			if i == len(list) {
				return took, late, done, failed, nil
			}
			due := start.Add(time.Duration(float64(one.At-origin) / pace))
			if due.Sub(start) > limit {
				return took, late, done, failed, nil
			}
			if ahead := time.Until(due); ahead > 0 {
				time.Sleep(ahead)
			} else if ahead < -time.Millisecond {
				late++
			}
			// It counts from when it was due, so that a slow answer is not
			// hidden by the requests it kept waiting.
			began = due
		} else if began.Sub(start) > limit {
			return took, late, done, failed, nil
		}
		if _, err := conn.Write(one.Raw); err != nil {
			return took, late, done, failed, err
		}
		if buf, err = r.Next(buf[:0]); err != nil {
			return took, late, done, failed, err
		}
		if notServed(buf) {
			failed++
		}
		if pace > 0 {
			took = append(took, time.Since(began))
		}
		done++
	}
}
