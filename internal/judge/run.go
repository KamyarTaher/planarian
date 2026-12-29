package judge

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"planarian/internal/resp"
)

// Work is what the clients do.
type Work struct {
	Clients int           `json:"clients"`
	Keys    int           `json:"keys"`
	Time    time.Duration `json:"time"`
	// Value is how many bytes are written at a time.
	Value int `json:"value"`
	// Rate limits each client to so many requests a second; none when 0.
	Rate float64 `json:"rate"`
	// Name sets this run's keys apart from another's.
	Name string `json:"name"`
}

// Bucket is one step of a run's course.
type Bucket struct {
	Done int `json:"done"`
	// Longest is the longest answer that came in it, in microseconds.
	Longest int64 `json:"longestMicros"`
}

// BucketTime is how long a step is.
const BucketTime = 10 * time.Millisecond

// Verdict is what the judge says. Unknown are the writes and additions without
// an answer. A read without one proves nothing, and is not counted at all.
type Verdict struct {
	Requests int     `json:"requests"`
	Writes   int     `json:"writes"`
	Reads    int     `json:"reads"`
	Adds     int     `json:"adds"`
	Unknown  int     `json:"unknown"`
	Errors   int     `json:"errors"`
	Moved    int     `json:"moved"`
	Again    int     `json:"tryAgain"`
	Broken   int     `json:"broken"`
	Seconds  float64 `json:"seconds"`
	// Longest is the longest that any request waited, P50 and P99 what half
	// and all but a hundredth of them waited at most, in microseconds.
	Longest int64    `json:"longestMicros"`
	P50     int64    `json:"p50Micros"`
	P99     int64    `json:"p99Micros"`
	Start   int64    `json:"startUnixMicros"`
	Course  []Bucket `json:"course,omitempty"`
	Faults  []Fault  `json:"faults"`
	Error   string   `json:"error,omitempty"`
}

// OK says that nothing is wrong.
func (v Verdict) OK() bool { return len(v.Faults) == 0 && v.Errors == 0 }

func (v Verdict) String() string {
	verdict := "every answer fits one order"
	if !v.OK() {
		verdict = fmt.Sprintf("%d FAULTS, %d errors", len(v.Faults), v.Errors)
	}
	return fmt.Sprintf("%d requests in %.1f s (%d writes, %d reads, %d additions), %d sent on, %d without an answer, longest wait %.1f ms: %s",
		v.Requests, v.Seconds, v.Writes, v.Reads, v.Adds, v.Moved, v.Unknown, float64(v.Longest)/1000, verdict)
}

// Live is a look at a run while it goes on.
type Live struct {
	mu    sync.Mutex
	lanes []*lane
	base  time.Time
}

// lane is what one client has written down so far.
type lane struct {
	mu   sync.Mutex
	ops  []Op
	open *Op
}

func (l *lane) begin(op Op) { l.mu.Lock(); l.open = &op; l.mu.Unlock() }

func (l *lane) end(op *Op) {
	l.mu.Lock()
	if op != nil {
		l.ops = append(l.ops, *op)
	}
	l.open = nil
	l.mu.Unlock()
}

// Since is every answer that came after a moment of the run, and the moment of
// this look, for the next one.
func (v *Live) Since(from int64) (ops []Op, now int64) {
	v.mu.Lock()
	lanes, base := v.lanes, v.base
	v.mu.Unlock()
	now = int64(time.Since(base))
	for _, l := range lanes {
		l.mu.Lock()
		for i := len(l.ops) - 1; i >= 0 && (l.ops[i].End >= from || l.ops[i].End == Never); i-- {
			if l.ops[i].End < now {
				ops = append(ops, l.ops[i])
			}
		}
		if l.open != nil {
			// It waits still; it has waited that long already.
			ops = append(ops, Op{Kind: l.open.Kind, Start: l.open.Start, End: Never})
		}
		l.mu.Unlock()
	}
	return ops, now
}

// Judge says whether all answers so far fit one order.
func (v *Live) Judge() (requests int, faults []Fault) {
	v.mu.Lock()
	lanes := v.lanes
	v.mu.Unlock()
	var all, open []Op
	// Who is still waiting is taken first: whatever is read of it later is then
	// known to have been asked for.
	for _, l := range lanes {
		l.mu.Lock()
		if l.open != nil {
			op := *l.open
			op.End = Never
			open = append(open, op)
		}
		all = append(all, l.ops...)
		l.mu.Unlock()
	}
	known := map[int64]bool{}
	for _, op := range all {
		if op.Kind == Write {
			known[op.Value] = true
		}
	}
	for _, op := range open {
		if op.Kind == Write && known[op.Value] {
			continue
		}
		all = append(all, op)
	}
	// An answer about a write that began after its client was looked at is left
	// for the next look.
	for _, op := range all {
		if op.Kind == Write {
			known[op.Value] = true
		}
	}
	fit := all[:0]
	for _, op := range all {
		if op.Kind == Read && op.Value != 0 && !known[op.Value] {
			continue
		}
		fit = append(fit, op)
	}
	return len(fit), checkSoFar(fit)
}

// Run lets the clients work until the time is over or the context ends, reads
// every key once more, and judges.
func Run(ctx context.Context, clients []*Client, work Work) Verdict {
	return RunLive(ctx, clients, work, &Live{})
}

// RunLive is Run with a look at it while it goes on.
func RunLive(ctx context.Context, clients []*Client, work Work, live *Live) Verdict {
	if work.Keys <= 0 {
		work.Keys = 200
	}
	pad := strings.Repeat("x", max(work.Value-20, 0))
	base := time.Now()
	stop := base.Add(work.Time)
	var (
		mu       sync.Mutex
		all      []Op
		errs     atomic.Int64
		firstErr atomic.Value
		wait     sync.WaitGroup
	)
	now := func() int64 { return int64(time.Since(base)) }
	fail := func(err error) {
		errs.Add(1)
		firstErr.CompareAndSwap(nil, err.Error())
	}
	name := func(kind string, key int) string { return fmt.Sprintf("%s:%s:%d", work.Name, kind, key) }
	live.mu.Lock()
	live.base, live.lanes = base, make([]*lane, len(clients))
	for id := range clients {
		live.lanes[id] = &lane{}
	}
	live.mu.Unlock()
	for id, client := range clients {
		wait.Add(1)
		go func() {
			defer wait.Done()
			random := rand.New(rand.NewPCG(uint64(id), uint64(base.UnixNano())))
			notes := live.lanes[id]
			next := base
			for n := int64(1); time.Now().Before(stop) && ctx.Err() == nil; n++ {
				if work.Rate > 0 {
					next = next.Add(time.Duration(random.ExpFloat64() / work.Rate * float64(time.Second)))
					time.Sleep(time.Until(next))
				}
				key := random.IntN(work.Keys)
				op := Op{Key: int32(key), Client: int32(id), Start: now()}
				switch dice := random.IntN(10); {
				case dice < 4:
					op.Kind, op.Value = Write, int64(id+1)<<40|n
					notes.begin(op)
					_, err := client.Do(name("r", key), "SET", name("r", key), fmt.Sprintf("%d %s", op.Value, pad))
					op.End = now()
					if err == ErrUnknown {
						op.End = Never
					} else if err != nil {
						fail(err)
						notes.end(nil)
						continue
					}
				case dice < 8:
					op.Kind = Read
					notes.begin(op)
					value, err := client.Do(name("r", key), "GET", name("r", key))
					op.End = now()
					if err != nil {
						if err != ErrUnknown {
							fail(err)
						}
						notes.end(nil)
						continue
					}
					text, _, _ := strings.Cut(value.Text, " ")
					op.Value = atoi(text)
				default:
					op.Kind = Add
					op.Key = int32(key + work.Keys)
					notes.begin(op)
					value, err := client.Do(name("n", key), "INCR", name("n", key))
					op.End = now()
					if err == ErrUnknown {
						op.End = Never
					} else if err != nil {
						fail(err)
						notes.end(nil)
						continue
					}
					op.Value = value.Int
				}
				notes.end(&op)
			}
			mu.Lock()
			all = append(all, notes.ops...)
			mu.Unlock()
		}()
	}
	wait.Wait()
	worked := time.Since(base)

	// What is there at the end counts as one more read of every key. An agent may
	// end during this too: a request without an answer is no error then either,
	// and is made again.
	last := clients[0]
	ask := func(op Op, word, name string) (resp.Value, Op, error) {
		for until := time.Now().Add(answerLimit); ; time.Sleep(2 * time.Millisecond) {
			op.Start = now()
			value, err := last.Do(name, word, name)
			op.End = now()
			if err != ErrUnknown || time.Now().After(until) {
				return value, op, err
			}
			if op.Kind == Add {
				// It may have been done.
				op.End = Never
				all = append(all, op)
			}
		}
	}
	for key := range work.Keys {
		value, op, err := ask(Op{Key: int32(key), Kind: Read}, "GET", name("r", key))
		if err != nil {
			fail(err)
			break
		}
		text, _, _ := strings.Cut(value.Text, " ")
		op.Value = atoi(text)
		all = append(all, op)
	}
	for key := range work.Keys {
		value, op, err := ask(Op{Key: int32(key + work.Keys), Kind: Add}, "INCR", name("n", key))
		if err != nil {
			fail(err)
			break
		}
		op.Value = value.Int
		all = append(all, op)
	}

	v := Verdict{Errors: int(errs.Load()), Seconds: worked.Seconds(), Start: base.UnixMicro()}
	if text, ok := firstErr.Load().(string); ok {
		v.Error = text
	}
	for _, client := range clients {
		v.Moved, v.Again, v.Broken = v.Moved+client.Moved, v.Again+client.Again, v.Broken+client.Broken
	}
	v.Course = make([]Bucket, int(worked/BucketTime)+1)
	var took []time.Duration
	for _, op := range all {
		switch op.Kind {
		case Write:
			v.Writes++
		case Read:
			v.Reads++
		case Add:
			v.Adds++
		}
		if op.End == Never {
			v.Unknown++
			continue
		}
		micros := (op.End - op.Start) / 1000
		took = append(took, time.Duration(op.End-op.Start))
		if at := int(time.Duration(op.End) / BucketTime); at < len(v.Course) {
			v.Course[at].Done++
			v.Course[at].Longest = max(v.Course[at].Longest, micros)
			v.Longest = max(v.Longest, micros)
		}
	}
	v.Requests = len(all)
	if len(took) > 0 {
		sortDurations(took)
		v.P50 = took[len(took)/2].Microseconds()
		v.P99 = took[len(took)*99/100].Microseconds()
	}
	v.Faults = Check(all)
	if v.Faults == nil {
		v.Faults = []Fault{}
	}
	return v
}
