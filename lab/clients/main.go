// clients uses a cluster of planarian's as programs do, through two of Go's
// client libraries: plain commands, a pipeline and a transaction, while the
// cluster is split. Every client counts for itself and compares at the end. It is
// a module of its own, so that planarian does not depend on them.
//
//	clients ADDRESS:PORT SECONDS
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/valkey-io/valkey-go"
)

// library is one client library, as far as this needs it.
type library interface {
	set(ctx context.Context, key, value string) error
	get(ctx context.Context, key string) (string, error)
	incr(ctx context.Context, key string) (int64, error)
	// pipe sets and reads some keys in one go.
	pipe(ctx context.Context, keys []string, value string) error
	// both adds to two keys of one slot in a transaction.
	both(ctx context.Context, one, two string) error
	close()
}

type goRedis struct{ c *redis.ClusterClient }

func (l goRedis) set(ctx context.Context, key, value string) error {
	return l.c.Set(ctx, key, value, 0).Err()
}
func (l goRedis) get(ctx context.Context, key string) (string, error) {
	return l.c.Get(ctx, key).Result()
}
func (l goRedis) incr(ctx context.Context, key string) (int64, error) {
	return l.c.Incr(ctx, key).Result()
}
func (l goRedis) pipe(ctx context.Context, keys []string, value string) error {
	got := make([]*redis.StringCmd, len(keys))
	if _, err := l.c.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, key := range keys {
			p.Set(ctx, key, value, 0)
			got[i] = p.Get(ctx, key)
		}
		return nil
	}); err != nil {
		return err
	}
	for i := range got {
		if got[i].Val() != value {
			return fmt.Errorf("%s is %q in the pipeline that set it to %q", keys[i], got[i].Val(), value)
		}
	}
	return nil
}
func (l goRedis) both(ctx context.Context, one, two string) error {
	_, err := l.c.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Incr(ctx, one)
		p.Incr(ctx, two)
		return nil
	})
	return err
}
func (l goRedis) close() { _ = l.c.Close() }

type valkeyGo struct{ c valkey.Client }

func (l valkeyGo) set(ctx context.Context, key, value string) error {
	return l.c.Do(ctx, l.c.B().Set().Key(key).Value(value).Build()).Error()
}
func (l valkeyGo) get(ctx context.Context, key string) (string, error) {
	return l.c.Do(ctx, l.c.B().Get().Key(key).Build()).ToString()
}
func (l valkeyGo) incr(ctx context.Context, key string) (int64, error) {
	return l.c.Do(ctx, l.c.B().Incr().Key(key).Build()).AsInt64()
}
func (l valkeyGo) pipe(ctx context.Context, keys []string, value string) error {
	var commands valkey.Commands
	for _, key := range keys {
		commands = append(commands, l.c.B().Set().Key(key).Value(value).Build())
	}
	for _, result := range l.c.DoMulti(ctx, commands...) {
		if err := result.Error(); err != nil {
			return err
		}
	}
	for _, key := range keys {
		if got, err := l.get(ctx, key); err != nil || got != value {
			return fmt.Errorf("%s is %q after a pipeline set it to %q: %v", key, got, value, err)
		}
	}
	return nil
}

// both asks again when the slot has moved: on a connection of its own this
// library leaves that to the program, in any cluster.
func (l valkeyGo) both(ctx context.Context, one, two string) (err error) {
	for range 50 {
		err = l.c.Dedicated(func(d valkey.DedicatedClient) error {
			results := d.DoMulti(ctx, d.B().Multi().Build(), d.B().Incr().Key(one).Build(), d.B().Incr().Key(two).Build(), d.B().Exec().Build())
			// The first one that failed says why; EXEC only says that one did.
			for _, result := range results {
				if err := result.Error(); err != nil {
					return err
				}
			}
			return nil
		})
		if err == nil || !strings.HasPrefix(err.Error(), "MOVED ") {
			return err
		}
		// A plain request has the library look where the slot is now.
		_, _ = l.get(ctx, one)
	}
	return err
}
func (l valkeyGo) close() { l.c.Close() }

type report struct {
	Library  string             `json:"library"`
	Requests int                `json:"requests"`
	Errors   int                `json:"errors"`
	Wrong    int                `json:"wrong"`
	Longest  map[string]float64 `json:"longest_ms"`
	Said     []string           `json:"said,omitempty"`
}

func run(name string, l library, seconds int) report {
	defer l.close()
	r := report{Library: name, Longest: map[string]float64{}}
	var mu sync.Mutex
	var wait sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(seconds+20)*time.Second)
	defer cancel()
	until := time.Now().Add(time.Duration(seconds) * time.Second)
	for worker := range 8 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			tag := name + strconv.Itoa(worker)
			counted, paired := map[string]int64{}, 0
			note := func(what string, began time.Time, requests int, err error) bool {
				mu.Lock()
				defer mu.Unlock()
				r.Requests += requests
				r.Longest[what] = max(r.Longest[what], float64(time.Since(began).Microseconds())/1000)
				if err != nil {
					r.Errors++
					if len(r.Said) < 5 {
						r.Said = append(r.Said, what+": "+err.Error())
					}
				}
				return err == nil
			}
			wrong := func(what string) {
				mu.Lock()
				defer mu.Unlock()
				r.Wrong++
				if len(r.Said) < 5 {
					r.Said = append(r.Said, what)
				}
			}
			for i := 0; time.Now().Before(until); i++ {
				key, value := fmt.Sprintf("%s:%d", tag, i%200), strconv.Itoa(i)
				began := time.Now()
				switch i % 4 {
				case 0:
					if note("set and get", began, 1, l.set(ctx, key, value)) {
						began = time.Now()
						if got, err := l.get(ctx, key); note("set and get", began, 1, err) && got != value {
							wrong(fmt.Sprintf("%s is %q, not %q", key, got, value))
						}
					}
				case 1:
					counter := fmt.Sprintf("%s:count:%d", tag, i%50)
					if got, err := l.incr(ctx, counter); note("count", began, 1, err) {
						if counted[counter]++; got != counted[counter] {
							wrong(fmt.Sprintf("%s is %d, not %d", counter, got, counted[counter]))
							counted[counter] = got
						}
					}
				case 2:
					keys := make([]string, 20)
					for j := range keys {
						keys[j] = fmt.Sprintf("%s:pipe:%d", tag, (i+j)%300)
					}
					note("pipeline", began, 40, l.pipe(ctx, keys, value))
				case 3:
					if note("transaction", began, 1, l.both(ctx, "{"+tag+"}:a", "{"+tag+"}:b")) {
						paired++
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
			for _, end := range []string{"a", "b"} {
				if got, err := l.get(ctx, "{"+tag+"}:"+end); err != nil || got != strconv.Itoa(paired) {
					wrong(fmt.Sprintf("%s:%s is %q after %d transactions: %v", tag, end, got, paired, err))
				}
			}
			for counter, want := range counted {
				if got, err := l.get(ctx, counter); err != nil || got != strconv.FormatInt(want, 10) {
					wrong(fmt.Sprintf("%s ends at %q, not %d: %v", counter, got, want, err))
				}
			}
		}()
	}
	wait.Wait()
	return r
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "clients ADDRESS:PORT SECONDS")
		os.Exit(2)
	}
	at := os.Args[1]
	seconds, _ := strconv.Atoi(os.Args[2])
	reports := make([]report, 2)
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		reports[0] = run("go-redis", goRedis{redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{at}})}, seconds)
	}()
	go func() {
		defer wait.Done()
		client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{at}, DisableCache: true})
		if err != nil {
			reports[1] = report{Library: "valkey-go", Errors: 1, Said: []string{err.Error()}}
			return
		}
		reports[1] = run("valkey-go", valkeyGo{client}, seconds)
	}()
	wait.Wait()
	bad := false
	for _, r := range reports {
		text, _ := json.Marshal(r)
		fmt.Println(string(text))
		bad = bad || r.Errors+r.Wrong > 0 || r.Requests == 0
	}
	if bad {
		os.Exit(1)
	}
}
