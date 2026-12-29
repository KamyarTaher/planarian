// planarian makes, watches and splits a Valkey cluster whose shards are Virtax
// machines.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"planarian/internal/judge"
	"planarian/internal/operate"
	"planarian/internal/slots"
	"planarian/internal/virtax"
	"planarian/internal/watch"
)

const usage = `planarian: a Valkey cluster whose shards split in two while they serve

  planarian up                make the cluster's first shard
  planarian status            show the shards
  planarian plan [SHARD]      try on copies whether a shard needs a processor or a split
  planarian split [SHARD]     make two shards of one (the busiest, unless named)
  planarian mend              clear away what a broken-off split left
  planarian down              remove the cluster and all it holds
  planarian fill              write keys
  planarian judge             put clients on the cluster and judge every answer
  planarian watch             the same, on a page that shows the shards as they split

Each command tells its flags with -h. VIRTAX_API and VIRTAX_API_KEY say which
Virtax cluster and who asks, as for vx.
`

type command struct {
	flags *flag.FlagSet
	name  *string
	json  *bool
	wait  *time.Duration
}

func newCommand(name string) *command {
	c := &command{flags: flag.NewFlagSet("planarian "+name, flag.ExitOnError)}
	c.name = c.flags.String("cluster", env("PLANARIAN_CLUSTER", "shop"), "the cluster's `name`")
	c.json = c.flags.Bool("json", false, "answer in JSON")
	c.wait = c.flags.Duration("timeout", 3*time.Minute, "give up after this `time`")
	return c
}

func env(name, otherwise string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return otherwise
}

func (c *command) operator() (*operate.Operator, error) {
	client, err := virtax.Connect(os.Getenv("VIRTAX_API"), os.Getenv("VIRTAX_API_KEY"))
	if err != nil {
		return nil, err
	}
	return &operate.Operator{Virtax: client, Cluster: *c.name, Say: func(format string, words ...any) {
		fmt.Fprintf(os.Stderr, format+"\n", words...)
	}}, nil
}

func (c *command) answer(value any, text string) error {
	if *c.json {
		out := json.NewEncoder(os.Stdout)
		return out.Encode(value)
	}
	if text != "" {
		fmt.Println(strings.TrimRight(text, "\n"))
	}
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	run, ok := map[string]func(context.Context, *command, []string) error{
		"up": up, "status": status, "plan": plan, "split": split, "mend": mend, "down": down, "fill": fill, "judge": judgeIt, "watch": watchIt, "end-agent": endAgent,
	}[os.Args[1]]
	if !ok {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(ctx, newCommand(os.Args[1]), os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "planarian:", err)
		os.Exit(1)
	}
}

func up(ctx context.Context, c *command, args []string) error {
	image := c.flags.String("image", "docker.io/valkey/valkey:9.2.2-alpine", "the server's OCI `image`")
	cpus := c.flags.Uint("cpus", 1, "processors of a shard")
	most := c.flags.Uint("most-cpus", 2, "the most processors a shard may be given later")
	memory := c.flags.Uint64("memory", 512, "`MiB` of memory of a shard")
	backlog := c.flags.String("backlog", "64mb", "how much of the newest writes a shard keeps, for a copy to catch up")
	threads := c.flags.Int("io-threads", 1, "the server's I/O threads")
	aof := c.flags.Bool("append-only", true, "keep an append-only file on the machine's disk")
	tests := c.flags.Bool("for-tests", false, "have the agents obey planarian end-agent")
	_ = c.flags.Parse(args)
	o, err := c.operator()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *c.wait)
	defer cancel()
	m, err := o.Up(ctx, operate.First{
		Image: *image, Backlog: *backlog, Threads: *threads, Append: *aof, Tests: *tests,
		Size: virtax.Size{CPUs: uint32(*cpus), MostCPUs: uint32(max(*most, *cpus)), Memory: *memory << 20},
	})
	if err != nil {
		return err
	}
	return c.answer(m, fmt.Sprintf("the cluster %s has its first shard at %s:6379", *c.name, m.Address))
}

func status(ctx context.Context, c *command, args []string) error {
	_ = c.flags.Parse(args)
	o, err := c.operator()
	if err != nil {
		return err
	}
	shards, err := o.Shards(ctx)
	if err != nil {
		return err
	}
	var text strings.Builder
	fmt.Fprintf(&text, "%-5s %-16s %-9s %-12s %7s %9s %9s  %s\n", "SHARD", "ADDRESS", "ROLE", "WORKER", "SLOTS", "KEYS", "MEMORY", "OWNS")
	for _, s := range shards {
		if s.Error != "" {
			fmt.Fprintf(&text, "%-5s %-16s %s\n", s.Name(), s.Machine.Address, s.Error)
			continue
		}
		owns := s.Status.Owns.String()
		if len(owns) > 40 {
			owns = owns[:37] + "..."
		}
		if s.Status.Why != "" {
			owns = s.Status.Why
		}
		fmt.Fprintf(&text, "%-5s %-16s %-9s %-12s %7d %9d %5d MiB  %s\n", s.Name(), s.Machine.Address, s.Status.Role, s.Machine.On,
			s.Status.Owns.Len(), s.Status.Keys, s.Status.Memory>>20, owns)
	}
	return c.answer(shards, text.String())
}

func split(ctx context.Context, c *command, args []string) error {
	which := c.flags.String("slots", "", "the slots to give away, as \"8192-16383\"; half of the load unless given")
	to := c.flags.String("to", "", "the `worker` to make the new shard on; where the old one is unless given")
	_ = c.flags.Parse(args)
	moving, err := slots.Parse(*which)
	if err != nil {
		return err
	}
	o, err := c.operator()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *c.wait)
	defer cancel()
	report, err := o.Split(ctx, c.flags.Arg(0), moving, *to)
	if err != nil {
		return err
	}
	return c.answer(report, "")
}

func plan(ctx context.Context, c *command, args []string) error {
	listen := c.flags.Duration("listen", 4*time.Second, "record the shard's requests for this `time`")
	growth := c.flags.Float64("growth", 1.5, "how many times today's requests it is to bear")
	target := c.flags.Duration("target", 5*time.Millisecond, "the longest that all but a hundredth of the requests may wait")
	rounds := c.flags.Int("rounds", 2, "how often each choice is tried")
	trial := c.flags.Duration("trial", 1500*time.Millisecond, "how long each part of a trial goes on")
	_ = c.flags.Parse(args)
	o, err := c.operator()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *c.wait)
	defer cancel()
	answer, err := o.Plan(ctx, operate.Question{
		Shard: c.flags.Arg(0), Listen: *listen, Growth: *growth, Target: *target, Rounds: *rounds, Trial: *trial,
	})
	if err != nil {
		return err
	}
	var text strings.Builder
	fmt.Fprintf(&text, "\n%s now has %.0f requests a second; the question is %.1f times that, with p99 under %.1f ms.\n\n", answer.Shard, answer.Requests, answer.Growth, answer.Target/1000)
	fmt.Fprintf(&text, "%-28s %10s %14s %10s  %s\n", "CHOICE", "PROCESSORS", "AT MOST /s", "P99", "BEARS IT")
	for _, choice := range answer.Choices {
		fmt.Fprintf(&text, "%-28s %10d %14.0f %7.2f ms  %s\n", choice.Name, choice.Cost, choice.Most, choice.P99/1000, map[bool]string{true: "yes", false: "no"}[choice.Meets])
	}
	if answer.Do != "" {
		fmt.Fprintf(&text, "\nDo this: %s. %s.\n", answer.Do, strings.ToUpper(answer.Why[:1])+answer.Why[1:])
	} else {
		fmt.Fprintf(&text, "\nNo advice: %s.\n", answer.Why)
	}
	return c.answer(answer, text.String())
}

func mend(ctx context.Context, c *command, args []string) error {
	reclaim := c.flags.Bool("reclaim", false, "have a shard take back slots it was handing to a machine that is no more")
	_ = c.flags.Parse(args)
	o, err := c.operator()
	if err != nil {
		return err
	}
	return o.Mend(ctx, *reclaim)
}

func down(ctx context.Context, c *command, args []string) error {
	_ = c.flags.Parse(args)
	o, err := c.operator()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *c.wait)
	defer cancel()
	return o.Down(ctx)
}

// at gives the address of one shard, from a flag or from the cluster.
func (c *command) at(ctx context.Context, given string) (string, error) {
	if given != "" {
		return given, nil
	}
	o, err := c.operator()
	if err != nil {
		return "", err
	}
	shards, err := o.Shards(ctx)
	if err != nil {
		return "", err
	}
	for _, s := range shards {
		if s.Machine.Address != "" && s.Error == "" {
			return fmt.Sprintf("%s:%d", s.Machine.Address, s.Status.Node.Port), nil
		}
	}
	return "", errors.New("the cluster has no shard")
}

func fill(ctx context.Context, c *command, args []string) error {
	at := c.flags.String("at", "", "a shard's `address`; asked of the cluster unless given")
	keys := c.flags.Int("keys", 100_000, "how many keys")
	value := c.flags.Int("value", 100, "bytes of each")
	name := c.flags.String("name", "k", "the keys are NAME:0, NAME:1 and so on")
	_ = c.flags.Parse(args)
	seed, err := c.at(ctx, *at)
	if err != nil {
		return err
	}
	start := time.Now()
	if err := judge.Fill(ctx, seed, *name, *keys, *value); err != nil {
		return err
	}
	return c.answer(map[string]any{"keys": *keys, "seconds": time.Since(start).Seconds()},
		fmt.Sprintf("%d keys of %d bytes in %.1f s", *keys, *value, time.Since(start).Seconds()))
}

func judgeIt(ctx context.Context, c *command, args []string) error {
	at := c.flags.String("at", "", "a shard's `address`; asked of the cluster unless given")
	clients := c.flags.Int("clients", 32, "how many clients")
	keys := c.flags.Int("keys", 1000, "how many keys they share")
	length := c.flags.Duration("time", 10*time.Second, "for how long")
	value := c.flags.Int("value", 100, "bytes of each value")
	rate := c.flags.Float64("rate", 0, "requests a second of each client; as fast as answers come unless given")
	course := c.flags.Bool("course", false, "with -json, tell every 10 ms of it")
	_ = c.flags.Parse(args)
	seed, err := c.at(ctx, *at)
	if err != nil {
		return err
	}
	crowd := judge.Dial(*clients, seed)
	v := judge.Run(ctx, crowd, judge.Work{
		Clients: *clients, Keys: *keys, Time: *length, Value: *value, Rate: *rate, Name: fmt.Sprintf("j%d", time.Now().UnixNano()),
	})
	for _, client := range crowd {
		client.Close()
	}
	if !*course {
		v.Course = nil
	}
	if err := c.answer(v, v.String()); err != nil {
		return err
	}
	return judgeResult(v)
}

func judgeResult(v judge.Verdict) error {
	switch {
	case len(v.Faults) > 0:
		return errors.New("the answers do not fit any one order")
	case v.Errors > 0:
		return fmt.Errorf("judge recorded %d request errors, first error: %s", v.Errors, v.Error)
	default:
		return nil
	}
}

// endAgent is for tests of what happens when an agent is killed.
func endAgent(ctx context.Context, c *command, args []string) error {
	_ = c.flags.Parse(args)
	o, err := c.operator()
	if err != nil {
		return err
	}
	pid, err := o.End(ctx, c.flags.Arg(0))
	if err != nil {
		return err
	}
	return c.answer(pid, fmt.Sprint(pid))
}

func watchIt(ctx context.Context, c *command, args []string) error {
	listen := c.flags.String("listen", "127.0.0.1:4712", "the page's `address`, on loopback")
	clients := c.flags.Int("clients", 24, "how many clients")
	rate := c.flags.Float64("rate", 100, "requests a second of each client")
	keys := c.flags.Int("keys", 2000, "how many keys they share")
	to := c.flags.String("to", "", "the `worker` that new shards are to live on")
	_ = c.flags.Parse(args)
	o, err := c.operator()
	if err != nil {
		return err
	}
	seed, err := c.at(ctx, "")
	if err != nil {
		return err
	}
	live := &judge.Live{}
	crowd := judge.Dial(*clients, seed)
	verdict := make(chan judge.Verdict, 1)
	go func() {
		verdict <- judge.RunLive(ctx, crowd, judge.Work{
			Clients: *clients, Keys: *keys, Time: 24 * time.Hour, Value: 100, Rate: *rate, Name: fmt.Sprintf("w%d", time.Now().UnixNano()),
		}, live)
	}()
	fmt.Fprintf(os.Stderr, "http://%s\n", *listen)
	if err := (&watch.Server{Operator: o, Live: live, To: *to}).Serve(ctx, *listen); err != nil {
		return err
	}
	fmt.Println(<-verdict)
	return nil
}
