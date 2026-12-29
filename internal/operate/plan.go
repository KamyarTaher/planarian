package operate

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sort"
	"time"

	"planarian/internal/agent"
	"planarian/internal/slots"
)

// Before a shard is changed, the change can be tried. One point of the shard is
// taken while it serves. The newest requests are in its memory and so in the
// point. Copies of it are then given what is under question, more processors or
// half of the slots, and each is sent the same requests from the same state.
// The shard itself is not touched, and hears nothing of it but the capture.

// Question is what the plan is to answer.
type Question struct {
	Shard string
	// Listen is how long the shard's requests are recorded.
	Listen time.Duration
	// Growth is how many times today's requests the shard is to bear, Target
	// the longest that all but a hundredth of them may wait then.
	Growth float64
	Target time.Duration
	// Rounds is how often each choice is tried.
	Rounds int
	Trial  time.Duration
}

// Choice is one thing that can be done with the shard, and how it went.
type Choice struct {
	Name string `json:"name"`
	// Cost is in processors that are reserved for it, both halves' together.
	Cost   int             `json:"cost"`
	Halves []agent.Outcome `json:"halves"`
	// Most is the least that it did in any round, in requests a second, with
	// nothing held back; P99 the longest in any round at the asked pace.
	Most  float64 `json:"most"`
	P99   float64 `json:"p99Micros"`
	Meets bool    `json:"meets"`
	// Spread is how far the rounds are apart: the most over the least.
	Spread float64 `json:"spread"`

	cpus  uint32
	parts []slots.Set
	most  []float64
}

// Answer is the plan's.
type Answer struct {
	Shard     string   `json:"shard"`
	Requests  float64  `json:"requestsPerSecond"`
	Recorded  int      `json:"recorded"`
	Growth    float64  `json:"growth"`
	Target    float64  `json:"targetMicros"`
	Choices   []Choice `json:"choices"`
	Do        string   `json:"do"`
	Why       string   `json:"why"`
	Certain   bool     `json:"certain"`
	Seconds   float64  `json:"seconds"`
	StoodFor  int64    `json:"stoodMicros"`
	Unchanged bool     `json:"shardUnchanged"`
}

// Decide picks the cheapest choice that bears the load, and says so only when
// the rounds agree. The choices are in the order of what they cost.
func Decide(choices []Choice, target float64) (do, why string, certain bool) {
	for i := range choices {
		c := &choices[i]
		if c.Spread > 1.35 {
			return "", fmt.Sprintf("the rounds do not agree: %q did between %.0f and %.0f requests a second", c.Name, c.Most, c.Most*c.Spread), false
		}
	}
	order := make([]int, len(choices))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return choices[order[i]].Cost < choices[order[j]].Cost })
	for _, i := range order {
		if c := choices[i]; c.Meets {
			return c.Name, fmt.Sprintf("it is the least that keeps all but a hundredth of the requests under %.1f ms", target/1000), true
		}
	}
	best := choices[0]
	for _, c := range choices {
		if c.Most > best.Most {
			best = c
		}
	}
	return "", fmt.Sprintf("none of them bears it; %q comes nearest with %.0f requests a second", best.Name, best.Most), true
}

// Plan tries the choices on copies and answers. It changes nothing.
func (o *Operator) Plan(ctx context.Context, q Question) (answer Answer, err error) {
	start := time.Now()
	target, _, err := o.shard(ctx, q.Shard)
	if err != nil {
		return answer, err
	}
	id := target.Machine.ID
	o.Say("%s is listened to for %s", target.Name(), q.Listen)
	if err = o.Virtax.Ask(ctx, id, "record", 48<<20, nil); err != nil {
		return answer, err
	}
	trial := "tr" + token(5)
	defer func() {
		_ = o.Virtax.Ask(context.WithoutCancel(ctx), id, "record", 1<<20, nil)
		_ = o.Virtax.Ask(context.WithoutCancel(ctx), id, "forget", agent.ForgetQuestion{Split: trial}, nil)
	}()
	select {
	case <-time.After(q.Listen):
	case <-ctx.Done():
		return answer, ctx.Err()
	}
	var plan agent.Plan
	if err = o.Virtax.Ask(ctx, id, "prepare", agent.Plan{ID: trial, Shard: "trial", Rehearsal: true}, &plan); err != nil {
		return answer, err
	}
	labels := o.labels(labelTrial, trial)
	network, err := o.Virtax.Network(ctx, o.Cluster+"-"+trial, labels)
	if err != nil {
		return answer, err
	}
	var point string
	made := map[string]bool{}
	defer func() {
		clear := context.WithoutCancel(ctx)
		for machine := range made {
			_ = o.Virtax.Remove(clear, machine)
		}
		if point != "" {
			_ = o.Virtax.RemovePoint(clear, point)
		}
		_ = o.Virtax.RemoveNetwork(clear, network)
	}()
	if point, err = o.Virtax.Capture(ctx, id, o.Cluster+"-"+trial, labels); err != nil {
		return answer, err
	}
	frozen, err := o.Virtax.PointReady(ctx, point)
	if err != nil {
		return answer, err
	}
	o.Say("a point of %s is taken; it goes on as before", target.Name())

	// One copy more, with some processors to spare, plays the clients all along.
	stage := func(name string, cpus uint32) (string, agent.Status, error) {
		disk, err := o.Virtax.CopyDisk(ctx, frozen, o.Cluster+"-"+name, labels)
		if err != nil {
			return "", agent.Status{}, err
		}
		machine, err := o.Virtax.Fork(ctx, point, disk, network, "", o.Cluster+"-"+name, labels)
		if err != nil {
			_ = o.Virtax.RemoveDisk(ctx, disk)
			return "", agent.Status{}, err
		}
		made[machine] = true
		for turn := 1; ; turn++ {
			s, asked := o.status(ctx, machine, false)
			if asked != nil && turn%5 == 0 {
				if off := o.calledOff(ctx, machine); off != nil {
					return "", s, off
				}
			}
			if asked == nil && s.Role == agent.CopyRole && s.Node.Address != "" && s.Node.Machine == machine {
				if cpus <= uint32(s.Processors) {
					return machine, s, nil
				}
				// Asked once more than needed does no harm.
				if err := o.Virtax.Resize(ctx, machine, cpus); err != nil {
					return machine, s, fmt.Errorf("no copy with %d processors: %w", cpus, err)
				}
			}
			select {
			case <-ctx.Done():
				return machine, s, fmt.Errorf("a copy is not ready in time: %w", ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	has := target.Machine.CPUs
	clients, _, err := stage("clients", max(has, target.Machine.MostCPUs))
	if err != nil {
		return answer, err
	}
	own := target.Status.Owns
	choices := []Choice{
		{Name: "leave it as it is", cpus: has, parts: []slots.Set{own}},
		{Name: "give it a processor more", cpus: has + 1, parts: []slots.Set{own}},
		{Name: "split it", cpus: has, parts: []slots.Set{own.Minus(plan.Moving), plan.Moving}},
	}
	for i := range choices {
		choices[i].Cost = int(choices[i].cpus) * len(choices[i].parts)
		choices[i].Halves = make([]agent.Outcome, len(choices[i].parts))
		choices[i].P99 = 0
		choices[i].Most = math.Inf(1)
	}
	// Each round goes through the choices the other way about, so that what
	// drifts on the worker meanwhile falls on all of them alike.
	for round := range q.Rounds {
		for at := range choices {
			if round%2 == 1 {
				at = len(choices) - 1 - at
			}
			c := &choices[at]
			total, slowest := 0.0, 0.0
			for part, set := range c.parts {
				machine, s, err := stage(fmt.Sprintf("trial-%d", at+1), c.cpus)
				if err != nil && machine != "" && c.cpus > has {
					o.Say("%-26s cannot be tried: %v", c.Name, err)
					c.Name += " (not possible here)"
					c.Most = 0
				}
				if err != nil {
					return answer, err
				}
				var out agent.Outcome
				err = o.Virtax.Ask(ctx, machine, "perform", struct{}{}, nil)
				if err == nil {
					err = o.Virtax.Ask(ctx, clients, "rehearse", agent.Trial{
						At: net.JoinHostPort(s.Node.Address, fmt.Sprint(s.Node.Port)), Slots: set,
						Millis: int(q.Trial.Milliseconds()), Pace: q.Growth,
					}, &out)
				}
				delete(made, machine)
				if removed := o.Virtax.Remove(ctx, machine); err == nil {
					err = removed
				}
				if err != nil {
					return answer, err
				}
				if out.Errors > 0 {
					return answer, fmt.Errorf("a copy did not serve %d requests, so it tells nothing", out.Errors)
				}
				if round == 0 && part == 0 && at == 0 {
					answer.Requests, answer.Recorded = out.PerSecond, out.Recorded
				}
				c.Halves[part] = out
				total += out.Most
				slowest = max(slowest, out.Paced.P99)
			}
			c.most = append(c.most, total)
			c.P99 = max(c.P99, slowest)
			o.Say("round %d: %-26s %8.0f requests a second at most; at %.1f times today's pace p99 %.2f ms", round+1, c.Name, total, q.Growth, slowest/1000)
		}
	}
	limit := float64(q.Target.Microseconds())
	for i := range choices {
		c := &choices[i]
		least, most := c.most[0], c.most[0]
		for _, one := range c.most {
			least, most = min(least, one), max(most, one)
		}
		c.Most, c.Spread = least, most/least
		c.Meets = c.P99 <= limit
	}
	after, asked := o.status(ctx, id, false)
	answer.Shard, answer.Growth, answer.Target, answer.Choices = target.Name(), q.Growth, limit, choices
	answer.Unchanged = asked == nil && after.Role == agent.OwnerRole && after.Owns == own
	answer.Do, answer.Why, answer.Certain = Decide(choices, limit)
	answer.Seconds = time.Since(start).Seconds()
	if !answer.Unchanged {
		return answer, errors.New("the shard changed meanwhile, so the answer is about one that is no more")
	}
	return answer, nil
}
